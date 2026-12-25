use crate::invocation::process::{Child, CommandExt as _};
use anyhow::{Context, Result, bail};
use kache_protocol::command_line::{WINDOWS_COMMAND_LINE_LIMIT, windows_command_line_bound};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;

use crate::compiler::{ArtifactSet, classify_by_filename};

/// How a rustc invocation handles Cargo's incremental codegen flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IncrementalMode {
    /// Remove incremental state from normal artifact-cache compiles.
    Strip,
    /// Keep an already-isolated incremental path owned by Kache.
    PreserveIsolated {
        /// Set bootstrap only in this compiler child, after an explicit opt-in.
        bootstrap: bool,
    },
}

/// Metadata can reach Cargo once the current attempt cannot be discarded.
pub(crate) struct MetadataSink<'a> {
    writer: &'a mut dyn Write,
    ready: bool,
    on_dep_info: Option<&'a mut dyn FnMut() -> bool>,
    attempted: bool,
    macro_proof: Option<&'a crate::args::RustcArgs>,
}

impl<'a> MetadataSink<'a> {
    pub(crate) fn immediate(writer: &'a mut dyn Write) -> Self {
        Self {
            writer,
            ready: true,
            on_dep_info: None,
            attempted: false,
            macro_proof: None,
        }
    }

    pub(crate) fn after_dep_info(
        writer: &'a mut dyn Write,
        decide: &'a mut dyn FnMut() -> bool,
    ) -> Self {
        Self {
            writer,
            ready: false,
            on_dep_info: Some(decide),
            attempted: false,
            macro_proof: None,
        }
    }

    pub(crate) fn with_macro_proof(mut self, args: &'a crate::args::RustcArgs) -> Self {
        self.macro_proof = args.hermetic_macro_free.then_some(args);
        self
    }

    fn dep_info_reported(&mut self) -> io::Result<()> {
        if let Some(decide) = self.on_dep_info.as_deref_mut() {
            let ready = decide();
            if self.attempted && !ready {
                return Err(io::Error::other(
                    "dep-info no longer authorizes metadata already delivered",
                ));
            }
            self.ready = ready;
        }
        Ok(())
    }

    /// A partial write or failed flush can still have notified Cargo.
    pub(crate) fn finish<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|error| {
            if self.attempted && !error.is::<MetadataMayBeVisible>() {
                error.context(MetadataMayBeVisible)
            } else {
                error
            }
        })
    }
}

#[derive(Debug)]
pub(crate) struct MetadataMayBeVisible;

impl std::fmt::Display for MetadataMayBeVisible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "rustc metadata may already have reached Cargo; cannot safely retry this compile",
        )
    }
}

impl std::error::Error for MetadataMayBeVisible {}

/// The Unix signal that ended a process. Windows has none.
pub(crate) fn exit_signal(status: &std::process::ExitStatus) -> Option<i32> {
    #[cfg(unix)]
    return std::os::unix::process::ExitStatusExt::signal(status);
    #[cfg(not(unix))]
    {
        let _ = status;
        None
    }
}

/// Result of running rustc.
pub struct CompileResult {
    pub exit_code: i32,
    /// The Unix signal that ended the compiler. `exit_code` then reads 1, as
    /// for a compile error.
    pub signal: Option<i32>,
    pub stdout: String,
    /// Complete compiler stderr, retained for cache storage.
    pub stderr: String,
    /// Replay override after live metadata forwarding was attempted.
    /// `None` replays full stderr; `Some("")` means nothing remains to replay.
    pub pending_stderr: Option<String>,
    /// Full artifact set produced by this compilation.
    pub artifacts: ArtifactSet,
    /// Temp files backing `artifacts`. Held so Drop does not delete them
    /// before the store put copies the bytes.
    #[allow(dead_code)]
    pub keepalive: Vec<tempfile::TempPath>,
}

impl CompileResult {
    /// Compiler stderr selected for deferred replay.
    pub fn pending_stderr(&self) -> &str {
        self.pending_stderr.as_deref().unwrap_or(&self.stderr)
    }
}

/// Whether the compiler's own arguments go to rustc in a response file
/// (`@file`): Cargo used one (it does once its own command line is too long),
/// or the command Kache spawns, with the flags Kache adds (path remapping,
/// above all, several of them on Windows), could pass `limit` although
/// Cargo's own line fit. `limit` is [`WINDOWS_COMMAND_LINE_LIMIT`] on Windows
/// and `None` where the limits are far above any compile's.
pub(crate) fn needs_response_file(
    cargo_used_one: bool,
    line_bound: impl FnOnce() -> usize,
    limit: Option<usize>,
) -> bool {
    cargo_used_one || limit.is_some_and(|limit| line_bound() > limit)
}

/// [`WINDOWS_COMMAND_LINE_LIMIT`] on Windows, where a compile's command line
/// is bounded; `None` elsewhere.
pub(crate) const COMMAND_LINE_LIMIT: Option<usize> = if cfg!(windows) {
    Some(WINDOWS_COMMAND_LINE_LIMIT)
} else {
    None
};

/// [`needs_response_file`] for `cmd` (its program and the arguments it has so
/// far) followed by `args`.
pub(crate) fn command_needs_response_file<'a>(
    cargo_used_one: bool,
    cmd: &'a std::process::Command,
    args: impl IntoIterator<Item = &'a str>,
) -> bool {
    needs_response_file(
        cargo_used_one,
        || {
            windows_command_line_bound(
                std::iter::once(cmd.get_program())
                    .chain(cmd.get_args())
                    .chain(args.into_iter().map(std::ffi::OsStr::new)),
            )
        },
        COMMAND_LINE_LIMIT,
    )
}

/// A securely-created standard rustc response file that owns its lifetime.
///
/// Every argument is written verbatim followed by `\n`. This is the inverse
/// of rustc's `str::lines()` expansion for the argument shapes Kache accepts,
/// including interior and trailing empty arguments.
pub(crate) struct RustcResponseFile {
    file: tempfile::NamedTempFile,
    argument: String,
}

impl RustcResponseFile {
    #[cfg(test)]
    pub(crate) fn new<'a>(args: impl IntoIterator<Item = &'a str>) -> Result<Self> {
        Self::new_in(&std::env::temp_dir(), args)
    }

    pub(crate) fn new_in<'a>(
        temp_dir: &Path,
        args: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        let mut file = tempfile::Builder::new()
            .prefix("kache-rustc-")
            .suffix(".args")
            .tempfile_in(temp_dir)
            .context("creating rustc response file")?;
        for arg in args {
            if arg.contains('\n') || arg.contains('\r') {
                bail!("rustc response-file argument contains a line break");
            }
            file.write_all(arg.as_bytes())?;
            file.write_all(b"\n")?;
        }
        file.flush().context("flushing rustc response file")?;
        let path = file
            .path()
            .to_str()
            .context("rustc response-file path is not valid Unicode")?;
        let argument = format!("@{path}");
        Ok(Self { file, argument })
    }

    pub(crate) fn argument(&self) -> &str {
        &self.argument
    }
}

/// Run rustc with the given arguments, capturing all outputs.
///
/// A supplied `metadata_sink` receives readiness messages once its gate opens.
/// Hidden verification compiles must leave it unset.
///
/// `path_normalizer` provides the rule set for `--remap-path-prefix`
/// injection — same rules used to normalize the cache key, applied
/// at the rustc invocation layer so the resulting binary's debug
/// info uses stable sentinels instead of machine-local paths.
/// Cross-machine cache hits then serve binaries whose DWARF / PDB
/// references map cleanly to a recipient's local source via
/// `lldb`/`gdb`'s `set substitute-path` (or equivalent).
pub(crate) fn run_rustc(
    env: &crate::invocation::InvocationEnv,
    rustc: &Path,
    inner_rustc: Option<&Path>,
    args: &[String],
    use_response_file: bool,
    output_path: Option<&Path>,
    out_dir: Option<&Path>,
    crate_name: Option<&str>,
    extra_filename: Option<&str>,
    emit: &[String],
    linked_executable: bool,
    skip_remap: bool,
    path_normalizer: &crate::path_normalizer::PathNormalizer,
    incremental_mode: IncrementalMode,
    metadata_sink: Option<&mut MetadataSink<'_>>,
    on_dep_info: Option<&mut dyn FnMut() -> bool>,
    freeze_at_dep_info: bool,
    host_neutral_extra: Option<&[String]>,
) -> Result<CompileResult> {
    let cwd = env
        .cwd()
        .context("compiler invocation has no working directory")?;
    // These paths are used by Kache's filesystem operations. Keep compiler
    // arguments unchanged so rustc resolves them in its own invocation cwd.
    let output_path = output_path
        .map(|path| env.resolve(path).context("resolving rustc output path"))
        .transpose()?;
    let out_dir = out_dir
        .map(|path| {
            env.resolve(path)
                .context("resolving rustc output directory")
        })
        .transpose()?;
    let output_path = output_path.as_deref();
    let out_dir = out_dir.as_deref();
    // Pre-clean output paths: remove any read-only hardlinks left by a previous
    // kache cache hit. Without this, rustc cannot overwrite the 0444 hardlinked
    // files and fails with "output file is not writeable".
    pre_clean_outputs(output_path, out_dir, crate_name, extra_filename, emit);

    // A compile that may stop at its dep-info is counted once it is known
    // whether it did: stopped, it did the pre-pass's work and no more, and a
    // hit records no compiler run.
    let may_stop = on_dep_info.is_some();
    if !may_stop {
        crate::opcounts::record_compiler_run();
    }
    let spawned = std::time::Instant::now();
    let mut cmd = env.command(rustc)?;
    crate::toolchain_dylib::apply_for(&mut cmd, rustc, env);
    if matches!(
        incremental_mode,
        IncrementalMode::PreserveIsolated { bootstrap: true }
    ) {
        cmd.env("RUSTC_BOOTSTRAP", "1");
    }

    // Double-wrapper (RUSTC_WRAPPER + RUSTC_WORKSPACE_WRAPPER): the workspace
    // wrapper (e.g. clippy-driver) expects the actual rustc path as its first arg.
    if let Some(inner) = inner_rustc {
        cmd.arg(inner);
    }

    // Multi-prefix path remapping for reproducible builds across
    // different machines / worktrees / CI runners. Replaces the
    // earlier single-prefix `--remap-path-prefix=$CWD=.` injection,
    // which had two structural failure modes (same as the old
    // `normalize_flags`):
    //   - single prefix: source paths under $CARGO_HOME, $RUSTUP_HOME,
    //     etc. weren't covered, so DWARF embedded e.g.
    //     `/Users/alice/.cargo/registry/...` even when CWD was the
    //     workspace.
    //   - CWD-only: macOS `/tmp` ↔ `/private/tmp` symlink + the
    //     transitive-dep-cwd issue (cargo cd's into each dep's
    //     source dir before invoking rustc) made CWD the wrong
    //     anchor for transitive deps.
    //
    // Skipped under coverage instrumentation — tools like tarpaulin
    // and llvm-cov need original source paths in profraw data to
    // map coverage hits back to source files.
    let remap_args = crate::cache_key::rustc_remap_args(
        skip_remap,
        path_normalizer.remap_args(),
        host_neutral_extra,
    );

    // Normal artifact-cache compiles disable incremental compilation: the key
    // leaves the flag out, so a stored artifact must come from a compile
    // without it, and mixed ownership is prone to APFS dep-graph failures. A
    // unit someone is editing gets incremental state from the adaptive lanes
    // instead, which preserve only a path Kache isolated and locked before
    // this call. CARGO_INCREMENTAL=0 alone would be too late: Cargo already
    // put the codegen flag in argv before the wrapper runs.
    let mut compiler_args: Vec<&String> = remap_args.iter().collect();
    compiler_args.extend(match incremental_mode {
        IncrementalMode::Strip => strip_incremental_flags(args),
        IncrementalMode::PreserveIsolated { .. } => args.iter().collect(),
    });
    // Cargo's own line fit when it used no response file, but the remapping
    // flags above make Kache's longer. Include them in the response file too:
    // remapping flags alone can exceed the Windows command-line limit.
    let use_response_file = command_needs_response_file(
        use_response_file,
        &cmd,
        compiler_args.iter().map(|arg| arg.as_str()),
    );
    let response_file = if use_response_file {
        let temp_dir = env
            .resolve(env.temp_dir())
            .context("resolving rustc response-file directory")?;
        let response =
            RustcResponseFile::new_in(&temp_dir, compiler_args.iter().map(|arg| arg.as_str()))?;
        cmd.arg(response.argument());
        Some(response)
    } else {
        cmd.args(&compiler_args);
        None
    };

    if let Some(response) = &response_file {
        tracing::debug!(
            "running: {} @{} ({} expanded args)",
            rustc.display(),
            response.file.path().display(),
            compiler_args.len()
        );
    } else {
        tracing::debug!(
            "running: {} {}",
            rustc.display(),
            compiler_args
                .iter()
                .map(|arg| arg.as_str())
                .collect::<Vec<_>>()
                .join(" ")
        );
    }

    // Spawn exposes the PID to the heartbeat monitor. Drain both pipes in
    // parallel so neither can block rustc; stderr metadata can unblock Cargo
    // before codegen finishes. Reap the child and join the reader even if a
    // pipe read fails, keeping their lifetimes inside this invocation.
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let compiler_trace = crate::phase_trace::phase("compiler");
    let mut child = cmd
        .invocation_spawn_with_io(kache_protocol::execution::process::Stdio::OUTPUT)
        .with_context(|| format!("executing {}", rustc.display()))?;
    let monitor = crate::heartbeat::start_monitor(crate_name.unwrap_or("unknown"), child.id());
    let child_stdout = child.stdout.take().context("capturing rustc stdout")?;
    let child_stderr = child.stderr.take().context("capturing rustc stderr")?;
    let forwarding_metadata = metadata_sink.is_some();
    let captured = capture_rustc_output_with(
        &mut child,
        child_stdout,
        child_stderr,
        metadata_sink,
        on_dep_info,
        freeze_at_dep_info,
    );
    drop(compiler_trace);
    drop(response_file);
    drop(monitor);

    let (status, stdout, captured_stderr) =
        captured.with_context(|| format!("executing {}", rustc.display()))?;
    if may_stop {
        if captured_stderr.stopped {
            crate::opcounts::record_dep_info_run(spawned.elapsed());
        } else {
            crate::opcounts::record_compiler_run();
        }
    }

    let exit_code = status.code().unwrap_or(1);
    let stdout = String::from_utf8_lossy(&stdout).to_string();
    let stderr = String::from_utf8_lossy(&captured_stderr.verbatim);

    // Detect incremental-related failures and log diagnostics
    if exit_code != 0
        && (stderr.contains("failed to move dependency graph")
            || stderr.contains("failed to create query cache")
            || stderr.contains("incremental"))
    {
        tracing::warn!(
            "[kache] incremental compilation failure detected for {} — \
             this is an APFS bug in git worktrees. \
             Run `cargo clean` in the affected project to recover.",
            crate_name.unwrap_or("unknown")
        );
    }

    // Discover output files. rustc's own `artifact` JSON notifications
    // are authoritative — when cargo invokes rustc it passes
    // `--error-format=json --json=artifacts`, so rustc reports the files
    // it wrote by exact path. The linker import library beside a DLL is
    // not in that list; `include_dll_import_libs` keeps an existing
    // sibling. Candidate path probing is the fallback for invocations
    // that don't emit those messages (a bare `rustc` without
    // `--json=artifacts`), where filename guessing is the best available
    // signal.
    let artifacts = if exit_code == 0 {
        let mut from_json = resolve_artifacts_in(&captured_stderr.artifacts, cwd);
        // rustc reports a Windows `.exe` but not the `.pdb` it names.
        let executable_name = crate::pe_pdb::executable_output_name(
            linked_executable,
            output_path,
            from_json.iter().map(|(_, name)| name.as_str()),
        )
        .ok()
        .flatten();
        crate::pe_pdb::add_named_pdbs(&mut from_json, executable_name.as_deref());
        if from_json.is_empty() {
            tracing::debug!(
                "[kache] no rustc artifact notifications for {}; falling back to candidate path discovery",
                crate_name.unwrap_or("unknown")
            );
            let mut discovered =
                discover_output_files(output_path, out_dir, crate_name, extra_filename, emit)?;
            let executable_name = crate::pe_pdb::executable_output_name(
                linked_executable,
                output_path,
                discovered.iter().map(|(_, name)| name.as_str()),
            )
            .ok()
            .flatten();
            crate::pe_pdb::add_named_pdbs(&mut discovered, executable_name.as_deref());
            ArtifactSet::from_output_files(discovered, classify_by_filename)
        } else {
            tracing::debug!(
                "[kache] discovered {} output file(s) for {} from rustc artifact notifications",
                from_json.len(),
                crate_name.unwrap_or("unknown")
            );
            ArtifactSet::from_output_files(from_json, classify_by_filename)
        }
    } else {
        ArtifactSet::empty()
    };

    Ok(CompileResult {
        exit_code,
        signal: exit_signal(&status),
        stdout,
        stderr: stderr.into_owned(),
        pending_stderr: forwarding_metadata
            .then(|| String::from_utf8_lossy(&captured_stderr.undelivered).into_owned()),
        artifacts,
        keepalive: Vec::new(),
    })
}

#[cfg(all(test, unix))]
fn capture_rustc_output(
    child: &mut Child,
    stdout: impl Read + Send,
    stderr: impl Read,
    metadata_sink: Option<&mut dyn Write>,
) -> Result<(ExitStatus, Vec<u8>, CapturedStderr)> {
    let mut metadata_sink = metadata_sink.map(MetadataSink::immediate);
    capture_rustc_output_with(child, stdout, stderr, metadata_sink.as_mut(), None, false)
}

/// Drain both pipes. `on_dep_info` is asked, when rustc reports its dep-info
/// written, whether to let the compile go on; `false` stops rustc there.
/// With `freeze_at_dep_info`, rustc is suspended while the caller decides,
/// so a compile that links cannot have started its linker when it is
/// stopped: the linker would outlive rustc and write over a restored hit.
fn capture_rustc_output_with(
    child: &mut Child,
    mut stdout: impl Read + Send,
    stderr: impl Read,
    mut metadata_sink: Option<&mut MetadataSink<'_>>,
    on_dep_info: Option<&mut dyn FnMut() -> bool>,
    freeze_at_dep_info: bool,
) -> Result<(ExitStatus, Vec<u8>, CapturedStderr)> {
    let freeze = freeze_at_dep_info.then(|| child.id());
    let child = std::sync::Mutex::new(child);
    let captured = std::thread::scope(|scope| {
        let stdout = scope.spawn(|| {
            let mut bytes = Vec::new();
            let result = stdout.read_to_end(&mut bytes).map(|_| bytes);
            if result.is_err() {
                // Either reader must be able to unblock the other immediately.
                // The child may already have exited, so still reap it below.
                let _ = child.lock().unwrap().kill();
            }
            result
        });
        let stderr =
            capture_rustc_stderr_with(stderr, metadata_sink.as_deref_mut(), on_dep_info, freeze);
        if stderr.as_ref().is_err() || stderr.as_ref().is_ok_and(|captured| captured.stopped) {
            let _ = child.lock().unwrap().kill();
            // A frozen compiler the kill missed must not stay stopped; run
            // on, it finishes before the wait below lets a restore start.
            crate::compile_freeze::resume(freeze);
        }
        let stdout = stdout.join();
        // Neither reader needs the child lock after joining. Holding it during
        // wait before this point could block a reader that needs to kill rustc.
        let status = child.lock().unwrap().wait();
        finish_rustc_output(status, stdout, stderr)
    });
    match metadata_sink {
        Some(sink) => sink.finish(captured),
        None => captured,
    }
}

fn finish_rustc_output(
    status: io::Result<ExitStatus>,
    stdout: std::thread::Result<io::Result<Vec<u8>>>,
    stderr: io::Result<CapturedStderr>,
) -> Result<(ExitStatus, Vec<u8>, CapturedStderr)> {
    let stdout = stdout.map_err(|_| anyhow::anyhow!("rustc stdout reader panicked"))?;
    Ok((
        status?,
        stdout.context("reading rustc stdout")?,
        stderr.context("reading rustc stderr")?,
    ))
}

struct CapturedStderr {
    verbatim: Vec<u8>,
    undelivered: Vec<u8>,
    artifacts: Vec<PathBuf>,
    /// `on_dep_info` asked to stop rustc; the rest of stderr was not read.
    stopped: bool,
}

#[cfg(test)]
fn capture_rustc_stderr(
    reader: impl Read,
    metadata_sink: Option<&mut dyn Write>,
) -> io::Result<CapturedStderr> {
    let mut metadata_sink = metadata_sink.map(MetadataSink::immediate);
    capture_rustc_stderr_with(reader, metadata_sink.as_mut(), None, None)
}

fn capture_rustc_stderr_with(
    reader: impl Read,
    mut metadata_sink: Option<&mut MetadataSink<'_>>,
    mut on_dep_info: Option<&mut dyn FnMut() -> bool>,
    freeze: Option<u32>,
) -> io::Result<CapturedStderr> {
    let mut reader = BufReader::new(reader);
    let mut captured = CapturedStderr {
        verbatim: Vec::new(),
        undelivered: Vec::new(),
        artifacts: Vec::new(),
        stopped: false,
    };
    let mut line = Vec::new();
    while reader.read_until(b'\n', &mut line)? != 0 {
        captured.verbatim.extend_from_slice(&line);
        let artifact = parse_rustc_artifact(&line);
        let artifact_path = artifact
            .as_ref()
            .and_then(|message| message.get("artifact"))
            .and_then(|path| path.as_str());
        if let Some(path) = artifact_path {
            captured.artifacts.push(PathBuf::from(path));
        }
        let emit = artifact
            .as_ref()
            .and_then(|message| message.get("emit"))
            .and_then(|emit| emit.as_str());
        // rustc writes dep-info right after expansion, long before metadata,
        // so nothing has reached Cargo yet when the caller decides.
        if emit == Some("dep-info") {
            if let Some(decide) = on_dep_info.as_deref_mut() {
                // A compile that must be frozen to be stopped is only asked
                // about when it could be; otherwise it runs on and keys after.
                let suspended = crate::compile_freeze::Suspended::new(freeze);
                if (freeze.is_none() || suspended.is_some()) && !decide() {
                    if metadata_sink.as_ref().is_some_and(|sink| sink.attempted) {
                        return Err(io::Error::other(
                            "cannot stop rustc after metadata delivery was attempted",
                        ));
                    }
                    if let Some(suspended) = suspended {
                        suspended.keep();
                    }
                    captured.stopped = true;
                    return Ok(captured);
                }
            }
            if let Some(sink) = metadata_sink.as_deref_mut() {
                sink.dep_info_reported()?;
            }
        }
        let metadata = emit == Some("metadata");
        if metadata
            && let Some(sink) = metadata_sink.as_deref_mut()
            && sink.ready
        {
            if let (Some(args), Some(path)) = (sink.macro_proof, artifact_path) {
                crate::build_script::macro_deps::before_metadata(args, path, emit);
            }
            // A write/flush error may follow partial or complete delivery.
            // Replaying the line could corrupt JSON or duplicate notification;
            // treat sink errors as best-effort, like ordinary diagnostic replay.
            sink.attempted = true;
            let _ = sink
                .writer
                .write_all(&line)
                .and_then(|()| sink.writer.flush());
        } else {
            captured.undelivered.extend_from_slice(&line);
        }
        line.clear();
    }
    Ok(captured)
}

/// Strip `-C incremental=...` flags from rustc arguments.
///
/// Cargo passes `-C incremental=<path>` to rustc before RUSTC_WRAPPER runs,
/// so setting `CARGO_INCREMENTAL=0` on the child process is too late.
/// We must remove the flags from the argument list directly.
///
/// Handles all rustc codegen-option forms:
/// - `-Cincremental=<path>` (joined)
/// - `-C` `incremental=<path>` (two-arg)
/// - `--codegen=incremental=<path>` (joined long form)
/// - `--codegen` `incremental=<path>` (two-arg long form)
pub fn strip_incremental_flags(args: &[String]) -> Vec<&String> {
    let mut filtered: Vec<&String> = Vec::with_capacity(args.len());
    let mut i = 0;
    while i < args.len() {
        if args[i].starts_with("-Cincremental=") || args[i].starts_with("--codegen=incremental=") {
            i += 1;
            continue;
        }
        if matches!(args[i].as_str(), "-C" | "--codegen")
            && args
                .get(i + 1)
                .is_some_and(|next| next.starts_with("incremental="))
        {
            i += 2;
            continue;
        }
        filtered.push(&args[i]);
        i += 1;
    }
    filtered
}

/// Keep incremental compilation enabled while moving its private state away
/// from paths that an earlier default-mode kache run may have registered for
/// garbage collection.
///
/// The mapping is stable, so repeated mutation builds reuse the same rustc
/// state. Only the path changes; every other compiler argument keeps its
/// original order and value. Returns `None` when a path has no safe sibling
/// name (for example a filesystem root), so callers can fall back to stripping.
/// This is intended for Cargo's profile-level incremental roots; arbitrary
/// nested custom layouts may still sit below an older GC registration.
pub fn isolate_incremental_flags(args: &[String]) -> Option<Vec<String>> {
    const SUFFIX: &str = ".kache-preserved";

    fn isolated(path: &str) -> Option<String> {
        let path = Path::new(path);
        let name = path.file_name()?.to_str()?;
        let isolated = path.with_file_name(format!("{name}{SUFFIX}"));
        Some(isolated.to_string_lossy().into_owned())
    }

    let mut rewritten = Vec::with_capacity(args.len());
    let mut arguments = args.iter().peekable();
    while let Some(argument) = arguments.next() {
        if let Some(path) = argument.strip_prefix("-Cincremental=") {
            rewritten.push(format!("-Cincremental={}", isolated(path)?));
            continue;
        }
        if matches!(argument.as_str(), "-C" | "--codegen")
            && let Some(path) = arguments
                .peek()
                .and_then(|next| next.strip_prefix("incremental="))
        {
            rewritten.push(argument.clone());
            rewritten.push(format!("incremental={}", isolated(path)?));
            let _incremental_value = arguments.next();
            continue;
        }
        if let Some(path) = argument.strip_prefix("--codegen=incremental=") {
            rewritten.push(format!("--codegen=incremental={}", isolated(path)?));
            continue;
        }
        rewritten.push(argument.clone());
    }
    Some(rewritten)
}

/// Parse one artifact notification, ignoring diagnostics and non-JSON output.
fn parse_rustc_artifact(line: &[u8]) -> Option<serde_json::Value> {
    let line = line.trim_ascii_start();
    if !line.starts_with(b"{") {
        return None;
    }
    let message: serde_json::Value = serde_json::from_slice(line).ok()?;
    (message
        .get("$message_type")
        .and_then(|value| value.as_str())
        == Some("artifact"))
    .then_some(message)
}

/// Preserve passthrough stdio and arguments while proving metadata before
/// forwarding Cargo's artifact notification.
pub(crate) fn passthrough_rustc_status(
    command: &mut std::process::Command,
    args: &crate::args::RustcArgs,
) -> io::Result<ExitStatus> {
    if crate::build_script::macro_deps::metadata_path(args).is_none() {
        return crate::invocation::io::status(command);
    }
    use kache_protocol::execution::process::{Stdio, Stream};
    let mut child = command.invocation_spawn_with_io(Stdio {
        stderr: Stream::Pipe,
        ..Stdio::INHERIT
    })?;
    let mut input = BufReader::new(
        child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("missing rustc stderr pipe"))?,
    );
    let mut output = crate::invocation::io::stderr();
    let mut line = Vec::new();
    let copy = (|| -> io::Result<()> {
        while input.read_until(b'\n', &mut line)? != 0 {
            if let Some(message) = parse_rustc_artifact(&line)
                && let Some(path) = message.get("artifact").and_then(|value| value.as_str())
            {
                let emit = message.get("emit").and_then(|value| value.as_str());
                crate::build_script::macro_deps::before_metadata(args, path, emit);
            }
            let _ = output.write_all(&line).and_then(|()| output.flush());
            line.clear();
        }
        Ok(())
    })();
    if copy.is_err() {
        let _ = child.kill();
    }
    let status = child.wait();
    copy.and(status)
}

/// Resolve rustc-reported artifact paths into the `(absolute_path,
/// store_filename)` pairs the cache layer stores.
///
/// rustc reports artifact paths relative to its invocation cwd.
/// Absolute paths are kept as-is. A reported artifact missing from disk
/// is dropped with a warning rather than aborting — kache then stores a
/// smaller set (a conservative miss next time), never a corrupt entry.
fn resolve_artifacts_in(artifacts: &[PathBuf], cwd: &Path) -> Vec<(PathBuf, String)> {
    let mut files = Vec::new();
    for artifact in artifacts {
        let abs = if artifact.is_absolute() {
            artifact.clone()
        } else {
            cwd.join(artifact)
        };
        let Some(name) = abs.file_name().map(|n| n.to_string_lossy().to_string()) else {
            continue;
        };
        if !abs.exists() {
            tracing::warn!(
                "[kache] rustc reported artifact missing on disk, skipping: {}",
                abs.display()
            );
            continue;
        }
        files.push((abs, name));
    }
    // Reported `.dll` names do not include the import library beside them.
    include_dll_import_libs(&mut files);
    files
}

/// Linker import libraries written beside a DLL and omitted from rustc's
/// artifact JSON.
///
/// The stem of `foo.dll` is `foo`, so the siblings are `foo.dll.lib`,
/// `foo.dll.exp`, and `foo.dll.a` in the same directory. A missing file is
/// left out. Another crate's sidecar is not a candidate: this probes those
/// three names only, and does not scan the output directory.
fn include_dll_import_libs(files: &mut Vec<(PathBuf, String)>) {
    let mut extra = Vec::new();
    for (path, name) in files.iter() {
        let Some(stem) = name.strip_suffix(".dll") else {
            continue;
        };
        for suffix in ["dll.lib", "dll.exp", "dll.a"] {
            let sibling_name = format!("{stem}.{suffix}");
            let sibling = path.with_file_name(&sibling_name);
            if sibling.is_file() && !files.iter().any(|(existing, _)| existing == &sibling) {
                extra.push((sibling, sibling_name));
            }
        }
    }
    files.extend(extra);
}

/// Product suffixes for rustc/cargo artifacts (`{base}.{suffix}`).
///
/// Shared by `--out-dir` candidates and `-o` stem siblings. Includes compound
/// Windows import-lib names (`dll.lib` / `dll.exp` / `dll.a`) so a primary
/// `foo.dll` still probes `foo.dll.lib`. Over-probe is intentional: missing a
/// restored 0444 hardlink causes EACCES on the next rustc write.
///
/// Not covered: per-CGU names under `--emit=obj|llvm-ir|asm|llvm-bc` with
/// `codegen-units > 1` (`{crate}{extra}.{crate}.{hash}-cgu.N.rcgu.o`, …).
/// Those are unbounded — see [`emit_may_produce_per_cgu_files`].
const ARTIFACT_SUFFIXES: &[&str] = &[
    "rlib", "rmeta", "d", "so", "dylib", "dll", "wasm", "a", "lib", "dll.lib", "dll.exp", "dll.a",
    "exe", "pdb", "dwo", "dwp", "o", "obj", "ll", "bc", "mir", "s", "asm",
];

/// Emit kinds that produce unbounded per-CGU filenames when `codegen-units > 1`.
/// A closed candidate list cannot name them; fall back to a prefix `read_dir`.
const PER_CGU_EMIT_KINDS: &[&str] = &["obj", "llvm-ir", "asm", "llvm-bc"];

/// True when `--emit` includes kinds that can produce per-CGU artifact names
/// (`foo-abc.foo.<hash>-cgu.0.rcgu.o`, …). Cargo's usual `link,metadata,dep-info`
/// does not — so the hot path stays probe-only.
fn emit_may_produce_per_cgu_files(emit: &[String]) -> bool {
    emit.iter().any(|e| {
        let kind = e.split('=').next().unwrap_or(e.as_str());
        PER_CGU_EMIT_KINDS.contains(&kind)
    })
}

/// Invoke `f` for each `--out-dir` candidate basename (no intermediate `Vec`).
pub(crate) fn for_each_out_dir_candidate(crate_name: &str, extra: &str, mut f: impl FnMut(&str)) {
    let bare = crate::args::format_crate_output_stem(crate_name, extra);
    let mut buf = String::with_capacity(bare.len() + 8 + 16);
    for suffix in ARTIFACT_SUFFIXES {
        buf.clear();
        buf.push_str("lib");
        buf.push_str(&bare);
        buf.push('.');
        buf.push_str(suffix);
        f(&buf);

        buf.clear();
        buf.push_str(&bare);
        buf.push('.');
        buf.push_str(suffix);
        f(&buf);
    }
    f(&bare);
}

/// Probe known same-stem sibling paths next to a `-o` primary output.
fn for_each_stem_sibling(parent: &Path, stem: &str, primary: &Path, mut f: impl FnMut(&Path)) {
    let mut buf = String::with_capacity(stem.len() + 16);
    for suffix in ARTIFACT_SUFFIXES {
        buf.clear();
        buf.push_str(stem);
        buf.push('.');
        buf.push_str(suffix);
        let path = parent.join(&buf);
        if path != *primary {
            f(&path);
        }
    }
}

fn crate_depinfo_path(parent: &Path, crate_name: &str, extra: &str) -> PathBuf {
    parent.join(format!(
        "{}.d",
        crate::args::format_crate_output_stem(crate_name, extra)
    ))
}

fn path_file_name(path: &Path) -> Option<String> {
    path.file_name().map(|n| n.to_string_lossy().into_owned())
}

/// Whether `name` is a cargo/rustc product for `crate_name` + `extra`.
///
/// Matches the exact stem and any `{stem}.…` prefix (covers per-CGU files,
/// custom dep-info basenames, etc. — the old full-scan filter).
fn matches_crate_output_prefix(name: &str, crate_name: &str, extra: &str) -> bool {
    let bare = crate::args::format_crate_output_stem(crate_name, extra);
    let lib = format!("lib{bare}");
    name == bare
        || name == lib
        || name.starts_with(&format!("{bare}."))
        || name.starts_with(&format!("{lib}."))
}

/// Prefix `read_dir` of `dir` for products of `crate_name` + `extra`.
///
/// Only used when [`emit_may_produce_per_cgu_files`] — per-CGU filenames are
/// unbounded (`…-cgu.N.rcgu.o`), so they cannot be probed. Cargo's default
/// emit sets never take this path.
fn for_each_prefix_match_in_dir(
    dir: &Path,
    crate_name: &str,
    extra: &str,
    mut f: impl FnMut(&Path),
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if matches_crate_output_prefix(name, crate_name, extra) {
            f(&path);
        }
    }
}

/// Fallback discovery when rustc did not emit JSON artifact notifications.
///
/// Probes a fixed candidate set on the cargo hot path. When `--emit` includes
/// per-CGU kinds, falls back to a prefix `read_dir` (unbounded names).
fn discover_output_files(
    output_path: Option<&Path>,
    out_dir: Option<&Path>,
    crate_name: Option<&str>,
    extra_filename: Option<&str>,
    emit: &[String],
) -> Result<Vec<(PathBuf, String)>> {
    let mut files = Vec::new();
    let extra = extra_filename.unwrap_or("");
    let prefix_scan = emit_may_produce_per_cgu_files(emit);

    if let Some(output) = output_path {
        if output.is_file()
            && let Some(filename) = path_file_name(output)
        {
            files.push((output.to_path_buf(), filename));
        }

        if let (Some(parent), Some(stem)) = (output.parent(), output.file_stem()) {
            let stem_str = stem.to_string_lossy();
            for_each_stem_sibling(parent, &stem_str, output, |path| {
                if path.is_file()
                    && let Some(name) = path_file_name(path)
                {
                    files.push((path.to_path_buf(), name));
                }
            });
        }

        if let (Some(parent), Some(name)) = (output.parent(), crate_name) {
            let d_file = crate_depinfo_path(parent, name, extra);
            if d_file.is_file()
                && !files.iter().any(|(p, _)| p == &d_file)
                && let Some(filename) = path_file_name(&d_file)
            {
                files.push((d_file, filename));
            }
            if prefix_scan {
                for_each_prefix_match_in_dir(parent, name, extra, |path| {
                    if path.is_file()
                        && !files.iter().any(|(p, _)| p == path)
                        && let Some(filename) = path_file_name(path)
                    {
                        files.push((path.to_path_buf(), filename));
                    }
                });
            }
        }
    } else if let (Some(dir), Some(name)) = (out_dir, crate_name) {
        if prefix_scan {
            for_each_prefix_match_in_dir(dir, name, extra, |path| {
                if path.is_file()
                    && let Some(filename) = path_file_name(path)
                {
                    files.push((path.to_path_buf(), filename));
                }
            });
        } else {
            for_each_out_dir_candidate(name, extra, |fname| {
                let path = dir.join(fname);
                if path.is_file() {
                    files.push((path, fname.to_string()));
                }
            });
        }
    }

    Ok(files)
}

/// Remove read-only hardlinks at known output paths so rustc can overwrite them.
///
/// Cargo's usual emit sets probe a fixed candidate list (no out-dir `read_dir`).
/// When `--emit` includes per-CGU kinds (`obj` / `llvm-ir` / `asm` / `llvm-bc`),
/// falls back to a prefix directory scan — those filenames are unbounded.
/// Also used by direct-exec passthrough (`KACHE_DISABLED`) — see `main.rs`.
pub(crate) fn pre_clean_outputs(
    output_path: Option<&Path>,
    out_dir: Option<&Path>,
    crate_name: Option<&str>,
    extra_filename: Option<&str>,
    emit: &[String],
) {
    let extra = extra_filename.unwrap_or("");
    let prefix_scan = emit_may_produce_per_cgu_files(emit);

    if let Some(output) = output_path {
        remove_if_readonly(output);

        if let (Some(parent), Some(stem)) = (output.parent(), output.file_stem()) {
            let stem_str = stem.to_string_lossy();
            for_each_stem_sibling(parent, &stem_str, output, remove_if_readonly);
        }

        if let (Some(parent), Some(name)) = (output.parent(), crate_name) {
            remove_if_readonly(&crate_depinfo_path(parent, name, extra));
            if prefix_scan {
                for_each_prefix_match_in_dir(parent, name, extra, remove_if_readonly);
            }
        }
    } else if let (Some(dir), Some(name)) = (out_dir, crate_name) {
        if prefix_scan {
            for_each_prefix_match_in_dir(dir, name, extra, remove_if_readonly);
        } else {
            for_each_out_dir_candidate(name, extra, |fname| {
                remove_if_readonly(&dir.join(fname));
            });
        }
    } else {
        // Incomplete identity: refuse a mass sweep of out-dir (rio-build#51 / kache#242).
        tracing::debug!(
            "pre_clean_outputs: nothing to identify outputs by \
             (out_dir={out_dir:?}, crate_name={crate_name:?}); skipping read-only pre-clean — \
             a warm restore in this directory may block this compile"
        );
    }
}

/// Remove a file if it exists and is read-only (likely a kache hardlink).
fn remove_if_readonly(path: &Path) {
    let Ok(entry) = std::fs::symlink_metadata(path) else {
        return;
    };
    if !entry.file_type().is_file() {
        return;
    }

    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    if !meta.permissions().readonly() {
        return;
    }

    #[cfg(windows)]
    {
        let mut perms = meta.permissions();
        perms.set_readonly(false);
        let _ = std::fs::set_permissions(path, perms);
    }
    if !std::fs::symlink_metadata(path).is_ok_and(|current| current.file_type().is_file()) {
        return;
    }
    let _ = std::fs::remove_file(path);
}

// NOTE: ad-hoc codesign logic used to live here behind
// `#[cfg(target_os = "macos")]`. It now lives on
// `crate::compiler::platform::MacOsPlatform::ensure_binary_loadable`,
// reachable from any caller (including the future cc store path) via
// the `Platform` trait. Restore-time dispatch flows through
// `PostRestoreAction::Sign(SigningPurpose::OsLoading)`.

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::fs;
    use std::io::Cursor;
    #[cfg(unix)]
    use std::process::Command;
    use std::rc::Rc;
    // Used only by the `#[cfg(unix)]` hardlink test below, which relies on
    // Unix mode bits; the portable read-only tests use `make_readonly`.
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    #[cfg(unix)]
    #[test]
    fn concurrent_compilers_use_client_environment_paths_and_response_files() {
        use crate::invocation::InvocationEnv;

        let root = tempfile::tempdir().unwrap();
        let mut invocations = Vec::new();
        for token in ["left", "right"] {
            let cwd = root.path().join(token);
            let temp = cwd.join("tmp");
            fs::create_dir_all(cwd.join("out")).unwrap();
            fs::create_dir_all(&temp).unwrap();
            let compiler = cwd.join("fake-rustc");
            kache_fs::testutil::write_executable(
                &compiler,
                r##"#!/bin/sh
set -eu
response=${1#@}
test "$response" != "$1"
case "$response" in "$TMPDIR"/*) ;; *) exit 92 ;; esac
while IFS= read -r argument; do
    printf '%s\n' "$argument"
done < "$response" > actual-args
test ! -e out/libsample.rlib
test ! -e out/libsample.rmeta
printf '%s' "$INVOCATION_TOKEN" > out/libsample.rlib
printf '%s' "$INVOCATION_TOKEN" > out/libsample.rmeta
printf '%s\n%s\n%s\n' "$PWD" "$INVOCATION_TOKEN" "$response"
printf '%s\n' 'compiler diagnostic' >&2
if test "$REPORT_ARTIFACTS" = yes; then
    printf '%s\n' '{"$message_type":"artifact","artifact":"out/libsample.rmeta","emit":"metadata"}' >&2
    printf '%s\n' '{"$message_type":"artifact","artifact":"out/libsample.rlib","emit":"link"}' >&2
fi
"##,
            );
            invocations.push((
                token,
                cwd.clone(),
                compiler,
                InvocationEnv::from_parts(
                    [
                        ("INVOCATION_TOKEN", token.into()),
                        ("TMPDIR", temp.into_os_string()),
                    ],
                    Some(cwd),
                    None,
                    PathBuf::from("tmp"),
                ),
            ));
        }

        // Exercise authoritative JSON and fallback discovery with both forms
        // of output selection. The argv paths must remain relative in all cases.
        for (json, explicit_output) in [(true, true), (false, false)] {
            for (_, cwd, _, _) in &invocations {
                for name in ["libsample.rlib", "libsample.rmeta"] {
                    let path = cwd.join("out").join(name);
                    fs::write(&path, b"old cache hardlink").unwrap();
                    let mut permissions = fs::metadata(&path).unwrap().permissions();
                    permissions.set_readonly(true);
                    fs::set_permissions(path, permissions).unwrap();
                }
            }
            std::thread::scope(|scope| {
                let mut children = Vec::new();
                for (token, cwd, compiler, env) in &invocations {
                    let mut env = env.clone();
                    env.set("REPORT_ARTIFACTS", if json { "yes" } else { "no" });
                    children.push(scope.spawn(move || {
                        let args = vec![
                            "--out-dir".to_owned(),
                            "out".to_owned(),
                            "-o".to_owned(),
                            "out/libsample.rlib".to_owned(),
                            "relative.rs".to_owned(),
                        ];
                        let normalizer = crate::path_normalizer::PathNormalizer::from_invocation(
                            Some(cwd),
                            &env,
                        );
                        let expected_args: Vec<_> = normalizer
                            .remap_args()
                            .into_iter()
                            .chain(args.iter().cloned())
                            .collect();
                        assert!(expected_args.len() > args.len());
                        let mut metadata = Vec::new();
                        let result = run_rustc(
                            &env,
                            compiler,
                            None,
                            &args,
                            true,
                            explicit_output.then_some(Path::new("out/libsample.rlib")),
                            Some(Path::new("out")),
                            Some("sample"),
                            None,
                            &[],
                            false,
                            false,
                            &normalizer,
                            IncrementalMode::Strip,
                            Some(&mut MetadataSink::immediate(&mut metadata)),
                            None,
                            false,
                            None,
                        )
                        .unwrap();
                        assert_eq!(result.exit_code, 0, "{}", result.stderr);
                        assert_eq!(result.signal, None);
                        assert_eq!(
                            fs::read_to_string(cwd.join("actual-args")).unwrap(),
                            format!("{}\n", expected_args.join("\n"))
                        );
                        let lines: Vec<_> = result.stdout.lines().collect();
                        assert_eq!(lines.len(), 3);
                        assert_eq!(Path::new(lines[0]), cwd.canonicalize().unwrap());
                        assert_eq!(lines[1], *token);
                        let response = Path::new(lines[2]);
                        assert_eq!(response.parent(), Some(cwd.join("tmp").as_path()));
                        assert!(!response.exists(), "response file must be removed");
                        assert_eq!(result.artifacts.outputs().len(), 2);
                        for artifact in result.artifacts.outputs() {
                            assert_eq!(artifact.path.parent(), Some(cwd.join("out").as_path()));
                            assert_eq!(fs::read_to_string(&artifact.path).unwrap(), *token);
                        }
                        if json {
                            assert_eq!(
                                String::from_utf8(metadata).unwrap(),
                                "{\"$message_type\":\"artifact\",\"artifact\":\"out/libsample.rmeta\",\"emit\":\"metadata\"}\n"
                            );
                            assert!(!result.pending_stderr().contains("\"emit\":\"metadata\""));
                            assert!(result.pending_stderr().contains("\"emit\":\"link\""));
                        } else {
                            assert!(metadata.is_empty());
                        }
                        assert!(result.pending_stderr().contains("compiler diagnostic"));
                    }));
                }
                for child in children {
                    child.join().unwrap();
                }
            });
        }
    }

    #[cfg(unix)]
    struct FailingPipe<R>(R);

    #[cfg(unix)]
    impl<R: Read> Read for FailingPipe<R> {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            // Wait for the child to be running before injecting the read error.
            self.0.read(output)?;
            Err(io::Error::other("injected pipe read failure"))
        }
    }

    #[cfg(unix)]
    struct ReadErrorAfter(Cursor<Vec<u8>>);

    #[cfg(unix)]
    impl Read for ReadErrorAfter {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            if self.0.position() == self.0.get_ref().len() as u64 {
                Err(io::Error::other("injected post-capture read failure"))
            } else {
                self.0.read(output)
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn metadata_delivery_marks_read_errors_including_partial_write_uncertainty() {
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        for delivered in [false, true] {
            for capacity in [0, metadata.len() / 2, metadata.len()] {
                let mut child = Command::new("sh")
                    .args(["-c", "exec sleep 30"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::null())
                    .invocation_spawn()
                    .unwrap();
                let stdout = child.stdout.take().unwrap();
                let input = if delivered {
                    [dep_info.as_slice(), metadata].concat()
                } else {
                    b"warning before dep-info\n".to_vec()
                };
                let mut writer = FailingMetadataWriter {
                    output: Vec::new(),
                    capacity,
                };
                let mut ready = || true;
                let error = {
                    let mut sink = MetadataSink::after_dep_info(&mut writer, &mut ready);
                    let error = capture_rustc_output_with(
                        &mut child,
                        stdout,
                        ReadErrorAfter(Cursor::new(input)),
                        Some(&mut sink),
                        None,
                        false,
                    )
                    .err()
                    .expect("read failure must remain a failure");
                    assert_eq!(sink.attempted, delivered);
                    error
                };
                assert_eq!(error.is::<MetadataMayBeVisible>(), delivered);
                let message = format!("{error:#}");
                assert!(message.contains("injected post-capture read failure"));
                assert_eq!(message.contains("cannot safely retry"), delivered);
                assert_eq!(
                    writer.output,
                    if delivered {
                        &metadata[..capacity]
                    } else {
                        b""
                    }
                );
                assert!(child.try_wait().unwrap().is_some(), "compiler was reaped");
            }
        }
    }

    #[test]
    fn metadata_is_proven_before_cargo_receives_the_notification() {
        struct CargoReader<'a> {
            consumer: &'a crate::args::RustcArgs,
            received: usize,
        }

        impl Write for CargoReader<'_> {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                assert_eq!(
                    crate::build_script::macro_deps::proven(self.consumer),
                    self.received == 1,
                    "only the announced output of the producer is certified",
                );
                self.received += 1;
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let artifact = dir.path().join("libproducer.rmeta");
        let other = dir.path().join("libother.rmeta");
        for path in [&artifact, &other] {
            std::fs::write(path, "metadata").unwrap();
        }
        let mut producer = crate::args::RustcArgs::default();
        producer.crate_name = Some("producer".into());
        producer.crate_types = vec!["rlib".into()];
        producer.out_dir = Some(dir.path().to_owned());
        producer.emit = vec!["metadata".into()];
        producer.hermetic_macro_free = true;
        let mut consumer = crate::args::RustcArgs::default();
        consumer.externs.push(crate::args::ExternDep {
            name: "producer".into(),
            path: Some(artifact.clone()),
        });
        let mut reader = CargoReader {
            consumer: &consumer,
            received: 0,
        };
        let notifications = [&other, &artifact]
            .into_iter()
            .map(|path| {
                serde_json::json!({
                    "$message_type": "artifact",
                    "artifact": path,
                    "emit": "metadata",
                })
                .to_string()
                    + "\n"
            })
            .collect::<String>();
        let mut sink = MetadataSink::immediate(&mut reader).with_macro_proof(&producer);
        capture_rustc_stderr_with(notifications.as_bytes(), Some(&mut sink), None, None).unwrap();
        assert_eq!(reader.received, 2);
        let mut unrelated = crate::args::RustcArgs::default();
        unrelated.externs.push(crate::args::ExternDep {
            name: "other".into(),
            path: Some(other),
        });
        assert!(!crate::build_script::macro_deps::proven(&unrelated));
    }

    #[cfg(unix)]
    #[test]
    fn compiler_passthrough_certifies_an_announced_metadata_file() {
        let dir = tempfile::tempdir().unwrap();
        let artifact = dir.path().join("libleaf.rmeta");
        let mut producer = crate::args::RustcArgs::default();
        producer.crate_name = Some("leaf".into());
        producer.crate_types = vec!["rlib".into()];
        producer.out_dir = Some(dir.path().to_owned());
        producer.emit = vec!["metadata".into()];
        producer.hermetic_macro_free = true;
        let mut consumer = crate::args::RustcArgs::default();
        consumer.externs.push(crate::args::ExternDep {
            name: "leaf".into(),
            path: Some(artifact.clone()),
        });
        let mut command = std::process::Command::new("/bin/sh");
        command.args([
            "-c",
            r#"printf metadata > "$1"; printf '{"$message_type":"artifact","artifact":"%s","emit":"metadata"}\n' "$1" >&2"#,
            "rustc-metadata-fixture",
        ]);
        command.arg(&artifact);

        assert!(
            passthrough_rustc_status(&mut command, &producer)
                .unwrap()
                .success()
        );
        assert!(crate::build_script::macro_deps::proven(&consumer));
    }

    #[test]
    fn metadata_delivery_barrier_covers_wait_and_later_result_errors() {
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        for delivered in [false, true] {
            let input = if delivered {
                [dep_info.as_slice(), metadata].concat()
            } else {
                b"warning\n".to_vec()
            };
            let mut writer = Vec::new();
            let mut ready = || true;
            let mut sink = MetadataSink::after_dep_info(&mut writer, &mut ready);
            let captured =
                capture_rustc_stderr_with(input.as_slice(), Some(&mut sink), None, None).unwrap();
            let completion = finish_rustc_output(
                Err(io::Error::other("injected wait failure")),
                Ok(Ok(Vec::new())),
                Ok(captured),
            );
            let error = sink.finish(completion).err().expect("wait must fail");
            assert_eq!(error.is::<MetadataMayBeVisible>(), delivered);
            assert!(format!("{error:#}").contains("injected wait failure"));

            let late = sink.finish(Err::<(), _>(anyhow::anyhow!("post-capture output failure")));
            let error = sink.finish(late).unwrap_err();
            assert_eq!(error.is::<MetadataMayBeVisible>(), delivered);
            assert_eq!(
                error
                    .chain()
                    .filter(|cause| cause.to_string().contains("cannot safely retry"))
                    .count(),
                usize::from(delivered),
                "wrapping the full result must not duplicate the capture barrier"
            );
            assert_eq!(sink.finish(Ok(19)).unwrap(), 19);

            let captured = capture_rustc_stderr(b"".as_slice(), None).unwrap();
            let panic = finish_rustc_output(
                Err(io::Error::other("unreached wait failure")),
                Err(Box::new("injected stdout reader panic")),
                Ok(captured),
            );
            let error = sink.finish(panic).err().expect("reader panic must fail");
            assert_eq!(error.is::<MetadataMayBeVisible>(), delivered);
            assert!(format!("{error:#}").contains("rustc stdout reader panicked"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_dep_info_stop_after_metadata_delivery_is_an_error_not_a_cache_hit() {
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        for case in [
            "immediate-out-of-order",
            "gated-repeated",
            "gated-unexposed",
        ] {
            let repeated = case == "gated-repeated";
            let input = if repeated {
                [dep_info.as_slice(), metadata, dep_info].concat()
            } else {
                [metadata.as_slice(), dep_info].concat()
            };
            let mut child = Command::new("sh")
                .args(["-c", "exec sleep 30"])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .invocation_spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let mut writer = Vec::new();
            let mut ready = || true;
            let mut sink = if case == "immediate-out-of-order" {
                MetadataSink::immediate(&mut writer)
            } else {
                MetadataSink::after_dep_info(&mut writer, &mut ready)
            };
            let mut asked = 0;
            let mut stop = || {
                asked += 1;
                repeated && asked == 1
            };
            let result = capture_rustc_output_with(
                &mut child,
                stdout,
                input.as_slice(),
                Some(&mut sink),
                Some(&mut stop),
                false,
            );
            if case == "gated-unexposed" {
                assert!(result.unwrap().2.stopped);
                assert!(!sink.attempted);
                assert!(writer.is_empty());
            } else {
                let error = result
                    .err()
                    .expect("a visible attempt cannot stop on a hit");
                assert!(error.is::<MetadataMayBeVisible>());
                assert!(format!("{error:#}").contains("cannot stop rustc after metadata"));
                assert_eq!(writer, metadata);
            }
            assert!(child.try_wait().unwrap().is_some(), "compiler was reaped");
        }
    }

    #[cfg(unix)]
    #[test]
    fn metadata_authorization_cannot_be_revoked_after_delivery() {
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        let input = [dep_info.as_slice(), metadata, dep_info, metadata].concat();
        for revoke in [false, true] {
            let mut child = Command::new("sh")
                .args(["-c", "exit 0"])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .invocation_spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let mut writer = Vec::new();
            let mut checked = 0;
            let mut ready = || {
                checked += 1;
                !revoke || checked == 1
            };
            let result = capture_rustc_output_with(
                &mut child,
                stdout,
                input.as_slice(),
                Some(&mut MetadataSink::after_dep_info(&mut writer, &mut ready)),
                None,
                false,
            );
            assert_eq!(checked, 2);
            if revoke {
                let error = result
                    .err()
                    .expect("a visible attempt cannot lose authorization");
                assert!(error.is::<MetadataMayBeVisible>());
                assert!(format!("{error:#}").contains("dep-info no longer authorizes"));
                assert_eq!(writer, metadata);
            } else {
                assert!(result.unwrap().0.success());
                assert_eq!(writer, [metadata.as_slice(), metadata].concat());
            }
            assert!(child.try_wait().unwrap().is_some());
        }
    }

    /// A compiler left suspended would hang a test; kill it after 30 s
    /// unless the returned sender is dropped first, so the failure shows.
    #[cfg(target_os = "linux")]
    fn kill_if_still_running(pid: u32) -> std::sync::mpsc::Sender<()> {
        let (done, wait) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let waited = wait.recv_timeout(std::time::Duration::from_secs(30));
            if waited == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                && let Ok(pid) = libc::pid_t::try_from(pid)
            {
                unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        });
        done
    }

    /// A compiler with a child (a linker, or the real compiler under a
    /// wrapper) is never frozen to be stopped: the caller is not asked, and
    /// the compile runs to the end.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_compile_with_a_child_is_not_frozen() {
        let script = "printf '%s\\n' '{\"$message_type\":\"artifact\",\"artifact\":\"x.d\",\"emit\":\"dep-info\"}' >&2; sleep 0.3 & wait";
        let mut child = Command::new("sh")
            .args(["-c", script])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .invocation_spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let done = kill_if_still_running(child.id());
        // The child is started right after the line; give it time to exist.
        std::thread::sleep(std::time::Duration::from_millis(100));
        let mut asked = false;
        let mut stop = || {
            asked = true;
            false
        };
        let (status, _, captured) =
            capture_rustc_output_with(&mut child, stdout, stderr, None, Some(&mut stop), true)
                .unwrap();
        drop(done);
        assert!(!asked, "a compiler with a child was offered a stop");
        assert!(!captured.stopped);
        assert!(status.success());
    }

    /// A compile that links is suspended while the caller decides, so it
    /// cannot reach its linker, and runs on once the caller lets it. A stop
    /// kills the suspended compiler.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_frozen_compile_waits_for_the_decision() {
        const TICKS: usize = 50_000;
        let dir = tempfile::tempdir().unwrap();
        let ticks = dir.path().join("ticks");
        // After its dep-info line the child appends to a file as fast as it
        // can, standing in for codegen racing toward the linker. Builtins
        // only: a child process would rightly keep it from being frozen.
        let script = format!(
            "printf '%s\\n' '{{\"$message_type\":\"artifact\",\"artifact\":\"x.d\",\"emit\":\"dep-info\"}}' >&2; \
             i=0; while [ $i -lt {TICKS} ]; do echo $i >> '{}'; i=$((i+1)); done",
            ticks.display()
        );
        let spawn = || {
            let mut child = Command::new("sh")
                .args(["-c", &script])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .invocation_spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let stderr = child.stderr.take().unwrap();
            (child, stdout, stderr)
        };
        let lines = || fs::read_to_string(&ticks).map_or(0, |text| text.lines().count());

        let (mut child, stdout, stderr) = spawn();
        let done = kill_if_still_running(child.id());
        let mut frozen_progress = None;
        let mut go_on = || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            let before = lines();
            std::thread::sleep(std::time::Duration::from_millis(200));
            frozen_progress = Some(lines() - before);
            true
        };
        let (status, _, captured) =
            capture_rustc_output_with(&mut child, stdout, stderr, None, Some(&mut go_on), true)
                .unwrap();
        drop(done);
        assert_eq!(frozen_progress, Some(0), "the compiler ran while frozen");
        assert!(!captured.stopped);
        assert!(status.success(), "the compiler was not resumed");
        assert_eq!(lines(), TICKS);

        fs::remove_file(&ticks).unwrap();
        let (mut child, stdout, stderr) = spawn();
        let mut at_stop = None;
        let mut stop = || {
            at_stop = Some(lines());
            false
        };
        let (status, _, captured) =
            capture_rustc_output_with(&mut child, stdout, stderr, None, Some(&mut stop), true)
                .unwrap();
        assert!(captured.stopped);
        assert!(!status.success());
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(Some(lines()), at_stop, "a stopped compiler kept working");
    }

    /// Stopping at the dep-info line kills the compiler and returns at once,
    /// instead of waiting for a child that would run on for half a minute.
    #[cfg(unix)]
    #[test]
    fn stopping_at_the_dep_info_line_kills_the_compiler() {
        let script = "printf '%s\\n' '{\"$message_type\":\"artifact\",\"artifact\":\"x.d\",\"emit\":\"dep-info\"}' >&2; exec sleep 30";
        let mut child = Command::new("sh")
            .args(["-c", script])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .invocation_spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let started = std::time::Instant::now();
        let mut stop = || false;
        let (status, _, captured) =
            capture_rustc_output_with(&mut child, stdout, stderr, None, Some(&mut stop), false)
                .unwrap();
        assert!(captured.stopped);
        assert!(!status.success());
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the compiler was left running: {:?}",
            started.elapsed()
        );
    }

    #[cfg(unix)]
    #[test]
    fn either_pipe_read_failure_kills_and_reaps_the_child() {
        for fail_stdout in [false, true] {
            let mut child = Command::new("sh")
                // exec avoids descendants retaining the pipes after the kill.
                // The timeout also bounds the test if killing regresses.
                .args([
                    "-c",
                    "printf 'ready\\n'; printf 'ready\\n' >&2; exec sleep 10",
                ])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .invocation_spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let stderr = child.stderr.take().unwrap();
            let started = std::time::Instant::now();
            let result = if fail_stdout {
                capture_rustc_output(&mut child, FailingPipe(stdout), stderr, None)
            } else {
                capture_rustc_output(&mut child, stdout, FailingPipe(stderr), None)
            };
            let error = result.err().expect("a pipe read error must be returned");
            assert!(format!("{error:#}").contains("injected pipe read failure"));
            assert!(started.elapsed() < std::time::Duration::from_secs(5));
            assert!(child.try_wait().unwrap().is_some());
        }
    }

    struct MetadataReader {
        input: Cursor<Vec<u8>>,
        flushed: Rc<Cell<bool>>,
    }

    impl Read for MetadataReader {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            if self.input.position() == self.input.get_ref().len() as u64 {
                assert!(self.flushed.get(), "metadata must be forwarded before EOF");
            }
            self.input.read(output)
        }
    }

    struct MetadataWriter {
        output: Vec<u8>,
        flushed: Rc<Cell<bool>>,
    }

    impl Write for MetadataWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.output.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flushed.set(true);
            Ok(())
        }
    }

    #[test]
    fn metadata_is_forwarded_before_eof_without_duplicate_replay() {
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        let diagnostic = b"diagnostic\n";
        let link =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rlib\",\"emit\":\"link\"}\n";
        let input = [diagnostic.as_slice(), metadata.as_slice(), link.as_slice()].concat();
        let flushed = Rc::new(Cell::new(false));
        let reader = MetadataReader {
            input: Cursor::new(input.clone()),
            flushed: flushed.clone(),
        };
        let mut writer = MetadataWriter {
            output: Vec::new(),
            flushed,
        };
        let captured = capture_rustc_stderr(reader, Some(&mut writer)).unwrap();
        assert_eq!(writer.output, metadata);
        assert_eq!(captured.verbatim, input);
        assert_eq!(
            captured.undelivered,
            [diagnostic.as_slice(), link.as_slice()].concat()
        );
        assert_eq!(captured.artifacts.len(), 2);
    }

    #[test]
    fn tentative_metadata_waits_for_dep_info_then_streams_before_eof() {
        let early = b"{\"$message_type\":\"artifact\",\"artifact\":\"early.rmeta\",\"emit\":\"metadata\"}\n";
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        let diagnostic = b"warning\n";
        let input = [early.as_slice(), dep_info, metadata, diagnostic].concat();
        let flushed = Rc::new(Cell::new(false));
        let reader = MetadataReader {
            input: Cursor::new(input.clone()),
            flushed: flushed.clone(),
        };
        let mut writer = MetadataWriter {
            output: Vec::new(),
            flushed,
        };
        let mut asked = 0;
        let mut ready = || {
            asked += 1;
            true
        };
        let captured = capture_rustc_stderr_with(
            reader,
            Some(&mut MetadataSink::after_dep_info(&mut writer, &mut ready)),
            None,
            None,
        )
        .unwrap();
        assert_eq!(asked, 1);
        assert_eq!(writer.output, metadata);
        assert_eq!(captured.verbatim, input);
        assert_eq!(
            captured.undelivered,
            [early.as_slice(), dep_info, diagnostic].concat()
        );
        assert!(!captured.stopped);
    }

    #[test]
    fn tentative_metadata_stays_buffered_without_an_accepted_dep_info() {
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        for report_dep_info in [false, true] {
            let input = if report_dep_info {
                [dep_info.as_slice(), metadata].concat()
            } else {
                metadata.to_vec()
            };
            let mut sink = Vec::new();
            let mut asked = 0;
            let mut ready = || {
                asked += 1;
                false
            };
            let captured = capture_rustc_stderr_with(
                input.as_slice(),
                Some(&mut MetadataSink::after_dep_info(&mut sink, &mut ready)),
                None,
                None,
            )
            .unwrap();
            assert_eq!(asked, usize::from(report_dep_info));
            assert!(sink.is_empty());
            assert_eq!(captured.undelivered, input);
            assert_eq!(captured.verbatim, input);
        }
    }

    #[test]
    fn stopping_a_tentative_attempt_never_opens_its_metadata_gate() {
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        let input = [dep_info.as_slice(), metadata].concat();
        let mut asked = false;
        let mut ready = || {
            asked = true;
            true
        };
        let mut stop = || false;
        let mut sink = Vec::new();
        let captured = capture_rustc_stderr_with(
            input.as_slice(),
            Some(&mut MetadataSink::after_dep_info(&mut sink, &mut ready)),
            Some(&mut stop),
            None,
        )
        .unwrap();
        assert!(captured.stopped);
        assert!(!asked);
        assert!(sink.is_empty());
        assert_eq!(captured.verbatim, dep_info);
        assert!(captured.undelivered.is_empty());
    }

    struct FailingMetadataWriter {
        output: Vec<u8>,
        capacity: usize,
    }

    impl Write for FailingMetadataWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let remaining = self.capacity - self.output.len();
            if remaining == 0 {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            let count = remaining.min(bytes.len());
            self.output.extend_from_slice(&bytes[..count]);
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
    }

    /// Asked once, at the dep-info line: stopping there forwards nothing to
    /// Cargo and reads no further; carrying on is the ordinary capture.
    #[test]
    fn the_dep_info_line_decides_whether_the_compile_goes_on() {
        let warning = b"early warning\n";
        let dep_info =
            b"{\"$message_type\":\"artifact\",\"artifact\":\"foo.d\",\"emit\":\"dep-info\"}\n";
        let metadata = b"{\"$message_type\":\"artifact\",\"artifact\":\"libfoo.rmeta\",\"emit\":\"metadata\"}\n";
        let input = [warning.as_slice(), dep_info, metadata].concat();
        for go_on in [false, true] {
            let mut asked = 0;
            let mut decide = || {
                asked += 1;
                go_on
            };
            let mut sink = Vec::new();
            let mut reader = Cursor::new(&input);
            let captured = capture_rustc_stderr_with(
                &mut reader,
                Some(&mut MetadataSink::immediate(&mut sink)),
                Some(&mut decide),
                None,
            )
            .unwrap();
            assert_eq!(asked, 1);
            assert_eq!(captured.stopped, !go_on);
            if go_on {
                assert_eq!(sink, metadata);
                assert_eq!(captured.verbatim, input);
            } else {
                assert!(
                    sink.is_empty(),
                    "nothing reaches Cargo from a stopped compile"
                );
                assert_eq!(captured.verbatim, [warning.as_slice(), dep_info].concat());
            }
        }
    }

    #[test]
    fn metadata_sink_failure_drains_stderr_without_retrying_delivery() {
        let metadata = b"{\"$message_type\":\"artifact\",\"emit\":\"metadata\"}\n";
        let diagnostics = b"remaining diagnostics\n";
        let bytes = [metadata.as_slice(), metadata.as_slice(), diagnostics].concat();
        // No bytes written, a partial write, and complete writes with failed flushes.
        for capacity in [0, metadata.len() / 2, 2 * metadata.len()] {
            let mut input = Cursor::new(&bytes);
            let mut sink = FailingMetadataWriter {
                output: Vec::new(),
                capacity,
            };
            let captured = capture_rustc_stderr(&mut input, Some(&mut sink)).unwrap();
            assert_eq!(sink.output, bytes[..capacity]);
            assert_eq!(captured.verbatim, bytes);
            assert_eq!(captured.undelivered, diagnostics);
            assert_eq!(input.position(), bytes.len() as u64);
        }
    }

    #[test]
    fn pending_stderr_selects_the_override_including_an_empty_override() {
        for (pending, expected) in [
            (None, "complete stderr"),
            (Some("remaining"), "remaining"),
            (Some(""), ""),
        ] {
            let result = CompileResult {
                exit_code: 0,
                signal: None,
                stdout: String::new(),
                stderr: "complete stderr".to_owned(),
                pending_stderr: pending.map(str::to_owned),
                artifacts: ArtifactSet::empty(),
                keepalive: Vec::new(),
            };
            assert_eq!(result.pending_stderr(), expected);
            assert_eq!(result.stderr, "complete stderr");
        }
    }

    #[test]
    fn capture_without_forwarding_preserves_metadata_for_replay() {
        let input = b"{\"$message_type\":\"artifact\",\"artifact\":\"staging/libfoo.rmeta\",\"emit\":\"metadata\"}\nwarning\n";
        let captured = capture_rustc_stderr(input.as_slice(), None).unwrap();
        assert_eq!(captured.verbatim, input);
        assert_eq!(captured.undelivered, input);
        assert_eq!(
            captured.artifacts,
            vec![PathBuf::from("staging/libfoo.rmeta")]
        );
    }

    /// Mark a file read-only on any platform. Unix mode bits (`from_mode`)
    /// aren't available on Windows, and `remove_if_readonly` keys off the
    /// portable `permissions().readonly()` flag anyway — so this also lets
    /// these tests exercise the Windows read-only branch of the cleaner.
    fn make_readonly(path: &std::path::Path) {
        let mut perms = fs::metadata(path).unwrap().permissions();
        perms.set_readonly(true);
        fs::set_permissions(path, perms).unwrap();
    }

    #[test]
    fn test_pre_clean_removes_readonly_output() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("libfoo-abc123.rlib");

        // Simulate a kache hardlink: create a read-only file
        fs::write(&output, b"cached content").unwrap();
        make_readonly(&output);
        assert!(fs::metadata(&output).unwrap().permissions().readonly());

        pre_clean_outputs(Some(&output), None, None, None, &[]);

        assert!(!output.exists(), "read-only file should have been removed");
    }

    #[test]
    fn test_pre_clean_removes_readonly_siblings() {
        let dir = tempfile::tempdir().unwrap();
        let rlib = dir.path().join("libfoo-abc123.rlib");
        let rmeta = dir.path().join("libfoo-abc123.rmeta");
        let dep = dir.path().join("foo-abc123.d");

        for path in [&rlib, &rmeta, &dep] {
            fs::write(path, b"cached").unwrap();
            make_readonly(path);
        }

        pre_clean_outputs(Some(&rlib), None, Some("foo"), Some("-abc123"), &[]);

        assert!(!rlib.exists());
        assert!(!rmeta.exists());
        assert!(!dep.exists());
    }

    #[test]
    fn test_pre_clean_skips_writable_files() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("libfoo-abc123.rlib");

        // Create a normal writable file (not a kache hardlink)
        fs::write(&output, b"fresh content").unwrap();
        assert!(!fs::metadata(&output).unwrap().permissions().readonly());

        pre_clean_outputs(Some(&output), None, None, None, &[]);

        assert!(output.exists(), "writable file should NOT be removed");
    }

    /// A direct rustc passthrough may also name a read-only restored output.
    /// Inspect the directory entry so a user-owned symlink survives.
    #[cfg(unix)]
    #[test]
    fn test_pre_clean_preserves_symlink_to_readonly_output() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("real.o");
        let output = dir.path().join("link.o");
        fs::write(&target, b"original").unwrap();
        make_readonly(&target);
        symlink(&target, &output).unwrap();

        pre_clean_outputs(Some(&output), None, None, None, &[]);

        assert!(
            fs::symlink_metadata(&output)
                .unwrap()
                .file_type()
                .is_symlink(),
            "direct compiler pre-clean must preserve output symlinks"
        );
        assert_eq!(fs::read(&target).unwrap(), b"original");
    }

    #[test]
    fn test_pre_clean_out_dir_mode() {
        let dir = tempfile::tempdir().unwrap();
        let rlib = dir.path().join("libmycrate-def456.rlib");
        let rmeta = dir.path().join("libmycrate-def456.rmeta");
        let unrelated = dir.path().join("libother-xyz.rlib");

        for path in [&rlib, &rmeta, &unrelated] {
            fs::write(path, b"cached").unwrap();
            make_readonly(path);
        }

        pre_clean_outputs(
            None,
            Some(dir.path()),
            Some("mycrate"),
            Some("-def456"),
            &[],
        );

        assert!(!rlib.exists());
        assert!(!rmeta.exists());
        assert!(
            unrelated.exists(),
            "unrelated crate files should not be removed"
        );
    }

    #[test]
    fn test_pre_clean_without_identity_is_a_safe_noop() {
        // Unusual spawner: no output path and no crate_name to identify
        // outputs by. pre_clean must not touch anything (and must not panic) —
        // it logs at debug instead of sweeping the directory.
        let dir = tempfile::tempdir().unwrap();
        let readonly = dir.path().join("libfoo-abc123.rlib");
        fs::write(&readonly, b"cached").unwrap();
        make_readonly(&readonly);

        pre_clean_outputs(None, Some(dir.path()), None, None, &[]);
        pre_clean_outputs(None, None, None, None, &[]);

        assert!(
            readonly.exists(),
            "with no crate identity, pre_clean must not remove files"
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_pre_clean_removes_hardlink_without_mutating_store_blob() {
        let dir = tempfile::tempdir().unwrap();
        let blob = dir.path().join("blob.rlib");
        let output = dir.path().join("libfoo-abc123.rlib");

        fs::write(&blob, b"cached content").unwrap();
        fs::set_permissions(&blob, fs::Permissions::from_mode(0o444)).unwrap();
        fs::hard_link(&blob, &output).unwrap();

        pre_clean_outputs(Some(&output), None, None, None, &[]);

        assert!(
            !output.exists(),
            "restored hardlink should have been removed"
        );
        assert!(blob.exists(), "store blob should remain");
        assert!(
            fs::metadata(&blob).unwrap().permissions().readonly(),
            "removing the output must not make the shared blob writable"
        );
    }

    /// A proc-macro dylib or build-script binary restored as a link to a
    /// `0o555` blob is removed before the compiler writes a new one, so a
    /// rebuild in that tree never writes through into the store. This pins
    /// existing pre-clean behavior that shared executable restores rely on.
    #[cfg(unix)]
    #[test]
    fn pre_clean_removes_shared_executable_links_without_touching_the_blob() {
        let dir = tempfile::tempdir().unwrap();
        for (crate_name, output) in [
            ("foo_macros", "libfoo_macros-1.so"),
            ("build_script_build", "build_script_build-1"),
        ] {
            let blob = dir.path().join(format!("blob-{crate_name}"));
            let out_dir = dir.path().join(crate_name);
            let output = out_dir.join(output);
            fs::create_dir_all(&out_dir).unwrap();
            fs::write(&blob, b"cached loadable").unwrap();
            fs::set_permissions(&blob, fs::Permissions::from_mode(0o555)).unwrap();
            fs::hard_link(&blob, &output).unwrap();

            pre_clean_outputs(None, Some(&out_dir), Some(crate_name), Some("-1"), &[]);
            assert!(!output.exists(), "{crate_name}: the shared link must go");
            fs::write(&output, b"rebuilt").unwrap();

            assert_eq!(fs::read(&blob).unwrap(), b"cached loadable");
            assert_eq!(
                fs::metadata(&blob).unwrap().permissions().mode() & 0o777,
                0o555
            );
        }
    }

    #[test]
    fn rustc_response_file_round_trips_verbatim_arguments() {
        let args = ["first", "", "  spaced  ", "@nested.args", ""];
        let response = RustcResponseFile::new(args).unwrap();
        let contents = fs::read_to_string(response.file.path()).unwrap();
        assert_eq!(contents.lines().collect::<Vec<_>>(), args);
    }

    #[test]
    fn rustc_response_file_rejects_unrepresentable_arguments() {
        assert!(RustcResponseFile::new(["line\nbreak"]).is_err());
        assert!(RustcResponseFile::new(["carriage\rreturn"]).is_err());
    }

    #[test]
    fn test_strip_incremental_joined_form() {
        let args: Vec<String> = vec![
            "--crate-name".into(),
            "foo".into(),
            "-Cincremental=/tmp/incr".into(),
            "-Copt-level=3".into(),
        ];
        let filtered = strip_incremental_flags(&args);
        assert_eq!(filtered.len(), 3);
        assert!(!filtered.iter().any(|a| a.contains("incremental")));
    }

    #[test]
    fn test_strip_incremental_two_arg_form() {
        let args: Vec<String> = vec![
            "--crate-name".into(),
            "foo".into(),
            "-C".into(),
            "incremental=/tmp/incr".into(),
            "-C".into(),
            "opt-level=3".into(),
        ];
        let filtered = strip_incremental_flags(&args);
        assert_eq!(filtered.len(), 4); // crate-name, foo, -C, opt-level=3
        assert!(!filtered.iter().any(|a| a.contains("incremental")));
    }

    #[test]
    fn test_strip_incremental_preserves_other_flags() {
        let args: Vec<String> = vec![
            "-C".into(),
            "opt-level=3".into(),
            "-C".into(),
            "metadata=abc".into(),
        ];
        let filtered = strip_incremental_flags(&args);
        assert_eq!(filtered.len(), args.len());
    }

    #[test]
    fn test_strip_incremental_empty_args() {
        let args: Vec<String> = vec![];
        let filtered = strip_incremental_flags(&args);
        assert!(filtered.is_empty());
    }

    #[test]
    fn test_strip_incremental_multiple() {
        let args: Vec<String> = vec![
            "-Cincremental=/a".into(),
            "-C".into(),
            "incremental=/b".into(),
            "--codegen=incremental=/c".into(),
            "--codegen".into(),
            "incremental=/d".into(),
            "src/lib.rs".into(),
        ];
        let filtered = strip_incremental_flags(&args);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0], "src/lib.rs");
    }

    #[test]
    fn test_strip_incremental_c_without_incremental() {
        let args: Vec<String> = vec!["-C".into(), "debuginfo=2".into()];
        let filtered = strip_incremental_flags(&args);
        assert_eq!(filtered.len(), 2);
    }

    #[test]
    fn isolate_incremental_flags_rewrites_all_rustc_forms() {
        let args = vec![
            "-Cincremental=/tmp/joined".into(),
            "-C".into(),
            "incremental=/tmp/split".into(),
            "--codegen=incremental=/tmp/long-joined".into(),
            "--codegen".into(),
            "incremental=/tmp/long-split".into(),
            "src/lib.rs".into(),
        ];

        let isolated = isolate_incremental_flags(&args).unwrap();
        let expected_path = |name: &str| {
            Path::new("/tmp")
                .join(format!("{name}.kache-preserved"))
                .to_string_lossy()
                .into_owned()
        };
        assert_eq!(
            isolated,
            [
                format!("-Cincremental={}", expected_path("joined")),
                "-C".into(),
                format!("incremental={}", expected_path("split")),
                format!("--codegen=incremental={}", expected_path("long-joined")),
                "--codegen".into(),
                format!("incremental={}", expected_path("long-split")),
                "src/lib.rs".into(),
            ]
        );
    }

    #[test]
    fn isolate_incremental_flags_uses_a_sibling_for_trailing_separator() {
        let base = std::env::temp_dir().join("kache-incremental");
        let path = format!("{}{}", base.display(), std::path::MAIN_SEPARATOR);
        let args = vec![format!("-Cincremental={path}")];

        assert_eq!(
            isolate_incremental_flags(&args).unwrap(),
            [format!("-Cincremental={}.kache-preserved", base.display())]
        );
    }

    #[test]
    fn isolate_incremental_flags_rejects_paths_without_a_file_name() {
        for path in [std::path::MAIN_SEPARATOR_STR, ".", "..", ""] {
            assert!(
                isolate_incremental_flags(&[format!("-Cincremental={path}")]).is_none(),
                "must not isolate unsafe path {path:?}"
            );
        }
    }

    #[test]
    fn test_remove_if_readonly_nonexistent_file() {
        remove_if_readonly(Path::new("/nonexistent/path"));
        // Should not panic
    }

    #[test]
    fn test_discover_output_files_missing_dir() {
        let result = discover_output_files(
            Some(Path::new("/nonexistent/output.rlib")),
            None,
            None,
            None,
            &[],
        )
        .unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_discover_output_files_out_dir_mode() {
        let dir = tempfile::tempdir().unwrap();
        // Plant a mix of lib / dep-info / bin / dylib products plus noise.
        let planted = [
            "libfoo-abc.rlib",
            "libfoo-abc.rmeta",
            "foo-abc.d",
            "libfoo-abc.dylib",
            "foo-abc", // unix bin
        ];
        for name in planted {
            fs::write(dir.path().join(name), b"content").unwrap();
        }
        fs::write(dir.path().join("libbar-xyz.rlib"), b"content").unwrap();

        let files =
            discover_output_files(None, Some(dir.path()), Some("foo"), Some("-abc"), &[]).unwrap();
        let mut names: Vec<&str> = files.iter().map(|(_, n)| n.as_str()).collect();
        names.sort_unstable();
        let mut expected = planted.to_vec();
        expected.sort_unstable();
        assert_eq!(names, expected, "exact discover set for planted candidates");
    }

    // ── authoritative discovery via rustc artifact notifications ──

    #[test]
    fn parse_rustc_artifacts_extracts_paths_and_skips_noise() {
        // A realistic stderr stream: a diagnostic JSON message, two
        // artifact messages, a human-readable summary line, and a
        // non-JSON line. Only the two artifact paths must come back,
        // in order.
        let stream = concat!(
            r#"{"$message_type":"diagnostic","message":"unused","level":"warning"}"#,
            "\n",
            r#"{"$message_type":"artifact","artifact":"target/debug/deps/libfoo-9a.rmeta","emit":"metadata"}"#,
            "\n",
            "warning: 1 warning emitted\n",
            r#"{"$message_type":"artifact","artifact":"target/debug/deps/libfoo-9a.rlib","emit":"link"}"#,
            "\n",
            "not json at all\n",
        );
        assert_eq!(
            capture_rustc_stderr(stream.as_bytes(), None)
                .unwrap()
                .artifacts,
            vec![
                PathBuf::from("target/debug/deps/libfoo-9a.rmeta"),
                PathBuf::from("target/debug/deps/libfoo-9a.rlib"),
            ]
        );
    }

    #[test]
    fn parse_rustc_artifacts_empty_when_no_artifact_messages() {
        // A bare `rustc` invocation without `--json=artifacts`:
        // human-readable diagnostics only, no artifact notifications.
        // The caller must then fall back to candidate path discovery.
        let stream = "warning: unused variable: `x`\nerror: aborting due to 1 error\n";
        assert!(
            capture_rustc_stderr(stream.as_bytes(), None)
                .unwrap()
                .artifacts
                .is_empty()
        );
    }

    #[test]
    fn parse_rustc_artifacts_empty_input() {
        assert!(
            capture_rustc_stderr(&b""[..], None)
                .unwrap()
                .artifacts
                .is_empty()
        );
    }

    #[test]
    fn resolve_artifacts_keeps_existing_and_drops_missing() {
        let dir = tempfile::tempdir().unwrap();
        let present = dir.path().join("libfoo-9a.rlib");
        fs::write(&present, b"rlib bytes").unwrap();
        let missing = dir.path().join("ghost-9a.rmeta");

        let resolved = resolve_artifacts_in(&[present.clone(), missing], dir.path());

        // A reported-but-missing artifact is dropped, not fatal: kache
        // stores the smaller set rather than a corrupt entry.
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].0, present);
        assert_eq!(resolved[0].1, "libfoo-9a.rlib");
    }

    #[test]
    fn json_artifact_list_includes_the_import_lib_beside_the_reported_dll() {
        let dir = tempfile::tempdir().unwrap();
        let dll = dir.path().join("foo.dll");
        let import_lib = dir.path().join("foo.dll.lib");
        let exports = dir.path().join("foo.dll.exp");
        let gnu_import = dir.path().join("foo.dll.a");
        let other_import = dir.path().join("bar.dll.lib");
        let other_meta = dir.path().join("bar.rmeta");
        for path in [
            &dll,
            &import_lib,
            &exports,
            &gnu_import,
            &other_import,
            &other_meta,
        ] {
            fs::write(path, b"artifact").unwrap();
        }

        // `bar.rmeta` is a reported non-dll. Its stem must not pick up
        // `bar.dll.lib`, and neither does a directory scan.
        let reported = [dll.clone(), other_meta.clone()];
        let with_sidecars = artifact_set_from_json(&reported, dir.path());
        assert_eq!(
            artifact_names(&with_sidecars),
            [
                "bar.rmeta",
                "foo.dll",
                "foo.dll.a",
                "foo.dll.exp",
                "foo.dll.lib",
            ]
        );
        assert_eq!(artifact_path(&with_sidecars, "foo.dll.lib"), import_lib);
        assert!(
            !with_sidecars
                .outputs()
                .iter()
                .any(|artifact| artifact.path == other_import)
        );

        fs::remove_file(&import_lib).unwrap();
        fs::remove_file(&exports).unwrap();
        fs::remove_file(&gnu_import).unwrap();
        let without_sidecars =
            artifact_set_from_json(&[dll.clone(), other_meta.clone()], dir.path());
        assert_eq!(artifact_names(&without_sidecars), ["bar.rmeta", "foo.dll"]);

        // Already named in the JSON list: still one copy, not a second probe.
        fs::write(&import_lib, b"artifact").unwrap();
        let already_reported =
            artifact_set_from_json(&[dll, import_lib.clone(), other_meta], dir.path());
        assert_eq!(
            artifact_names(&already_reported),
            ["bar.rmeta", "foo.dll", "foo.dll.lib"]
        );
        assert_eq!(artifact_path(&already_reported, "foo.dll.lib"), import_lib);
    }

    fn artifact_set_from_json(reported: &[PathBuf], cwd: &Path) -> ArtifactSet {
        ArtifactSet::from_output_files(resolve_artifacts_in(reported, cwd), classify_by_filename)
    }

    fn artifact_names(set: &ArtifactSet) -> Vec<&str> {
        let mut names: Vec<&str> = set
            .outputs()
            .iter()
            .map(|artifact| artifact.store_name.as_str())
            .collect();
        names.sort_unstable();
        names
    }

    fn artifact_path(set: &ArtifactSet, name: &str) -> PathBuf {
        set.outputs()
            .iter()
            .find(|artifact| artifact.store_name == name)
            .unwrap()
            .path
            .clone()
    }

    #[test]
    fn test_discover_output_files_o_mode_finds_siblings_and_depinfo() {
        // -o mode: the primary output plus same-stem siblings, plus the
        // crate-name dep-info pattern, are all discovered.
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("libfoo.rlib");
        fs::write(&output, b"rlib").unwrap();
        fs::write(dir.path().join("libfoo.rmeta"), b"rmeta").unwrap();
        fs::write(dir.path().join("libfoo.d"), b"deps").unwrap();
        // crate-name dep-info pattern: {crate_name}{extra}.d
        fs::write(dir.path().join("foo-abc123.d"), b"deps2").unwrap();
        // An unrelated file with a different stem is ignored.
        fs::write(dir.path().join("other.rlib"), b"x").unwrap();

        let files =
            discover_output_files(Some(&output), None, Some("foo"), Some("-abc123"), &[]).unwrap();
        let mut names: Vec<&str> = files.iter().map(|(_, n)| n.as_str()).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec!["foo-abc123.d", "libfoo.d", "libfoo.rlib", "libfoo.rmeta"]
        );
    }

    fn collect_out_dir_candidates(crate_name: &str, extra: &str) -> Vec<String> {
        let mut names = Vec::with_capacity(ARTIFACT_SUFFIXES.len() * 2 + 1);
        for_each_out_dir_candidate(crate_name, extra, |n| names.push(n.to_string()));
        names
    }

    #[test]
    fn out_dir_candidate_filenames_exact_ordered_set() {
        // Hardcoded full ordered set: dropping/reordering a product suffix
        // (or the lib/bare dual emission) must fail this equality.
        let names = collect_out_dir_candidates("serde", "-9f2a1b");
        let expected: &[&str] = &[
            "libserde-9f2a1b.rlib",
            "serde-9f2a1b.rlib",
            "libserde-9f2a1b.rmeta",
            "serde-9f2a1b.rmeta",
            "libserde-9f2a1b.d",
            "serde-9f2a1b.d",
            "libserde-9f2a1b.so",
            "serde-9f2a1b.so",
            "libserde-9f2a1b.dylib",
            "serde-9f2a1b.dylib",
            "libserde-9f2a1b.dll",
            "serde-9f2a1b.dll",
            "libserde-9f2a1b.wasm",
            "serde-9f2a1b.wasm",
            "libserde-9f2a1b.a",
            "serde-9f2a1b.a",
            "libserde-9f2a1b.lib",
            "serde-9f2a1b.lib",
            "libserde-9f2a1b.dll.lib",
            "serde-9f2a1b.dll.lib",
            "libserde-9f2a1b.dll.exp",
            "serde-9f2a1b.dll.exp",
            "libserde-9f2a1b.dll.a",
            "serde-9f2a1b.dll.a",
            "libserde-9f2a1b.exe",
            "serde-9f2a1b.exe",
            "libserde-9f2a1b.pdb",
            "serde-9f2a1b.pdb",
            "libserde-9f2a1b.dwo",
            "serde-9f2a1b.dwo",
            "libserde-9f2a1b.dwp",
            "serde-9f2a1b.dwp",
            "libserde-9f2a1b.o",
            "serde-9f2a1b.o",
            "libserde-9f2a1b.obj",
            "serde-9f2a1b.obj",
            "libserde-9f2a1b.ll",
            "serde-9f2a1b.ll",
            "libserde-9f2a1b.bc",
            "serde-9f2a1b.bc",
            "libserde-9f2a1b.mir",
            "serde-9f2a1b.mir",
            "libserde-9f2a1b.s",
            "serde-9f2a1b.s",
            "libserde-9f2a1b.asm",
            "serde-9f2a1b.asm",
            "serde-9f2a1b",
        ];
        assert_eq!(names.as_slice(), expected);

        let bare = collect_out_dir_candidates("app", "");
        assert_eq!(bare.first().map(String::as_str), Some("libapp.rlib"));
        assert!(bare.iter().any(|n| n == "app.d"));
        assert_eq!(bare.last().map(String::as_str), Some("app"));
        assert_eq!(bare.len(), expected.len());
    }

    #[test]
    fn pre_clean_out_dir_removes_all_common_readonly_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let targets = [
            "libfoo-abc.rlib",
            "libfoo-abc.rmeta",
            "foo-abc.d",
            "libfoo-abc.so",
            "libfoo-abc.dylib",
            "libfoo-abc.dll",
            "foo-abc.dll",
            "foo-abc.exe",
            "foo-abc", // bin
            "libfoo-abc.a",
            // emit products + Windows dll sidecars
            "foo-abc.ll",
            "foo-abc.dll.lib",
            "foo-abc.dll.exp",
            "foo-abc.dll.a",
            "libfoo-abc.dll.a",
        ];
        for name in targets {
            let path = dir.path().join(name);
            fs::write(&path, b"cached").unwrap();
            make_readonly(&path);
        }
        // Unrelated crate must survive.
        let other = dir.path().join("libbar-xyz.rlib");
        fs::write(&other, b"cached").unwrap();
        make_readonly(&other);

        pre_clean_outputs(None, Some(dir.path()), Some("foo"), Some("-abc"), &[]);

        for name in targets {
            assert!(
                !dir.path().join(name).exists(),
                "expected pre_clean to remove readonly {name}"
            );
        }
        assert!(other.exists(), "unrelated crate must not be touched");
    }

    #[test]
    fn pre_clean_windows_dll_sidecars_o_mode() {
        // Primary `foo-abc.dll` has file_stem `foo-abc`; compound suffixes
        // must still hit `foo-abc.dll.lib` / `.dll.exp` / `.dll.a`.
        let dir = tempfile::tempdir().unwrap();
        let dll = dir.path().join("foo-abc.dll");
        let sidecars = [
            "foo-abc.dll.lib",
            "foo-abc.dll.exp",
            "foo-abc.dll.a",
            "foo-abc.pdb",
        ];
        fs::write(&dll, b"dll").unwrap();
        make_readonly(&dll);
        for name in sidecars {
            let path = dir.path().join(name);
            fs::write(&path, b"cached").unwrap();
            make_readonly(&path);
        }

        pre_clean_outputs(Some(&dll), None, Some("foo"), Some("-abc"), &[]);

        assert!(!dll.exists());
        for name in sidecars {
            assert!(
                !dir.path().join(name).exists(),
                "o-mode must remove dll sidecar {name}"
            );
        }
    }

    #[test]
    fn production_read_dir_only_in_prefix_scan_helper() {
        // `read_dir` is allowed only inside `for_each_prefix_match_in_dir`
        // (gated by per-CGU emit). Normalize CRLF first — Windows checkouts
        // can rewrite line endings, which would make a bare `\n#[cfg(test)]`
        // split miss and fail-open over the whole file (including this test).
        let src = include_str!("compile.rs").replace("\r\n", "\n");
        let marker = "\n#[cfg(test)]\nmod tests {";
        assert!(
            src.contains(marker),
            "expected tests module marker for production/test split"
        );
        let production = src.split(marker).next().expect("tests module");
        let mut code = String::new();
        for line in production.lines() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("//") {
                continue;
            }
            code.push_str(line);
            code.push('\n');
        }
        let helper = "fn for_each_prefix_match_in_dir";
        let start = code
            .find(helper)
            .expect("prefix-scan helper must exist in production code");
        let after = &code[start + helper.len()..];
        let end_rel = after
            .find("\nfn ")
            .or_else(|| after.find("\npub(crate) fn "))
            .unwrap_or(after.len());
        let helper_body = &after[..end_rel];
        let outside = format!("{}{}", &code[..start], &after[end_rel..]);
        assert!(
            helper_body.contains("read_dir"),
            "prefix-scan helper must call read_dir"
        );
        assert!(
            !outside.contains("read_dir"),
            "read_dir must only appear in for_each_prefix_match_in_dir"
        );
    }

    #[test]
    fn pre_clean_removes_per_cgu_object_when_emit_obj() {
        // Regression (PR review): with --emit=obj and codegen-units > 1, rustc
        // writes `{crate}{extra}.{crate}.{hash}-cgu.N.rcgu.o`. A closed suffix
        // list cannot name these; prefix scan (gated on emit) must still clean.
        let dir = tempfile::tempdir().unwrap();
        let cgu = dir.path().join("foo-abc.foo.deadbeef12345678-cgu.0.rcgu.o");
        let noise = dir.path().join("libbar-xyz.rlib");
        fs::write(&cgu, b"cached").unwrap();
        make_readonly(&cgu);
        fs::write(&noise, b"cached").unwrap();
        make_readonly(&noise);

        let emit = ["obj".to_string()];
        pre_clean_outputs(None, Some(dir.path()), Some("foo"), Some("-abc"), &emit);

        assert!(!cgu.exists(), "per-CGU object must be pre-cleaned");
        assert!(noise.exists(), "unrelated crate must not be touched");
    }

    #[test]
    fn pre_clean_probe_path_leaves_per_cgu_when_emit_is_link_only() {
        // Cargo-typical emit must not take the prefix-scan path.
        let dir = tempfile::tempdir().unwrap();
        let cgu = dir.path().join("foo-abc.foo.deadbeef12345678-cgu.0.rcgu.o");
        fs::write(&cgu, b"cached").unwrap();
        make_readonly(&cgu);

        let emit = [
            "link".to_string(),
            "metadata".to_string(),
            "dep-info".to_string(),
        ];
        pre_clean_outputs(None, Some(dir.path()), Some("foo"), Some("-abc"), &emit);

        assert!(
            cgu.exists(),
            "probe-only path must not readdir; per-CGU files stay (cargo never makes them)"
        );
    }

    #[test]
    fn pre_clean_and_discover_only_touch_candidates_amid_noise() {
        // Behavioral: noise files that are not candidates must survive, and
        // discover must return exactly the planted candidate set.
        let dir = tempfile::tempdir().unwrap();
        for i in 0..64 {
            fs::write(dir.path().join(format!("libnoise-{i:03}.rlib")), b"n").unwrap();
        }

        let rlib = dir.path().join("libhot-deadbeef.rlib");
        let rmeta = dir.path().join("libhot-deadbeef.rmeta");
        let dep = dir.path().join("hot-deadbeef.d");
        for path in [&rlib, &rmeta, &dep] {
            fs::write(path, b"cached").unwrap();
            make_readonly(path);
        }

        pre_clean_outputs(None, Some(dir.path()), Some("hot"), Some("-deadbeef"), &[]);

        assert!(!rlib.exists());
        assert!(!rmeta.exists());
        assert!(!dep.exists());
        assert!(dir.path().join("libnoise-000.rlib").exists());

        for path in [&rlib, &rmeta, &dep] {
            fs::write(path, b"fresh").unwrap();
        }
        let found =
            discover_output_files(None, Some(dir.path()), Some("hot"), Some("-deadbeef"), &[])
                .unwrap();
        let mut names: Vec<&str> = found.iter().map(|(_, n)| n.as_str()).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "hot-deadbeef.d",
                "libhot-deadbeef.rlib",
                "libhot-deadbeef.rmeta"
            ]
        );
    }

    #[test]
    fn pre_clean_o_mode_probes_stem_siblings_without_scan() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..64 {
            fs::write(dir.path().join(format!("zzz-noise-{i}")), b"n").unwrap();
        }
        let rlib = dir.path().join("libfoo-abc.rlib");
        let rmeta = dir.path().join("libfoo-abc.rmeta");
        let dep = dir.path().join("foo-abc.d");
        for path in [&rlib, &rmeta, &dep] {
            fs::write(path, b"cached").unwrap();
            make_readonly(path);
        }

        pre_clean_outputs(Some(&rlib), None, Some("foo"), Some("-abc"), &[]);

        assert!(!rlib.exists());
        assert!(!rmeta.exists());
        assert!(!dep.exists());
        assert!(dir.path().join("zzz-noise-0").exists());
    }

    #[test]
    fn discover_out_dir_without_crate_name_finds_nothing() {
        // Incomplete identity: out-dir alone must not invent deletions or
        // discoveries (no delete-everything, no silent sweep).
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("libfoo-abc.rlib"), b"x").unwrap();

        let found = discover_output_files(None, Some(dir.path()), None, Some("-abc"), &[]).unwrap();
        assert!(found.is_empty());
    }

    #[test]
    fn pre_clean_and_discover_with_none_extra_filename() {
        let dir = tempfile::tempdir().unwrap();
        let rlib = dir.path().join("libapp.rlib");
        let dep = dir.path().join("app.d");
        for path in [&rlib, &dep] {
            fs::write(path, b"cached").unwrap();
            make_readonly(path);
        }

        pre_clean_outputs(None, Some(dir.path()), Some("app"), None, &[]);
        assert!(!rlib.exists());
        assert!(!dep.exists());

        fs::write(&rlib, b"fresh").unwrap();
        fs::write(&dep, b"fresh").unwrap();
        let found = discover_output_files(None, Some(dir.path()), Some("app"), None, &[]).unwrap();
        let mut names: Vec<&str> = found.iter().map(|(_, n)| n.as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, vec!["app.d", "libapp.rlib"]);
    }

    #[test]
    fn pre_clean_skips_writable_out_dir_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let rlib = dir.path().join("libfoo-abc.rlib");
        fs::write(&rlib, b"fresh").unwrap();
        // writable — not a kache hardlink
        assert!(!fs::metadata(&rlib).unwrap().permissions().readonly());

        pre_clean_outputs(None, Some(dir.path()), Some("foo"), Some("-abc"), &[]);
        assert!(rlib.exists(), "writable candidates must not be removed");
    }

    /// A unit whose own command line Cargo spawned directly (it fit) but that
    /// Kache's remapping flags lengthen past Windows' limit: seen on the crates
    /// of a large GUI framework (one line was 29,610 characters), which failed to spawn ("compiler spawn failed"), ran
    /// uncached and unremapped, and made every crate above them miss in the
    /// next checkout. Their arguments go through a response file instead.
    #[test]
    fn a_line_kache_lengthens_past_the_windows_limit_takes_a_response_file() {
        let cargo_args: Vec<String> = (0..490)
            .map(|i| format!("--check-cfg=cfg(feature, values(\"feature-number-{i:04}\"))"))
            .chain(["--crate-name".to_string(), "platform".to_string()])
            .collect();
        let program = std::ffi::OsStr::new(r"C:\Users\user\.rustup\toolchains\x\bin\rustc.exe");
        let cargo_line = windows_command_line_bound(
            std::iter::once(program).chain(cargo_args.iter().map(std::ffi::OsStr::new)),
        );
        assert!(cargo_line < WINDOWS_COMMAND_LINE_LIMIT, "{cargo_line}");
        let remaps: Vec<String> = (0..48)
            .map(|i| {
                format!(
                    r"--remap-path-prefix=\\?\C:\src\checkout-{i:02}\target\debug=/kache/target"
                )
            })
            .collect();
        let mut cmd = std::process::Command::new(program);
        cmd.args(&remaps);
        let args = || cargo_args.iter().map(String::as_str);

        assert!(command_needs_response_file(false, &cmd, args()) == cfg!(windows));
        let kache_line = || {
            windows_command_line_bound(
                std::iter::once(program)
                    .chain(remaps.iter().map(std::ffi::OsStr::new))
                    .chain(cargo_args.iter().map(std::ffi::OsStr::new)),
            )
        };
        assert!(
            kache_line() > WINDOWS_COMMAND_LINE_LIMIT,
            "{}",
            kache_line()
        );
        assert!(needs_response_file(
            false,
            kache_line,
            Some(WINDOWS_COMMAND_LINE_LIMIT)
        ));
        // Elsewhere, and for a line that fits, nothing changes; a response
        // file Cargo used is always kept.
        assert!(!needs_response_file(false, kache_line, None));
        assert!(!needs_response_file(
            false,
            || cargo_line,
            Some(WINDOWS_COMMAND_LINE_LIMIT)
        ));
        assert!(needs_response_file(true, || 0, None));
    }

    /// The bound counts every escape the standard library may add: quotes
    /// around a word, a backslash before each quote and doubled backslashes.
    #[test]
    fn response_file_selection_preserves_exact_fits_and_short_circuits() {
        assert!(!needs_response_file(false, || 32_767, Some(32_767)));
        assert!(needs_response_file(false, || 32_768, Some(32_767)));
        assert!(needs_response_file(
            true,
            || panic!("Cargo's response file does not need a size check"),
            None,
        ));
        assert!(!needs_response_file(
            false,
            || panic!("unlimited platforms do not need a size check"),
            None,
        ));
        let cmd = std::process::Command::new("rustc");
        assert!(command_needs_response_file(true, &cmd, ["lib.rs"]));
    }

    #[test]
    fn the_windows_command_line_bound_counts_quotes_escapes_and_wide_characters() {
        let bound = |words: &[&str]| {
            windows_command_line_bound(words.iter().map(|w| std::ffi::OsStr::new(*w)))
        };
        assert_eq!(bound(&[]), 1);
        assert_eq!(bound(&["rustc"]), 1 + 5 + 3);
        // `a "b"\` is quoted and escaped as `"a \"b\"\\"`: 11 units, under 6 + 4 + 3.
        assert_eq!(bound(&[r#"a "b"\"#]), 1 + 6 + 3 + 3);
        // Characters outside the BMP take two UTF-16 units each.
        assert_eq!(bound(&["\u{1F600}"]), 1 + 2 + 3);
    }

    /// On Windows the bound is safe and the limit real: a line the bound puts
    /// at the limit spawns, and one past it does not.
    #[cfg(windows)]
    #[test]
    fn windows_spawns_a_line_within_the_bound_and_refuses_one_past_the_limit() {
        let exe = std::env::current_exe().unwrap();
        // libtest takes every further word as a filter; none matches, so the
        // child runs no test and exits at once.
        let word = r#"C:\src dir\target\deps\lib"named"\"#;
        let mut args = vec!["--exact".to_string(), "--test-threads=1".to_string()];
        let line = |args: &[String]| {
            windows_command_line_bound(
                std::iter::once(exe.as_os_str()).chain(args.iter().map(std::ffi::OsStr::new)),
            )
        };
        while line(&[args.clone(), vec![word.to_string()]].concat()) <= WINDOWS_COMMAND_LINE_LIMIT {
            args.push(word.to_string());
        }
        let status = std::process::Command::new(&exe)
            .args(&args)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("a line within the bound spawns");
        assert!(status.success());

        let long = vec!["x".repeat(WINDOWS_COMMAND_LINE_LIMIT)];
        let error = std::process::Command::new(&exe)
            .args(&long)
            .status()
            .expect_err("a line past the limit does not spawn");
        assert_eq!(error.raw_os_error(), Some(206), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn host_neutral_registry_remaps_reach_rustc_after_the_base_set() {
        use crate::invocation::InvocationEnv;

        let root = tempfile::tempdir().unwrap();
        let cwd = root.path();
        let temp = cwd.join("tmp");
        fs::create_dir_all(&temp).unwrap();
        let compiler = cwd.join("fake-rustc");
        kache_fs::testutil::write_executable(
            &compiler,
            r#"#!/bin/sh
set -eu
response=${1#@}
if test "$response" != "$1"; then
    while IFS= read -r argument; do
        printf '%s\n' "$argument"
    done < "$response" > actual-args
else
    printf '%s\n' "$@" > actual-args
fi
"#,
        );
        let env = InvocationEnv::from_parts(
            [("TMPDIR", temp.into_os_string())],
            Some(cwd.to_path_buf()),
            None,
            std::path::PathBuf::from("tmp"),
        );
        let normalizer = crate::path_normalizer::PathNormalizer::from_invocation(Some(cwd), &env);
        let extra = vec![
            "--remap-path-prefix=C:\\reg\\src\\pkg\\=/kache/.cargo/registry/src/pkg/".to_string(),
        ];
        let expected = crate::cache_key::rustc_remap_args(
            false,
            normalizer.remap_args(),
            Some(extra.as_slice()),
        );
        let result = run_rustc(
            &env,
            &compiler,
            None,
            &["src/lib.rs".to_string()],
            false,
            None,
            None,
            None,
            None,
            &[],
            false,
            false,
            &normalizer,
            IncrementalMode::Strip,
            None,
            None,
            false,
            Some(extra.as_slice()),
        )
        .unwrap();
        assert_eq!(result.exit_code, 0, "{}", result.stderr);
        let actual = fs::read_to_string(cwd.join("actual-args")).unwrap();
        assert_eq!(actual, format!("{}\nsrc/lib.rs\n", expected.join("\n")));
        assert!(
            actual.contains(
                "--remap-path-prefix=C:\\reg\\src\\pkg\\=/kache/.cargo/registry/src/pkg/\n"
            )
        );
    }
}
