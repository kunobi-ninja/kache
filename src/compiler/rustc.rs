//! Rustc implementation of the [`Compiler`] trait.
//!
//! Phase 0: a thin facade over the existing free functions in
//! [`crate::args`], [`crate::cache_key`], and [`crate::compile`]. Those
//! functions remain the canonical implementations; the trait simply gives
//! callers a stable shape that other compiler adapters can match.

use anyhow::Result;
use std::borrow::Cow;
use std::path::PathBuf;

use crate::args::RustcArgs;
use crate::cache_key::{KeyOutputs, compute_cache_key_with_outputs};
use crate::compile;
use crate::key_env::KeyEnv;

use super::{
    ArtifactKind, CompileResult, Compiler, CompilerAdapter, CompilerId, KeyCtx, RefuseReason,
    classify_by_filename,
};

mod diagnostic_paths;

pub const RUSTC_ID: CompilerId = CompilerId::new("rustc");
pub const ADAPTER: CompilerAdapter = CompilerAdapter::new(RUSTC_ID, "Rust compiler", |args, _| {
    RustcCompiler::recognizes(args)
});

/// Map a rustc `--crate-type` to the [`ArtifactKind`] of the artifact it
/// produces.
///
/// Single source of truth that both [`Compiler::classify_output`] (for
/// extensionless outputs) and [`crate::args::RustcArgs::is_executable_output`]
/// consult. Adding a new crate-type to rustc means adding one arm here;
/// every predicate in the codebase that asks "does this build produce
/// something the OS loads?" then picks up the right answer automatically
/// (via `link_strategy() == Copy`).
///
/// Returns [`ArtifactKind::Other`] for unknown crate-types — callers fall
/// back to safe defaults (immutable handling, no codesign).
pub fn classify_crate_type(crate_type: &str) -> ArtifactKind {
    match crate_type {
        "bin" => ArtifactKind::Executable,
        "dylib" | "cdylib" | "proc-macro" => ArtifactKind::DynamicLibrary,
        "lib" | "rlib" | "staticlib" => ArtifactKind::Library,
        _ => ArtifactKind::Other("unknown-crate-type"),
    }
}

/// Does a crate of this type have Rust metadata to emit?
///
/// rustc writes a real `.rmeta` only for the crate types a downstream crate can
/// link against as a Rust library (`lib` / `rlib` / `dylib` / `proc-macro`). For
/// `bin`, `cdylib`, `staticlib` — and for a `--test` unit, which passes no
/// `--crate-type` at all — an `--emit=metadata` compile still *creates* the
/// `.rmeta` file (cargo expects it) but leaves it **zero bytes**. Verified
/// against rustc 1.97 for every arm below.
///
/// Only used to decide whether an empty `.rmeta` is a legitimate output or a
/// truncated write (`store::zero_byte_is_valid_output`, kunobi-ninja/kache#624),
/// so an unknown crate-type answers `true`: keep the corruption guard rather
/// than exempt something we can't vouch for.
pub fn crate_type_produces_metadata(crate_type: &str) -> bool {
    !matches!(crate_type, "bin" | "cdylib" | "staticlib")
}

#[derive(Clone)]
pub struct RustcCompiler {
    base_dirs: Vec<String>,
    incremental_bootstrap: bool,
    /// See [`Self::with_temp_rule`].
    temp_rule: bool,
    /// See [`Self::with_stored_output`].
    stored_output: bool,
    invocation_env: crate::invocation::InvocationEnv,
}

impl Default for RustcCompiler {
    fn default() -> Self {
        Self::new()
    }
}

impl RustcCompiler {
    pub fn new() -> Self {
        Self::new_for(&crate::invocation::InvocationEnv::capture())
    }

    pub(crate) fn new_for(env: &crate::invocation::InvocationEnv) -> Self {
        Self {
            base_dirs: Vec::new(),
            incremental_bootstrap: false,
            temp_rule: true,
            stored_output: false,
            invocation_env: env.clone(),
        }
    }

    pub fn with_base_dirs(mut self, base_dirs: Vec<String>) -> Self {
        self.base_dirs = base_dirs;
        self
    }

    pub(crate) fn with_incremental_bootstrap(mut self, enabled: bool) -> Self {
        self.incremental_bootstrap = enabled;
        self
    }

    /// Whether the store takes what an incremental compile produces. Its links
    /// then get the flags every cached output has.
    pub(crate) fn with_stored_output(mut self, stored: bool) -> Self {
        self.stored_output = stored;
        self
    }

    /// The lane an incremental compile links on: `private`, unless its output
    /// goes to the store.
    fn incremental_lane(&self, private: LinkLane) -> LinkLane {
        if self.stored_output {
            LinkLane::Cache
        } else {
            private
        }
    }

    /// Whether a compile maps the system's temporary folder. An incremental one
    /// leaves the rule out unless a [source](Self::source_paths) lies there, so
    /// that its state survives another folder.
    pub(crate) fn with_temp_rule(mut self, enabled: bool) -> Self {
        self.temp_rule = enabled;
        self
    }

    pub(crate) fn has_temp_rule(&self) -> bool {
        self.temp_rule
    }

    /// Where the sources of the unit's last compile lie, from the dep-info it
    /// left. `None` without that file.
    pub(crate) fn source_paths(
        &self,
        parsed: &RustcArgs,
    ) -> Option<crate::incremental_policy::SourcePaths> {
        let env = &self.invocation_env;
        let sources = compiled_sources(parsed, env)?;
        let sources = || sources.iter().map(PathBuf::as_path);
        let rules = self.path_normalizer(parsed);
        Some(crate::incremental_policy::SourcePaths {
            in_temp: rules.temp_rule_maps(sources()),
            // Without Kache's remap no lane maps anything.
            leaves_checkout: !parsed.skip_path_remap()
                && env
                    .cwd()
                    .is_some_and(|cwd| rules.checkout_rule_maps(cwd, sources())),
        })
    }

    /// The remap options a compile that maps only its checkout takes besides:
    /// those that are the same in every checkout on this machine.
    pub(crate) fn machine_remaps(&self, parsed: &RustcArgs) -> Vec<String> {
        match self.invocation_env.cwd() {
            Some(cwd) if !parsed.skip_path_remap() => {
                self.path_normalizer(parsed).machine_remap_args(cwd)
            }
            _ => Vec::new(),
        }
    }

    /// Does this argv invoke rustc (or clippy-driver, which wraps it)?
    ///
    /// Owns its own detection rule; `super::detect_compiler` reaches it
    /// through this module's [`ADAPTER`] descriptor.
    ///
    /// Inspects only `argv[0]`. Path-prefixed forms (`/usr/bin/rustc`,
    /// `C:\…\bin\rustc.exe`) and Windows `.exe` suffixes are accepted —
    /// cargo passes `clippy-driver.exe` here under `cargo clippy` on Windows
    /// (issue #287), which must be recognized as a rustc invocation. Basename
    /// extraction and `.exe` stripping are shared with the cc adapter so both
    /// stay consistent across host platforms.
    pub fn recognizes(args: &[String]) -> bool {
        let Some(arg0) = args.first() else {
            return false;
        };
        let Some(name) = super::command_basename(arg0) else {
            return false;
        };
        let name = super::strip_windows_exe_suffix(name);
        name == "rustc" || name.starts_with("rustc") || name == "clippy-driver"
    }

    /// [`Compiler::cache_key`] with the environment and working directory in
    /// `env`, and with what the computation learned besides the key (see
    /// [`KeyOutputs`], returned whether or not the key is). Configured
    /// `key_env_vars`, input predictions and the path normalizer still read
    /// this process, so `env` must describe this process until they move
    /// into the snapshot too.
    pub(crate) fn cache_key_in(
        &self,
        parsed: &RustcArgs,
        ctx: &KeyCtx<'_, '_>,
        env: &KeyEnv,
    ) -> (Result<String>, KeyOutputs) {
        let (key, mut outputs) =
            compute_cache_key_with_outputs(parsed, ctx.file_hasher, ctx.path_normalizer, env);
        // The group `kache explain` names when only declared inputs moved.
        if let (Some(fields), Some(digest)) =
            (outputs.fields.as_mut(), ctx.build_script_inputs_digest)
        {
            fields.insert(
                "build_script_inputs".to_string(),
                digest
                    .get(..crate::cache_key::KEY_FIELD_HEX)
                    .unwrap_or(digest)
                    .to_string(),
            );
        }
        for alternate in [&mut outputs.loose_coff_key, &mut outputs.literal_paths_key] {
            *alternate = alternate.take().map(|key| finish_key(parsed, ctx, key));
        }
        (key.map(|key| finish_key(parsed, ctx, key)), outputs)
    }

    /// Execute a caller-visible compile, forwarding metadata readiness to Cargo.
    pub(crate) fn execute_streaming(&self, parsed: &RustcArgs) -> Result<CompileResult> {
        self.execute_with_metadata_sink(parsed, Some(&mut crate::invocation::io::stderr()))
    }

    fn execute_with_metadata_sink(
        &self,
        parsed: &RustcArgs,
        metadata_sink: Option<&mut dyn std::io::Write>,
    ) -> Result<CompileResult> {
        self.execute_with_args(
            parsed,
            &parsed.all_args,
            compile::IncrementalMode::Strip,
            None,
            LinkLane::Cache,
            metadata_sink,
            None,
        )
    }

    /// [`Self::execute_streaming`], asking `on_dep_info` once rustc has
    /// written the dep-info whether to carry on. `false` stops rustc there:
    /// nothing has reached Cargo yet, and the result is a failed compile
    /// with no artifacts.
    pub(crate) fn execute_streaming_until_dep_info(
        &self,
        parsed: &RustcArgs,
        on_dep_info: &mut dyn FnMut() -> bool,
    ) -> Result<CompileResult> {
        self.execute_with_args(
            parsed,
            &parsed.all_args,
            compile::IncrementalMode::Strip,
            None,
            LinkLane::Cache,
            Some(&mut crate::invocation::io::stderr()),
            Some(on_dep_info),
        )
    }

    /// Execute rustc with Kache-owned isolated incremental state while keeping
    /// every other normal compile behavior (path remapping, opcounts,
    /// heartbeat monitoring, diagnostics, and output discovery).
    /// An output the store does not take links as [`LinkLane::Adaptive`] describes.
    pub(crate) fn execute_preserving_incremental(
        &self,
        parsed: &RustcArgs,
        isolated_args: &[String],
    ) -> Result<CompileResult> {
        self.execute_with_args(
            parsed,
            isolated_args,
            compile::IncrementalMode::PreserveIsolated {
                bootstrap: self.incremental_bootstrap,
            },
            None,
            self.incremental_lane(LinkLane::Adaptive),
            Some(&mut crate::invocation::io::stderr()),
            None,
        )
    }

    /// Start a cold private incremental compile and pause after dep-info so
    /// the caller can check for a stored artifact before rustc reaches Cargo.
    pub(crate) fn execute_preserving_incremental_until_dep_info(
        &self,
        parsed: &RustcArgs,
        isolated_args: &[String],
        on_dep_info: &mut dyn FnMut() -> bool,
    ) -> Result<CompileResult> {
        self.execute_with_args(
            parsed,
            isolated_args,
            compile::IncrementalMode::PreserveIsolated {
                bootstrap: self.incremental_bootstrap,
            },
            None,
            self.incremental_lane(LinkLane::Adaptive),
            Some(&mut crate::invocation::io::stderr()),
            Some(on_dep_info),
        )
    }

    /// Preserve ordinary passthrough path semantics for an executable Kache
    /// had already excluded from artifact caching, while retaining compiler
    /// accounting and heartbeat monitoring.
    pub(crate) fn execute_passthrough_preserving_incremental(
        &self,
        parsed: &RustcArgs,
        isolated_args: &[String],
    ) -> Result<CompileResult> {
        self.execute_portable_incremental(parsed, isolated_args, None)
    }

    pub(crate) fn execute_portable_incremental(
        &self,
        parsed: &RustcArgs,
        isolated_args: &[String],
        on_dep_info: Option<&mut dyn FnMut() -> bool>,
    ) -> Result<CompileResult> {
        let mut stderr = crate::invocation::io::stderr();
        self.execute_with_args(
            parsed,
            isolated_args,
            compile::IncrementalMode::PreserveIsolated {
                bootstrap: self.incremental_bootstrap,
            },
            Some(true),
            self.incremental_lane(LinkLane::Passthrough),
            Some(&mut stderr),
            on_dep_info,
        )
    }

    /// The rules rustc's `--remap-path-prefix` flags come from. The
    /// invocation and key must use the same path-normalization rules.
    fn path_normalizer(&self, parsed: &RustcArgs) -> crate::path_normalizer::PathNormalizer {
        crate::path_normalizer::PathNormalizer::from_invocation(
            parsed.path_normalization_root(),
            &self.invocation_env,
        )
        .with_target_dir(parsed.target_dir().as_deref())
        .with_profile_dir(parsed.profile_dir().as_deref())
        .with_base_dirs(&self.base_dirs)
        .with_rust_src_rule(
            crate::cache_key::get_rustc_sysroot_for(parsed, &self.invocation_env).as_deref(),
            crate::cache_key::get_rustc_commit_hash_for(&parsed.rustc, &self.invocation_env)
                .as_deref(),
        )
    }

    /// Cached rustc stderr as this invocation shows it: remapped roots are
    /// replaced by real ones. The stored text is not changed.
    pub(crate) fn diagnostics_for_display<'a>(
        &self,
        parsed: &RustcArgs,
        stderr: &'a str,
    ) -> Cow<'a, str> {
        let shown = if parsed.skip_path_remap() {
            Cow::Borrowed(stderr)
        } else {
            restore_diagnostic_paths(
                stderr,
                || self.path_normalizer(parsed).diagnostic_roots(),
                parsed,
                &self.invocation_env,
            )
        };
        match restore_private_cwd(&shown, parsed, &self.invocation_env) {
            Some(restored) => Cow::Owned(restored),
            None => shown,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_with_args(
        &self,
        parsed: &RustcArgs,
        all_args: &[String],
        incremental_mode: compile::IncrementalMode,
        skip_remap_override: Option<bool>,
        lane: LinkLane,
        metadata_sink: Option<&mut dyn std::io::Write>,
        on_dep_info: Option<&mut dyn FnMut() -> bool>,
    ) -> Result<CompileResult> {
        let mut path_normalizer = self.path_normalizer(parsed);
        if !self.temp_rule {
            path_normalizer = path_normalizer.without_temp_rule();
        }
        let skip_remap = skip_remap_override.unwrap_or_else(|| parsed.skip_path_remap());
        let injected: Vec<String> = [
            macos_oso_prefix_flag(parsed, all_args, lane),
            macos_install_name_flag(parsed, all_args, lane),
        ]
        .into_iter()
        .flatten()
        .collect();
        let compiler_args = if injected.is_empty() {
            Cow::Borrowed(all_args)
        } else {
            Cow::Owned([all_args, injected.as_slice()].concat())
        };
        // The wrapper clears stale dep-info before injecting bootstrap. A
        // reported, readable dep-info file can then prove this attempt did
        // not observe it and therefore will not be discarded for a retry.
        let mut metadata_ready = || bootstrap_metadata_ready(parsed);
        let mut metadata_sink = match metadata_sink {
            Some(sink)
                if matches!(
                    incremental_mode,
                    compile::IncrementalMode::PreserveIsolated { bootstrap: true }
                ) =>
            {
                Some(compile::MetadataSink::after_dep_info(
                    sink,
                    &mut metadata_ready,
                ))
            }
            Some(sink) => Some(compile::MetadataSink::immediate(sink)),
            None => None,
        }
        .map(|sink| sink.with_macro_proof(parsed));
        let host_neutral = crate::cache_key::take_execute_remaps(parsed, skip_remap);
        let result = compile::run_rustc(
            &self.invocation_env,
            &parsed.rustc,
            parsed.inner_rustc.as_deref(),
            compiler_args.as_ref(),
            parsed.has_expanded_argfiles(),
            parsed.output.as_deref(),
            parsed.out_dir.as_deref(),
            parsed.crate_name.as_deref(),
            parsed.extra_filename.as_deref(),
            &parsed.emit,
            parsed.is_user_facing_executable() && parsed.emits_link(),
            skip_remap,
            &path_normalizer,
            incremental_mode,
            metadata_sink.as_mut(),
            on_dep_info,
            parsed.invokes_linker(),
            host_neutral.as_deref(),
        );
        let result = result.map(|mut result| {
            if metadata_sink.is_some() && parsed.hermetic_macro_free && result.exit_code == 0 {
                crate::build_script::macro_deps::record(parsed);
            }
            // A portable compile brings some of Kache's rules in its arguments.
            let remapped = !skip_remap
                || !parsed.skip_path_remap()
                    && all_args
                        .iter()
                        .any(|arg| arg.starts_with("--remap-path-prefix="));
            if remapped
                && let Cow::Owned(stderr) = restore_diagnostic_paths(
                    result.pending_stderr(),
                    || path_normalizer.diagnostic_roots(),
                    parsed,
                    &self.invocation_env,
                )
            {
                result.pending_stderr = Some(stderr);
            }
            if let Some(stderr) =
                restore_private_cwd(result.pending_stderr(), parsed, &self.invocation_env)
            {
                result.pending_stderr = Some(stderr);
            }
            result
        });
        // Capture can succeed before a later output-discovery error. Keep
        // the same retry barrier around the complete compiler result.
        match metadata_sink {
            Some(sink) => sink.finish(result),
            None => result,
        }
    }
}

/// `roots` runs only once a line may show a remapped path, so a cache hit
/// with plain output never builds them.
fn restore_diagnostic_paths<'a>(
    stderr: &'a str,
    roots: impl FnOnce() -> Vec<crate::path_normalizer::DiagnosticRoot>,
    parsed: &RustcArgs,
    env: &crate::invocation::InvocationEnv,
) -> Cow<'a, str> {
    let sources = std::cell::OnceCell::new();
    let own_source = |file: &std::path::Path| {
        let sources = sources.get_or_init(|| own_sources(parsed, env));
        file.canonicalize()
            .is_ok_and(|file| sources.contains(&file))
    };
    diagnostic_paths::restore(
        stderr,
        crate::path_normalizer::may_contain_remapped_path,
        || diagnostic_paths::Resolver::new(roots(), &own_source),
    )
}

/// `stderr` with the files a private compile names under its remapped cwd
/// named under the real one, or `None` when it shows none. The metadata of a
/// privately compiled dependency carries such paths into every dependent, and
/// Cargo runs both from the workspace root, so any file that exists there
/// counts: rustc writes no dep-info for one it cannot parse. A file that
/// exists as spelled is not a remapped one.
fn restore_private_cwd(
    stderr: &str,
    parsed: &RustcArgs,
    env: &crate::invocation::InvocationEnv,
) -> Option<String> {
    let prefix = crate::incremental_policy::private_cwd(parsed)?;
    let cwd = env.cwd()?;
    let remapped = |real: &std::path::Path| is_remapped(real, cwd, std::path::Path::new(prefix));
    let root = crate::path_normalizer::DiagnosticRoot {
        target: prefix.to_string(),
        root: cwd.to_str()?.to_string(),
        per_crate: true,
    };
    match diagnostic_paths::restore(
        stderr,
        crate::incremental_policy::may_show_private_cwd,
        || diagnostic_paths::Resolver::new(vec![root], &remapped),
    ) {
        Cow::Owned(stderr) => Some(stderr),
        Cow::Borrowed(_) => None,
    }
}

/// Whether `real`, a file under `cwd`, has no namesake under `prefix`.
fn is_remapped(real: &std::path::Path, cwd: &std::path::Path, prefix: &std::path::Path) -> bool {
    real.strip_prefix(cwd)
        .is_ok_and(|file| !prefix.join(file).exists())
}

/// The files the unit's last compile read, from the dep-info it left.
fn compiled_sources(
    parsed: &RustcArgs,
    env: &crate::invocation::InvocationEnv,
) -> Option<Vec<PathBuf>> {
    let dep_info = std::fs::read_to_string(env.resolve(&parsed.dep_info_path()?)?).ok()?;
    let sources = crate::cache_key::parse_dep_info(&dep_info);
    Some(
        sources
            .iter()
            .filter_map(|path| env.resolve(path))
            .collect(),
    )
}

/// The compiled crate's own source files, from the dep-info rustc wrote.
fn own_sources(
    parsed: &RustcArgs,
    env: &crate::invocation::InvocationEnv,
) -> std::collections::HashSet<PathBuf> {
    compiled_sources(parsed, env)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|path| path.canonicalize().ok())
        .collect()
}

fn bootstrap_metadata_ready(parsed: &RustcArgs) -> bool {
    let Some(path) = parsed.dep_info_path() else {
        return false;
    };
    let Ok(content) = std::fs::read_to_string(path) else {
        return false;
    };
    // The key parser falls back to the source root for empty/malformed
    // dep-info. That fallback cannot authorize exposing a tentative attempt.
    !crate::cache_key::parse_dep_info(&content).is_empty()
        && !crate::cache_key::parse_env_dep_info(&content)
            .iter()
            .any(|(name, _)| name == "RUSTC_BOOTSTRAP")
}

impl Compiler for RustcCompiler {
    type Parsed = RustcArgs;

    fn id(&self) -> CompilerId {
        RUSTC_ID
    }

    fn parse(&self, args: &[String]) -> Result<RustcArgs> {
        RustcArgs::parse_for(args, &self.invocation_env)
    }

    fn refuse_reasons(&self, parsed: &RustcArgs) -> Vec<RefuseReason> {
        let build_script_out_dir = self
            .invocation_env
            .var_os("OUT_DIR")
            .map(std::path::PathBuf::from);
        rustc_refuse_reasons(parsed, build_script_out_dir.as_deref())
    }

    /// The key for an invocation that ran in this process's environment.
    /// The trait returns only the key, as it does for cc and nvcc; the
    /// wrapper keys rustc through [`RustcCompiler::cache_key_in`].
    fn cache_key(&self, parsed: &RustcArgs, ctx: &KeyCtx<'_, '_>) -> Result<String> {
        self.cache_key_in(parsed, ctx, &KeyEnv::from_invocation(ctx.invocation_env))
            .0
    }

    fn execute(&self, parsed: &RustcArgs) -> Result<CompileResult> {
        self.execute_with_metadata_sink(parsed, None)
    }

    fn classify_output(&self, parsed: &RustcArgs, name: &str) -> ArtifactKind {
        let kind = classify_by_filename(name);
        if kind != ArtifactKind::WasmModule
            && parsed.is_user_facing_executable()
            && parsed.emits_link()
            && parsed
                .output
                .as_ref()
                .and_then(|path| path.file_name())
                .is_some_and(|output| output == name)
        {
            return ArtifactKind::Executable;
        }
        // Delegate to the filename-based classifier for known extensions.
        // Only the extensionless / unrecognized cases need invocation
        // context (to distinguish a bin's primary output from random
        // unrelated files).
        match kind {
            ArtifactKind::Other("extensionless") => {
                // No extension: the rustc convention for bin output on
                // Unix. Confirm via crate_types (or `--test`).
                let any_executable_crate_type = parsed
                    .crate_types
                    .iter()
                    .any(|t| matches!(classify_crate_type(t), ArtifactKind::Executable));
                if parsed.is_test || any_executable_crate_type {
                    ArtifactKind::Executable
                } else {
                    ArtifactKind::Other("rustc:unknown")
                }
            }
            ArtifactKind::Other(_) => ArtifactKind::Other("rustc:unknown"),
            kind => kind,
        }
    }
}

/// Fold the configured extra inputs, the build script's declared inputs, key
/// env vars and salt into `key`.
fn finish_key(parsed: &RustcArgs, ctx: &KeyCtx<'_, '_>, key: String) -> String {
    let crate_name = parsed.crate_name.as_deref().unwrap_or("unknown");
    let key = match ctx.extra_inputs_digest {
        Some(digest) => crate::cache_key::fold_labeled(key, "extra_inputs", digest),
        None => key,
    };
    let key = match ctx.build_script_inputs_digest {
        Some(digest) => crate::cache_key::fold_labeled(key, "build_script_inputs", digest),
        None => key,
    };
    let key = crate::cache_key::apply_key_env_vars_in(
        key,
        ctx.key_env_vars,
        crate_name,
        ctx.invocation_env,
    );
    crate::cache_key::apply_key_salt(key, ctx.key_salt, crate_name)
}

fn rustc_refuse_reasons(
    parsed: &RustcArgs,
    build_script_out_dir: Option<&std::path::Path>,
) -> Vec<RefuseReason> {
    let mut reasons = Vec::new();
    if !parsed.is_primary {
        reasons.push(RefuseReason::NotPrimary);
    }
    if parsed.is_build_script_probe(build_script_out_dir) {
        reasons.push(RefuseReason::Unsupported(
            "rustc build-script probe — not yet",
        ));
    }
    // Expansion is atomic. A missing/non-UTF-8 response file or the unstable
    // shell-style subset keeps its original compact argv and passes through to
    // rustc, which remains the authority for diagnostics and exit status.
    if parsed.argfile_expansion_failed() {
        reasons.push(RefuseReason::Unsupported(
            "rustc response file could not be safely expanded — not yet supported",
        ));
    }
    if parsed.explicit_emit_output {
        reasons.push(RefuseReason::Unsupported(
            "rustc explicit --emit output path — not cacheable",
        ));
    }
    // `--pretty`/`--unpretty` (and the `-Z unpretty=…` form) make rustc dump
    // (un)formatted source to stdout *instead* of producing the normal
    // artifacts. The key never reflected these flags, so against a warm cache
    // kache would replay a prior compile's artifacts and skip the requested
    // source dump entirely — the caller gets a binary where it asked for
    // expanded source. Neither cacheable nor keyable; pass through to rustc.
    let wants_source_dump = parsed.all_args.iter().any(|a| {
        a == "--pretty"
            || a == "--unpretty"
            || a.starts_with("--pretty=")
            || a.starts_with("--unpretty=")
    }) || parsed
        .unstable_flags
        .iter()
        .any(|z| z == "unpretty" || z.starts_with("unpretty="));
    if wants_source_dump {
        reasons.push(RefuseReason::Unsupported(
            "rustc --pretty/--unpretty source dump — not cacheable",
        ));
    }
    if let Some(reason) = wasm_link_refusal(parsed) {
        reasons.push(RefuseReason::Unsupported(reason));
    }
    reasons
}

/// Built-in WebAssembly targets whose linker and CRT ship in rustc.
/// Custom target specs never enter this list.
const COMPILER_BUNDLED_WASM_TARGETS: &[&str] = &[
    "wasm32-unknown-unknown",
    "wasm32-wasi",
    "wasm32-wasip1",
    "wasm32-wasip1-threads",
    "wasm32-wasip2",
    "wasm32v1-none",
    "wasm64-unknown-unknown",
];

fn is_compiler_bundled_wasm_target(target: &str) -> bool {
    COMPILER_BUNDLED_WASM_TARGETS.contains(&target)
}

fn is_custom_target_spec(target: &str) -> bool {
    target.contains('/') || target.contains('\\') || target.ends_with(".json")
}

fn is_wasm_triple(target: &str) -> bool {
    target
        .split(['-', '.', '/', '\\'])
        .any(|component| component.starts_with("wasm"))
}

fn link_self_contained_disabled(parsed: &RustcArgs) -> bool {
    match parsed.get_codegen_opt("link-self-contained") {
        None => false,
        Some("y" | "yes" | "on" | "true") => false,
        Some(_) => true,
    }
}

/// Explicit admission for rustc-bundled self-contained WASM links.
///
/// Custom specs, emscripten, and `link-self-contained=no` stay passthrough:
/// those links depend on an external toolchain or CRT that kache does not
/// pin. rlibs and metadata-only emits are unaffected.
fn wasm_link_refusal(parsed: &RustcArgs) -> Option<&'static str> {
    if !parsed.is_executable_output() || !parsed.emits_link() {
        return None;
    }
    let target = parsed.target.as_deref()?;
    if is_custom_target_spec(target) && is_wasm_triple(target) {
        return Some("wasm custom target spec — not yet");
    }
    if is_compiler_bundled_wasm_target(target) {
        if link_self_contained_disabled(parsed) {
            return Some("wasm link-self-contained disabled — not yet");
        }
        return None;
    }
    if is_wasm_triple(target) {
        return Some("wasm target uses an external toolchain — not yet");
    }
    None
}

/// What Kache does with a compile's output, which decides the macOS link flags it adds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LinkLane {
    /// A passthrough links exactly as an unwrapped rustc would.
    Passthrough,
    /// An output Kache may store gets the checkout-independent `-oso_prefix` and proc-macro install name.
    Cache,
    /// A private adaptive incremental output has no store entry, so no store-time `.dSYM` stands in for its objects.
    /// A test or binary therefore keeps the absolute `N_OSO` paths an unwrapped rustc writes,
    /// which debuggers and backtraces resolve from any working directory.
    /// Every other output keeps the cache lane's flags.
    /// For a proc macro or dylib that matters, because each dependent's key hashes its bytes.
    Adaptive,
}

/// ld64 `-install_name` for a cached macOS proc-macro link.
///
/// rustc gives a dylib's `LC_ID_DYLIB` its absolute output path, so the same
/// proc macro built fresh in two checkouts differs in that one field, and
/// every dependent that hashes it misses in the second checkout
/// (kunobi-ninja/kache#1009). rustc loads a proc macro by path, never by
/// install name, so a checkout-independent `@rpath` name changes nothing it
/// does. A `dylib` or `cdylib` keeps its name: something may link against it
/// and record that name. The same conditions as `-oso_prefix` apply otherwise.
#[cfg(target_os = "macos")]
fn macos_install_name_flag(
    parsed: &RustcArgs,
    all_args: &[String],
    lane: LinkLane,
) -> Option<String> {
    macos_install_name_flag_inner(parsed, all_args, lane)
}

#[cfg(not(target_os = "macos"))]
fn macos_install_name_flag(
    _parsed: &RustcArgs,
    _all_args: &[String],
    _lane: LinkLane,
) -> Option<String> {
    None
}

#[cfg(any(test, target_os = "macos"))]
fn macos_install_name_flag_inner(
    parsed: &RustcArgs,
    all_args: &[String],
    lane: LinkLane,
) -> Option<String> {
    if lane == LinkLane::Passthrough || !parsed.emits_link() {
        return None;
    }
    if !parsed.crate_types.iter().any(|kind| kind == "proc-macro") {
        return None;
    }
    if all_args.iter().any(|arg| arg.contains("-install_name")) {
        return None;
    }
    if parsed
        .target
        .as_deref()
        .is_some_and(|target| !target.contains("-apple-darwin"))
    {
        return None;
    }
    let crate_name = parsed.crate_name.as_deref()?;
    Some(format!(
        "-Clink-arg=-Wl,-install_name,@rpath/lib{crate_name}.dylib"
    ))
}

/// ld64 `-oso_prefix` for a cached macOS debug link.
///
/// A `-g` Mach-O records absolute object paths in `N_OSO`. Prefixing the
/// output directory makes those paths relative to `--out-dir`, so a restored
/// binary is not checkout-local. An invocation that already carries the flag
/// keeps the caller's spelling. Passthrough compiles skip injection so the
/// binary matches an unwrapped rustc.
/// So does an adaptive test or binary, as [`LinkLane::Adaptive`] explains.
#[cfg(target_os = "macos")]
fn macos_oso_prefix_flag(
    parsed: &RustcArgs,
    all_args: &[String],
    lane: LinkLane,
) -> Option<String> {
    macos_oso_prefix_flag_inner(parsed, all_args, lane)
}

#[cfg(not(target_os = "macos"))]
fn macos_oso_prefix_flag(
    _parsed: &RustcArgs,
    _all_args: &[String],
    _lane: LinkLane,
) -> Option<String> {
    None
}

#[cfg(any(test, target_os = "macos"))]
fn macos_oso_prefix_flag_inner(
    parsed: &RustcArgs,
    all_args: &[String],
    lane: LinkLane,
) -> Option<String> {
    if lane == LinkLane::Passthrough {
        return None;
    }
    if lane == LinkLane::Adaptive && parsed.is_user_facing_executable() {
        return None;
    }
    // Not gated on Rust debuginfo: native objects bundled into an rlib (C or
    // assembly built with `-g`) put `N_OSO` entries in the link either way,
    // and a link with none is unchanged by the flag (kunobi-ninja/kache#1026).
    if !parsed.is_executable_output() || !parsed.emits_link() {
        return None;
    }
    if all_args.iter().any(|arg| arg.contains("-oso_prefix,")) {
        return None;
    }
    if parsed
        .target
        .as_deref()
        .is_some_and(|target| !target.contains("-apple-darwin"))
    {
        return None;
    }
    let root = macos_oso_prefix_root(parsed)?;
    if !root.is_absolute() {
        return None;
    }
    let mut prefix = root.display().to_string();
    if !prefix.ends_with(['/', '\\']) {
        prefix.push('/');
    }
    Some(format!("-Clink-arg=-Wl,-oso_prefix,{prefix}"))
}

/// The directory every OSO path in this link sits under: Cargo's profile
/// directory, `<target>/debug` or `<target>/<triple>/release`.
///
/// Not the output directory. An example links `<profile>/examples/demo` but
/// its rlibs live in `<profile>/deps`, a sibling, so a prefix of the output
/// directory strips nothing from them and the binary keeps the absolute path
/// of the checkout that built it (kunobi-ninja/kache#1010). The profile
/// directory covers `deps`, `examples` and a build script's own directory
/// alike. `-oso_prefix` takes one prefix, so this is the only root that can
/// be stripped; the toolchain's own rlibs keep their paths.
///
/// Falls back to the output directory whenever the invocation is not in
/// Cargo's layout, where widening the prefix would reach outside the build.
#[cfg(any(test, target_os = "macos"))]
use super::platform::cargo_profile_dir;

#[cfg(any(test, target_os = "macos"))]
fn macos_oso_prefix_root(parsed: &RustcArgs) -> Option<PathBuf> {
    let out_dir = parsed.out_dir.as_ref()?;
    Some(cargo_profile_dir(out_dir).unwrap_or_else(|| out_dir.clone()))
}

/// The directory a cached link strips from its `N_OSO` paths through the
/// `-oso_prefix` kache injects, or `None` when this link gets no injected
/// prefix. An archive under it is named relative to that root in the debug
/// map, so the key may use the archive's portable digest.
#[cfg(target_os = "macos")]
pub(crate) fn oso_prefix_root_for_key(parsed: &RustcArgs) -> Option<PathBuf> {
    oso_prefix_root_for_key_inner(parsed)
}

#[cfg(not(target_os = "macos"))]
pub(crate) fn oso_prefix_root_for_key(_parsed: &RustcArgs) -> Option<PathBuf> {
    None
}

#[cfg(any(test, target_os = "macos"))]
fn oso_prefix_root_for_key_inner(parsed: &RustcArgs) -> Option<PathBuf> {
    macos_oso_prefix_flag_inner(parsed, &parsed.all_args, LinkLane::Cache)?;
    macos_oso_prefix_root(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn s(args: &[&str]) -> Vec<String> {
        args.iter().map(|a| a.to_string()).collect()
    }

    #[test]
    fn dep_info_tells_whether_a_source_lies_in_the_temporary_folder() {
        let dir = tempfile::tempdir().unwrap();
        let (cwd, temp) = (dir.path().join("checkout"), dir.path().join("temp"));
        std::fs::create_dir_all(cwd.join("out")).unwrap();
        std::fs::create_dir_all(&temp).unwrap();
        let env = crate::invocation::InvocationEnv::from_parts(
            std::iter::empty::<(&str, &str)>(),
            Some(cwd.clone()),
            None,
            temp.clone(),
        );
        let compiler = RustcCompiler::new_for(&env);
        let argv = [
            "rustc",
            "src/lib.rs",
            "--crate-name=foo",
            "--emit=dep-info,metadata",
            "--out-dir",
            "out",
        ];
        let parsed = RustcArgs::parse_for(&s(&argv), &env).unwrap();
        let in_temp = |sources: &str| {
            std::fs::write(
                cwd.join("out/foo.d"),
                format!("out/libfoo.rmeta: {sources}\n"),
            )
            .unwrap();
            compiler.source_paths(&parsed).unwrap().in_temp
        };
        assert_eq!(compiler.source_paths(&parsed), None, "no dep-info yet");
        assert!(!in_temp("src/lib.rs"));
        let generated = temp.join("generated.rs");
        assert!(in_temp(&format!(
            "src/lib.rs {}",
            generated.to_str().unwrap().replace(' ', "\\ ")
        )));
    }

    /// Shown after a compile and after a hit alike, with or without Kache's
    /// own remapping.
    #[test]
    fn a_privately_compiled_file_is_named_under_the_real_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().to_path_buf();
        std::fs::write(cwd.join("gen.rs"), "").unwrap();
        let env = crate::invocation::InvocationEnv::from_parts(
            std::iter::empty::<(&str, &str)>(),
            Some(cwd.clone()),
            None,
            cwd.join("tmp"),
        );
        let compiler = RustcCompiler::new_for(&env);
        let mut parsed = compiler
            .parse(&s(&["rustc", "src/lib.rs", "--crate-name=foo"]))
            .unwrap();
        let prefix = crate::incremental_policy::private_cwd(&parsed).unwrap();
        let private = |file: &str| Path::new(prefix).join(file).display().to_string();
        let record = |file: &str| {
            serde_json::json!({
                "$message_type": "diagnostic",
                "message": format!("see {}", private("gen.rs")),
                "spans": [{ "file_name": file }],
                "rendered": format!("warning: w\n --> {file}:1:2\n"),
            })
            .to_string()
        };
        let text = |file: &str| format!("error: e\n --> {file}:1:2\n");
        let real = cwd.join("gen.rs").display().to_string();
        for disabled in [false, true] {
            parsed.path_normalize_disabled = disabled;
            let shown = |stderr: &str| {
                compiler
                    .diagnostics_for_display(&parsed, stderr)
                    .into_owned()
            };
            assert_eq!(shown(&text(&private("gen.rs"))), text(&real));
            assert_eq!(shown(&record(&private("gen.rs"))), record(&real));
            for unchanged in [private("absent.rs"), "src/lib.rs".to_string()] {
                assert_eq!(shown(&text(&unchanged)), text(&unchanged));
            }
        }
    }

    /// A checkout can itself lie under the directory private compiles use, as
    /// in a container that builds in `/src/app`.
    #[test]
    fn a_file_that_exists_as_spelled_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let inner = cwd.join("inner");
        std::fs::create_dir(&inner).unwrap();
        for root in [&cwd, &inner] {
            std::fs::write(root.join("gen.rs"), "").unwrap();
        }
        let roots = || {
            vec![crate::path_normalizer::DiagnosticRoot {
                target: cwd.to_str().unwrap().to_string(),
                root: inner.to_str().unwrap().to_string(),
                per_crate: true,
            }]
        };
        let text = format!(" --> {}:1:2\n", cwd.join("gen.rs").display());
        let restore = |remapped: &dyn Fn(&Path) -> bool| {
            diagnostic_paths::restore(
                &text,
                |_| true,
                || diagnostic_paths::Resolver::new(roots(), remapped),
            )
            .into_owned()
        };
        assert_eq!(restore(&|file| is_remapped(file, &inner, &cwd)), text);
        std::fs::remove_file(cwd.join("gen.rs")).unwrap();
        assert_ne!(restore(&|file| is_remapped(file, &inner, &cwd)), text);
    }

    #[test]
    fn bootstrap_metadata_requires_readable_nonempty_dep_info_without_an_observation() {
        let dir = tempfile::tempdir().unwrap();
        let env = crate::invocation::InvocationEnv::from_parts(
            std::iter::empty::<(&str, &str)>(),
            Some(dir.path().to_path_buf()),
            None,
            dir.path().to_path_buf(),
        );
        let compiler = RustcCompiler::new_for(&env);
        let parsed = compiler
            .parse(&s(&[
                "rustc",
                "source.rs",
                "--crate-name=foo",
                "--out-dir",
                ".",
                "--emit=dep-info,metadata",
            ]))
            .unwrap();
        let dep_info = parsed.dep_info_path().unwrap();
        assert!(!bootstrap_metadata_ready(&parsed), "missing dep-info");
        for (content, ready) in [
            ("", false),
            ("malformed dep-info\n", false),
            ("foo.rmeta: \n", false),
            ("foo.rmeta: source.rs\n", true),
            ("foo.rmeta: source.rs\n# env-dep:RUSTC_BOOTSTRAP=1\n", false),
            ("foo.rmeta: source.rs\n# env-dep:RUSTC_BOOTSTRAP\n", false),
            ("foo.rmeta: source.rs\n# env-dep:OTHER=1\n", true),
            (
                "foo.rmeta: source.rs\n# env-dep:RUSTC_BOOTSTRAP_EXTRA=1\n",
                true,
            ),
        ] {
            std::fs::write(&dep_info, content).unwrap();
            assert_eq!(bootstrap_metadata_ready(&parsed), ready, "{content:?}");
        }
        std::fs::write(&dep_info, b"foo.rmeta: source.rs\n\xff").unwrap();
        assert!(!bootstrap_metadata_ready(&parsed), "non-UTF8 dep-info");
        std::fs::remove_file(&dep_info).unwrap();
        std::fs::create_dir(&dep_info).unwrap();
        assert!(
            !bootstrap_metadata_ready(&parsed),
            "dep-info is a directory"
        );
        let no_dep_info = compiler
            .parse(&s(&["rustc", "source.rs", "--emit=metadata"]))
            .unwrap();
        assert!(!bootstrap_metadata_ready(&no_dep_info));
    }

    #[cfg(unix)]
    #[test]
    fn streaming_compiler_certifies_link_outputs_only_on_success() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let rustc = root.join("fixture-rustc");
        kache_fs::testutil::write_executable(
            &rustc,
            r#"#!/bin/sh
case "$1" in
    --version|-vV) printf 'rustc 1.100.0\n'; exit 0 ;;
    --print) exit 1 ;;
esac
printf 'library' > out/libleaf.rlib
exit "$FIXTURE_EXIT"
"#,
        );
        std::fs::write(root.join("leaf.rs"), "pub fn f() {}\n").unwrap();
        std::fs::create_dir(root.join("out")).unwrap();
        let artifact = root.join("out/libleaf.rlib");
        let mut consumer = RustcArgs::default();
        consumer.externs.push(crate::args::ExternDep {
            name: "leaf".into(),
            path: Some(artifact),
        });
        for exit in [17, 0] {
            let env = crate::invocation::InvocationEnv::from_parts(
                [("FIXTURE_EXIT", exit.to_string())],
                Some(root.clone()),
                None,
                root.clone(),
            );
            let compiler = RustcCompiler::new_for(&env);
            let mut producer = compiler
                .parse(&[
                    rustc.to_string_lossy().into_owned(),
                    "leaf.rs".into(),
                    "--crate-name=leaf".into(),
                    "--crate-type=rlib".into(),
                    "--out-dir".into(),
                    "out".into(),
                    "--emit=link".into(),
                ])
                .unwrap();
            producer.hermetic_macro_free = true;
            let result = compiler.execute_streaming(&producer).unwrap();
            assert_eq!(result.exit_code, exit);
            assert_eq!(
                crate::build_script::macro_deps::proven(&consumer),
                exit == 0
            );
        }
    }

    /// The fake compiler waits for Cargo's channel to receive metadata before
    /// exiting. Buffering until exit makes an otherwise valid attempt fail.
    #[cfg(unix)]
    #[test]
    fn incremental_metadata_streams_only_after_the_bootstrap_gate_is_safe() {
        use crate::invocation::io::{InvocationIo, InvocationIoScope};
        // Nix supplies these tools outside the host's bin directories.
        let (grep, sleep) = {
            let _lock = crate::test_support::process_state_test_lock();
            let env = crate::invocation::InvocationEnv::capture();
            let tool = |name| {
                env.resolve_program(Path::new(name))
                    .unwrap_or_else(|| panic!("{name} on the test PATH"))
            };
            (tool("grep"), tool("sleep"))
        };
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        // Keep host directories out so a hardcoded PATH fails here too.
        let tools = root.join("native tools");
        std::fs::create_dir(&tools).unwrap();
        std::os::unix::fs::symlink(sleep, tools.join("sleep")).unwrap();
        let grep_used = root.join("grep-used");
        kache_fs::testutil::write_executable(
            &tools.join("grep"),
            r#"#!/bin/sh
printf x >> "$KACHE_FIXTURE_GREP_USED"
exec "$KACHE_FIXTURE_GREP" "$@"
"#,
        );
        let rustc = root.join("fixture-rustc");
        std::fs::create_dir(root.join("out")).unwrap();
        std::fs::write(root.join("source.rs"), "pub fn f() {}\n").unwrap();
        kache_fs::testutil::write_executable(
            &rustc,
            r##"#!/bin/sh
set -eu
case "$1" in
  --version|-vV) printf 'rustc 1.99.1\nhost: aarch64-apple-darwin\n'; exit 0 ;;
  --print) exit 1 ;;
esac
printf 'out/libfoo.rmeta: source.rs\n' > out/foo.d
if test "$OBSERVE_BOOTSTRAP" = yes; then
  printf '# env-dep:RUSTC_BOOTSTRAP=%s\n' "${RUSTC_BOOTSTRAP-unset}" >> out/foo.d
fi
if test "$REPORT_DEP_INFO" = yes; then
  printf '{"$message_type":"artifact","artifact":"out/foo.d","emit":"dep-info"}\n' >&2
fi
printf '' > out/libfoo.rmeta
printf '{"$message_type":"artifact","artifact":"out/libfoo.rmeta","emit":"metadata"}\n' >&2
if test "$EXPECT_STREAM" = yes; then
  attempts=0
  until grep -q '"emit":"metadata"' delivered; do
    attempts=$((attempts + 1))
    if test "$attempts" -ge 500; then
      printf 'metadata was buffered until compiler exit\n' >&2
      exit 17
    fi
    sleep 0.01
  done
fi
printf 'compiler warning\n' >&2
"##,
        );
        let base = crate::invocation::InvocationEnv::from_parts(
            [
                ("PATH", tools.into_os_string()),
                ("KACHE_FIXTURE_GREP", grep.into_os_string()),
                (
                    "KACHE_FIXTURE_GREP_USED",
                    grep_used.clone().into_os_string(),
                ),
            ],
            Some(root.clone()),
            None,
            root.clone(),
        );
        for lane in ["portable", "cold", "adaptive"] {
            for (injected, observes, reports, expect_stream) in [
                (true, false, true, true),
                (true, true, true, false),
                (true, false, false, false),
                (false, true, false, true),
            ] {
                let mut env = base.clone();
                env.set("KACHE_CACHE_DIR", root.join("cache"));
                env.set("OBSERVE_BOOTSTRAP", if observes { "yes" } else { "no" });
                env.set("REPORT_DEP_INFO", if reports { "yes" } else { "no" });
                env.set("EXPECT_STREAM", if expect_stream { "yes" } else { "no" });
                if !injected {
                    env.set("RUSTC_BOOTSTRAP", "caller");
                }
                let compiler = RustcCompiler::new_for(&env).with_incremental_bootstrap(injected);
                let parsed = compiler
                    .parse(&[
                        rustc.to_string_lossy().into_owned(),
                        "source.rs".into(),
                        "--crate-name=foo".into(),
                        "--crate-type=rlib".into(),
                        "--out-dir".into(),
                        "out".into(),
                        "--emit=dep-info,metadata".into(),
                    ])
                    .unwrap();
                let io = InvocationIo::from_files(
                    std::fs::File::open("/dev/null").unwrap(),
                    std::fs::File::create(root.join("stdout")).unwrap(),
                    std::fs::File::create(root.join("delivered")).unwrap(),
                    None,
                );
                let _scope = InvocationIoScope::enter(io);
                let mut continue_compile = || true;
                let result = match lane {
                    "portable" => compiler
                        .execute_passthrough_preserving_incremental(&parsed, &parsed.all_args),
                    "cold" => compiler.execute_portable_incremental(
                        &parsed,
                        &parsed.all_args,
                        Some(&mut continue_compile),
                    ),
                    "adaptive" => {
                        compiler.execute_preserving_incremental(&parsed, &parsed.all_args)
                    }
                    _ => unreachable!(),
                }
                .unwrap();
                assert_eq!(result.exit_code, 0, "{lane}: {}", result.stderr);
                let delivered = std::fs::read_to_string(root.join("delivered")).unwrap();
                assert_eq!(
                    delivered.contains("\"emit\":\"metadata\""),
                    expect_stream,
                    "{lane}: {delivered}"
                );
                assert!(!delivered.contains("compiler warning"));
                assert_eq!(
                    result.pending_stderr().contains("\"emit\":\"metadata\""),
                    !expect_stream
                );
                assert!(result.pending_stderr().contains("compiler warning"));
                if observes {
                    let dep_info = std::fs::read_to_string(root.join("out/foo.d")).unwrap();
                    assert!(dep_info.contains(if injected {
                        "# env-dep:RUSTC_BOOTSTRAP=1"
                    } else {
                        "# env-dep:RUSTC_BOOTSTRAP=caller"
                    }));
                }
            }
        }
        assert!(
            grep_used.exists(),
            "the fixture must use its invocation PATH"
        );
    }

    #[cfg(unix)]
    #[test]
    fn execution_discovers_a_named_pdb_only_for_a_linked_bin() {
        let _lock = crate::test_support::process_state_test_lock();
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().canonicalize().unwrap();
        let rustc = workspace.join("fixture-rustc");
        let (pe, pdb) = crate::pe_pdb::fixture_pair();
        std::fs::write(workspace.join("compiler-output"), pe).unwrap();
        std::fs::write(workspace.join("app.pdb"), pdb).unwrap();
        std::fs::write(workspace.join("source.rs"), "fn main() {}\n").unwrap();
        kache_fs::testutil::write_executable(
            &rustc,
            r##"#!/bin/sh
set -eu
case "$1" in
    --version) printf 'rustc 1.99.0\nhost: x86_64-pc-windows-msvc\n'; exit 0 ;;
    --print) exit 1 ;;
esac
cp compiler-output "$KACHE_TEST_PRIMARY_OUTPUT"
if test "$KACHE_TEST_REPORT_ARTIFACTS" = yes; then
    printf '{"$message_type":"artifact","artifact":"%s","emit":"link"}\n' "$KACHE_TEST_PRIMARY_OUTPUT" >&2
fi
"##,
        );
        let captured = crate::invocation::InvocationEnv::capture();
        let mut invocation = crate::invocation::InvocationEnv::from_parts(
            captured.vars_os(),
            Some(workspace.clone()),
            captured.home_dir().map(Path::to_path_buf),
            workspace.clone(),
        );
        invocation.set("KACHE_CACHE_DIR", workspace.join("cache"));
        for report in ["yes", "no"] {
            invocation.set("KACHE_TEST_REPORT_ARTIFACTS", report);
            for (kind, output, expected_pdb) in [
                ("bin", "program.out", true),
                ("cdylib", "library.dll", false),
            ] {
                invocation.set("KACHE_TEST_PRIMARY_OUTPUT", output);
                let compiler = RustcCompiler::new_for(&invocation);
                let parsed = compiler
                    .parse(&[
                        rustc.to_str().unwrap().into(),
                        "--crate-name=fixture".into(),
                        format!("--crate-type={kind}"),
                        "--emit=link".into(),
                        "--target=x86_64-pc-windows-msvc".into(),
                        "-o".into(),
                        output.into(),
                        "source.rs".into(),
                    ])
                    .unwrap();
                let result = compiler.execute(&parsed).unwrap();
                assert_eq!(result.exit_code, 0, "{}", result.stderr);
                let names: Vec<_> = result
                    .artifacts
                    .outputs()
                    .iter()
                    .map(|artifact| artifact.store_name.as_str())
                    .collect();
                let expected = if expected_pdb {
                    vec![output, "app.pdb"]
                } else {
                    vec![output]
                };
                assert_eq!(names, expected, "{kind}, artifact reports={report}");
                assert!(workspace.join("app.pdb").is_file());
            }
        }
    }

    fn proc_macro_args(extra: &[&str]) -> RustcArgs {
        let mut argv = vec![
            "rustc",
            "--crate-name",
            "pm",
            "--crate-type",
            "proc-macro",
            "--out-dir",
            "/checkout/target/debug/deps",
            "src/lib.rs",
        ];
        argv.extend_from_slice(extra);
        RustcCompiler::new().parse(&s(&argv)).unwrap()
    }

    #[test]
    fn a_stored_incremental_output_links_like_a_cached_one() {
        let profile = std::path::absolute("/checkout/target/debug").unwrap();
        let profile = profile.to_str().unwrap();
        let out_dir = format!("{profile}/deps");
        let parse = |extra: &[&str]| {
            let mut argv = vec![
                "rustc",
                "--crate-name=x",
                "--out-dir",
                &out_dir,
                "--emit=link",
                "src/lib.rs",
            ];
            argv.extend_from_slice(extra);
            RustcCompiler::new().parse(&s(&argv)).unwrap()
        };
        let flags = |parsed: &RustcArgs, lane| {
            [
                macos_oso_prefix_flag_inner(parsed, &parsed.all_args, lane),
                macos_install_name_flag_inner(parsed, &parsed.all_args, lane),
            ]
        };
        let compiler = |stored| RustcCompiler::new().with_stored_output(stored);
        for (extra, renamed) in [
            (&["--crate-type=bin"][..], false),
            (&["--crate-type=lib", "--test"], false),
            (&["--crate-type=proc-macro"], true),
            (&["--crate-type=dylib"], false),
        ] {
            let parsed = parse(extra);
            let cached = flags(&parsed, LinkLane::Cache);
            // The target directory of this checkout must not stay in the output.
            assert_eq!(
                cached[0],
                Some(format!("-Clink-arg=-Wl,-oso_prefix,{profile}/")),
                "{extra:?}"
            );
            assert_eq!(cached[1].is_some(), renamed, "{extra:?}");
            for private in [LinkLane::Adaptive, LinkLane::Passthrough] {
                let lane = compiler(true).incremental_lane(private);
                assert_eq!(flags(&parsed, lane), cached, "{extra:?}");
                let lane = compiler(false).incremental_lane(private);
                assert_eq!(flags(&parsed, lane), flags(&parsed, private), "{extra:?}");
            }
        }
    }

    #[test]
    fn a_cached_proc_macro_gets_a_checkout_independent_install_name() {
        let parsed = proc_macro_args(&[]);
        assert_eq!(
            macos_install_name_flag_inner(&parsed, &parsed.all_args, LinkLane::Cache).as_deref(),
            Some("-Clink-arg=-Wl,-install_name,@rpath/libpm.dylib")
        );
        let darwin = proc_macro_args(&["--target", "aarch64-apple-darwin"]);
        assert!(
            macos_install_name_flag_inner(&darwin, &darwin.all_args, LinkLane::Cache).is_some()
        );
    }

    #[test]
    fn only_a_cached_proc_macro_link_of_ours_is_renamed() {
        let passthrough = proc_macro_args(&[]);
        assert_eq!(
            macos_install_name_flag_inner(
                &passthrough,
                &passthrough.all_args,
                LinkLane::Passthrough
            ),
            None,
            "a passthrough matches an unwrapped rustc"
        );
        let named = proc_macro_args(&["-C", "link-arg=-Wl,-install_name,@rpath/mine.dylib"]);
        assert_eq!(
            macos_install_name_flag_inner(&named, &named.all_args, LinkLane::Cache),
            None,
            "the caller's own install name stays"
        );
        let linux = proc_macro_args(&["--target", "x86_64-unknown-linux-gnu"]);
        assert_eq!(
            macos_install_name_flag_inner(&linux, &linux.all_args, LinkLane::Cache),
            None
        );
        let metadata = proc_macro_args(&["--emit", "metadata"]);
        assert_eq!(
            macos_install_name_flag_inner(&metadata, &metadata.all_args, LinkLane::Cache),
            None,
            "nothing is linked"
        );
        for kind in ["dylib", "cdylib", "bin", "rlib"] {
            let parsed = RustcCompiler::new()
                .parse(&s(&[
                    "rustc",
                    "--crate-name",
                    "pm",
                    "--crate-type",
                    kind,
                    "--out-dir",
                    "/checkout/target/debug/deps",
                    "src/lib.rs",
                ]))
                .unwrap();
            assert_eq!(
                macos_install_name_flag_inner(&parsed, &parsed.all_args, LinkLane::Cache),
                None,
                "{kind} keeps the name its consumers may record"
            );
        }
    }

    #[test]
    fn recognizes_rustc_and_clippy_driver() {
        assert!(RustcCompiler::recognizes(&s(&["rustc"])));
        assert!(RustcCompiler::recognizes(&s(&["/usr/bin/rustc"])));
        assert!(RustcCompiler::recognizes(&s(&[
            "/home/user/.rustup/toolchains/stable/bin/rustc"
        ])));
        assert!(RustcCompiler::recognizes(&s(&["clippy-driver"])));
        assert!(RustcCompiler::recognizes(&s(&[
            "/path/to/bin/clippy-driver"
        ])));

        // Regression for issue #287: on Windows `cargo clippy` invokes the
        // wrapper as `kache <…>\clippy-driver.exe rustc -vV`. The `.exe`
        // suffix and backslash separators must not defeat detection — this
        // case ran as a clap subcommand before the fix ("unrecognized
        // subcommand"). These assertions hold on every host OS, so the
        // regression is caught without a Windows runner.
        assert!(RustcCompiler::recognizes(&s(&["rustc.exe"])));
        assert!(RustcCompiler::recognizes(&s(&["clippy-driver.exe"])));
        assert!(RustcCompiler::recognizes(&s(&[
            r"C:\Program Files\Rust\bin\rustc.exe"
        ])));
        assert!(RustcCompiler::recognizes(&s(&[
            r"G:\.rustup\toolchains\nightly-x86_64-pc-windows-msvc\bin\clippy-driver.exe"
        ])));
        // Detection is architecture-independent: the binary is named
        // `clippy-driver.exe` / `rustc.exe` identically on ARM64 (aarch64),
        // i686, and the gnu toolchain. The arch substring in the toolchain
        // dir is incidental — only the `.exe` basename matters.
        assert!(RustcCompiler::recognizes(&s(&[
            r"C:\Users\dev\.rustup\toolchains\stable-aarch64-pc-windows-msvc\bin\clippy-driver.exe"
        ])));
        assert!(RustcCompiler::recognizes(&s(&[
            r"C:\.rustup\toolchains\stable-x86_64-pc-windows-gnu\bin\rustc.exe"
        ])));
        // `.exe` matching is case-insensitive (Windows filesystems).
        assert!(RustcCompiler::recognizes(&s(&["clippy-driver.EXE"])));

        assert!(!RustcCompiler::recognizes(&s(&["gcc"])));
        assert!(!RustcCompiler::recognizes(&s(&["--crate-name"])));
        // C-family compilers (incl. their Windows `.exe` forms) belong to the
        // cc adapter, not rustc.
        assert!(!RustcCompiler::recognizes(&s(&["gcc.exe"])));
        assert!(!RustcCompiler::recognizes(&s(&[
            r"C:\msys64\bin\clang.exe"
        ])));
        // Empty argv: there is nothing to recognize.
        assert!(!RustcCompiler::recognizes(&[]));
    }

    #[test]
    fn id_is_rustc() {
        assert_eq!(RustcCompiler::new().id(), RUSTC_ID);
    }

    #[test]
    fn adapter_descriptor_uses_rustc_recognizer() {
        assert_eq!(ADAPTER.id(), RUSTC_ID);
        assert!(ADAPTER.recognizes(&s(&["rustc"])));
        assert!(!ADAPTER.recognizes(&s(&["cc"])));
    }

    #[test]
    fn refuse_reasons_returns_not_primary_for_query_invocations() {
        // `rustc -vV` is a version query, not a primary compilation
        let parsed = RustcCompiler::new().parse(&s(&["rustc", "-vV"])).unwrap();
        let reasons = RustcCompiler::new().refuse_reasons(&parsed);
        assert!(matches!(reasons.as_slice(), [RefuseReason::NotPrimary]));
    }

    #[test]
    fn refuse_reasons_returns_not_primary_for_source_bearing_print_query() {
        // substrate-wasm-builder probes the wasm artifact name with a real
        // crate/source pair plus `--print=file-names`. It is still a query: rustc
        // prints the name and deliberately emits no dep-info or compile output.
        for print in [
            ["--print", "file-names"].as_slice(),
            ["--print=file-names"].as_slice(),
        ] {
            let mut argv = s(&[
                "rustc",
                "src/lib.rs",
                "--crate-name",
                "dummy_crate",
                "--crate-type",
                "rlib",
            ]);
            argv.extend(print.iter().map(|arg| (*arg).to_string()));
            let parsed = RustcCompiler::new().parse(&argv).unwrap();
            assert!(
                parsed.residual_args.is_empty(),
                "query value leaked into residual args: {print:?} -> {:?}",
                parsed.residual_args
            );
            let reasons = RustcCompiler::new().refuse_reasons(&parsed);
            assert!(
                matches!(reasons.as_slice(), [RefuseReason::NotPrimary]),
                "source-bearing print query was treated as a compile: {print:?} -> {reasons:?}"
            );
        }
    }

    #[test]
    fn refuse_reasons_returns_not_primary_for_source_bearing_info_query() {
        for query in ["-V", "--version", "-h", "--help", "-vV"] {
            let parsed = RustcCompiler::new()
                .parse(&s(&[
                    "rustc",
                    "src/lib.rs",
                    "--crate-name",
                    "dummy_crate",
                    query,
                ]))
                .unwrap();
            let reasons = RustcCompiler::new().refuse_reasons(&parsed);
            assert!(
                matches!(reasons.as_slice(), [RefuseReason::NotPrimary]),
                "source-bearing info query was treated as a compile: {query} -> {reasons:?}"
            );
        }
    }

    #[test]
    fn refuse_reasons_empty_for_primary_compilation() {
        let parsed = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "src/lib.rs",
                "--crate-name",
                "foo",
                "--crate-type",
                "lib",
            ]))
            .unwrap();
        assert!(parsed.is_primary);
        let reasons = RustcCompiler::new().refuse_reasons(&parsed);
        assert!(reasons.is_empty());
    }

    #[test]
    fn refuse_reasons_accepts_expanded_response_file() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("lib.rs");
        std::fs::write(&source, "pub fn answer() -> u32 { 42 }\n").unwrap();
        let response = dir.path().join("rustc.args");
        std::fs::write(
            &response,
            format!(
                "--crate-name\nfoo\n{}\n--crate-type\nlib\n",
                source.display()
            ),
        )
        .unwrap();

        let parsed = RustcCompiler::new()
            .parse(&["rustc".to_string(), format!("@{}", response.display())])
            .unwrap();
        assert!(parsed.is_primary);
        let reasons = RustcCompiler::new().refuse_reasons(&parsed);
        assert!(reasons.is_empty(), "unexpected refusal: {reasons:?}");
    }

    #[test]
    fn refuse_reasons_refuses_unreadable_response_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.args");
        let parsed = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--crate-name",
                "foo",
                "src/lib.rs",
                &format!("@{}", missing.display()),
            ]))
            .unwrap();
        let reasons = RustcCompiler::new().refuse_reasons(&parsed);
        assert!(
            reasons.iter().any(|r| matches!(
                r,
                RefuseReason::Unsupported(d) if d.contains("response file")
            )),
            "expected a response-file refusal, got {reasons:?}"
        );
    }

    #[test]
    fn refuse_reasons_refuses_explicit_emit_destinations_but_allows_defaults() {
        let compiler = RustcCompiler::new();
        for kind in [
            "metadata", "link", "obj", "dep-info", "asm", "llvm-ir", "llvm-bc", "mir",
        ] {
            for separated in [false, true] {
                let mut args = s(&["rustc", "src/lib.rs", "--crate-name", "foo"]);
                let emit = format!("metadata,{kind}=custom/artifact");
                if separated {
                    args.extend(s(&["--emit", &emit]));
                } else {
                    args.push(format!("--emit={emit}"));
                }
                let parsed = compiler.parse(&args).unwrap();
                let reasons = compiler.refuse_reasons(&parsed);
                assert!(
                    reasons.iter().any(|reason| matches!(reason,
                        RefuseReason::Unsupported(detail) if detail.contains("explicit --emit")
                    )),
                    "{kind} {separated}: {reasons:?}"
                );
            }
        }
        let empty = compiler
            .parse(&s(&[
                "rustc",
                "src/lib.rs",
                "--crate-name",
                "foo",
                "--emit=metadata=",
            ]))
            .unwrap();
        assert!(
            compiler
                .refuse_reasons(&empty)
                .iter()
                .any(|reason| matches!(reason,
                    RefuseReason::Unsupported(detail) if detail.contains("explicit --emit")
                ))
        );
        let parsed = compiler
            .parse(&s(&[
                "rustc",
                "src/lib.rs",
                "--crate-name",
                "foo",
                "--emit=metadata,link",
            ]))
            .unwrap();
        assert!(compiler.refuse_reasons(&parsed).is_empty());
    }

    #[test]
    fn explicit_emit_destinations_follow_the_invocation_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let env = crate::invocation::InvocationEnv::from_parts(
            std::iter::empty::<(&str, &str)>(),
            Some(dir.path().to_path_buf()),
            None,
            dir.path().to_path_buf(),
        );
        let compiler = RustcCompiler::new_for(&env);
        let response = dir.path().join("rustc.args");
        for (emit, explicit) in [("metadata=custom.rmeta", true), ("metadata,link", false)] {
            std::fs::write(
                &response,
                format!("lib.rs\n--crate-name=fixture\n--crate-type=rlib\n--emit={emit}\n"),
            )
            .unwrap();
            let parsed = compiler.parse(&s(&["rustc", "@rustc.args"])).unwrap();
            assert_eq!(parsed.explicit_emit_output, explicit);
            assert_eq!(parsed.invocation_env().cwd(), Some(dir.path()));
            assert_eq!(
                compiler
                    .refuse_reasons(&parsed)
                    .iter()
                    .any(|reason| matches!(reason,
                        RefuseReason::Unsupported(detail) if detail.contains("explicit --emit")
                    )),
                explicit,
            );
        }
    }

    #[test]
    fn refuse_reasons_refuses_unpretty_source_dump() {
        // `--unpretty` / `--pretty` / `-Z unpretty=…` make rustc emit source to
        // stdout instead of artifacts. None of these are folded into the key, so
        // a warm cache would replay the wrong (artifact) output. Must pass through.
        for args in [
            vec![
                "rustc",
                "--crate-name",
                "foo",
                "src/lib.rs",
                "--unpretty=expanded",
            ],
            vec![
                "rustc",
                "--crate-name",
                "foo",
                "src/lib.rs",
                "--pretty",
                "normal",
            ],
            vec![
                "rustc",
                "--crate-name",
                "foo",
                "src/lib.rs",
                "-Z",
                "unpretty=hir",
            ],
        ] {
            let parsed = RustcCompiler::new().parse(&s(&args)).unwrap();
            let reasons = RustcCompiler::new().refuse_reasons(&parsed);
            assert!(
                reasons.iter().any(|r| matches!(
                    r,
                    RefuseReason::Unsupported(d) if d.contains("unpretty")
                )),
                "expected an unpretty refusal for {args:?}, got {reasons:?}"
            );
        }
    }

    #[test]
    fn refuse_reasons_identifies_build_script_probe() {
        let parsed = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--edition=2018",
                "--crate-name=thiserror",
                "--crate-type=lib",
                "--emit=dep-info,metadata",
                "--out-dir",
                "/work/proj/target/release/build/thiserror-abc/out/probe",
                "build/probe.rs",
            ]))
            .unwrap();

        let reasons = rustc_refuse_reasons(
            &parsed,
            Some(std::path::Path::new(
                "/work/proj/target/release/build/thiserror-abc/out",
            )),
        );
        assert_eq!(reasons.len(), 1);
        assert_eq!(
            reasons[0].description(),
            "rustc build-script probe — not yet"
        );
    }

    fn lib_args() -> RustcArgs {
        RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "src/lib.rs",
                "--crate-name",
                "foo",
                "--crate-type",
                "lib",
            ]))
            .unwrap()
    }

    fn bin_args() -> RustcArgs {
        RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "src/main.rs",
                "--crate-name",
                "foo",
                "--crate-type",
                "bin",
            ]))
            .unwrap()
    }

    #[test]
    fn classify_output_recognizes_rust_library_artifacts() {
        let c = RustcCompiler::new();
        let args = lib_args();
        assert_eq!(
            c.classify_output(&args, "libfoo-abc123.rlib"),
            ArtifactKind::Library
        );
        assert_eq!(
            c.classify_output(&args, "libfoo-abc123.rmeta"),
            ArtifactKind::Metadata
        );
        assert_eq!(
            c.classify_output(&args, "foo-abc123.d"),
            ArtifactKind::DepInfo
        );
    }

    #[test]
    fn classify_output_recognizes_object_files_including_rcgu() {
        // Regression guard: `.rcgu.o` files must classify as Object so the
        // restore loop never sends them to codesign (kache-fork bug 572f321).
        let c = RustcCompiler::new();
        let args = bin_args();
        assert_eq!(
            c.classify_output(&args, "foo-abc.123.rcgu.o"),
            ArtifactKind::Object
        );
        assert_eq!(c.classify_output(&args, "foo.o"), ArtifactKind::Object);
    }

    #[test]
    fn classify_output_recognizes_dynamic_libraries_per_platform() {
        let c = RustcCompiler::new();
        let args = lib_args();
        assert_eq!(
            c.classify_output(&args, "libfoo.dylib"),
            ArtifactKind::DynamicLibrary
        );
        assert_eq!(
            c.classify_output(&args, "libfoo.so"),
            ArtifactKind::DynamicLibrary
        );
        assert_eq!(
            c.classify_output(&args, "foo.dll"),
            ArtifactKind::DynamicLibrary
        );
    }

    #[test]
    fn classify_output_recognizes_debug_sidecars() {
        let c = RustcCompiler::new();
        let args = bin_args();
        assert_eq!(
            c.classify_output(&args, "foo-abc.dwo"),
            ArtifactKind::DebugSidecar
        );
        assert_eq!(
            c.classify_output(&args, "foo.pdb"),
            ArtifactKind::DebugSidecar
        );
    }

    #[test]
    fn classify_output_treats_extensionless_bin_outputs_as_executable() {
        // A bin crate emits a no-extension file (`my_bin-abc123`); the
        // classifier needs invocation context to recognize it.
        let c = RustcCompiler::new();
        let args = bin_args();
        assert_eq!(
            c.classify_output(&args, "foo-abc123"),
            ArtifactKind::Executable
        );
        assert_eq!(
            c.classify_output(&args, "foo.exe"),
            ArtifactKind::Executable
        );
    }

    #[test]
    fn classify_output_falls_back_to_other_for_unrecognized_in_lib_build() {
        // Same extensionless name in a lib build: no executable context, so
        // we don't blindly call it Executable. Other("...") makes the
        // wrapper take the safe default (Hardlink, no post-processing).
        let c = RustcCompiler::new();
        let args = lib_args();
        match c.classify_output(&args, "mystery-file") {
            ArtifactKind::Other(_) => {}
            other => panic!("expected Other, got {other:?}"),
        }
    }

    #[test]
    fn classify_crate_type_maps_known_rustc_types() {
        // Single source of truth for crate-type → artifact kind. Any
        // predicate in the codebase that asks "does this build produce
        // something the OS loads at runtime?" derives its answer from this
        // mapping (via `link_strategy() == Copy`). Locking the contract.
        assert_eq!(classify_crate_type("bin"), ArtifactKind::Executable);
        assert_eq!(classify_crate_type("dylib"), ArtifactKind::DynamicLibrary);
        assert_eq!(classify_crate_type("cdylib"), ArtifactKind::DynamicLibrary);
        assert_eq!(
            classify_crate_type("proc-macro"),
            ArtifactKind::DynamicLibrary
        );
        assert_eq!(classify_crate_type("lib"), ArtifactKind::Library);
        assert_eq!(classify_crate_type("rlib"), ArtifactKind::Library);
        // staticlib produces .a — a static library, NOT loaded by the OS.
        assert_eq!(classify_crate_type("staticlib"), ArtifactKind::Library);
        // Unknown crate-types fall back to Other, which has Hardlink
        // strategy and is_executable_output() returns false. Conservative
        // default for new rustc crate-types we haven't accounted for yet.
        match classify_crate_type("future-rustc-type-2030") {
            ArtifactKind::Other(_) => {}
            other => panic!("expected Other, got {other:?}"),
        }
    }

    #[test]
    fn crate_type_produces_metadata_splits_rmeta_emitters() {
        // Measured against rustc 1.97: `--emit=metadata` writes a real `.rmeta`
        // for these, so an empty one means a truncated write (#624).
        for ct in ["lib", "rlib", "dylib", "proc-macro"] {
            assert!(crate_type_produces_metadata(ct), "{ct} emits metadata");
        }
        // These create the `.rmeta` cargo expects but leave it zero bytes.
        for ct in ["bin", "cdylib", "staticlib"] {
            assert!(!crate_type_produces_metadata(ct), "{ct} emits no metadata");
        }
        // Unknown crate-type: keep the zero-byte corruption guard.
        assert!(crate_type_produces_metadata("future-rustc-type-2030"));
    }

    #[test]
    fn classify_crate_type_link_strategy_matches_is_executable_output() {
        // Regression guard for the centralization: every crate-type in the
        // is_executable_output set (bin/dylib/cdylib/proc-macro/+test) maps
        // to a kind whose link_strategy is Copy; everything else maps to
        // Hardlink. Adding a new crate-type to classify_crate_type
        // automatically threads through is_executable_output and every
        // caller of it.
        use crate::link::LinkStrategy;
        let executable_types = ["bin", "dylib", "cdylib", "proc-macro"];
        for t in executable_types {
            assert_eq!(
                classify_crate_type(t).link_strategy(),
                LinkStrategy::Copy,
                "{t} should be Copy strategy"
            );
        }
        let library_types = ["lib", "rlib", "staticlib"];
        for t in library_types {
            assert_eq!(
                classify_crate_type(t).link_strategy(),
                LinkStrategy::Hardlink,
                "{t} should be Hardlink strategy"
            );
        }
    }

    fn linked_wasm(target: &str, extra: &[&str]) -> RustcArgs {
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "widget".to_string(),
            "--crate-type".to_string(),
            "bin".to_string(),
            "--emit".to_string(),
            "link".to_string(),
            "--target".to_string(),
            target.to_string(),
            "src/main.rs".to_string(),
        ];
        argv.extend(extra.iter().map(|s| s.to_string()));
        RustcCompiler::new().parse(&argv).unwrap()
    }

    #[test]
    fn refuse_reasons_admits_native_host_bins() {
        let parsed = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--crate-name",
                "app",
                "--crate-type",
                "bin",
                "--emit",
                "link",
                "--target",
                "x86_64-unknown-linux-gnu",
                "src/main.rs",
            ]))
            .unwrap();
        assert!(
            RustcCompiler::new().refuse_reasons(&parsed).is_empty(),
            "a native GNU bin is not a WASM link: {:?}",
            RustcCompiler::new().refuse_reasons(&parsed)
        );
    }

    #[test]
    fn refuse_reasons_treats_path_only_wasm_target_as_custom_spec() {
        let parsed = linked_wasm("/tmp/wasm32-unknown-unknown", &[]);
        let reasons = RustcCompiler::new().refuse_reasons(&parsed);
        assert!(
            reasons.iter().any(|r| matches!(
                r,
                RefuseReason::Unsupported(d) if d.contains("custom target spec")
            )),
            "a path-shaped wasm target must pass through, got {reasons:?}"
        );
    }

    #[test]
    fn custom_target_specs_accept_each_supported_path_shape() {
        assert!(is_custom_target_spec("specs/wasm32-custom"));
        assert!(is_custom_target_spec(r"specs\wasm32-custom"));
        assert!(is_custom_target_spec("wasm32-custom.json"));
        assert!(!is_custom_target_spec("wasm32-unknown-unknown"));
    }

    #[test]
    fn refuse_reasons_admits_compiler_bundled_wasm_links() {
        for target in COMPILER_BUNDLED_WASM_TARGETS {
            let parsed = linked_wasm(target, &[]);
            let reasons = RustcCompiler::new().refuse_reasons(&parsed);
            assert!(
                reasons.is_empty(),
                "{target} should use rustc's bundled linker, got {reasons:?}"
            );
        }

        let yes = linked_wasm("wasm32-wasip1", &["-Clink-self-contained=yes"]);
        assert!(RustcCompiler::new().refuse_reasons(&yes).is_empty());
    }

    #[test]
    fn refuse_reasons_passthroughs_external_wasm_toolchains() {
        for target in ["wasm32-unknown-emscripten", "wasm32-wali-linux-musl"] {
            let parsed = linked_wasm(target, &[]);
            let reasons = RustcCompiler::new().refuse_reasons(&parsed);
            assert!(
                reasons.iter().any(|r| matches!(
                    r,
                    RefuseReason::Unsupported(d) if d.contains("external toolchain")
                )),
                "{target} should pass through, got {reasons:?}"
            );
        }

        let custom = linked_wasm("/tmp/wasm32-unknown-unknown.json", &[]);
        let reasons = RustcCompiler::new().refuse_reasons(&custom);
        assert!(
            reasons.iter().any(|r| matches!(
                r,
                RefuseReason::Unsupported(d) if d.contains("custom target spec")
            )),
            "custom wasm spec should pass through, got {reasons:?}"
        );

        let disabled = linked_wasm("wasm32-unknown-unknown", &["-Clink-self-contained=no"]);
        let reasons = RustcCompiler::new().refuse_reasons(&disabled);
        assert!(
            reasons.iter().any(|r| matches!(
                r,
                RefuseReason::Unsupported(d) if d.contains("link-self-contained")
            )),
            "link-self-contained=no should pass through, got {reasons:?}"
        );
    }

    #[test]
    fn refuse_reasons_does_not_refuse_wasm_rlibs() {
        let parsed = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--crate-name",
                "widget",
                "--crate-type",
                "rlib",
                "--target",
                "wasm32-unknown-emscripten",
                "src/lib.rs",
            ]))
            .unwrap();
        assert!(RustcCompiler::new().refuse_reasons(&parsed).is_empty());
    }

    fn debug_bin_args(out_dir: &Path, extra: &[&str]) -> (RustcArgs, Vec<String>) {
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "foo".to_string(),
            "--crate-type".to_string(),
            "bin".to_string(),
            "-g".to_string(),
            "--out-dir".to_string(),
            out_dir.display().to_string(),
            "src/main.rs".to_string(),
        ];
        argv.extend(extra.iter().map(|s| s.to_string()));
        let parsed = RustcCompiler::new().parse(&argv).unwrap();
        (parsed, argv)
    }

    /// The link-time `-oso_prefix` and the store-time dsymutil cwd must agree,
    /// or every OSO path resolves against the wrong directory and the cached
    /// dSYM comes out empty (kunobi-ninja/kache#1161). Links with the flag
    /// kache actually injects, in each of Cargo's output layouts, with a
    /// dependency object in `deps/` standing in for an rlib member.
    #[test]
    fn macos_dsymutil_resolves_objects_under_the_injected_oso_prefix() {
        use std::process::Command;
        if std::env::consts::OS != "macos" {
            return;
        }
        let cc = |args: &[&std::ffi::OsStr]| {
            let status = Command::new("cc").args(args).status().unwrap();
            assert!(status.success(), "cc {args:?} failed");
        };
        let compile = |dir: &Path, name: &str, body: &str| {
            let source = dir.join(format!("{name}.c"));
            let object = dir.join(format!("{name}.o"));
            std::fs::write(&source, body).unwrap();
            cc(&[
                "-g".as_ref(),
                "-c".as_ref(),
                source.as_os_str(),
                "-o".as_ref(),
                object.as_os_str(),
            ]);
            object
        };

        for layout in ["deps", "examples", "build/foo-0123456789abcdef"] {
            let dir = tempfile::tempdir().unwrap();
            let profile = dir.path().canonicalize().unwrap().join("target/debug");
            let deps = profile.join("deps");
            let out_dir = profile.join(layout);
            std::fs::create_dir_all(&deps).unwrap();
            std::fs::create_dir_all(&out_dir).unwrap();
            let dep = compile(&deps, "depfn", "int depfn(void) { return 1; }\n");
            let main = compile(
                &out_dir,
                "mainfn",
                "int depfn(void);\nint main(void) { return depfn(); }\n",
            );

            let (parsed, argv) = debug_bin_args(&out_dir, &[]);
            let flag = macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).unwrap();
            let link_arg = flag.strip_prefix("-Clink-arg=").unwrap();
            let binary = out_dir.join("foo");
            cc(&[
                main.as_os_str(),
                dep.as_os_str(),
                link_arg.as_ref(),
                "-o".as_ref(),
                binary.as_os_str(),
            ]);

            let bundle = out_dir.join("foo.dSYM");
            let output = super::super::platform::debug_bundle_command_for(
                &binary,
                &bundle,
                &crate::invocation::InvocationEnv::capture(),
            )
            .unwrap()
            .output()
            .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{layout}: {stderr}");
            assert!(
                !stderr.contains("unable to open object file"),
                "{layout}: dsymutil ran outside the OSO prefix root: {stderr}"
            );
            let dump = Command::new("dwarfdump")
                .arg("--debug-info")
                .arg(&bundle)
                .output()
                .unwrap();
            let info = String::from_utf8_lossy(&dump.stdout);
            for unit in ["mainfn.c", "depfn.c"] {
                assert!(info.contains(unit), "{layout}: dSYM lacks {unit}: {info}");
            }
        }
    }

    #[test]
    fn oso_prefix_is_injected_for_cached_macos_debug_links() {
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("target/debug");
        let out_dir = profile.join("deps");
        std::fs::create_dir_all(&out_dir).unwrap();

        let expected = |root: &Path| format!("-Clink-arg=-Wl,-oso_prefix,{}/", root.display());
        let (parsed, argv) = debug_bin_args(&out_dir, &[]);
        let flag = macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).unwrap();
        assert_eq!(flag, expected(&profile));

        // An example links `<profile>/examples/demo` against rlibs in
        // `<profile>/deps`, a sibling: only the profile directory strips both
        // (kunobi-ninja/kache#1010).
        let examples = profile.join("examples");
        std::fs::create_dir_all(&examples).unwrap();
        let (parsed, argv) = debug_bin_args(&examples, &[]);
        assert_eq!(
            macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).unwrap(),
            expected(&profile),
            "an example strips the same root as a binary"
        );

        // Cross builds put the profile under the triple.
        let cross_profile = dir.path().join("target/aarch64-apple-darwin/debug");
        let cross_out = cross_profile.join("examples");
        std::fs::create_dir_all(&cross_out).unwrap();
        let (parsed, argv) = debug_bin_args(&cross_out, &["--target", "aarch64-apple-darwin"]);
        assert_eq!(
            macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).unwrap(),
            expected(&cross_profile)
        );

        // A build script's own directory is two levels below the profile.
        let build_out = profile.join("build/pkg-abc123");
        std::fs::create_dir_all(&build_out).unwrap();
        let (parsed, argv) = debug_bin_args(&build_out, &[]);
        assert_eq!(
            macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).unwrap(),
            expected(&profile)
        );

        // Nothing below the profile directory: its own path is already the
        // root, and widening further would reach outside the build.
        let (parsed, argv) = debug_bin_args(&profile, &[]);
        assert_eq!(
            macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).unwrap(),
            expected(&profile)
        );
        assert_eq!(cargo_profile_dir(&profile), None);
        // Only two levels are examined, so a checkout that lives under a
        // directory named `deps` keeps its own output directory.
        let sneaky = dir.path().join("deps/proj/target/debug");
        std::fs::create_dir_all(&sneaky).unwrap();
        assert_eq!(cargo_profile_dir(&sneaky), None);
        assert_eq!(
            cargo_profile_dir(Path::new("/deps")),
            Some(PathBuf::from("/")),
            "a profile directory at the root still yields a root prefix"
        );
        assert_eq!(
            cargo_profile_dir(Path::new("relative/deps")),
            Some(PathBuf::from("relative"))
        );
        let (parsed, argv) = debug_bin_args(Path::new("relative/deps"), &[]);
        assert!(
            macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Cache).is_none(),
            "a relative output directory cannot anchor a prefix"
        );

        let already = debug_bin_args(&out_dir, &["-Clink-arg=-Wl,-oso_prefix,/elsewhere/"]);
        assert!(macos_oso_prefix_flag_inner(&already.0, &already.1, LinkLane::Cache).is_none());

        let wasm = debug_bin_args(&out_dir, &["--target", "wasm32-unknown-unknown"]);
        assert!(macos_oso_prefix_flag_inner(&wasm.0, &wasm.1, LinkLane::Cache).is_none());

        let release = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--crate-name",
                "foo",
                "--crate-type",
                "bin",
                "--out-dir",
                out_dir.to_str().unwrap(),
                "src/main.rs",
            ]))
            .unwrap();
        assert_eq!(
            macos_oso_prefix_flag_inner(&release, &release.all_args, LinkLane::Cache),
            Some(expected(&profile)),
            "a link without Rust debuginfo can still carry native DWARF from rlibs"
        );
        assert_eq!(
            oso_prefix_root_for_key_inner(&release),
            Some(profile.clone()),
            "so its key treats archives under the profile as prefixed"
        );

        let library = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--crate-name",
                "foo",
                "--crate-type",
                "rlib",
                "-g",
                "--out-dir",
                out_dir.to_str().unwrap(),
                "src/lib.rs",
            ]))
            .unwrap();
        assert!(
            macos_oso_prefix_flag_inner(&library, &library.all_args, LinkLane::Cache).is_none(),
            "non-executable outputs must not receive oso_prefix"
        );

        let metadata_only = RustcCompiler::new()
            .parse(&s(&[
                "rustc",
                "--crate-name",
                "foo",
                "--crate-type",
                "bin",
                "-g",
                "--emit",
                "metadata",
                "--out-dir",
                out_dir.to_str().unwrap(),
                "src/main.rs",
            ]))
            .unwrap();
        assert!(
            macos_oso_prefix_flag_inner(&metadata_only, &metadata_only.all_args, LinkLane::Cache)
                .is_none(),
            "non-link outputs must not receive oso_prefix"
        );

        let relative = debug_bin_args(Path::new("target/debug/deps"), &[]);
        assert!(macos_oso_prefix_flag_inner(&relative.0, &relative.1, LinkLane::Cache).is_none());

        let (parsed, argv) = debug_bin_args(&out_dir, &[]);
        assert!(
            macos_oso_prefix_flag_inner(&parsed, &argv, LinkLane::Passthrough).is_none(),
            "passthrough must not rewrite the link"
        );
    }

    /// An adaptive output is never stored, so a test or binary keeps the absolute `N_OSO` paths
    /// that a backtrace resolves from the package directory.
    /// Every other executable output keeps the prefix on that lane; a proc macro's or dylib's dependents hash its bytes.
    #[test]
    fn only_an_adaptive_test_or_binary_links_without_the_oso_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("target/debug");
        let out_dir = profile.join("deps");
        std::fs::create_dir_all(&out_dir).unwrap();
        let prefixed = Some(format!("-Clink-arg=-Wl,-oso_prefix,{}/", profile.display()));
        let link = |kind: &[&str]| {
            let mut argv = vec!["rustc", "--crate-name", "foo"];
            argv.extend_from_slice(kind);
            argv.extend_from_slice(&["-g", "--out-dir", out_dir.to_str().unwrap(), "src/lib.rs"]);
            RustcCompiler::new().parse(&s(&argv)).unwrap()
        };

        // The last field says whether the adaptive lane keeps the prefix.
        let outputs: [(&str, &[&str], bool); 5] = [
            ("bin", &["--crate-type", "bin"], false),
            ("test harness", &["--test"], false),
            ("proc-macro", &["--crate-type", "proc-macro"], true),
            ("dylib", &["--crate-type", "dylib"], true),
            ("cdylib", &["--crate-type", "cdylib"], true),
        ];
        for (name, kind, adaptive_keeps_prefix) in outputs {
            let parsed = link(kind);
            let flag = |lane| macos_oso_prefix_flag_inner(&parsed, &parsed.all_args, lane);
            assert_eq!(flag(LinkLane::Cache), prefixed, "a cached {name}");
            let adaptive = if adaptive_keeps_prefix {
                prefixed.clone()
            } else {
                None
            };
            assert_eq!(flag(LinkLane::Adaptive), adaptive, "an adaptive {name}");
            assert_eq!(flag(LinkLane::Passthrough), None, "a passthrough {name}");
        }

        let proc_macro = link(&["--crate-type", "proc-macro"]);
        assert_eq!(
            macos_install_name_flag_inner(&proc_macro, &proc_macro.all_args, LinkLane::Adaptive)
                .as_deref(),
            Some("-Clink-arg=-Wl,-install_name,@rpath/libfoo.dylib"),
            "an adaptive proc macro keeps its checkout-independent install name"
        );
    }

    /// The key reads the root only where kache injects the prefix: a debug
    /// link without a prefix of the caller's own.
    #[test]
    fn oso_prefix_root_for_key_follows_the_injected_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let profile = dir.path().join("target/debug");
        let out_dir = profile.join("deps");
        std::fs::create_dir_all(&out_dir).unwrap();

        let (parsed, _) = debug_bin_args(&out_dir, &[]);
        assert_eq!(
            oso_prefix_root_for_key_inner(&parsed),
            Some(profile.clone())
        );
        let host_root = cfg!(target_os = "macos").then_some(profile);
        assert_eq!(oso_prefix_root_for_key(&parsed), host_root);

        let (user_prefix, _) =
            debug_bin_args(&out_dir, &["-Clink-arg=-Wl,-oso_prefix,/elsewhere/"]);
        assert_eq!(oso_prefix_root_for_key_inner(&user_prefix), None);
    }

    /// Through the trait, the key reads this process's environment and
    /// working directory.
    #[test]
    fn the_trait_key_reads_this_process() {
        let _lock = crate::test_support::process_state_test_lock();
        if std::process::Command::new("rustc")
            .arg("--version")
            .output()
            .is_err()
        {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("lib.rs");
        std::fs::write(&source, "pub fn f() {}\n").unwrap();
        let parsed = RustcArgs::parse(&s(&[
            "rustc",
            "--crate-name",
            "k",
            source.to_str().unwrap(),
            "--emit=dep-info,metadata",
        ]))
        .unwrap();
        let file_hasher = crate::cache_key::FileHasher::new();
        let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
        let ctx = KeyCtx {
            invocation_env: &crate::invocation::InvocationEnv::capture(),
            file_hasher: &file_hasher,
            path_normalizer: &path_normalizer,
            cache_dir: dir.path(),
            key_salt: None,
            key_env_vars: &[],
            extra_inputs_digest: None,
            build_script_inputs_digest: None,
        };
        let compiler = RustcCompiler::new();
        let env = KeyEnv::capture();
        let plain =
            crate::cache_key::compute_cache_key(&parsed, &file_hasher, &path_normalizer, &env)
                .unwrap();
        assert_eq!(compiler.cache_key_in(&parsed, &ctx, &env).0.unwrap(), plain);
        assert_eq!(compiler.cache_key(&parsed, &ctx).unwrap(), plain);
        let salted = KeyCtx {
            key_salt: Some("salt"),
            ..ctx
        };
        assert_ne!(
            compiler.cache_key_in(&parsed, &salted, &env).0.unwrap(),
            plain
        );
    }

    /// The declared inputs fold after the extra inputs under their own
    /// label, and a unit without them keeps its key byte for byte.
    #[test]
    fn finish_key_folds_build_script_inputs_under_their_own_label() {
        let parsed = RustcArgs::parse(&s(&["rustc", "--crate-name", "k", "lib.rs"])).unwrap();
        let file_hasher = crate::cache_key::FileHasher::new();
        let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
        let base = KeyCtx {
            invocation_env: &crate::invocation::InvocationEnv::capture(),
            file_hasher: &file_hasher,
            path_normalizer: &path_normalizer,
            cache_dir: std::path::Path::new("/cache"),
            key_salt: None,
            key_env_vars: &[],
            extra_inputs_digest: None,
            build_script_inputs_digest: None,
        };
        let key = "0".repeat(64);
        assert_eq!(finish_key(&parsed, &base, key.clone()), key);
        let declared = KeyCtx {
            build_script_inputs_digest: Some("d1"),
            ..base
        };
        let folded = finish_key(&parsed, &declared, key.clone());
        assert_eq!(
            folded,
            crate::cache_key::fold_labeled(key.clone(), "build_script_inputs", "d1")
        );
        let extra = KeyCtx {
            extra_inputs_digest: Some("d1"),
            ..base
        };
        assert_ne!(folded, finish_key(&parsed, &extra, key.clone()));
        let both = KeyCtx {
            extra_inputs_digest: Some("e1"),
            build_script_inputs_digest: Some("d1"),
            ..base
        };
        assert_eq!(
            finish_key(&parsed, &both, key.clone()),
            crate::cache_key::fold_labeled(
                crate::cache_key::fold_labeled(key, "extra_inputs", "e1"),
                "build_script_inputs",
                "d1"
            )
        );
    }

    /// `kache explain` sees the declared inputs as their own key group.
    #[test]
    fn the_declared_inputs_are_a_key_group() {
        let _lock = crate::test_support::process_state_test_lock();
        if std::process::Command::new("rustc")
            .arg("--version")
            .output()
            .is_err()
        {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("lib.rs");
        std::fs::write(&source, "pub fn f() {}\n").unwrap();
        let parsed = RustcArgs::parse(&s(&[
            "rustc",
            "--crate-name",
            "k",
            source.to_str().unwrap(),
            "--emit=dep-info,metadata",
        ]))
        .unwrap();
        let file_hasher = crate::cache_key::FileHasher::new();
        let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
        let ctx = KeyCtx {
            invocation_env: &crate::invocation::InvocationEnv::capture(),
            file_hasher: &file_hasher,
            path_normalizer: &path_normalizer,
            cache_dir: dir.path(),
            key_salt: None,
            key_env_vars: &[],
            extra_inputs_digest: None,
            build_script_inputs_digest: None,
        };
        let env = KeyEnv::capture();
        let compiler = RustcCompiler::new();
        let (plain, outputs) = compiler.cache_key_in(&parsed, &ctx, &env);
        let fields = outputs.fields.expect("the whole key was hashed");
        assert!(!fields.contains_key("build_script_inputs"));
        let digest = "0123456789abcdef0123456789abcdef";
        let declared = KeyCtx {
            build_script_inputs_digest: Some(digest),
            ..ctx
        };
        let (key, outputs) = compiler.cache_key_in(&parsed, &declared, &env);
        let declared_fields = outputs.fields.expect("the whole key was hashed");
        assert_eq!(
            declared_fields
                .get("build_script_inputs")
                .map(String::as_str),
            Some("0123456789abcdef")
        );
        assert_ne!(key.unwrap(), plain.unwrap());
        let mut others = declared_fields.clone();
        others.remove("build_script_inputs");
        assert_eq!(others, fields, "no other group moves");
    }
}
