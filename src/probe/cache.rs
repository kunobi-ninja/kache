//! On-disk content-addressed store for compiler probe results.
//!
//! Each [`ResolvedConfig`] is one small JSON file under
//! `<cache_dir>/probes/<key>.json`. The key is the compiler binary's
//! identity (see [`probe_key_for`]); writes are atomic (temp file +
//! rename) so concurrent `make -j` processes never observe a partial
//! file — a late writer simply wins.

use super::resolve::DriverIdentity;
use super::{PROBE_SCHEMA_VERSION, ProbeRequest, ResolvedConfig};
use crate::invocation::InvocationEnv;
use std::fs::Metadata;
use std::io::Write;
use std::path::{Path, PathBuf};

/// Subdirectory of the kache cache dir that holds probe records.
const PROBE_SUBDIR: &str = "probes";

/// Content-addressed key for a probe, or `None` if the compiler cannot
/// be resolved / stat'd (the caller then probes uncached).
///
/// The key binds the record to the exact compiler binary: its resolved
/// absolute path plus a `stat` fingerprint. `ctime` sits alongside
/// `mtime` on purpose — a `cp -p` or restore-from-backup swap can
/// preserve `mtime` but always bumps `ctime`, so the pair catches a
/// compiler change `mtime` alone would miss. Deriving the key is a
/// `stat`, not a process fork.
#[cfg(test)]
pub fn probe_key(prober_id: &str, req: &ProbeRequest<'_>) -> Option<String> {
    probe_key_for(prober_id, req, &InvocationEnv::capture())
}

/// A probe belongs to the client's compiler selection, environment and cwd.
/// Keep the cwd even for absolute compiler paths: a driver wrapper can select
/// tools or read configuration relative to its current directory.
pub(crate) fn probe_key_for(
    prober_id: &str,
    req: &ProbeRequest<'_>,
    env: &InvocationEnv,
) -> Option<String> {
    let resolved = env
        .resolve_program(Path::new(req.compiler))?
        .canonicalize()
        .ok()?;
    probe_key_from_parts(
        prober_id,
        req,
        &resolved,
        env.vars_os().map(fingerprint_env_pair),
        Some(env.cwd()?),
        apple_shim_target(&resolved, env, Path::new(XCODE_SELECT_LINK)).as_deref(),
    )
}

/// Where `xcode-select` records the active developer directory.
const XCODE_SELECT_LINK: &str = "/var/db/xcode_select_link";

/// What an Apple `/usr/bin` compiler would launch, or `None` for any other
/// program.
///
/// Those files only start the tool of the active developer directory. The
/// file stays the same when `xcode-select` picks another one, or when Xcode
/// is updated in place, and a record from before would name the old compiler.
fn apple_shim_target(program: &Path, env: &InvocationEnv, link: &Path) -> Option<String> {
    if !cfg!(any(test, target_os = "macos")) || program.parent() != Some(Path::new("/usr/bin")) {
        return None;
    }
    // `DEVELOPER_DIR` wins over the selection and may name the app bundle.
    // With neither, the default locations are searched.
    let named = env
        .var_os("DEVELOPER_DIR")
        .filter(|dir| !dir.is_empty())
        .and_then(|dir| env.resolve(Path::new(&dir)));
    let roots = match (named, std::fs::read_link(link)) {
        (Some(dir), _) => vec![dir.join("Contents/Developer"), dir],
        (None, Ok(dir)) => vec![dir],
        (None, Err(_)) => vec![
            PathBuf::from("/Applications/Xcode.app/Contents/Developer"),
            PathBuf::from("/Library/Developer/CommandLineTools"),
        ],
    };
    // Xcode keeps clang in its default toolchain, Command Line Tools do not.
    let clangs = roots.iter().flat_map(|root| {
        [
            "Toolchains/XcodeDefault.xctoolchain/usr/bin/clang",
            "usr/bin/clang",
        ]
        .map(|clang| root.join(clang))
    });
    Some(
        clangs
            .map(|clang| {
                let stamp = std::fs::metadata(&clang).map(|meta| compiler_fingerprint(&meta));
                format!("{}\t{}\n", clang.display(), stamp.unwrap_or_default())
            })
            .collect(),
    )
}

/// Schema of a [`VersionRecord`]. A record under another schema is a miss.
const VERSION_MEMO_SCHEMA: u32 = 1;

/// What `<compiler> --version` printed first.
#[derive(serde::Serialize, serde::Deserialize)]
struct VersionRecord {
    schema_version: u32,
    version_line: String,
}

/// Key for the first line of `<compiler> --version`, or `None` when the line
/// has to be asked for.
///
/// A probe is per directory and flag set, and `--version` cost every one of
/// them a second compiler launch. The line is remembered only for a compiler
/// that is the driver itself: clang runs `-cc1` in its own executable, so its
/// `-###` output names the file that was launched, and that file prints the
/// banner and the `--version` line from the same code in any directory. A
/// wrapper script, a launcher such as Apple's `/usr/bin/clang` and gcc name
/// another program there. They get no key, because a wrapper can answer
/// `--version` by directory while it forwards `-###`.
///
/// The banner is in the key, so a driver whose libraries change under the
/// same executable is asked again once it reports another version. `PWD` and
/// `OLDPWD` are left out because the directory is. The name the compiler was
/// run under stays in.
pub(crate) fn version_key_for(
    prober_id: &str,
    compiler: &str,
    driver: &DriverIdentity<'_>,
    env: &InvocationEnv,
) -> Option<String> {
    let resolved = env
        .resolve_program(Path::new(compiler))?
        .canonicalize()
        .ok()?;
    let named = env
        .resolve(Path::new(&driver.program))?
        .canonicalize()
        .ok()?;
    if named != resolved {
        return None;
    }
    let meta = std::fs::metadata(&resolved).ok()?;
    let env_fp = fingerprint_env(
        env.vars_os()
            .map(fingerprint_env_pair)
            .filter(|(name, _)| !names_the_working_directory(name)),
    );

    let mut h = blake3::Hasher::new();
    h.update(b"probe_version_memo:");
    h.update(VERSION_MEMO_SCHEMA.to_string().as_bytes());
    h.update(b"\nprober:");
    h.update(prober_id.as_bytes());
    h.update(b"\ncompiler:");
    h.update(compiler.as_bytes());
    h.update(b"\ncompiler_path:");
    h.update(resolved.to_string_lossy().as_bytes());
    h.update(b"\ncompiler_stat:");
    h.update(compiler_fingerprint(&meta).as_bytes());
    h.update(b"\nenv:");
    h.update(env_fp.as_bytes());
    h.update(b"\nbanner:\n");
    h.update(driver.banner.as_bytes());
    Some(h.finalize().to_hex().to_string())
}

fn names_the_working_directory(name: &str) -> bool {
    matches!(name, "PWD" | "OLDPWD")
}

/// The remembered version line, or `None` when it is absent, unreadable,
/// corrupt or written under another schema.
pub(crate) fn load_version(cache_dir: &Path, key: &str) -> Option<String> {
    let bytes = std::fs::read(version_record_path(cache_dir, key)).ok()?;
    let record: VersionRecord = serde_json::from_slice(&bytes).ok()?;
    (record.schema_version == VERSION_MEMO_SCHEMA).then_some(record.version_line)
}

/// Remember a version line. Best-effort, like [`store`].
pub(crate) fn store_version(cache_dir: &Path, key: &str, version_line: &str) {
    let record = VersionRecord {
        schema_version: VERSION_MEMO_SCHEMA,
        version_line: version_line.to_string(),
    };
    if let Ok(json) = serde_json::to_vec(&record) {
        publish(cache_dir, &version_record_path(cache_dir, key), &json);
    }
}

fn version_record_path(cache_dir: &Path, key: &str) -> PathBuf {
    cache_dir
        .join(PROBE_SUBDIR)
        .join(format!("version-{key}.json"))
}

/// A `vars_os` pair as fingerprint text. Converted here rather than via
/// `std::env::vars()`, which panics if *any* environment variable holds
/// non-UTF-8 — even one the fingerprint would ignore.
fn fingerprint_env_pair(
    (name, value): (std::ffi::OsString, std::ffi::OsString),
) -> (String, String) {
    (fingerprint_text(name), fingerprint_text(value))
}

/// Valid UTF-8 (the only kind the fingerprinted build tools produce)
/// passes through verbatim, so probe keys are unchanged. Non-UTF-8 text
/// becomes a U+FFFD-tagged hex dump of its lossless encoded bytes: unlike
/// `to_string_lossy`, distinct invalid sequences stay distinct and sort
/// deterministically. (A valid value that textually equals such a dump
/// could alias one — accepted: this is a probe memo key, and the worst
/// case of the old behavior was aborting the compile.)
fn fingerprint_text(text: std::ffi::OsString) -> String {
    match text.into_string() {
        Ok(utf8) => utf8,
        Err(os) => {
            use std::fmt::Write as _;
            let mut out = String::from('\u{fffd}');
            for byte in os.as_encoded_bytes() {
                let _ = write!(out, "{byte:02x}");
            }
            out
        }
    }
}

/// Content-addressed key for a probe evaluated against an explicit
/// environment. Split from [`probe_key`] so key stability and variance
/// are testable without racing against concurrent environment mutations.
#[cfg(test)]
pub(crate) fn probe_key_with_env(
    prober_id: &str,
    req: &ProbeRequest<'_>,
    env_vars: impl Iterator<Item = (String, String)>,
) -> Option<String> {
    let resolved = resolve_program(req.compiler)?;
    probe_key_from_parts(prober_id, req, &resolved, env_vars, None, None)
}

fn probe_key_from_parts(
    prober_id: &str,
    req: &ProbeRequest<'_>,
    resolved: &Path,
    env_vars: impl Iterator<Item = (String, String)>,
    cwd: Option<&Path>,
    launches: Option<&str>,
) -> Option<String> {
    let meta = std::fs::metadata(resolved).ok()?;
    let fingerprint = compiler_fingerprint(&meta);
    let env_fp = fingerprint_env(env_vars);

    let mut h = blake3::Hasher::new();
    h.update(b"probe_schema:");
    h.update(PROBE_SCHEMA_VERSION.to_string().as_bytes());
    h.update(b"\nprober:");
    h.update(prober_id.as_bytes());
    h.update(b"\ncompiler_name:");
    h.update(Path::new(req.compiler).file_name()?.as_encoded_bytes());
    h.update(b"\ncompiler_path:");
    h.update(resolved.to_string_lossy().as_bytes());
    h.update(b"\ncompiler_stat:");
    h.update(fingerprint.as_bytes());
    // The resolved-invocation probe (`cc -###`) depends on the compile
    // flags and the environment, so both join the key. Without this a
    // record memoized under one flag set or one `SDKROOT` could be
    // served to a build that used a different one.
    h.update(b"\nkey_args:");
    for arg in req.key_args {
        h.update(arg.as_bytes());
        h.update(b"\x1f");
    }
    h.update(b"\nenv:");
    h.update(env_fp.as_bytes());
    if let Some(cwd) = cwd {
        h.update(b"\ncwd:\n");
        h.update(fingerprint_text(cwd.as_os_str().to_owned()).as_bytes());
    }
    if let Some(launches) = launches {
        h.update(b"\nlaunches:\n");
        h.update(launches.as_bytes());
    }
    Some(h.finalize().to_hex().to_string())
}

/// Test adapter for the family probe's empty-argument request. The family
/// memo also includes the client's selectors: a driver wrapper can change its
/// reported family without its own executable changing.
#[cfg(test)]
pub fn probe_key_isolated(prober_id: &str, program: &str) -> Option<String> {
    probe_key_for(
        prober_id,
        &ProbeRequest {
            compiler: program,
            args: &[],
            key_args: &[],
            per_tu_paths: &[],
            windows_aware: true,
        },
        &InvocationEnv::capture(),
    )
}

/// Hash every `VAR=value` pair in `vars`, sorted for determinism, after
/// dropping the volatile pseudo-variables [`is_volatile_env_name`]
/// rejects.
///
/// `cc -###` inherits this environment, so a change to it (a different
/// `SDKROOT`, `CPATH`, …) can change the resolved invocation. Hashing
/// the whole environment is the conservative choice: an unrelated
/// change at worst forces one extra, cheap re-probe, while a relevant
/// one can never be served a stale record.
fn fingerprint_env(vars: impl Iterator<Item = (String, String)>) -> String {
    let mut vars: Vec<(String, String)> = vars
        .filter(|(k, _)| !is_volatile_env_name(k))
        .map(|(k, v)| {
            let v = fingerprint_env_value(&k, v);
            (k, v)
        })
        .collect();
    vars.sort();
    let mut h = blake3::Hasher::new();
    for (k, v) in vars {
        h.update(k.as_bytes());
        h.update(b"=");
        h.update(v.as_bytes());
        h.update(b"\n");
    }
    h.finalize().to_hex().to_string()
}

/// True for environment-variable names that vary between otherwise
/// identical build invocations or are kache-internal/test environment
/// controls and so must stay out of the probe key.
///
/// This excludes kache-internal variables (`KACHE_*`) which configure kache
/// or tests, as well as Windows' hidden cmd.exe bookkeeping variables whose
/// names begin with `=` (`=C:`, `=ExitCode`, …). `MACH_MAIN_PID` is the
/// process id Firefox's `mach` exports to everything it runs: keyed, every
/// build probed each directory and flag set again.
fn is_volatile_env_name(name: &str) -> bool {
    name.starts_with('=') || name.starts_with("KACHE_") || name == "MACH_MAIN_PID"
}

/// The value a jobserver variable contributes to the key, with the
/// jobserver it names blanked. That name lasts one run at most. The daemon
/// hands every compile it runs new descriptors, so `--jobserver-auth=82,83`
/// became `120,121` on the next file and each compile got its own probe.
/// GNU make 4.4 names a FIFO after its process id (`fifo:/tmp/GmFIFO4242`)
/// and on Windows a semaphore (`gmake_semaphore_4242`), so each build did.
/// Everything else in the value (`-j`, other flags, a jobserver value in
/// no such form) still counts: a GCC specs file can read these variables
/// with `%:getenv`.
fn fingerprint_env_value(name: &str, value: String) -> String {
    if !matches!(name, "CARGO_MAKEFLAGS" | "MAKEFLAGS" | "MFLAGS") {
        return value;
    }
    value
        .split(' ')
        .map(|token| {
            ["--jobserver-auth=", "--jobserver-fds="]
                .iter()
                .find_map(|flag| {
                    let jobserver = token.strip_prefix(flag)?;
                    // Descriptors were written as `fds` before the other
                    // forms were blanked: their records keep their keys.
                    names_one_run_jobserver(jobserver).then(|| format!("{flag}fds"))
                })
                .unwrap_or_else(|| token.to_string())
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Whether a jobserver token's value is a pair of descriptors, a FIFO or a
/// semaphore name, the forms GNU make hands out for one run.
fn names_one_run_jobserver(jobserver: &str) -> bool {
    // Make separates flags with a space. Other blank space means the split
    // above left more than the jobserver in this token.
    if jobserver.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return false;
    }
    if jobserver.starts_with("fifo:") {
        return true;
    }
    let numeric = |fd: &str| !fd.is_empty() && fd.bytes().all(|byte| byte.is_ascii_digit());
    match jobserver.split_once(',') {
        Some((read, write)) => numeric(read) && numeric(write),
        None => !jobserver.is_empty(),
    }
}

/// Load a probe record by key, or `None` on any miss: file absent,
/// unreadable, corrupt, or written under a different schema version.
/// A schema mismatch is deliberately a miss, never a wrong hit.
pub fn load(cache_dir: &Path, key: &str) -> Option<ResolvedConfig> {
    let bytes = std::fs::read(record_path(cache_dir, key)).ok()?;
    let config: ResolvedConfig = serde_json::from_slice(&bytes).ok()?;
    (config.schema_version == PROBE_SCHEMA_VERSION).then_some(config)
}

/// Write a probe record. Best-effort: any failure is swallowed — a
/// missed write just means the next process re-probes.
pub fn store(cache_dir: &Path, key: &str, config: &ResolvedConfig) {
    if let Ok(json) = serde_json::to_vec_pretty(config) {
        publish(cache_dir, &record_path(cache_dir, key), &json);
    }
}

/// Write `json` to `path` under the probe directory. Any failure is swallowed.
fn publish(cache_dir: &Path, path: &Path, json: &[u8]) {
    let dir = cache_dir.join(PROBE_SUBDIR);
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    // Atomic publish: write a temp file in the destination dir, then
    // rename it over the final name. Readers see either the old record
    // or the new one, never a half-written file.
    let Ok(mut tmp) = tempfile::NamedTempFile::new_in(&dir) else {
        return;
    };
    if tmp.write_all(json).is_err() {
        return;
    }
    let _ = tmp.persist(path);
}

fn record_path(cache_dir: &Path, key: &str) -> PathBuf {
    cache_dir.join(PROBE_SUBDIR).join(format!("{key}.json"))
}

/// A `stat` fingerprint of the compiler binary: size and modification
/// time everywhere, plus change-time and inode on Unix. Any of these
/// shifting means "different binary" → different key → re-probe.
fn compiler_fingerprint(meta: &Metadata) -> String {
    let mut parts = vec![format!("len={}", meta.len())];
    if let Ok(mtime) = meta.modified()
        && let Ok(d) = mtime.duration_since(std::time::UNIX_EPOCH)
    {
        parts.push(format!("mtime={}", d.as_nanos()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        parts.push(format!("ctime={}.{}", meta.ctime(), meta.ctime_nsec()));
        parts.push(format!("ino={}", meta.ino()));
    }
    parts.join(",")
}

/// Resolve a program name to an absolute path for stat'ing.
///
/// A name containing a path separator is resolved directly (relative
/// to CWD if relative). A bare name (`cc`, `clang-17`) is searched on
/// `$PATH`, mirroring how the OS resolves it at exec time. Returns
/// `None` if nothing matches.
///
/// On Windows the executable carries a `.exe` suffix the fixture's
/// compiler name (`cc`) omits, so each candidate is tried both as
/// written and with [`EXE_SUFFIX`](std::env::consts::EXE_SUFFIX)
/// appended. Without this the PATH search never matched `cc.exe`, so
/// [`probe_key`] returned `None` and the probe was never memoized —
/// re-running on every build (the #201 warm `probe_runs=1`). No-op on
/// Unix where `EXE_SUFFIX` is empty.
#[cfg(test)]
fn resolve_program(program: &str) -> Option<PathBuf> {
    let p = Path::new(program);
    let has_separator = p.parent().is_some_and(|par| !par.as_os_str().is_empty());
    if has_separator {
        return with_exe_suffix(p.to_path_buf(), std::env::consts::EXE_SUFFIX)
            .into_iter()
            .find_map(|candidate| candidate.canonicalize().ok());
    }
    let path = std::env::var_os("PATH")?;
    let dirs: Vec<PathBuf> = std::env::split_paths(&path).collect();
    find_program_in_dirs(program, &dirs, std::env::consts::EXE_SUFFIX)
        .and_then(|candidate| candidate.canonicalize().ok())
}

/// `path` followed by `path` + `exe_suffix` (when the suffix is non-empty
/// and not already present), in priority order. Pure — used by both the
/// PATH search and the explicit-path branch of [`resolve_program`].
#[cfg(test)]
fn with_exe_suffix(path: PathBuf, exe_suffix: &str) -> Vec<PathBuf> {
    let already = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|ext| ext == exe_suffix.trim_start_matches('.'));
    if exe_suffix.is_empty() || already {
        return vec![path];
    }
    let mut suffixed = path.clone().into_os_string();
    suffixed.push(exe_suffix);
    vec![path, PathBuf::from(suffixed)]
}

/// First existing file matching `program` (then `program+exe_suffix`) in
/// any of `dirs`, in PATH order. Split out so the suffix logic is
/// testable on any host.
#[cfg(test)]
fn find_program_in_dirs(program: &str, dirs: &[PathBuf], exe_suffix: &str) -> Option<PathBuf> {
    dirs.iter().find_map(|dir| {
        with_exe_suffix(dir.join(program), exe_suffix)
            .into_iter()
            .find(|candidate| candidate.is_file())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::{NamedTempFile, TempDir};

    fn sample(version: &str) -> ResolvedConfig {
        ResolvedConfig {
            schema_version: PROBE_SCHEMA_VERSION,
            prober: "cc".to_string(),
            compiler_name: "clang".to_string(),
            version_line: version.to_string(),
            resolved_tokens: None,
            tools: vec![],
            resolved_isysroot: None,
            resolved_resource_dir: None,
            driver_include_dirs: vec![],
            host_version_line: None,
        }
    }

    /// A `ProbeRequest` for a compiler with no extra arguments.
    fn req(compiler: &str) -> ProbeRequest<'_> {
        ProbeRequest {
            compiler,
            args: &[],
            key_args: &[],
            per_tu_paths: &[],
            windows_aware: true,
        }
    }

    #[test]
    #[cfg(unix)]
    fn probe_key_distinguishes_driver_symlinks() {
        let root = TempDir::new().unwrap();
        let binary = root.path().join("ccache");
        kache_fs::testutil::write_executable(&binary, "#!/bin/sh\n");
        let env = env_in(&root, &[("PATH", ".")], ".");
        let key = |name: &str| {
            std::os::unix::fs::symlink(&binary, root.path().join(name)).unwrap();
            probe_key_for("cc", &req(name), &env).unwrap()
        };
        assert_ne!(key("gcc"), key("g++"));
    }

    #[test]
    fn client_probe_keys_include_snapshot_env_and_cwd() {
        let root = TempDir::new().unwrap();
        let compiler = NamedTempFile::new().unwrap();
        let request = req(compiler.path().to_str().unwrap());
        let first = InvocationEnv::from_parts(
            [("SDKROOT", "/sdk/first")],
            Some(root.path().join("first-project")),
            None,
            root.path().join("tmp"),
        );
        let other_cwd = InvocationEnv::from_parts(
            [("SDKROOT", "/sdk/first")],
            Some(root.path().join("second-project")),
            None,
            root.path().join("tmp"),
        );
        let mut other_env = first.clone();
        other_env.set("SDKROOT", "/sdk/second");
        let key = probe_key_for("cc", &request, &first).unwrap();
        assert_eq!(probe_key_for("cc", &request, &first), Some(key.clone()));
        assert_ne!(probe_key_for("cc", &request, &other_cwd), Some(key.clone()));
        assert_ne!(probe_key_for("cc", &request, &other_env), Some(key));
    }

    /// The `/usr/bin` file is the same before and after, so the key has to
    /// follow the compiler it launches.
    #[cfg(unix)]
    #[test]
    fn an_apple_shim_is_known_by_the_compiler_it_launches() {
        let root = TempDir::new().unwrap();
        let clang = |developer: &str, bytes: &str| {
            let clang = root
                .path()
                .join(developer)
                .join("Toolchains/XcodeDefault.xctoolchain/usr/bin/clang");
            std::fs::create_dir_all(clang.parent().unwrap()).unwrap();
            std::fs::write(clang, bytes).unwrap();
        };
        clang("one", "17");
        clang("two", "17");
        clang("App.app/Contents/Developer", "17");
        let link = root.path().join("link");
        let select = |developer: &str| {
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(root.path().join(developer), &link).unwrap();
        };
        let plain = env_in(&root, &[], "one");
        let target =
            |env: &InvocationEnv| apple_shim_target(Path::new("/usr/bin/cc"), env, &link).unwrap();

        select("one");
        let one = target(&plain);
        assert_eq!(target(&plain), one);
        select("two");
        assert_ne!(target(&plain), one, "another selection");
        select("one");
        clang("one", "17.0.1");
        assert_ne!(target(&plain), one, "an update in place");

        // `DEVELOPER_DIR` wins over the selection, bundle or not.
        let app = root.path().join("App.app");
        let named = env_in(&root, &[("DEVELOPER_DIR", app.to_str().unwrap())], "one");
        let before = target(&named);
        select("two");
        assert_eq!(target(&named), before);
        clang("App.app/Contents/Developer", "17.0.1");
        assert_ne!(target(&named), before);
        let empty = env_in(&root, &[("DEVELOPER_DIR", "")], "one");
        assert_eq!(target(&empty), target(&plain));

        let other = Path::new("/opt/llvm/bin/clang");
        assert_eq!(apple_shim_target(other, &plain, &link), None);
    }

    #[test]
    fn probe_key_changes_with_what_the_program_launches() {
        let compiler = NamedTempFile::new().unwrap();
        let request = req(compiler.path().to_str().unwrap());
        let key = |launches| {
            probe_key_from_parts(
                "cc",
                &request,
                compiler.path(),
                std::iter::empty(),
                None,
                launches,
            )
            .unwrap()
        };
        assert_eq!(key(Some("one")), key(Some("one")));
        assert_ne!(key(Some("one")), key(Some("two")));
        assert_ne!(key(Some("one")), key(None));
    }

    fn env_in(root: &TempDir, vars: &[(&str, &str)], cwd: &str) -> InvocationEnv {
        InvocationEnv::from_parts(
            vars.iter().copied(),
            Some(root.path().join(cwd)),
            None,
            root.path().join("tmp"),
        )
    }

    fn driver<'a>(program: &Path, banner: &'a str) -> DriverIdentity<'a> {
        DriverIdentity {
            banner,
            program: program.to_str().unwrap().to_string(),
        }
    }

    #[test]
    fn a_version_key_follows_the_banner_and_not_the_directory() {
        let root = TempDir::new().unwrap();
        let file = NamedTempFile::new().unwrap();
        let compiler = file.path().to_str().unwrap();
        let clang_19 = driver(file.path(), "clang version 19.1.7\n");
        let first = env_in(&root, &[("SDKROOT", "/sdk"), ("PWD", "/one")], "one");
        let key = version_key_for("cc", compiler, &clang_19, &first).unwrap();

        let elsewhere = env_in(
            &root,
            &[("SDKROOT", "/sdk"), ("PWD", "/two"), ("OLDPWD", "/one")],
            "two",
        );
        assert_eq!(
            version_key_for("cc", compiler, &clang_19, &elsewhere),
            Some(key.clone())
        );

        let other_sdk = env_in(&root, &[("SDKROOT", "/other"), ("PWD", "/one")], "one");
        let clang_20 = driver(file.path(), "clang version 20.1.0\n");
        for other in [
            version_key_for("cc", compiler, &clang_20, &first),
            version_key_for("cc", compiler, &clang_19, &other_sdk),
            version_key_for("nvcc", compiler, &clang_19, &first),
        ] {
            assert_ne!(other, Some(key.clone()));
            assert_eq!(other.map(|key| key.len()), Some(64));
        }
        assert_eq!(
            version_key_for("cc", "/nonexistent/kache-cc", &clang_19, &first),
            None
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_version_key_needs_the_compiler_to_be_the_driver() {
        let root = TempDir::new().unwrap();
        let project = root.path().join("project");
        std::fs::create_dir(&project).unwrap();
        let clang = root.path().join("clang-19");
        std::fs::write(&clang, "driver").unwrap();
        let wrapper = root.path().join("wrapper");
        std::fs::write(&wrapper, "#!/bin/sh").unwrap();
        let link = project.join("clang");
        std::os::unix::fs::symlink(&clang, &link).unwrap();
        let env = env_in(&root, &[], "project");
        let key = |compiler: &Path, program: &Path| {
            let driver = driver(program, "clang version 19.1.7\n");
            version_key_for("cc", compiler.to_str().unwrap(), &driver, &env)
        };

        assert!(key(&clang, &clang).is_some());
        // The driver may name itself through a link, or relative to the
        // working directory.
        assert_eq!(key(&clang, &link), key(&clang, &clang));
        assert_eq!(key(&clang, Path::new("clang")), key(&clang, &clang));
        assert!(key(&link, &clang).is_some());

        // A wrapper whose dry run names the compiler it forwards to.
        assert_eq!(key(&wrapper, &clang), None);
        assert_eq!(key(&wrapper, Path::new("/nonexistent/clang")), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_version_key_keeps_the_name_the_compiler_ran_under() {
        let root = TempDir::new().unwrap();
        let real = root.path().join("clang-19");
        std::fs::write(&real, "compiler").unwrap();
        let cc = root.path().join("cc");
        std::os::unix::fs::symlink(&real, &cc).unwrap();
        let env = env_in(&root, &[], "project");
        let key = |compiler: &Path| {
            let driver = driver(&real, "clang version 19.1.7\n");
            version_key_for("cc", compiler.to_str().unwrap(), &driver, &env).unwrap()
        };
        let before = key(&real);
        assert_ne!(key(&cc), before);

        std::fs::write(&real, "another compiler").unwrap();
        assert_ne!(key(&real), before, "a replaced compiler is asked again");
    }

    #[test]
    fn a_version_line_is_read_back_only_from_its_own_record() {
        let cache = TempDir::new().unwrap();
        assert_eq!(load_version(cache.path(), "k"), None);
        store_version(cache.path(), "k", "clang version 19.1.7");
        assert_eq!(
            load_version(cache.path(), "k").as_deref(),
            Some("clang version 19.1.7")
        );
        let dir = cache.path().join(PROBE_SUBDIR);
        assert!(dir.join("version-k.json").is_file());
        assert_eq!(load(cache.path(), "k"), None);
        assert_eq!(load_version(cache.path(), "other"), None);

        std::fs::write(dir.join("version-bad.json"), b"{ not json").unwrap();
        assert_eq!(load_version(cache.path(), "bad"), None);
        std::fs::write(
            dir.join("version-future.json"),
            format!(
                r#"{{"schema_version":{},"version_line":"clang"}}"#,
                VERSION_MEMO_SCHEMA + 1
            ),
        )
        .unwrap();
        assert_eq!(load_version(cache.path(), "future"), None);
    }

    #[test]
    fn fingerprint_env_pair_passes_utf8_verbatim_and_keeps_invalid_distinct() {
        use std::ffi::OsString;
        assert_eq!(
            fingerprint_env_pair((OsString::from("SDKROOT"), OsString::from("/sdk"))),
            ("SDKROOT".to_string(), "/sdk".to_string())
        );
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            // The shape that made `std::env::vars()` panic mid-key. Two
            // different invalid values must stay two different
            // fingerprints (lossy conversion would merge them).
            let a = fingerprint_env_pair((
                OsString::from_vec(vec![b'x', 0xff]),
                OsString::from_vec(vec![b'x', 0xff]),
            ));
            let b = fingerprint_env_pair((
                OsString::from_vec(vec![b'x', 0xfe]),
                OsString::from_vec(vec![b'x', 0xfe]),
            ));
            assert_ne!(a, b);
            assert!(a.0.starts_with('\u{fffd}'));
            assert_eq!(a.1, "\u{fffd}78ff");
        }
    }

    #[test]
    fn fingerprint_env_ignores_windows_hidden_pseudo_vars() {
        // The #201 root cause: on Windows `std::env::vars()` yields
        // cmd.exe's volatile `=`-prefixed vars (per-drive CWD `=C:`, last
        // child's `=ExitCode`). They differ between the cold and warm
        // builds, so including them made the probe key — and thus the
        // memo — unstable. Adding them must not change the fingerprint.
        let real = [
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("SDKROOT".to_string(), "/sdk".to_string()),
        ];
        let with_hidden = [
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("SDKROOT".to_string(), "/sdk".to_string()),
            ("=C:".to_string(), r"C:\work\cold".to_string()),
            ("=ExitCode".to_string(), "00000000".to_string()),
        ];
        assert_eq!(
            fingerprint_env(real.iter().cloned()),
            fingerprint_env(with_hidden.iter().cloned()),
            "`=`-prefixed Windows pseudo-vars must not affect the probe key"
        );
    }

    #[test]
    fn fingerprint_env_still_reflects_real_vars() {
        // The filter must not blunt the key: a genuine env change (a
        // different SDKROOT, which `cc -###` honors) must still move it.
        let a = [("SDKROOT".to_string(), "/sdk/a".to_string())];
        let b = [("SDKROOT".to_string(), "/sdk/b".to_string())];
        assert_ne!(
            fingerprint_env(a.iter().cloned()),
            fingerprint_env(b.iter().cloned()),
            "a real env change must still change the fingerprint"
        );
    }

    #[test]
    fn a_one_run_jobserver_does_not_split_the_probe_key() {
        // `--jobserver-fds` is the older spelling and only holds descriptors.
        let compile = |auth: &str, fds: &str| {
            [
                ("SDKROOT".to_string(), "/sdk".to_string()),
                (
                    "CARGO_MAKEFLAGS".to_string(),
                    format!("-j --jobserver-fds={fds} --jobserver-auth={fds}"),
                ),
                (
                    "MAKEFLAGS".to_string(),
                    format!("-j4 --jobserver-auth={auth}"),
                ),
                ("MFLAGS".to_string(), format!("-j4 --jobserver-auth={auth}")),
            ]
        };
        let first = fingerprint_env(compile("82,83", "82,83").into_iter());
        // The daemon's next descriptors, GNU make 4.4's FIFO, the one mach
        // makes in a new directory, make's semaphore on Windows and mach's.
        for (auth, fds) in [
            ("120,121", "120,121"),
            ("fifo:/tmp/GmFIFO4242", "3,4"),
            ("fifo:/tmp/jobserver7x2k/fifo", "3,4"),
            ("fifo:/tmp/a,b/GmFIFO4242", "3,4"),
            ("gmake_semaphore_4242", "5,6"),
            ("gmake_semaphore_4243_0f3a9c", "5,6"),
        ] {
            assert_eq!(
                fingerprint_env(compile(auth, fds).into_iter()),
                first,
                "{auth}"
            );
        }
        // Records written for descriptors keep their keys.
        assert_eq!(
            fingerprint_env_value("MAKEFLAGS", "-j4 --jobserver-auth=82,83".to_string()),
            "-j4 --jobserver-auth=fds"
        );
    }

    #[test]
    fn machs_process_id_does_not_split_the_probe_key() {
        let build = |pid: &str| {
            fingerprint_env(
                [
                    ("MACH_MAIN_PID".to_string(), pid.to_string()),
                    ("SDKROOT".to_string(), "/sdk".to_string()),
                ]
                .into_iter(),
            )
        };
        assert_eq!(build("4242"), build("4243"));
    }

    #[test]
    fn jobserver_variables_still_key_everything_but_a_one_run_jobserver() {
        let fingerprint = |name: &str, value: &str| {
            fingerprint_env([(name.to_string(), value.to_string())].into_iter())
        };
        for name in ["CARGO_MAKEFLAGS", "MAKEFLAGS", "MFLAGS"] {
            for (one, other) in [
                ("-j2 --jobserver-auth=3,4", "-j4 --jobserver-auth=3,4"),
                // A value in no form make hands out stays as written.
                ("--jobserver-auth=3,x", "--jobserver-auth=4,x"),
                ("--jobserver-auth=x,3", "--jobserver-auth=x,4"),
                ("--jobserver-auth=3,", "--jobserver-auth=4,"),
                ("--jobserver-auth=,3", "--jobserver-auth=,4"),
                ("--jobserver-auth=-2,-2", "--jobserver-auth=3,4"),
                ("--jobserver-auth=", "--jobserver-auth=3,4"),
                // A tab separates no flags: the token holds more than a jobserver.
                (
                    "--jobserver-auth=fifo:/tmp/a\t-j2",
                    "--jobserver-auth=fifo:/tmp/a\t-j8",
                ),
                (
                    "--jobserver-auth=semaphore\t-j2",
                    "--jobserver-auth=semaphore\t-j8",
                ),
                // Only a token that starts with the flag names a jobserver.
                ("X=--jobserver-auth=3,4", "X=--jobserver-auth=5,6"),
            ] {
                assert_ne!(fingerprint(name, one), fingerprint(name, other), "{one}");
            }
            assert_ne!(
                fingerprint(name, "--jobserver-auth=3,4"),
                fingerprint("OTHER", "x")
            );
        }
        assert_ne!(
            fingerprint("PROBE_FLAGS", "--jobserver-auth=3,4"),
            fingerprint("PROBE_FLAGS", "--jobserver-auth=5,6")
        );
    }

    #[test]
    fn is_volatile_env_name_flags_equals_and_kache_internal_vars() {
        assert!(is_volatile_env_name("=C:"));
        assert!(is_volatile_env_name("=ExitCode"));
        assert!(is_volatile_env_name("KACHE_ACTIVE"));
        assert!(is_volatile_env_name("KACHE_FAMILY_PROBE_ACTIVE"));
        assert!(is_volatile_env_name("KACHE_CACHE_DIR"));
        assert!(is_volatile_env_name("KACHE_CONFIG"));
        assert!(is_volatile_env_name("MACH_MAIN_PID"));
        assert!(!is_volatile_env_name("MACH"));
        assert!(!is_volatile_env_name("PATH"));
        assert!(!is_volatile_env_name("SDKROOT"));
        assert!(!is_volatile_env_name("A=B"));
    }

    #[test]
    fn probe_key_is_stable_for_the_same_binary() {
        let compiler = NamedTempFile::new().unwrap();
        let request = req(compiler.path().to_str().unwrap());
        let env = [("PATH".to_string(), "/bin".to_string())];
        let k1 = probe_key_with_env("cc", &request, env.iter().cloned()).unwrap();
        let k2 = probe_key_with_env("cc", &request, env.iter().cloned()).unwrap();
        assert_eq!(k1, k2);
    }

    #[test]
    fn probe_key_changes_when_the_binary_changes() {
        let mut compiler = NamedTempFile::new().unwrap();
        let path = compiler.path().to_path_buf();
        let path_str = path.to_str().unwrap();
        let env = [("PATH".to_string(), "/bin".to_string())];

        let k1 = probe_key_with_env("cc", &req(path_str), env.iter().cloned()).unwrap();

        // Rewrite the "binary": size (and mtime/ctime) all move.
        compiler.write_all(b"new compiler bytes").unwrap();
        compiler.flush().unwrap();

        let k2 = probe_key_with_env("cc", &req(path_str), env.iter().cloned()).unwrap();
        assert_ne!(k1, k2, "a changed compiler binary must change the key");
    }

    #[test]
    fn probe_key_is_none_for_a_missing_compiler() {
        assert!(probe_key("cc", &req("/nonexistent/kache-cc-xyz")).is_none());
    }

    #[test]
    fn probe_key_isolated_returns_valid_hash_and_bails_on_missing() {
        // Only the executable path and metadata enter the key.
        let compiler = std::env::current_exe().unwrap();
        let path_str = compiler.to_str().unwrap();

        let k1 = probe_key_isolated("cc-family", path_str).unwrap();
        assert_eq!(k1.len(), 64, "Blake3 hex digest must be 64 characters");

        let k2 = probe_key_isolated("cc-family", path_str).unwrap();
        assert_eq!(k1, k2);

        let k_other = probe_key_isolated("other-id", path_str).unwrap();
        assert_ne!(k1, k_other, "different prober_id must yield different key");

        assert!(probe_key_isolated("cc-family", "/nonexistent/kache-cc-xyz").is_none());
    }

    #[test]
    fn with_exe_suffix_appends_when_set_and_absent() {
        assert_eq!(
            with_exe_suffix(PathBuf::from("/p/cc"), ".exe"),
            vec![PathBuf::from("/p/cc"), PathBuf::from("/p/cc.exe")]
        );
    }

    #[test]
    fn with_exe_suffix_is_single_for_empty_suffix_or_already_present() {
        assert_eq!(
            with_exe_suffix(PathBuf::from("/p/cc"), ""),
            vec![PathBuf::from("/p/cc")]
        );
        assert_eq!(
            with_exe_suffix(PathBuf::from("/p/cc.exe"), ".exe"),
            vec![PathBuf::from("/p/cc.exe")]
        );
    }

    #[test]
    fn find_program_in_dirs_matches_suffixed_executable() {
        // The #201 shape: PATH holds `cc.exe`, fixture names `cc`. With a
        // `.exe` suffix the search must find it; without (Unix), it must not.
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("cc.exe"), b"MZ").unwrap();
        let dirs = [dir.path().to_path_buf()];
        assert_eq!(
            find_program_in_dirs("cc", &dirs, ".exe"),
            Some(dir.path().join("cc.exe"))
        );
        assert!(find_program_in_dirs("cc", &dirs, "").is_none());
    }

    #[test]
    fn find_program_in_dirs_prefers_unsuffixed_when_present() {
        // A bare on-disk `cc` (the Unix shape) is found as-is, before any
        // suffixed candidate.
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("cc"), b"#!/bin/sh\n").unwrap();
        let dirs = [dir.path().to_path_buf()];
        assert_eq!(
            find_program_in_dirs("cc", &dirs, ".exe"),
            Some(dir.path().join("cc"))
        );
    }

    #[test]
    fn probe_key_changes_when_key_args_change() {
        let compiler = NamedTempFile::new().unwrap();
        let path = compiler.path().to_str().unwrap();
        let env = [("PATH".to_string(), "/bin".to_string())];
        let plain = probe_key_with_env("cc", &req(path), env.iter().cloned()).unwrap();
        let flags = ["-O2".to_string()];
        let with_flags = probe_key_with_env(
            "cc",
            &ProbeRequest {
                compiler: path,
                args: &[],
                key_args: &flags,
                per_tu_paths: &[],
                windows_aware: true,
            },
            env.iter().cloned(),
        )
        .unwrap();
        assert_ne!(plain, with_flags, "key_args must be part of the probe key");
    }

    #[test]
    fn probe_key_differs_per_prober_id() {
        let compiler = NamedTempFile::new().unwrap();
        let path_str = compiler.path().to_str().unwrap();
        let env = [("PATH".to_string(), "/bin".to_string())];
        let a = probe_key_with_env("cc", &req(path_str), env.iter().cloned()).unwrap();
        let b = probe_key_with_env("rustc", &req(path_str), env.iter().cloned()).unwrap();
        assert_ne!(a, b, "prober id must be part of the key");
    }

    #[test]
    fn probe_key_changes_when_env_changes() {
        let compiler = NamedTempFile::new().unwrap();
        let path_str = compiler.path().to_str().unwrap();
        let a = probe_key_with_env(
            "cc",
            &req(path_str),
            [("SDKROOT".to_string(), "/sdk1".to_string())].into_iter(),
        )
        .unwrap();
        let b = probe_key_with_env(
            "cc",
            &req(path_str),
            [("SDKROOT".to_string(), "/sdk2".to_string())].into_iter(),
        )
        .unwrap();
        assert_ne!(a, b, "a real env change must change the probe key");
    }

    #[test]
    fn store_then_load_roundtrips() {
        let cache = TempDir::new().unwrap();
        let cfg = sample("clang 17.0.0");
        store(cache.path(), "deadbeef", &cfg);
        assert_eq!(load(cache.path(), "deadbeef"), Some(cfg));
    }

    #[test]
    fn store_creates_the_probe_subdir() {
        let cache = TempDir::new().unwrap();
        // The cache dir exists but `probes/` does not yet.
        store(cache.path(), "k", &sample("gcc 13"));
        assert!(cache.path().join(PROBE_SUBDIR).join("k.json").is_file());
    }

    #[test]
    fn load_is_none_when_record_absent() {
        let cache = TempDir::new().unwrap();
        assert_eq!(load(cache.path(), "missing"), None);
    }

    #[test]
    fn load_is_none_for_a_corrupt_record() {
        let cache = TempDir::new().unwrap();
        let dir = cache.path().join(PROBE_SUBDIR);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("bad.json"), b"{ not json").unwrap();
        assert_eq!(load(cache.path(), "bad"), None);
    }

    #[test]
    fn load_is_none_on_schema_mismatch() {
        let cache = TempDir::new().unwrap();
        let dir = cache.path().join(PROBE_SUBDIR);
        std::fs::create_dir_all(&dir).unwrap();
        // A record written under a future schema must read as a miss.
        let mut cfg = sample("clang 17");
        cfg.schema_version = PROBE_SCHEMA_VERSION + 1;
        std::fs::write(dir.join("future.json"), serde_json::to_vec(&cfg).unwrap()).unwrap();
        assert_eq!(load(cache.path(), "future"), None);
    }
}
