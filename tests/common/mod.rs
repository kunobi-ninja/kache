//! Shared bootstrap for the integration tests that drive the real `kache`
//! binary as a compiler wrapper.
//!
//! These tests can't use `CARGO_BIN_EXE_kache`: the binary under test has to be
//! built with no configured `rustc-wrapper`, so a developer dogfooding kache
//! (or a broken wrapper being debugged) can't influence it. That means a second
//! cargo build into its own target dir.
//!
//! That target dir is ~2 GB, so it is **one stable directory shared by every
//! test binary**, not one per process (#599). Keying it on the PID meant every
//! `cargo test` run left another 2 GB behind per suite, which filled a 926 GB
//! disk twice; the resulting ENOSPC then surfaced as `kache build failed` and
//! `Once instance has previously been poisoned`, reading like a cache-key
//! regression rather than an infrastructure problem.
//!
//! It lives under the workspace target dir so `cargo clean` reclaims it, it is
//! already gitignored, and concurrent suites reuse the same build instead of
//! each doing their own (cargo's build-dir lock serializes them).

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// `<target>/kache-test-bootstrap`, shared by all test binaries in the same
/// build directory. Cargo 1.100 puts test binaries under `build/<pkg>/<hash>/out`.
fn bootstrap_target_dir() -> PathBuf {
    let exe = std::env::current_exe().expect("test binary path");
    let out = exe.parent().expect("test output directory");
    let levels = if out.file_name() == Some(OsStr::new("out"))
        && out.ancestors().nth(3).and_then(Path::file_name) == Some(OsStr::new("build"))
    {
        5 // out, hash, package, build, profile, then the build directory
    } else {
        2 // deps, profile, then the build directory
    };
    out.ancestors()
        .nth(levels)
        .expect("test build directory")
        .join("kache-test-bootstrap")
}

#[allow(dead_code)]
pub fn dir_entries(path: &Path) -> impl Iterator<Item = PathBuf> + use<> {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("reading {}: {error}", path.display()),
    };
    entries
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().path())
}

/// Internal rustc outputs, before Cargo copies or links them to the profile root.
#[allow(dead_code)]
pub fn cargo_unit_outputs(profile: &Path) -> impl Iterator<Item = PathBuf> + use<> {
    dir_entries(&profile.join("deps")).chain(
        dir_entries(&profile.join("build"))
            .filter(|path| path.is_dir())
            .flat_map(|package| dir_entries(&package))
            .filter(|path| path.is_dir())
            .flat_map(|unit| dir_entries(&unit.join("out"))),
    )
}

#[allow(dead_code)]
pub fn cargo_fingerprints(profile: &Path, package: &str) -> impl Iterator<Item = PathBuf> + use<> {
    let prefix = format!("{package}-");
    dir_entries(&profile.join(".fingerprint"))
        .filter(move |path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
        })
        .chain(
            dir_entries(&profile.join("build").join(package)).map(|unit| unit.join("fingerprint")),
        )
        .filter(|path| path.is_dir())
}

#[allow(dead_code)]
pub fn cargo_build_script_out_dirs(
    profile: &Path,
    package: &str,
) -> impl Iterator<Item = PathBuf> + use<> {
    let build = profile.join("build");
    let prefix = format!("{package}-");
    dir_entries(&build)
        .filter(move |path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with(&prefix))
        })
        .filter(|unit| unit.join("output").is_file())
        .chain(dir_entries(&build.join(package)).filter(|unit| unit.join("run/stdout").is_file()))
        .map(|unit| unit.join("out"))
        .filter(|path| path.is_dir())
}

/// `KACHE_TEST_USE_CARGO_BIN_EXE=1` skips the bootstrap build and uses the
/// `kache` binary the outer cargo already built for these tests. Only a caller
/// that knows the outer build ran with no `rustc-wrapper` may set it (CI does,
/// with `RUSTC_WRAPPER=""`); the second build is otherwise the guarantee.
fn reuse_outer_build() -> bool {
    std::env::var_os("KACHE_TEST_USE_CARGO_BIN_EXE").is_some_and(|value| value == "1")
}

/// The bootstrap result, shared by every test in this binary.
///
/// Holds `Err(message)` rather than panicking inside the initializer: a panic
/// there leaves the lock poisoned, so every later test reports "previously
/// poisoned" instead of the real cause. Here each test gets the actual cargo
/// failure — including its stderr, which is where `No space left on device`
/// shows up.
static KACHE_BIN: OnceLock<Result<PathBuf, String>> = OnceLock::new();

/// Builds the `kache` binary under test if it isn't built yet.
pub fn build_kache() {
    let _ = kache_binary();
}

/// Path to the `kache` binary under test, building it on first call.
pub fn kache_binary() -> PathBuf {
    match KACHE_BIN.get_or_init(bootstrap_kache) {
        Ok(path) => path.clone(),
        Err(message) => panic!("{message}"),
    }
}

fn bootstrap_kache() -> Result<PathBuf, String> {
    if reuse_outer_build() {
        return Ok(PathBuf::from(env!("CARGO_BIN_EXE_kache")));
    }
    let target_dir = bootstrap_target_dir();
    let output = std::process::Command::new("cargo")
        .args([
            "build",
            "--bin",
            "kache",
            "--bin",
            "kache-engine",
            "--target-dir",
            target_dir.to_str().expect("bootstrap target dir is utf-8"),
            "--config",
            "build.rustc-wrapper=\"\"",
            "--message-format=json-render-diagnostics",
        ])
        .env_remove("RUSTC_WRAPPER")
        .env_remove("CARGO_BUILD_RUSTC_WRAPPER")
        .output()
        .map_err(|e| format!("failed to spawn cargo to build kache: {e}"))?;

    if !output.status.success() {
        return Err(format!(
            "kache build failed ({}) in {}\nstdout: {}\nstderr: {}",
            output.status,
            target_dir.display(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        ));
    }

    // Cargo says where the binary is: a `build.target` in the developer's
    // config adds a directory for the triple.
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|message| message["target"]["name"] == "kache" && message["executable"].is_string())
        .and_then(|message| message["executable"].as_str().map(PathBuf::from))
        .filter(|bin| bin.is_file())
        .ok_or_else(|| {
            format!(
                "kache build reported success but no kache binary in {}",
                target_dir.display()
            )
        })
}

/// The last directory a child searches for `.cargo/config.toml`, read by both
/// Cargo and Kache. [`isolate_cargo`] sets it to the temporary directory. A
/// test whose project is elsewhere overrides it with a directory above it.
pub const CARGO_SEARCH_ROOT: &str = "__CARGO_TEST_ROOT";

/// Keep the developer's Cargo settings away from a child `cargo` or `kache`.
///
/// `CARGO_HOME` is an empty directory. The search through the parents of the
/// working directory needs its own limit, because the temporary directory is
/// inside the home directory on Windows.
pub fn isolate_cargo(command: &mut Command) -> &mut Command {
    let home = bootstrap_target_dir().with_file_name("kache-test-cargo-home");
    std::fs::create_dir_all(&home).expect("creating the test Cargo home");
    let temp = std::env::temp_dir();
    // A child sees its working directory without symlinks on Unix.
    let root = if cfg!(unix) {
        temp.canonicalize().unwrap_or(temp)
    } else {
        temp
    };
    command
        .env("CARGO_HOME", home)
        .env(CARGO_SEARCH_ROOT, root)
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .env_remove("CARGO_BUILD_TARGET")
}

/// `cargo` without Kache or the developer's Cargo settings.
#[allow(dead_code)]
pub fn plain_cargo() -> Command {
    let mut command = Command::new("cargo");
    isolate_cargo(&mut command)
        .env_remove("RUSTC_WRAPPER")
        .env_remove("CARGO_BUILD_RUSTC_WRAPPER");
    command
}

/// A proc macro that lists `$CARGO_MANIFEST_DIR/assets`, which may be
/// missing, and includes each file it finds, as `sqlx::migrate!` and
/// `include_dir!` do. rustc reports the files it included, never the
/// directory it listed.
#[allow(dead_code)]
pub const SCAN_MACRO: &str = r#"extern crate proc_macro;
#[proc_macro]
pub fn scan(_input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    let assets = std::path::Path::new(&manifest_dir).join("assets");
    let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(assets)
        .map(|entries| entries.flatten().map(|entry| entry.path()).collect())
        .unwrap_or_default();
    files.sort();
    let mut code = String::from("pub const ASSETS: &[&str] = &[");
    for file in files {
        code.push_str(&format!("include_str!({:?}),", file.display().to_string()));
    }
    code.push_str("];");
    code.parse().unwrap()
}
"#;

/// Keeps tests off the developer's real `~/.config/kache/config.toml`.
pub fn isolated_config_path(cache_dir: &Path) -> PathBuf {
    cache_dir.join("config.toml")
}

/// Crate directory a cc object of `source` is published under.
///
/// Same rule as `cc_entry_crate_name`: a nonempty `CARGO_PKG_NAME` wins,
/// with `-` folded to `_`, and otherwise the source file name. Cargo sets
/// that variable on this process; the wrapper child inherits it.
#[allow(dead_code)]
pub fn cc_published_crate_name(source: &str) -> String {
    if let Ok(package) = std::env::var("CARGO_PKG_NAME") {
        let package = package.trim();
        if !package.is_empty() {
            return package.replace('-', "_");
        }
    }
    Path::new(source)
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "unknown".to_string())
}

/// A child `cargo` or `kache` whose Kache state is pinned to `cache_dir`.
///
/// Tests read `events.jsonl` and reach the daemon socket under the cache dir
/// they created, and Kache resolves both under its runtime dir. The parent
/// environment can point that elsewhere: kache-action exports
/// `KACHE_RUNTIME_DIR`, a build that runs the suite through the wrapper leaves
/// `KACHE_ACTIVE`, `KACHE_SOCKET_PATH`, and `KACHE_EVENT_ROOT` behind, and a
/// developer dogfooding Kache has `RUSTC_WRAPPER` configured. All of those
/// are pinned or cleared here, before the caller adds its own wrapper and
/// overrides; a later `env` call on the same key wins.
/// Remote selectors are cleared so a cold daemon cannot inherit runner settings.
///
/// Cargo's own settings are isolated too, see [`isolate_cargo`].
///
/// `config` pins `KACHE_CONFIG`. `None` unsets it so the child discovers its
/// configuration the way a real build would.
///
/// The host config layer is turned off: the self-hosted CI Macs carry a real
/// `/etc/kache/config.toml`, and a test must see only the config it writes.
/// A test that wants a host file calls `.env("KACHE_HOST_CONFIG", path)` on
/// the returned command.
///
/// Not every test binary spawns children, so the rest see it as dead.
#[allow(dead_code)]
pub fn hermetic_command(
    program: impl AsRef<OsStr>,
    cache_dir: &Path,
    config: Option<&Path>,
) -> Command {
    let mut command = Command::new(program);
    isolate_cargo(&mut command)
        .env("KACHE_CACHE_DIR", cache_dir)
        .env("KACHE_RUNTIME_DIR", cache_dir)
        // Cache-contract fixtures require the first native compile to store.
        // The dedicated Windows warmup probe exercises background admission.
        .env("KACHE_NATIVE_RUNTIME_WARMUP", "0")
        .env_remove("KACHE_SOCKET_PATH")
        .env_remove("KACHE_EVENT_ROOT")
        .env_remove("KACHE_ACTIVE")
        // Left behind when the suite itself runs through kache's Cargo shim.
        .env_remove("KACHE_CARGO_SHIM_DEPTH")
        .env_remove("KACHE_CARGO_COMMAND")
        .env_remove("KACHE_UNSTABLE")
        .env_remove("KACHE_SCHEDULER_TEST_MEMORY_PRESSURE")
        .env_remove("KACHE_SCHEDULER_WAIT_TIMEOUT_SECS")
        .env_remove("KACHE_SCHEDULER_RECOVERY")
        .env_remove("KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME")
        .env_remove("KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME")
        .env_remove("KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE")
        .env_remove("KACHE_OUT_DIR_ALIAS_ROOT")
        .env_remove("KACHE_INCREMENTAL_SEED_FROM")
        .env_remove("KACHE_INCREMENTAL_SEED_MAX_SIZE")
        .env_remove("KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE")
        .env_remove("KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS")
        .env_remove("KACHE_S3_BUCKET")
        .env_remove("KACHE_S3_ENDPOINT")
        .env_remove("KACHE_S3_REGION")
        .env_remove("KACHE_S3_PREFIX")
        .env_remove("KACHE_S3_PROFILE")
        .env_remove("KACHE_S3_USER_AGENT")
        .env_remove("KACHE_LOCAL_ONLY")
        .env_remove("RUSTC_WRAPPER")
        .env_remove("CARGO_BUILD_RUSTC_WRAPPER")
        // Cargo sets kache's own OUT_DIR on the test process (kache has a
        // build script). A child compile would inherit it and look like a
        // unit with an OUT_DIR.
        .env_remove("OUT_DIR")
        .env("KACHE_HOST_CONFIG", "");
    match config {
        Some(path) => command.env("KACHE_CONFIG", path),
        None => command.env_remove("KACHE_CONFIG"),
    };
    command
}

/// The C compiler the tests drive: `cc`, or on Windows the first `cc` or
/// `clang` on `PATH` that takes GCC-style arguments.
#[allow(dead_code)]
pub fn selected_cc_compiler() -> String {
    #[cfg(not(windows))]
    {
        "cc".to_owned()
    }
    #[cfg(windows)]
    {
        for name in ["cc.exe", "clang.exe"] {
            for dir in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
                let path = dir.join(name);
                if !path.is_file() {
                    continue;
                }
                let Ok(probe) = std::process::Command::new(&path)
                    .args(["-x", "c", "-E", "-"])
                    .stdin(std::process::Stdio::null())
                    .output()
                else {
                    continue;
                };
                if probe.status.success() {
                    return path.to_string_lossy().into_owned();
                }
            }
        }
        panic!("these C integration tests require a gcc/clang-style C compiler on PATH");
    }
}

/// A scratch directory on the *repository's* filesystem, for tests whose
/// subject is how artifacts are materialized.
///
/// `TempDir::new()` lands in `TMPDIR`, so a cache placed there sits on a
/// different filesystem from the build — or on tmpfs, which supports no
/// reflink. Either way the store ingest and the restore take different paths
/// than they would in a real build, and those paths differ in what file mode
/// they leave behind. Anchoring here keeps such tests on whatever filesystem
/// the developer or CI actually builds on, and `cargo clean` reclaims it.
///
/// `KACHE_TEST_SCRATCH_DIR` overrides it. The developer's filesystem is
/// whatever it is, but CI's is ext4 — where `try_reflink` always fails and the
/// `fs::copy` fallback preserves permissions, hiding every mode-losing
/// reflink path (that is how #822 reverted #648 unnoticed). The
/// `cow-filesystem` job points this at a loopback btrfs mount so those paths
/// actually run.
///
/// Only the tests that materialize artifacts need this, and each integration
/// test binary compiles this module separately, so the rest see it as dead.
#[allow(dead_code)]
pub fn scratch_dir() -> PathBuf {
    let dir = match std::env::var_os("KACHE_TEST_SCRATCH_DIR") {
        Some(dir) => PathBuf::from(dir),
        None => bootstrap_target_dir().with_file_name("kache-test-scratch"),
    };
    std::fs::create_dir_all(&dir).expect("creating scratch dir");
    dir
}

/// Wait until a compile started after this returns counts every file the
/// caller has written as written before it.
///
/// Kache counts an input stamped up to one window before an invocation's
/// start as written during it (`kache_store::file_hash::stamp_written_since`),
/// and a compile that ran before its key does not store then. The window is
/// 1 ms on Linux, macOS and Windows and 20 ms elsewhere where stamps keep a fraction
/// of a second, which this always waits, and about two seconds for a
/// whole-second stamp found under `dirs`. A stamp in the future cannot be
/// waited out and is left to the test.
#[allow(dead_code)]
pub fn settle_writes(dirs: &[&Path]) {
    use kache_store::file_hash::{
        FINE_STAMP_WINDOW_NS, metadata_ctime_ns, metadata_mtime_ns, stamp_clock_ns,
        stamp_window_ns, wall_clock_ns,
    };
    fn collect(path: &Path, stamps: &mut Vec<i64>) {
        let Ok(link) = std::fs::symlink_metadata(path) else {
            return;
        };
        if link.is_dir() {
            for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
                collect(&entry.path(), stamps);
            }
        } else if let Ok(metadata) = std::fs::metadata(path) {
            stamps.extend([metadata_mtime_ns(&metadata), metadata_ctime_ns(&metadata)]);
        }
    }
    let now = wall_clock_ns();
    let mut stamps = Vec::new();
    for dir in dirs {
        collect(dir, &mut stamps);
    }
    let settled_at = stamps
        .into_iter()
        .filter(|&stamp| stamp <= now)
        .map(|stamp| stamp.saturating_add(stamp_window_ns(stamp)))
        .fold(
            stamp_clock_ns().saturating_add(FINE_STAMP_WINDOW_NS),
            i64::max,
        );
    // Kache reads its start from the same clock.
    while stamp_clock_ns() <= settled_at {
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The lock a live daemon holds for its whole lifetime, under `runtime_dir`.
/// It is released only after the daemon's shutdown drain, so it is the one
/// signal that works for Unix sockets and Windows named pipes alike.
fn daemon_run_lock_path(runtime_dir: &Path) -> PathBuf {
    let nested = runtime_dir.join("ipc/d.run.lock");
    if nested.exists() {
        nested
    } else {
        runtime_dir.join("daemon.run.lock")
    }
}

/// Whether a daemon still runs for `runtime_dir`.
#[allow(dead_code)]
pub fn daemon_is_running(runtime_dir: &Path) -> bool {
    daemon_run_lock_is_held(&daemon_run_lock_path(runtime_dir))
}

/// Whether a daemon currently holds `lock_path`. The probe
/// does not create the file, so a test that never started a daemon stays
/// untouched. An error other than "missing" counts as held: the caller then
/// asks the daemon to stop, which is harmless if there is none.
fn daemon_run_lock_is_held(lock_path: &Path) -> bool {
    let file = match std::fs::OpenOptions::new().write(true).open(lock_path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return false,
        Err(_) => return true,
    };
    match file.try_lock() {
        Ok(()) => {
            let _ = file.unlock();
            false
        }
        Err(_) => true,
    }
}

/// Waits until no daemon holds the run lock under `runtime_dir`.
#[allow(dead_code)]
pub fn wait_for_daemon_exit(runtime_dir: &Path, timeout: Duration) -> Result<(), String> {
    wait_for_daemon_lock_release(&daemon_run_lock_path(runtime_dir), timeout)
}

fn wait_for_daemon_lock_release(lock_path: &Path, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    while daemon_run_lock_is_held(lock_path) {
        if Instant::now() >= deadline {
            return Err(format!(
                "daemon lifetime lock {} remained held after its drain phase",
                lock_path.display()
            ));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

/// Stops a fixture's daemon before its runtime directory is removed.
/// Declare after the TempDir, or before it in a fixture's field list.
#[allow(dead_code)]
pub struct DaemonGuard {
    program: PathBuf,
    runtime: PathBuf,
}

#[allow(dead_code)]
impl DaemonGuard {
    pub fn new(program: impl AsRef<Path>, runtime: impl AsRef<Path>) -> Self {
        Self {
            program: program.as_ref().to_owned(),
            runtime: runtime.as_ref().to_owned(),
        }
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let mut stop = hermetic_command(
            &self.program,
            &self.runtime,
            Some(&self.runtime.join("daemon-guard-no-config.toml")),
        );
        stop_daemon(stop.args(["daemon", "stop"]), &self.runtime);
    }
}

/// Stops the daemon that owns `runtime_dir`, for a test fixture's `Drop`.
///
/// `stop` is a `kache daemon stop` wired to that runtime dir. Each test has its
/// own runtime dir, so tests running in parallel each stop only their own
/// daemon, and `Drop` also runs when a test panics. This keeps a daemon warm
/// for the whole test and leaves nothing behind (kunobi-ninja/kache#704).
///
/// Most tests never start a daemon, and a `daemon stop` with nobody to answer
/// it waits several seconds for a connection, so it only runs while a daemon
/// holds the run lock. Auto-start returns once the daemon is ready, so a
/// daemon a test started holds that lock by the time the test ends.
///
/// Cleanup must never be what wedges or fails a test run: the stop runs with
/// null stdio (no pipe for a daemon to hold open) and a deadline, and every
/// failure is ignored.
#[allow(dead_code)]
pub fn stop_daemon(stop: &mut Command, runtime_dir: &Path) {
    let socket = stop.get_envs().find_map(|(name, value)| {
        (name == "KACHE_SOCKET_PATH")
            .then_some(value)
            .flatten()
            .filter(|value| !value.is_empty())
    });
    let lock_path = socket.map_or_else(
        || daemon_run_lock_path(runtime_dir),
        |socket| {
            let socket = Path::new(socket);
            let socket = if socket.is_absolute() {
                socket.to_owned()
            } else {
                stop.get_current_dir()
                    .unwrap_or(Path::new("."))
                    .join(socket)
            };
            socket.with_extension("run.lock")
        },
    );
    if !daemon_run_lock_is_held(&lock_path) {
        return;
    }
    let spawned = stop
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    if let Ok(mut child) = spawned {
        // `daemon stop` itself waits up to 35s for the drain.
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            match child.try_wait() {
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Ok(Some(_)) => break,
                Ok(None) | Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
            }
        }
    }
    // On Windows the daemon can keep handles into the runtime dir during
    // teardown; wait for it before the fixture removes that directory.
    let _ = wait_for_daemon_lock_release(&lock_path, Duration::from_secs(45));
}

/// The lock a command shares while it uses `dir`, and that cleanup takes
/// exclusively while it removes a target in or around `dir`.
#[allow(dead_code)]
pub fn target_use_lock(cache_dir: &Path, dir: &Path) -> PathBuf {
    if !cfg!(any(target_os = "macos", windows)) {
        return cache_dir.join("target-use.lock");
    }
    let dir = dir.canonicalize().unwrap();
    let hash = blake3::hash(dir.as_os_str().to_ascii_lowercase().as_encoded_bytes()).to_hex();
    cache_dir
        .join("target-use.d")
        .join(format!("u-{}.lock", &hash.as_str()[..32]))
}

/// Lock every permit slot file in `range` that is free, as a compile would.
#[allow(dead_code)]
pub fn lock_slots(cache: &Path, range: std::ops::Range<u32>) -> Vec<std::fs::File> {
    let permits = cache.join("scheduler/permits");
    std::fs::create_dir_all(&permits).unwrap();
    range
        .filter_map(|index| {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(permits.join(index.to_string()))
                .unwrap();
            file.try_lock().ok().map(|()| file)
        })
        .collect()
}

/// How many tickets wait in `cache`'s scheduler queue: entries shaped like
/// queue tickets, four `-`-separated fields with a numeric first one (a looser
/// check than the scheduler's own parser). 0 when the queue directory does not
/// exist.
#[allow(dead_code)]
pub fn queue_tickets(cache: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(cache.join("scheduler/queue")) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .filter(|entry| {
            let name = entry.file_name();
            let fields: Vec<&str> = name.to_str().map_or(Vec::new(), |n| n.split('-').collect());
            fields.len() == 4 && fields[0].parse::<u64>().is_ok()
        })
        .count()
}

/// `runner` as the background job of a shell that waits for it, in the
/// shell's own process group. Killing the shell orphans the runner, which
/// keeps the shell's stdout pipe open until it and its children exit.
#[cfg(unix)]
#[allow(dead_code)]
pub fn behind_a_shell(runner: &Command) -> std::process::Child {
    use std::os::unix::process::CommandExt;
    let mut shell = Command::new("/bin/sh");
    shell
        .arg("-c")
        .arg(r#""$0" "$@" & wait"#)
        .arg(runner.get_program())
        .args(runner.get_args());
    for (name, value) in runner.get_envs() {
        match value {
            Some(value) => shell.env(name, value),
            None => shell.env_remove(name),
        };
    }
    shell
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .unwrap()
}

/// SIGKILL the process group `child` leads. Only meaningful for a child
/// spawned with `process_group(0)`, as [`behind_a_shell`] does; otherwise
/// there is no such group and nothing is signalled.
#[cfg(unix)]
#[allow(dead_code)]
pub fn kill_group(child: &std::process::Child) {
    // SAFETY: signals the process group `child` leads, which holds only its
    // own descendants.
    unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
}

/// Wait up to 30 s for a ticket to appear in `cache`'s scheduler queue. On the
/// deadline, kill `shell`'s process group and panic with `message`.
#[cfg(unix)]
#[allow(dead_code)]
pub fn wait_until_queued(shell: &std::process::Child, cache: &Path, message: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while queue_tickets(cache) == 0 {
        if Instant::now() >= deadline {
            kill_group(shell);
            panic!("{message}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Kill `shell` and wait up to 30 s for its stdout pipe to close, which
/// happens once the orphaned runner behind it has exited. On the deadline,
/// kill the shell's process group and panic with `message`.
#[cfg(unix)]
#[allow(dead_code)]
pub fn wait_for_orphan_exit(shell: &mut std::process::Child, message: &str) {
    use std::io::Read;
    shell.kill().unwrap();
    shell.wait().unwrap();
    let mut stdout = shell.stdout.take().unwrap();
    let (closed, exited) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = stdout.read_to_end(&mut Vec::new());
        let _ = closed.send(());
    });
    if exited.recv_timeout(Duration::from_secs(30)).is_err() {
        kill_group(shell);
        panic!("{message}");
    }
}
