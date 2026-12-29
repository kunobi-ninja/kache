use super::Check;
use crate::invocation::process::CommandExt;
use anyhow::{Context, Result, bail, ensure};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub(super) fn check() -> Check {
    let result = probe();
    let pass = result.is_ok();
    Check {
        label: "Cache probe",
        pass,
        detail: match result {
            Ok(()) => "Rust compile, store and restore produced a local hit with identical bytes (isolated temporary cache; no remote access)".into(),
            Err(error) => format!("{error:#}"),
        },
        fix: (!pass).then(|| "check the Rust toolchain on PATH and the failure above; this probe uses an isolated configuration, so inspect the other checks for problems with the configured store".into()),
    }
}

fn probe() -> Result<()> {
    let fixture = tempfile::Builder::new().prefix("kache-doctor-").tempdir()?;
    // The canonical spelling, as the compiler's working directory reads: a
    // source named through a symlinked temp dir (`/tmp` on macOS) would keep
    // its raw path, and kache does not store an output that names its
    // checkout.
    let root = &fixture.path().canonicalize()?;
    let cache = root.join("cache");
    let output = root.join("target/debug/deps");
    fs::create_dir_all(&output)?;
    let config = root.join("config.toml");
    fs::write(
        &config,
        toml::to_string(&serde_json::json!({"cache": {
            "ignore_env": true,
            "local_only": true,
            "local_store": cache.to_str().context("temporary cache path is not UTF-8")?,
            "runtime_dir": cache.to_str().context("temporary runtime path is not UTF-8")?,
            "min_store_compile_ms": 0,
            "max_store_mb_per_compile_second": 0,
            "auto_recover_min_free_bytes": 0,
        }}))?,
    )?;
    let source = root.join("lib.rs");
    fs::write(&source, "pub fn answer() -> u32 { 42 }\n")?;
    let exe = crate::platform::frontend_executable().context("locating the running frontend")?;
    let _daemon = ProbeDaemon::start(&exe, root, &config);
    let mut command = probe_command(&exe, "rustc", root, &config);
    command
        .args([
            "--crate-name",
            "kache_doctor_probe",
            "--crate-type",
            "rlib",
            "--edition=2021",
            "--emit=link,dep-info",
            "--out-dir",
        ])
        .arg(&output)
        .arg(&source)
        .env_remove("RUSTC_WRAPPER")
        .env_remove("CARGO_BUILD_RUSTC_WRAPPER")
        .env_remove("OUT_DIR")
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env("CARGO_PRIMARY_PACKAGE", "1")
        .env("CARGO_PKG_NAME", "kache_doctor_probe")
        .env("CARGO_MANIFEST_DIR", root);
    let log = root.join("compiler.log");
    run(&mut command, &log, Duration::from_secs(30)).context("first Rust compilation")?;
    let events = crate::events::read_events(&cache.join("events.jsonl"))?;
    let first = events
        .last()
        .context("first compilation recorded no cache event")?;
    ensure!(
        matches!(
            first.result,
            crate::events::EventResult::Miss | crate::events::EventResult::Dup
        ),
        "first compilation was not stored: {}",
        crate::report::uncached_compile_words(first)
    );
    ensure!(
        first.store_error.is_empty(),
        "first compilation could not be stored: {}",
        first.store_error
    );
    let expected = fs::read(output.join("libkache_doctor_probe.rlib"))?;
    fs::remove_dir_all(&output)?;
    fs::create_dir_all(&output)?;
    run(&mut command, &log, Duration::from_secs(30)).context("second Rust compilation")?;
    let events = crate::events::read_events(&cache.join("events.jsonl"))?;
    let second = events
        .last()
        .context("second compilation recorded no cache event")?;
    ensure!(
        second.result == crate::events::EventResult::LocalHit,
        "second compilation was {}, expected a local hit",
        second.result
    );
    ensure!(
        second.compiler_runs == 0,
        "cache hit unexpectedly ran the compiler"
    );
    ensure!(
        first.cache_key == second.cache_key,
        "the two identical compilations produced different cache keys"
    );
    ensure!(
        expected == fs::read(output.join("libkache_doctor_probe.rlib"))?,
        "restored Rust library differs from the first compilation"
    );
    Ok(())
}

/// `subcommand` of this kache, configured for the probe's isolated cache.
fn probe_command(exe: &Path, subcommand: &str, root: &Path, config: &Path) -> Command {
    let mut command = crate::platform::self_command(exe, subcommand);
    command
        .current_dir(root)
        // Neither a probe compile nor its stop command may target the user's daemon.
        .env_remove("KACHE_SOCKET_PATH")
        .env_remove("KACHE_TRUST_DOMAIN")
        .env("KACHE_CONFIG", config)
        .env("KACHE_HOST_CONFIG", "")
        .env("KACHE_LOG", "off")
        .env("KACHE_LOG_FILE_PATH", root.join("probe.log"))
        .env("TMPDIR", root)
        .env("TMP", root)
        .env("TEMP", root)
        .env_remove("KACHE_LOG_FILE")
        .env_remove("KACHE_ACTIVE");
    command
}

/// The probe cache's daemon, stopped when this is dropped. Declared after the
/// fixture, so it stops before the fixture is removed, rather than lingering
/// until it notices its socket is gone. Started up front so that no compile
/// leaves a daemon still starting when the probe ends.
struct ProbeDaemon {
    stop: Command,
    log: std::path::PathBuf,
}

impl ProbeDaemon {
    fn start(exe: &Path, root: &Path, config: &Path) -> Self {
        let log = root.join("daemon.log");
        // Best effort: a daemon that cannot start leaves the compiles to run
        // as a build would without one, which is what the probe then checks.
        let _ = run(
            probe_command(exe, "daemon", root, config).arg("start"),
            &log,
            DAEMON_START_TIMEOUT,
        );
        let mut stop = probe_command(exe, "daemon", root, config);
        stop.arg("stop");
        Self { stop, log }
    }
}

impl Drop for ProbeDaemon {
    fn drop(&mut self) {
        // Nothing to report from a destructor; a failed stop leaves the
        // daemon to exit once it finds its socket removed with the fixture.
        let _ = run(&mut self.stop, &self.log, DAEMON_STOP_TIMEOUT);
    }
}

/// `daemon start` waits up to 8 s for readiness.
const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(30);
/// `daemon stop` waits up to 35 s for the drain.
const DAEMON_STOP_TIMEOUT: Duration = Duration::from_secs(45);

/// File-backed output avoids blocked pipes; the managed child owns its process
/// tree so a deadline also stops compiler descendants.
fn run(command: &mut Command, log: &Path, timeout: Duration) -> Result<()> {
    let file = fs::File::create(log)?;
    command
        .stdin(Stdio::null())
        .stdout(file.try_clone()?)
        .stderr(file);
    let mut child = command
        .invocation_spawn_in_group()
        .context("starting probe compiler")?;
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            if status.success() {
                return Ok(());
            }
            let mut output = Vec::new();
            fs::File::open(log)?.take(8192).read_to_end(&mut output)?;
            bail!(
                "compiler exited with {status}: {}",
                String::from_utf8_lossy(&output).trim()
            );
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            bail!(
                "probe compiler did not finish within {} ms",
                timeout.as_millis()
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn the_probe_daemon_starts_and_stops_with_the_probe_config() {
        let dir = tempfile::tempdir().unwrap();
        let record = dir.path().join("record");
        let config = dir.path().join("config.toml");
        fs::write(&config, "").unwrap();
        let kache = dir.path().join("kache");
        kache_fs::testutil::write_executable(
            &kache,
            "#!/bin/sh\n[ -f \"$KACHE_CONFIG\" ] && printf '%s %s\\n' \"$1\" \"$2\" >> record\n",
        );
        let command = probe_command(&kache, "daemon", dir.path(), &config);
        for variable in ["KACHE_SOCKET_PATH", "KACHE_TRUST_DOMAIN"] {
            assert!(
                command
                    .get_envs()
                    .any(|(name, value)| name == variable && value.is_none())
            );
        }
        let recorded = || fs::read_to_string(&record).unwrap_or_default();
        let daemon = ProbeDaemon::start(&kache, dir.path(), &config);
        assert_eq!(recorded(), "daemon start\n");
        drop(daemon);
        assert_eq!(recorded(), "daemon start\ndaemon stop\n");
    }

    #[test]
    fn failed_and_stalled_compilers_return_details_and_finish() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("compiler.log");
        let mut failed = Command::new("/bin/sh");
        failed.args(["-c", "echo probe-failure >&2; exit 7"]);
        let error = run(&mut failed, &log, Duration::from_secs(2)).unwrap_err();
        assert!(error.to_string().contains("probe-failure"));
        assert!(error.to_string().contains('7'));
        let mut stalled = Command::new("/bin/sh");
        let survivor = dir.path().join("surviving-descendant");
        stalled
            .args([
                "-c",
                "(sleep 0.2; printf survived > \"$1\") & wait",
                "doctor-probe",
            ])
            .arg(&survivor);
        let start = Instant::now();
        let error = run(&mut stalled, &log, Duration::from_millis(30)).unwrap_err();
        assert!(error.to_string().contains("did not finish"));
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            !survivor.exists(),
            "the timeout must terminate compiler descendants too"
        );
    }
}
