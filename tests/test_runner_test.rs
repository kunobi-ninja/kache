//! End-to-end coverage for `kache test-runner`, the opt-in Cargo target
//! runner that paces test binaries through the scheduler.
//!
//! A shell script named like a Cargo test binary (`probe-<16 hex>`) stands
//! in for the test. `PROBE_MODE` picks what it does. Its waiting loops give
//! up after a minute, so a failed test leaves nothing running. Unix-only: the
//! probe is a shell script and the signal checks are Unix signals.

#![cfg(unix)]

use std::fs;
use std::io::{Read, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// Only the env plumbing is shared; this file drives the Cargo-built binary,
// so the bootstrap helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::{hermetic_command, kill_group, lock_slots};

fn kache_binary() -> &'static str {
    env!("CARGO_BIN_EXE_kache")
}

const PROBE: &str = "probe-0123456789abcdef";
const INNER: &str = "inner-0123456789abcdef";

const PROBE_SCRIPT: &str = r#"#!/bin/sh
case "$PROBE_MODE" in
  exit7) exit 7 ;;
  abort) ulimit -c 0 2>/dev/null; kill -ABRT $$; sleep 5; exit 1 ;;
  echo) exec cat ;;
  env) printf 'lease=%s threads=%s\n' "${KACHE_TEST_LEASE-unset}" "${RUST_TEST_THREADS-unset}" ;;
  started) : > "$PROBE_DIR/started" ;;
  resume)
    printf '%s\n' "$RUST_TEST_THREADS" > "$PROBE_DIR/ready"
    i=0
    while [ ! -e "$PROBE_DIR/go" ] && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done
    [ -e "$PROBE_DIR/go" ] || exit 3
    # Resume a CPU phase under the original grant's libtest thread setting.
    i=0
    while [ "$i" -lt 10000 ]; do i=$((i + 1)); done
    printf '%s\n' "$RUST_TEST_THREADS" > "$PROBE_DIR/finished"
    ;;
  term)
    trap 'exit 0' TERM
    : > "$PROBE_DIR/ready"
    i=0
    while [ "$i" -lt 1200 ]; do sleep 0.05; i=$((i + 1)); done
    exit 3
    ;;
  nested)
    # Everything below relies on this test's lease; fail at once without it.
    [ -n "${KACHE_TEST_LEASE-}" ] || exit 13
    : > "$PROBE_DIR/ready"
    i=0
    while [ ! -e "$PROBE_DIR/go" ] && [ "$i" -lt 3000 ]; do sleep 0.02; i=$((i + 1)); done
    "$KACHE_BIN" test-runner "$PROBE_DIR/inner-0123456789abcdef" || exit 11
    mkdir -p "$PROBE_DIR/out"
    "$KACHE_BIN" rustc --crate-name nested --edition=2021 "$PROBE_DIR/lib.rs" \
      --crate-type lib --emit=dep-info,metadata,link \
      -C metadata=0123456789abcdef -C extra-filename=-0123456789abcdef \
      --out-dir "$PROBE_DIR/out" -L "dependency=$PROBE_DIR/out" || exit 12
    : > "$PROBE_DIR/done"
    ;;
  *) exit 99 ;;
esac
"#;

/// `CARGO_TARGET_<HOST>_RUNNER` for rustc's host, the variable `kache init`
/// exports.
fn host_runner_var() -> String {
    let output = Command::new("rustc").arg("-vV").output().unwrap();
    let version = String::from_utf8(output.stdout).unwrap();
    let host = version
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .expect("rustc -vV names the host");
    format!(
        "CARGO_TARGET_{}_RUNNER",
        host.to_ascii_uppercase().replace(['-', '.'], "_")
    )
}

/// A scratch directory holding the probe, its cache and its config.
struct Fixture {
    _daemon: common::DaemonGuard,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        kache_fs::testutil::write_executable(&dir.path().join(PROBE), PROBE_SCRIPT);
        kache_fs::testutil::write_executable(
            &dir.path().join(INNER),
            "#!/bin/sh\n: > \"$PROBE_DIR/inner-ran\"\n",
        );
        fs::write(dir.path().join("lib.rs"), "pub fn answer() -> u8 { 42 }\n").unwrap();
        Self {
            _daemon: common::DaemonGuard::new(kache_binary(), dir.path().join("cache")),
            dir,
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn cache(&self) -> PathBuf {
        self.path().join("cache")
    }

    fn probe(&self) -> PathBuf {
        self.path().join(PROBE)
    }

    /// `kache test-runner <program> <args>` in its own process group, with
    /// every variable the runner reads cleared.
    fn runner(&self, program: &Path, mode: &str) -> Command {
        self.runner_of(Path::new(kache_binary()), program, mode)
    }

    /// [`Self::runner`] with another `kache`.
    fn runner_of(&self, kache: &Path, program: &Path, mode: &str) -> Command {
        let mut command = hermetic_command(
            kache,
            &self.cache(),
            Some(&self.path().join("missing-kache.toml")),
        );
        command
            .arg("test-runner")
            .arg(program)
            .env("PROBE_MODE", mode)
            .env("PROBE_DIR", self.path())
            .env("KACHE_BIN", kache_binary())
            .env_remove("KACHE_TEST_LEASE")
            .env_remove("RUST_TEST_THREADS")
            .env_remove("KACHE_SCHEDULER")
            .env_remove("KACHE_DISABLED")
            .process_group(0);
        for (name, _) in std::env::vars_os() {
            let text = name.to_string_lossy();
            // `kache init` may have exported a runner for this machine.
            let runner = text.starts_with("CARGO_TARGET_") && text.ends_with("_RUNNER");
            if text.starts_with("NEXTEST") || runner {
                command.env_remove(name);
            }
        }
        command
    }

    fn events(&self) -> Vec<serde_json::Value> {
        fs::read_to_string(self.cache().join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }
}

/// Wait for `child`, killing its whole process group at `timeout`.
fn finish(mut child: Child, timeout: Duration) -> Output {
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            kill_group(&child);
            let _ = child.wait();
            let output = collect(child, ExitStatus::from_raw(0));
            panic!(
                "test runner still running after {timeout:?}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    collect(child, status)
}

fn collect(mut child: Child, status: ExitStatus) -> Output {
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    if let Some(mut pipe) = child.stdout.take() {
        pipe.read_to_end(&mut stdout).unwrap();
    }
    if let Some(mut pipe) = child.stderr.take() {
        pipe.read_to_end(&mut stderr).unwrap();
    }
    Output {
        status,
        stdout,
        stderr,
    }
}

fn run(mut command: Command) -> Output {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn kache test-runner");
    finish(child, Duration::from_secs(60))
}

fn wait_for_file(path: &Path, child: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !path.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the runner exited before {} appeared",
            path.display()
        );
        if Instant::now() >= deadline {
            kill_group(child);
            panic!("{} never appeared", path.display());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Wait until the runner ignores SIGINT and SIGQUIT and catches SIGTERM and
/// SIGHUP. It sets them up only after it spawns the test, so a test that is
/// ready says nothing about the runner. Linux shows them in /proc; elsewhere
/// a grace period stands in.
fn wait_for_handlers(child: &mut Child) {
    #[cfg(target_os = "linux")]
    {
        let status = format!("/proc/{}/status", child.id());
        let bit = |signal: libc::c_int| 1u64 << (signal - 1);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let text = fs::read_to_string(&status).unwrap_or_default();
            let mask = |field: &str| {
                text.lines()
                    .find_map(|line| line.strip_prefix(field))
                    .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
                    .unwrap_or(0)
            };
            let ignored = mask("SigIgn:");
            let caught = mask("SigCgt:");
            if ignored & bit(libc::SIGINT) != 0
                && ignored & bit(libc::SIGQUIT) != 0
                && caught & bit(libc::SIGTERM) != 0
                && caught & bit(libc::SIGHUP) != 0
            {
                return;
            }
            assert!(
                child.try_wait().unwrap().is_none(),
                "the runner exited before it handled signals"
            );
            if Instant::now() >= deadline {
                kill_group(child);
                panic!("the runner never set up its signal handlers:\n{text}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = child;
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// The permit pool size kache uses on this machine.
fn pool() -> u32 {
    std::thread::available_parallelism().map_or(1, |n| n.get() as u32)
}

#[test]
fn exit_codes_pass_through_scheduled_and_plain() {
    let fixture = Fixture::new();
    let scheduled = run(fixture.runner(&fixture.probe(), "exit7"));
    assert_eq!(scheduled.status.code(), Some(7), "{scheduled:?}");

    let fixture = Fixture::new();
    let mut plain = fixture.runner(&fixture.probe(), "exit7");
    plain.env("KACHE_SCHEDULER", "0");
    let plain = run(plain);
    assert_eq!(plain.status.code(), Some(7), "{plain:?}");
    assert!(
        !fixture.cache().join("scheduler").exists(),
        "with the scheduler off the runner leaves no lease files"
    );

    // A relative config path cannot resolve once the working directory is
    // gone. Without a config there is no cache to lease, and the runner
    // becomes the test.
    let fixture = Fixture::new();
    let gone = fixture.path().join("gone");
    fs::create_dir(&gone).unwrap();
    let gone_c = std::ffi::CString::new(gone.as_os_str().as_encoded_bytes()).unwrap();
    let mut exec = fixture.runner(&fixture.probe(), "exit7");
    exec.current_dir(&gone).env("KACHE_CONFIG", "kache.toml");
    // SAFETY: rmdir is async-signal-safe, and the path was built beforehand.
    unsafe {
        std::os::unix::process::CommandExt::pre_exec(&mut exec, move || {
            if libc::rmdir(gone_c.as_ptr()) == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        });
    }
    let exec = run(exec);
    assert!(!gone.exists());
    assert_eq!(exec.status.code(), Some(7), "{exec:?}");
}

#[test]
fn an_unscheduled_test_holds_target_protection_until_exit() {
    let fixture = Fixture::new();
    let mut command = fixture.runner(&fixture.probe(), "term");
    command
        .env("KACHE_SCHEDULER", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = command.spawn().unwrap();
    wait_for_file(&fixture.path().join("ready"), &mut child);
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(common::target_use_lock(
            &fixture.cache(),
            fixture.probe().parent().unwrap(),
        ))
        .unwrap();
    assert!(matches!(lock.try_lock(), Err(fs::TryLockError::WouldBlock)));
    kill_group(&child);
    let _ = child.wait().unwrap();
    lock.lock().unwrap();
    lock.unlock().unwrap();
}

#[test]
fn a_test_waiting_for_target_cleanup_says_so_unless_cargo_is_quiet() {
    const WAITING: &str = "kache: waiting for target cleanup to finish\n";
    for quiet in [false, true] {
        let fixture = Fixture::new();
        fs::create_dir_all(fixture.cache()).unwrap();
        // Held the way `kache clean` and the daemon hold it while they delete
        // the target the test binary runs from.
        let lock = common::target_use_lock(&fixture.cache(), fixture.probe().parent().unwrap());
        fs::create_dir_all(lock.parent().unwrap()).unwrap();
        let cleanup = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock)
            .unwrap();
        cleanup.lock().unwrap();
        let started = fixture.path().join("started");
        let stderr = fixture.path().join("stderr");
        let mut command = fixture.runner(&fixture.probe(), "started");
        // `cargo test -q` passes the test binary `--quiet`.
        command
            .args(quiet.then_some("--quiet"))
            .env("KACHE_SCHEDULER", "0")
            .stdout(Stdio::null())
            .stderr(fs::File::create(&stderr).unwrap());
        for (name, _) in std::env::vars_os() {
            let name_text = name.to_string_lossy();
            if name_text.starts_with("KACHE_S3_") || name_text.starts_with("AWS_") {
                command.env_remove(&name);
            }
        }
        let mut child = command.spawn().unwrap();
        if quiet {
            std::thread::sleep(Duration::from_millis(500));
        } else {
            let deadline = Instant::now() + Duration::from_secs(30);
            while !fs::read_to_string(&stderr).unwrap().contains(WAITING) {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "the runner exited without waiting"
                );
                assert!(Instant::now() < deadline, "the runner never said it waits");
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(
            !started.exists(),
            "quiet={quiet}: the test started while cleanup held the lock"
        );

        cleanup.unlock().unwrap();
        assert!(child.wait().unwrap().success(), "quiet={quiet}");
        assert!(started.exists(), "quiet={quiet}: the test never started");
        let said = fs::read_to_string(&stderr).unwrap();
        assert_eq!(said.matches(WAITING).count(), usize::from(!quiet), "{said}");
    }
}

/// `kache init` exports `CARGO_TARGET_<HOST>_RUNNER`, which Cargo ranks
/// above the project's own runner. The test still runs under that runner.
#[test]
fn a_project_runner_the_exported_variable_hides_still_runs() {
    for (exported, scheduler) in [(true, "1"), (true, "0"), (false, "1")] {
        let fixture = Fixture::new();
        kache_fs::testutil::write_executable(
            &fixture.path().join("wrap"),
            "#!/bin/sh\n: > \"$PROBE_DIR/wrapped\"\nexec \"$@\"\n",
        );
        fs::create_dir(fixture.path().join(".cargo")).unwrap();
        fs::write(
            fixture.path().join(".cargo/config.toml"),
            "[target.'cfg(unix)']\nrunner = ['./wrap']\n",
        )
        .unwrap();
        let mut command = fixture.runner(&fixture.probe(), "exit7");
        command
            .current_dir(fixture.path())
            .env("PWD", fixture.path())
            .env("KACHE_SCHEDULER", scheduler)
            .env("CARGO_HOME", fixture.path().join("cargo-home"));
        if exported {
            command.env(host_runner_var(), "kache test-runner");
        }
        let output = run(command);
        assert_eq!(output.status.code(), Some(7), "{output:?}");
        // Without the variable Cargo already chose kache over the project's
        // runner, so there is nothing to run the test under.
        assert_eq!(
            fixture.path().join("wrapped").exists(),
            exported,
            "exported={exported} scheduler={scheduler}: {output:?}"
        );
    }
}

/// A project runner that starts `kache test-runner` again gets the test
/// binary once, not a loop of itself.
#[test]
fn a_project_runner_that_starts_kache_again_does_not_loop() {
    let fixture = Fixture::new();
    kache_fs::testutil::write_executable(
        &fixture.path().join("wrap"),
        "#!/bin/sh\necho x >> \"$PROBE_DIR/wrapped\"\nexec \"$@\"\n",
    );
    fs::create_dir(fixture.path().join(".cargo")).unwrap();
    fs::write(
        fixture.path().join(".cargo/config.toml"),
        format!(
            "[target.'cfg(unix)']\nrunner = ['./wrap', '{}', 'test-runner']\n",
            kache_binary()
        ),
    )
    .unwrap();
    let mut command = fixture.runner(&fixture.probe(), "exit7");
    command
        .current_dir(fixture.path())
        .env("PWD", fixture.path())
        .env("CARGO_HOME", fixture.path().join("cargo-home"))
        .env(host_runner_var(), "kache test-runner");
    let output = run(command);
    assert_eq!(output.status.code(), Some(7), "{output:?}");
    assert_eq!(
        fs::read_to_string(fixture.path().join("wrapped")).unwrap(),
        "x\n"
    );
}

/// Cargo refuses two matching `cfg` runners. The runner refuses too, rather
/// than run the test under neither.
#[test]
fn two_matching_project_runners_fail_the_test() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.path().join(".cargo")).unwrap();
    fs::write(
        fixture.path().join(".cargo/config.toml"),
        "[target.'cfg(unix)']\nrunner = 'a'\n[target.'cfg(all())']\nrunner = 'b'\n",
    )
    .unwrap();
    let mut command = fixture.runner(&fixture.probe(), "started");
    command
        .current_dir(fixture.path())
        .env("PWD", fixture.path())
        .env("CARGO_HOME", fixture.path().join("cargo-home"))
        .env(host_runner_var(), "kache test-runner");
    let output = run(command);
    assert_eq!(output.status.code(), Some(101), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot tell which runner Cargo would use"),
        "{stderr}"
    );
    assert!(!fixture.path().join("started").exists());

    // One runner in the package, none where Cargo may have started ($PWD).
    fs::write(
        fixture.path().join(".cargo/config.toml"),
        "[target.'cfg(unix)']\nrunner = 'a'\n",
    )
    .unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let mut command = fixture.runner(&fixture.probe(), "started");
    command
        .current_dir(fixture.path())
        .env("PWD", elsewhere.path())
        .env("CARGO_HOME", fixture.path().join("cargo-home"))
        .env(host_runner_var(), "kache test-runner");
    let output = run(command);
    assert_eq!(output.status.code(), Some(101), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("configure different runners"), "{stderr}");
}

/// `kache` exits at once, running nothing, when it sees the variables of a
/// compiler probe or a build-script launch. The runner is dispatched before
/// those checks, so a test inherits them and still runs.
#[test]
fn a_test_runs_under_the_probe_and_build_script_variables() {
    let fixture = Fixture::new();
    for (name, value) in [
        ("KACHE_FAMILY_PROBE_ACTIVE", "1"),
        ("KACHE_BUILD_SCRIPT_PATH", "/nonexistent/build-script-build"),
    ] {
        let mut command = fixture.runner(&fixture.probe(), "exit7");
        command.env(name, value);
        let output = run(command);
        assert_eq!(output.status.code(), Some(7), "{name}: {output:?}");
    }
}

#[test]
fn a_missing_binary_fails_like_a_failed_test() {
    let fixture = Fixture::new();
    let missing = fixture.path().join("gone-0123456789abcdef");
    let scheduled = run(fixture.runner(&missing, "exit7"));
    assert_eq!(scheduled.status.code(), Some(101), "{scheduled:?}");
    let mut plain = fixture.runner(&missing, "exit7");
    plain.env("KACHE_SCHEDULER", "0");
    assert_eq!(run(plain).status.code(), Some(101));

    let mut bare = hermetic_command(kache_binary(), &fixture.cache(), None);
    bare.arg("test-runner");
    assert_eq!(run(bare).status.code(), Some(101), "no binary to run");
}

#[test]
fn a_signal_death_passes_through() {
    let fixture = Fixture::new();
    let scheduled = run(fixture.runner(&fixture.probe(), "abort"));
    assert_eq!(
        scheduled.status.signal(),
        Some(libc::SIGABRT),
        "{scheduled:?}"
    );

    let mut plain = fixture.runner(&fixture.probe(), "abort");
    plain.env("KACHE_SCHEDULER", "0");
    let plain = run(plain);
    assert_eq!(plain.status.signal(), Some(libc::SIGABRT), "{plain:?}");
}

#[test]
fn stdin_reaches_the_test() {
    let fixture = Fixture::new();
    let mut child = fixture
        .runner(&fixture.probe(), "echo")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"hello\n").unwrap();
    let output = finish(child, Duration::from_secs(60));
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"hello\n");
}

#[test]
fn only_a_scheduled_test_sees_the_lease() {
    let fixture = Fixture::new();
    let env_of = |command: Command| {
        let output = run(command);
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };

    let scheduled = env_of(fixture.runner(&fixture.probe(), "env"));
    let pool = pool();
    if pool > 1 {
        let tests = fixture.cache().join("scheduler/tests");
        let threads = pool - (pool / 4).max(1);
        assert!(
            scheduled.starts_with(&format!("lease={}/", tests.display())),
            "a scheduled test gets the absolute marker path: {scheduled}"
        );
        assert!(
            scheduled.ends_with(&format!(" threads={threads}\n")),
            "an elastic lease sets the thread count to the slots held: {scheduled}"
        );
    } else {
        assert_eq!(scheduled, "lease=unset threads=unset\n", "no test slots");
    }

    let mut declared = fixture.runner(&fixture.probe(), "env");
    declared.env("RUST_TEST_THREADS", "1");
    let declared = env_of(declared);
    assert!(
        declared.ends_with(" threads=1\n"),
        "a declared thread count is left alone: {declared}"
    );

    let mut off = fixture.runner(&fixture.probe(), "env");
    off.env("KACHE_SCHEDULER", "0");
    assert_eq!(env_of(off), "lease=unset threads=unset\n");

    let mut listing = fixture.runner(&fixture.probe(), "env");
    listing.arg("--list");
    assert_eq!(env_of(listing), "lease=unset threads=unset\n");

    // The runner execs this at once, so it must not be written through a
    // descriptor another thread's fork could still hold (ETXTBSY).
    let unhashed = fixture.path().join("demo");
    kache_fs::testutil::write_executable(&unhashed, PROBE_SCRIPT);
    assert_eq!(
        env_of(fixture.runner(&unhashed, "env")),
        "lease=unset threads=unset\n"
    );
}

#[test]
fn a_stored_pressure_ceiling_narrows_an_elastic_lease_only_when_opted_in() {
    let pool = pool();
    let threads = pool - (pool / 4).max(1);
    if threads < 2 {
        eprintln!("skipped: fewer than two test slots");
        return;
    }
    let fixture = Fixture::new();
    // A ceiling of one slot, lowered just now. Every live reading keeps it
    // at one: a calm one only starts the 10 s calm run, an unknown one
    // leaves it, and warning or critical never raise it.
    let threads_with = |experiment: Option<&str>, check: &str| {
        let root = fixture.cache().join("scheduler");
        fs::create_dir_all(&root).unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis();
        fs::write(root.join("pressure"), format!("1 {now} -")).unwrap();
        let mut command = fixture.runner(&fixture.probe(), "env");
        command.env("KACHE_SCHEDULER_MEMORY_PRESSURE", check);
        if let Some(value) = experiment {
            command.env("KACHE_SCHEDULER_TEST_MEMORY_PRESSURE", value);
        }
        let output = run(command);
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };

    let off = threads_with(None, "1");
    assert!(
        off.ends_with(&format!(" threads={threads}\n")),
        "off by default: {off}"
    );
    let on = threads_with(Some("1"), "1");
    assert!(
        on.ends_with(" threads=1\n"),
        "the ceiling leaves the floor: {on}"
    );
    let unchecked = threads_with(Some("1"), "0");
    assert!(
        unchecked.ends_with(&format!(" threads={threads}\n")),
        "with the check off the runner ignores the ceiling: {unchecked}"
    );
}

#[test]
fn termination_reaches_the_test_and_interrupts_do_not_kill_the_runner() {
    let fixture = Fixture::new();
    let mut child = fixture
        .runner(&fixture.probe(), "term")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_file(&fixture.path().join("ready"), &mut child);
    wait_for_handlers(&mut child);
    let pid = child.id() as libc::pid_t;

    // SAFETY: signals the runner process only.
    unsafe { libc::kill(pid, libc::SIGINT) };
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        child.try_wait().unwrap().is_none(),
        "the runner ignores an interrupt aimed at it alone"
    );

    // SAFETY: as above.
    unsafe { libc::kill(pid, libc::SIGTERM) };
    let output = finish(child, Duration::from_secs(30));
    assert_eq!(
        output.status.code(),
        Some(0),
        "the test trapped the forwarded SIGTERM and exited 0: {output:?}"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_paused_elastic_test_admits_a_peer_then_resumes_with_its_original_threads() {
    if pool() < 3 {
        return; // The test needs two test slots and the compile reserve.
    }
    let fixture = Fixture::new();
    let mut first = fixture.runner(&fixture.probe(), "resume").spawn().unwrap();
    let ready = fixture.path().join("ready");
    wait_for_file(&ready, &mut first);
    let peer = fixture
        .runner(&fixture.probe(), "started")
        .env("RUST_TEST_THREADS", "1")
        .spawn()
        .unwrap();
    assert!(finish(peer, Duration::from_secs(20)).status.success());
    assert!(fixture.path().join("started").exists());
    assert!(first.try_wait().unwrap().is_none());
    let threads = fs::read_to_string(ready).unwrap();
    assert!(threads.trim().parse::<u32>().unwrap() > 1);
    fs::write(fixture.path().join("go"), b"").unwrap();
    assert!(finish(first, Duration::from_secs(10)).status.success());
    assert_eq!(
        fs::read_to_string(fixture.path().join("finished")).unwrap(),
        threads
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn a_paused_fixed_test_keeps_every_promised_slot() {
    let pool = pool();
    let slots = pool - (pool / 4).max(1);
    if slots < 2 {
        return;
    }
    let fixture = Fixture::new();
    let mut first = fixture
        .runner(&fixture.probe(), "resume")
        .env("RUST_TEST_THREADS", slots.to_string())
        .spawn()
        .unwrap();
    wait_for_file(&fixture.path().join("ready"), &mut first);
    let initially_free = lock_slots(&fixture.cache(), 0..pool);
    assert_eq!(initially_free.len() as u32, pool - slots);
    // Cover a full five-sample window while the child is idle.
    std::thread::sleep(Duration::from_secs(7));
    assert!(lock_slots(&fixture.cache(), 0..pool).is_empty());
    fs::write(fixture.path().join("go"), b"").unwrap();
    assert!(finish(first, Duration::from_secs(10)).status.success());
    assert_eq!(lock_slots(&fixture.cache(), 0..pool).len() as u32, slots);
}

/// The regression the runner exists for: with every slot busy, a test
/// binary must not start until one frees up.
#[test]
fn a_test_waits_for_a_free_slot() {
    let pool = pool();
    if pool < 2 {
        eprintln!("skipped: a pool of one has no test slots");
        return;
    }
    let fixture = Fixture::new();
    // The first launch of a freshly built binary can take seconds (macOS
    // scans it). Launch it once so the wait below is the runner's own.
    let mut warm = fixture.runner(&fixture.probe(), "exit7");
    warm.env("KACHE_SCHEDULER", "0");
    assert_eq!(run(warm).status.code(), Some(7));

    let held = lock_slots(&fixture.cache(), 0..pool + 8);
    assert_eq!(held.len() as u32, pool + 8);

    let mut child = fixture
        .runner(&fixture.probe(), "started")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(500));
    let started = fixture.path().join("started");
    assert!(
        !started.exists(),
        "the test started while every slot was held"
    );
    assert!(child.try_wait().unwrap().is_none());

    drop(held);
    let output = finish(child, Duration::from_secs(60));
    assert!(output.status.success(), "{output:?}");
    assert!(started.exists(), "the test ran once a slot was free");
}

#[test]
fn a_queued_runner_whose_parent_dies_leaves_without_running_the_test() {
    let pool = pool();
    if pool < 2 {
        eprintln!("skipped: a pool of one has no test slots");
        return;
    }
    let fixture = Fixture::new();
    // The first launch of a freshly built binary can take seconds. Launch it
    // once, unscheduled as in a_test_waits_for_a_free_slot.
    let mut warm = fixture.runner(&fixture.probe(), "exit7");
    warm.env("KACHE_SCHEDULER", "0");
    assert_eq!(run(warm).status.code(), Some(7));

    let held = lock_slots(&fixture.cache(), 0..pool + 8);
    assert_eq!(held.len() as u32, pool + 8);
    let mut shell = common::behind_a_shell(&fixture.runner(&fixture.probe(), "started"));
    common::wait_until_queued(&shell, &fixture.cache(), "the runner never queued");

    common::wait_for_orphan_exit(&mut shell, "the orphaned runner kept waiting");
    assert!(
        !fixture.path().join("started").exists(),
        "an orphaned runner ran its test"
    );
    assert_eq!(
        common::queue_tickets(&fixture.cache()),
        0,
        "the runner left its ticket behind"
    );
    drop(held);
}

/// A test that runs `kache test-runner` and a cached compile inside itself
/// while every slot is held must finish: the nested processes are covered
/// by the outer test's lease.
#[test]
fn nested_runners_and_compiles_do_not_deadlock() {
    if pool() < 2 {
        eprintln!("skipped: a pool of one has no test slots, so no lease to inherit");
        return;
    }
    let fixture = Fixture::new();
    let mut child = fixture
        .runner(&fixture.probe(), "nested")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_file(&fixture.path().join("ready"), &mut child);
    // The runner holds the test slots; take every other one, as running
    // compiles would.
    let _held = lock_slots(&fixture.cache(), 0..pool() + 8);
    fs::write(fixture.path().join("go"), b"go").unwrap();

    let output = finish(child, Duration::from_secs(90));
    assert!(
        output.status.success(),
        "nested run failed: {:?}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(fixture.path().join("inner-ran").exists());
    assert!(fixture.path().join("done").exists());
    let events = fixture.events();
    assert!(
        events
            .iter()
            .any(|event| event["crate_name"] == "nested" && event["result"] == "miss"),
        "the nested compile must take the scheduled miss path: {events:#?}"
    );
}

/// Cargo points `DYLD_FALLBACK_LIBRARY_PATH` at the Rust dylibs for `cargo
/// run` and `cargo test`. The released `kache` and `kache-engine` run with
/// the hardened runtime, and dyld removes every `DYLD_*` variable from their
/// environment, so a binary linked against libstd as a dylib (Bevy's
/// `dynamic_linking`) could not start under the runner (#1737). The copies
/// here are signed the same way, without a certificate.
#[cfg(target_os = "macos")]
#[test]
fn a_hardened_runner_passes_the_dyld_variables_on() {
    let fixture = Fixture::new();
    let bin = fixture.path().join("bin");
    fs::create_dir(&bin).unwrap();
    for name in ["kache", "kache-engine"] {
        fs::copy(
            Path::new(kache_binary()).with_file_name(name),
            bin.join(name),
        )
        .unwrap();
    }
    let signed = Command::new("codesign")
        .args(["--force", "--sign", "-", "--options", "runtime"])
        .arg(bin.join("kache"))
        .arg(bin.join("kache-engine"))
        .output()
        .unwrap();
    assert!(signed.status.success(), "{signed:?}");

    let libdir = Command::new("rustc")
        .args(["--print", "target-libdir"])
        .output()
        .unwrap();
    let libdir = String::from_utf8(libdir.stdout).unwrap();
    let source = fixture.path().join("dylinked.rs");
    fs::write(
        &source,
        r#"fn main() { println!("{}", std::env::var("DYLD_LIBRARY_PATH").unwrap_or_default()); }"#,
    )
    .unwrap();
    let hashed = fixture.path().join("dylinked-0123456789abcdef");
    let built = Command::new("rustc")
        .args(["-C", "prefer-dynamic", "-o"])
        .arg(&hashed)
        .arg(&source)
        .env_remove("RUSTC_WRAPPER")
        .output()
        .unwrap();
    assert!(built.status.success(), "{built:?}");
    let unhashed = fixture.path().join("dylinked");
    fs::copy(&hashed, &unhashed).unwrap();
    let alone = Command::new(&hashed)
        .env_remove("DYLD_FALLBACK_LIBRARY_PATH")
        .env_remove("DYLD_LIBRARY_PATH")
        .output()
        .unwrap();
    assert!(
        !alone.status.success(),
        "the probe needs Cargo's library path to find libstd: {alone:?}"
    );

    // Scheduled, unscheduled, and `cargo run`'s binary, which has no hash.
    for (program, scheduler) in [(&hashed, None), (&hashed, Some("0")), (&unhashed, None)] {
        let mut command = fixture.runner_of(&bin.join("kache"), program, "unused");
        command
            .env("DYLD_FALLBACK_LIBRARY_PATH", libdir.trim_end())
            .env("DYLD_LIBRARY_PATH", "/kache-1737");
        if let Some(scheduler) = scheduler {
            command.env("KACHE_SCHEDULER", scheduler);
        }
        let output = run(command);
        assert!(
            output.status.success(),
            "{} with KACHE_SCHEDULER={scheduler:?}: {output:?}",
            program.display()
        );
        assert_eq!(output.stdout, b"/kache-1737\n");
    }
}
