//! End-to-end coverage of a paced step, once for every registered step hook.
//!
//! The tools are fakes from the fixture list in `common`. Their waiting loops
//! give up after a minute, so a failed test leaves nothing running. Unix-only:
//! the fake tools are shell scripts and the signal checks are Unix signals.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::Duration;

// Only the env plumbing, the fixtures and the process and scheduler helpers
// are shared; this file drives the Cargo-built binary, so the bootstrap
// helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::process::{finish, kill_group, run, spawn, wait_for_file};
use common::scheduler::{held_permits, lock_slots, pool, wait_until_queued};
use common::{StepFixture, hermetic_command, step_fixtures, strip_ambient_kache_env};

const UNIT: &str = "example.com/kacheprobe";

/// Arguments with which every fixture's tool waits for a slot.
const PACED_ARGS: &[&str] = &["-o", "x"];

/// Waits for `$D/release`, a minute at most.
const WAIT_FOR_RELEASE: &str = "i=0
while [ ! -e \"$D/release\" ] && [ \"$i\" -lt 1200 ]; do sleep 0.05; i=$((i + 1)); done
[ -e \"$D/release\" ] || exit 3
";

fn kache_binary() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_kache"))
}

/// One step hook, and a scratch directory with its fake tools, their cache and
/// their marker files. The tools see the directory as `$D`.
struct Case {
    hook: StepFixture,
    dir: tempfile::TempDir,
}

impl Case {
    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn cache(&self) -> PathBuf {
        self.path().join("cache")
    }

    /// A fake tool the hook paces, in a root of its own.
    fn tool(&self, name: &str, script: &str) -> PathBuf {
        (self.hook.paced_tool)(&self.path().join(name), self.hook.kind, script)
    }

    /// A paced step of `kind` that signals `$D/ready` and waits for
    /// `$D/release`.
    fn holding_tool(&self, kind: &str) -> PathBuf {
        let script = format!(": > \"$D/ready\"\n{WAIT_FOR_RELEASE}");
        (self.hook.paced_tool)(&self.path().join("holder"), kind, &script)
    }

    fn release(&self) {
        fs::write(self.path().join("release"), "").unwrap();
    }

    /// The hook's command through the frontend at `program`, with every
    /// variable it reads cleared. Memory pressure is off: on a machine short
    /// of memory it would hold back slots these tests count.
    fn command(&self, program: &Path) -> Command {
        let cache = self.cache();
        let mut command =
            hermetic_command(program, &cache, Some(&cache.join("missing-kache.toml")));
        strip_ambient_kache_env(&mut command);
        command
            .arg(self.hook.command)
            .env("D", self.path())
            .env("KACHE_SCHEDULER_MEMORY_PRESSURE", "0")
            .env_remove(self.hook.unit_env);
        command
    }

    fn step(&self, tool: &Path, args: &[&str]) -> Command {
        let mut command = self.command(kache_binary());
        command.arg(tool).args(args);
        command
    }

    /// [`Self::step`] for the unit [`UNIT`], run from a given root.
    fn unit_step(&self, tool: &Path) -> Command {
        let mut command = self.command(kache_binary());
        command
            .arg(format!("--root={}", self.path().display()))
            .arg(tool)
            .args(PACED_ARGS)
            .env(self.hook.unit_env, UNIT);
        command
    }

    fn config_file(&self, text: &str) -> PathBuf {
        let path = self.path().join("kache.toml");
        fs::write(&path, text).unwrap();
        path
    }

    fn events(&self) -> Vec<serde_json::Value> {
        fs::read_to_string(self.cache().join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    /// Names of the weight files recorded so far.
    fn weights(&self) -> Vec<String> {
        fs::read_dir(self.cache().join("scheduler/weights"))
            .into_iter()
            .flatten()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect()
    }

    /// Run a step of `kind` that holds until released, and report how many
    /// permits were held meanwhile.
    fn permits_held(&self, kind: &str, configure: impl FnOnce(&mut Command)) -> usize {
        let mut command = self.step(&self.holding_tool(kind), PACED_ARGS);
        configure(&mut command);
        let mut child = spawn(command);
        wait_for_file(&self.path().join("ready"), &mut child);
        let held = held_permits(&self.cache(), 0..pool());
        self.release();
        assert_success(&finish(child, Duration::from_secs(30)));
        held
    }
}

/// A fresh case for every registered step hook.
fn cases() -> impl Iterator<Item = Case> {
    step_fixtures().into_iter().map(|hook| Case {
        hook,
        dir: tempfile::tempdir().unwrap(),
    })
}

fn assert_success(output: &Output) {
    assert_eq!(output.status.code(), Some(0), "{output:?}");
}

fn make_unrunnable(tool: &Path) {
    fs::set_permissions(tool, fs::Permissions::from_mode(0o644)).unwrap();
}

/// Copy a binary in a child process, so a concurrent fork of this test process
/// cannot inherit a writable executable and fail with ETXTBSY.
fn copy_binary(from: &Path, to: &Path) {
    let copied = Command::new("cp")
        .arg("-p")
        .arg(from)
        .arg(to)
        .status()
        .unwrap();
    assert!(copied.success(), "{copied}");
}

#[test]
fn every_registered_step_hook_has_a_fixture() {
    let registered: Vec<_> = kache_shims::toolchain::toolchains()
        .iter()
        .flat_map(|toolchain| toolchain.step_hooks)
        .map(|hook| hook.command)
        .collect();
    let covered: Vec<_> = step_fixtures()
        .iter()
        .map(|fixture| fixture.command)
        .collect();
    assert!(!registered.is_empty(), "no step hook is registered");
    assert_eq!(covered, registered);
}

#[test]
fn a_direct_step_runs_unchanged_with_its_exit_code() {
    for case in cases() {
        let script = "printf '%s|' \"$@\"\nprintf '%s' \"${KACHE_ACTIVE-unset}\"\nexit 7\n";
        let paced = case.tool("paced", script);
        let other = case.path().join("other");
        kache_fs::testutil::write_executable(&other, format!("#!/bin/sh\n{script}"));
        for (tool, args) in [(&paced, case.hook.direct_args), (&other, &["a", "b c"])] {
            let expected = format!("{}|unset", args.join("|"));
            // Under its own name the client runs the step. Under another name
            // it leaves the step to the engine.
            for arg0 in ["kache", "renamed-client"] {
                let mut command = case.step(tool, args);
                command.arg0(arg0);
                let output = run(command);
                assert_eq!(output.status.code(), Some(7), "{arg0}: {output:?}");
                assert_eq!(
                    String::from_utf8_lossy(&output.stdout),
                    expected,
                    "{arg0}: {}",
                    tool.display()
                );
            }
        }
        assert!(
            !case.cache().join("scheduler").exists(),
            "a direct step asked the scheduler for a slot"
        );
    }
}

#[test]
fn a_config_error_runs_a_paced_step_unchanged() {
    for case in cases() {
        // Valid TOML that configuration loading rejects.
        let config = case.config_file("[cache]\nbuild_script_image = \"x\"\n");
        let held = case.permits_held(case.hook.kind, |command| {
            command.env("KACHE_CONFIG", config);
        });
        assert_eq!(held, 0);
    }
}

#[test]
fn a_disabled_scheduler_runs_a_paced_step_unchanged() {
    for case in cases() {
        let config = case.config_file("[cache]\nscheduler = false\n");
        let held = case.permits_held(case.hook.kind, |command| {
            command.env("KACHE_CONFIG", config);
        });
        assert_eq!(held, 0);
    }
}

#[test]
fn a_disabled_kache_runs_a_paced_step_unchanged() {
    for case in cases() {
        let held = case.permits_held(case.hook.kind, |command| {
            command.env("KACHE_DISABLED", "1");
        });
        assert_eq!(held, 0);
    }
}

#[test]
fn a_paced_step_holds_a_permit_a_second_process_sees() {
    for case in cases() {
        assert_eq!(case.permits_held(case.hook.kind, |_| {}), 1);
    }
}

#[test]
fn a_link_step_holds_two_permits() {
    if pool() < 2 {
        eprintln!("skipping a_link_step_holds_two_permits: a one-slot pool");
        return;
    }
    for case in cases() {
        assert_eq!(case.permits_held(case.hook.link_kind, |_| {}), 2);
    }
}

#[test]
fn parallel_steps_never_exceed_the_free_slots() {
    for case in cases() {
        let _held = lock_slots(&case.cache(), 1..pool());
        let tool = case.tool(
            "step",
            &format!(
                "mkdir \"$D/run.$$\"
{WAIT_FOR_RELEASE}ls -d \"$D\"/run.* | wc -l >> \"$D/seen\"
rmdir \"$D/run.$$\"
"
            ),
        );
        let mut children: Vec<Child> = (0..4)
            .map(|_| spawn(case.step(&tool, PACED_ARGS)))
            .collect();
        // One slot is free, so one step runs and the other three queue.
        wait_until_queued(&case.cache(), 3, &mut children[0]);
        case.release();
        for child in children {
            assert_success(&finish(child, Duration::from_secs(60)));
        }
        let seen = fs::read_to_string(case.path().join("seen")).unwrap();
        let counts: Vec<&str> = seen.lines().map(str::trim).collect();
        assert_eq!(counts, ["1"; 4], "{seen:?}");
    }
}

#[test]
fn a_sigkilled_holder_frees_its_slot() {
    for case in cases() {
        let _held = lock_slots(&case.cache(), 1..pool());
        let mut holder = spawn(case.step(&case.holding_tool(case.hook.kind), PACED_ARGS));
        wait_for_file(&case.path().join("ready"), &mut holder);
        let tool = case.tool("waiter", ": > \"$D/waiter-ran\"\n");
        let mut waiter = spawn(case.step(&tool, PACED_ARGS));
        wait_until_queued(&case.cache(), 1, &mut waiter);
        assert!(!case.path().join("waiter-ran").exists());
        kill_group(&holder);
        let _ = holder.wait();
        assert_success(&finish(waiter, Duration::from_secs(10)));
        assert!(case.path().join("waiter-ran").exists());
    }
}

#[test]
fn a_terminated_waiter_leaves_no_live_ticket() {
    for case in cases() {
        let held = lock_slots(&case.cache(), 0..pool());
        let tool = case.tool("step", ": > \"$D/ran\"\n");
        let mut waiter = spawn(case.step(&tool, PACED_ARGS));
        wait_until_queued(&case.cache(), 1, &mut waiter);
        // SAFETY: signals the one waiting process.
        unsafe { libc::kill(waiter.id() as libc::pid_t, libc::SIGTERM) };
        let ended = finish(waiter, Duration::from_secs(10));
        assert!(!ended.status.success(), "{ended:?}");
        assert!(!case.path().join("ran").exists());
        drop(held);
        // A dead ticket must not hold the queue: the next step runs promptly.
        assert_success(&finish(
            spawn(case.step(&tool, PACED_ARGS)),
            Duration::from_secs(5),
        ));
        // A killed waiter's files may stay for the next planner to clean, but
        // its lock is gone with it.
        let waiters = case.cache().join("scheduler/waiters");
        for entry in fs::read_dir(&waiters).into_iter().flatten() {
            let file = fs::File::open(entry.unwrap().path()).unwrap();
            assert!(file.try_lock_shared().is_ok(), "a live ticket is left");
        }
    }
}

#[test]
fn a_waited_step_logs_one_event_named_by_its_unit() {
    for case in cases() {
        let held = lock_slots(&case.cache(), 0..pool());
        let tool = case.tool("step", "exit 5\n");
        let mut child = spawn(case.unit_step(&tool));
        wait_until_queued(&case.cache(), 1, &mut child);
        drop(held);
        let output = finish(child, Duration::from_secs(30));
        assert_eq!(output.status.code(), Some(5), "{output:?}");
        let events = case.events();
        assert_eq!(events.len(), 1, "{events:#?}");
        assert_eq!(events[0]["crate_name"], UNIT);
        assert_eq!(events[0]["root"], case.path().to_str().unwrap());
        assert_eq!(events[0]["exit_code"], 5);
        let reason = events[0]["passthrough_reason"].as_str().unwrap_or_default();
        assert!(reason.starts_with("scheduled-only|"), "{reason}");
        assert_eq!(run(case.unit_step(&tool)).status.code(), Some(5));
        assert_eq!(case.events().len(), 1, "an unwaited step logs nothing");
    }
}

/// A copy of the frontend beside a stand-in engine that touches
/// `$D/engine-ran` and exits 42.
fn frontend_with_a_marking_engine(case: &Case) -> PathBuf {
    let dir = case.path().join("install");
    fs::create_dir(&dir).unwrap();
    let frontend = dir.join("kache");
    copy_binary(kache_binary(), &frontend);
    kache_fs::testutil::write_executable(
        &dir.join("kache-engine"),
        "#!/bin/sh\n: > \"$D/engine-ran\"\nexit 42\n",
    );
    frontend
}

#[test]
fn the_frontend_runs_a_direct_step_without_the_engine() {
    for case in cases() {
        let frontend = frontend_with_a_marking_engine(&case);
        let engine_ran = case.path().join("engine-ran");
        let tool = case.tool("step", "printf 'version 1.99\\n'\n");
        let step = |args: &[&str]| {
            let mut command = case.command(&frontend);
            command.arg(&tool).args(args);
            run(command)
        };
        let output = step(case.hook.direct_args);
        assert_success(&output);
        assert_eq!(output.stdout, b"version 1.99\n");
        assert!(!engine_ran.exists(), "a direct step started the engine");
        // A paced step goes to the engine, and so does a step the frontend
        // cannot start, so the engine reports it in its own words.
        assert_eq!(step(PACED_ARGS).status.code(), Some(42));
        assert!(engine_ran.exists());
        fs::remove_file(&engine_ran).unwrap();
        make_unrunnable(&tool);
        assert_eq!(step(case.hook.direct_args).status.code(), Some(42));
        assert!(engine_ran.exists());
    }
}

#[test]
fn a_tool_that_cannot_be_run_is_named_with_the_command_prefix() {
    for case in cases() {
        let tool = case.tool("step", "exit 0\n");
        make_unrunnable(&tool);
        let expected = format!("kache {}: cannot run {}", case.hook.command, tool.display());
        for args in [PACED_ARGS, case.hook.direct_args] {
            let output = run(case.step(&tool, args));
            assert_eq!(output.status.code(), Some(1), "{output:?}");
            let text = String::from_utf8_lossy(&output.stderr);
            assert!(text.contains(&expected), "{text}");
        }
    }
}

#[test]
fn a_call_without_a_tool_is_a_usage_error() {
    for case in cases() {
        let output = run(case.command(kache_binary()));
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let text = String::from_utf8_lossy(&output.stderr);
        let usage = format!(
            "Usage: kache {} [--root=DIR] <TOOL> [ARGS]...",
            case.hook.command
        );
        assert!(text.contains(&usage), "{text}");
    }
}

#[test]
fn rss_is_recorded_under_the_unit_key() {
    for case in cases() {
        let tool = case.tool("step", "exit 0\n");
        assert_success(&run(case.unit_step(&tool)));
        let key = format!("{}:{}:{UNIT}", case.hook.id, case.hook.kind);
        let key = blake3::hash(key.as_bytes()).to_hex().to_string();
        assert_eq!(case.weights(), [key]);
        assert_success(&run(case.step(&tool, PACED_ARGS)));
        assert_eq!(case.weights().len(), 1, "no unit, no weight");
    }
}

#[test]
fn a_step_under_a_held_lease_takes_no_permit() {
    for case in cases() {
        let _held = lock_slots(&case.cache(), 0..pool());
        let tests = case.cache().join("scheduler/tests");
        fs::create_dir_all(&tests).unwrap();
        let marker = tests.join((pool() - 1).to_string());
        let lease = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&marker)
            .unwrap();
        lease.try_lock().unwrap();
        let tool = case.tool("step", "exit 0\n");
        let mut command = case.step(&tool, PACED_ARGS);
        command.env("KACHE_TEST_LEASE", &marker);
        assert_success(&finish(spawn(command), Duration::from_secs(5)));
    }
}

/// The released `kache` and `kache-engine` run with the hardened runtime, and
/// dyld removes every `DYLD_*` variable from their environment. A tool that
/// finds its libraries that way must still see them. The copies here are
/// signed the same way, without a certificate. The probe is a binary because
/// `/bin/sh` drops the variables itself.
#[cfg(target_os = "macos")]
#[test]
fn a_hardened_kache_passes_the_dyld_variables_to_a_step() {
    for case in cases() {
        let bin = case.path().join("bin");
        fs::create_dir(&bin).unwrap();
        let client = bin.join("kache");
        let engine = bin.join("kache-engine");
        copy_binary(kache_binary(), &client);
        copy_binary(&kache_binary().with_file_name("kache-engine"), &engine);
        let signed = Command::new("codesign")
            .args(["--force", "--sign", "-", "--options", "runtime"])
            .arg(&client)
            .arg(&engine)
            .output()
            .unwrap();
        assert!(signed.status.success(), "{signed:?}");
        let renamed = bin.join("renamed-client");
        copy_binary(&client, &renamed);

        let source = case.path().join("probe.rs");
        fs::write(
            &source,
            r#"fn main() { println!("{}", std::env::var("DYLD_LIBRARY_PATH").unwrap_or_default()); }"#,
        )
        .unwrap();
        let tool = case.tool("step", "exit 9\n");
        let built = Command::new("rustc")
            .arg("-o")
            .arg(&tool)
            .arg(&source)
            .env_remove("RUSTC_WRAPPER")
            .output()
            .unwrap();
        assert!(built.status.success(), "{built:?}");

        // Through the client alone, as a paced step, and through the engine's
        // direct branch: a client under another name runs no step itself.
        for (program, args) in [
            (&client, case.hook.direct_args),
            (&client, PACED_ARGS),
            (&renamed, case.hook.direct_args),
        ] {
            let mut command = case.command(program);
            command
                .arg(&tool)
                .args(args)
                .env("DYLD_LIBRARY_PATH", "/kache-step");
            let output = run(command);
            assert_success(&output);
            assert_eq!(
                String::from_utf8_lossy(&output.stdout),
                "/kache-step\n",
                "{} {args:?}",
                program.display()
            );
        }
    }
}
