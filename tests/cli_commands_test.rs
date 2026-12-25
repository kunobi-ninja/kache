//! End-to-end coverage of the read-only / cache-management CLI subcommands.
//!
//! These drive the real `kache` binary (the one Cargo built for this test —
//! the instrumented build under `cargo llvm-cov`, so coverage is captured)
//! against a fully isolated, temporary cache + config + HOME. They assert the
//! observable contract of each subcommand rather than internal state, which is
//! exactly the integration surface that the unit tests can't reach: clap
//! dispatch in `main.rs`, the command bodies in `cli.rs`, config loading, and
//! the daemon-unavailable fallback to direct store reads.

use assert_cmd::Command;
use predicates::prelude::PredicateBooleanExt;
use std::path::Path;
use tempfile::TempDir;

// Only the env plumbing is shared; this file drives the Cargo-built binary,
// so the bootstrap helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::{hermetic_command, settle_writes, stop_daemon};

/// Path to the binary under test. Cargo sets `CARGO_BIN_EXE_kache` to the
/// artifact it built for this integration test — under `cargo llvm-cov` that
/// is the instrumented binary, so spawning it counts toward coverage.
const KACHE_BIN: &str = env!("CARGO_BIN_EXE_kache");

/// Idle timeout for every daemon these tests start. A backstop, not the
/// cleanup: `Env`'s `Drop` stops the daemon, so it stays warm for the whole
/// test. This only bounds a daemon whose stop never ran (a hard abort), since
/// the idle timeout is off by default (#662).
const DAEMON_IDLE_BACKSTOP_SECS: &str = "60";

/// A `kache` invocation wired to a throwaway environment: its own cache dir,
/// config path, and HOME/CARGO_HOME so nothing touches the developer's real
/// setup and no background daemon is contacted.
fn kache(home: &Path, cache_dir: &Path) -> Command {
    kache_as(Path::new(KACHE_BIN), home, cache_dir)
}

/// [`kache`], run through `program`: a compiler shim or a link to the binary.
fn kache_as(program: &Path, home: &Path, cache_dir: &Path) -> Command {
    Command::from(kache_process_as(program, home, cache_dir))
}

/// [`kache_as`] as a plain [`std::process::Command`].
fn kache_process_as(program: &Path, home: &Path, cache_dir: &Path) -> std::process::Command {
    let mut cmd = hermetic_command(program, cache_dir, Some(&cache_dir.join("config.toml")));
    cmd.env("KACHE_LOG", "off")
        .env("HOME", home)
        .env("CARGO_HOME", home.join(".cargo"))
        .env("SHELL", "/bin/bash")
        .env_remove("ZDOTDIR")
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("XDG_DATA_HOME", home.join(".local/share"))
        .env("KACHE_DAEMON_IDLE_TIMEOUT", DAEMON_IDLE_BACKSTOP_SECS);
    cmd
}

struct Env {
    _home: TempDir,
    _cache: TempDir,
    home: std::path::PathBuf,
    cache: std::path::PathBuf,
}

fn env() -> Env {
    let home = TempDir::new().unwrap();
    let cache = TempDir::new().unwrap();
    Env {
        home: home.path().to_path_buf(),
        cache: cache.path().to_path_buf(),
        _home: home,
        _cache: cache,
    }
}

impl Drop for Env {
    /// Stop the daemon this test started, if any, before its dirs go away.
    fn drop(&mut self) {
        stop_daemon(
            kache_process_as(Path::new(KACHE_BIN), &self.home, &self.cache)
                .args(["daemon", "stop"]),
            &self.cache,
        );
    }
}

impl Env {
    fn socket(&self) -> std::path::PathBuf {
        kache_config::config::default_daemon_socket(&self.cache, &self.cache, None)
    }

    fn cmd(&self) -> Command {
        kache(&self.home, &self.cache)
    }

    /// Run `cargo build --lib` for `project` through the kache rustc wrapper,
    /// wired to this env's isolated cache/config/HOME. Returns the build output.
    fn wrapper_build(&self, project: &Path, target_dir: &Path) -> std::process::Output {
        hermetic_command(
            env!("CARGO"),
            &self.cache,
            Some(&self.cache.join("config.toml")),
        )
        .args(["build", "--lib"])
        .current_dir(project)
        .env("RUSTC_WRAPPER", KACHE_BIN)
        .env("KACHE_LOG", "off")
        .env("HOME", &self.home)
        .env("KACHE_DAEMON_IDLE_TIMEOUT", DAEMON_IDLE_BACKSTOP_SECS)
        .env("CARGO_TARGET_DIR", target_dir)
        .env("CARGO_BUILD_BUILD_DIR", target_dir)
        .env("CARGO_INCREMENTAL", "0")
        // These replace the rustflags of a project's own config.
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_BUILD_RUSTFLAGS")
        .output()
        .expect("run cargo build with kache wrapper")
    }
}

/// Write the minimal event shape understood by old schemas. This deliberately
/// omits `lookup_rejection`, which did not exist before schema 15.
fn write_legacy_events(e: &Env, crate_name: &str, events: &[(&str, &str)]) {
    let mut lines = events
        .iter()
        .enumerate()
        .map(|(index, (result, key))| {
            serde_json::to_string(&serde_json::json!({
                "ts": format!("2026-01-01T00:00:{index:02}Z"),
                "crate_name": crate_name,
                "result": result,
                "elapsed_ms": 1,
                "size": 1,
                "cache_key": key,
                "schema": 14
            }))
            .unwrap()
        })
        .collect::<Vec<_>>()
        .join("\n");
    lines.push('\n');
    std::fs::write(e.cache.join("events.jsonl"), lines).unwrap();
}

fn write_legacy_miss_events(e: &Env, crate_name: &str, keys: &[&str]) {
    let events = keys.iter().map(|key| ("miss", *key)).collect::<Vec<_>>();
    write_legacy_events(e, crate_name, &events);
}

/// Scaffold a minimal standalone library crate (its own empty `[workspace]`,
/// so cargo treats it as a leaf) with the given name and source body.
fn scaffold_lib(name: &str, body: &str) -> TempDir {
    let project = TempDir::new().unwrap();
    std::fs::create_dir_all(project.path().join("src")).unwrap();
    std::fs::write(
        project.path().join("Cargo.toml"),
        format!(
            "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n\
             [lib]\npath = \"src/lib.rs\"\n\n[workspace]\n"
        ),
    )
    .unwrap();
    std::fs::write(project.path().join("src/lib.rs"), body).unwrap();
    project
}

/// True if a working C compiler is on PATH (clang or cc).
fn cc_available() -> bool {
    std::process::Command::new("cc")
        .arg("--version")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

// ── version / help / dispatch ───────────────────────────────────────────────

/// `kache login` / `kache logout` are dispatched before the config is loaded;
/// without a planner they stop with a pointer to the setting instead of
/// trying to reach an identity provider.
#[test]
fn login_and_logout_need_a_planner() {
    let e = env();
    for command in ["login", "logout"] {
        kache(&e.home, &e.cache)
            .arg(command)
            .env_remove("KACHE_PLANNER_ENDPOINT")
            .assert()
            .failure()
            .stderr(predicates::str::contains("no planner is configured"));
    }
}

#[test]
fn version_prints_package_version() {
    let e = env();
    e.cmd()
        .arg("--version")
        .assert()
        .success()
        .stdout(predicates::str::contains(env!("CARGO_PKG_VERSION")));
}

#[test]
fn help_lists_subcommands() {
    let e = env();
    e.cmd()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicates::str::contains("list"))
        .stdout(predicates::str::contains("stats"))
        .stdout(predicates::str::contains("doctor"))
        .stdout(predicates::str::contains("completions"));
}

#[test]
fn unknown_subcommand_is_a_usage_error() {
    let e = env();
    e.cmd()
        .arg("definitely-not-a-command")
        .assert()
        .failure()
        .code(2)
        .stdout(predicates::str::is_empty());
}

/// `kache test-runner` hands back the test binary's exit code, with the
/// scheduler on and off. Kept here rather than with the Unix-only runner
/// tests so it runs on Windows too. The stand-in test binary is kache under
/// a Cargo test binary name, given a subcommand that does not exist, so it
/// exits 2. It is hard-linked: a copy is written through a descriptor that
/// a fork on another test thread can hold, and running it then fails with
/// ETXTBSY on Linux.
#[test]
fn test_runner_passes_the_exit_code_through() {
    let e = env();
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let probe = dir.path().join(format!(
        "probe-0123456789abcdef{}",
        std::env::consts::EXE_SUFFIX
    ));
    std::fs::hard_link(env!("CARGO_BIN_EXE_kache-engine"), &probe)
        .or_else(|_| std::fs::copy(env!("CARGO_BIN_EXE_kache-engine"), &probe).map(drop))
        .unwrap();
    for scheduler in ["1", "0"] {
        e.cmd()
            .arg("test-runner")
            .arg(&probe)
            .arg("definitely-not-a-command")
            .env("KACHE_SCHEDULER", scheduler)
            .env_remove("KACHE_TEST_LEASE")
            .env_remove("RUST_TEST_THREADS")
            .env_remove("NEXTEST_EXECUTION_MODE")
            .assert()
            .code(2);
    }
}

/// Without a terminal and without `--yes`, a clean that would ask fails once
/// with the same command line plus `--yes`, and removes nothing.
#[test]
fn removal_without_a_terminal_names_yes_once() {
    let e = env();
    let dir = TempDir::new().unwrap();
    let dir_arg = dir.path().to_str().unwrap();
    for (args, retry) in [
        (
            vec!["clean", "--cache"],
            "kache clean --cache --yes".to_string(),
        ),
        (vec!["clean"], "kache clean --yes".to_string()),
        (
            vec!["clean", dir_arg],
            format!("kache clean {dir_arg} --yes"),
        ),
    ] {
        let output = e.cmd().args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "{args:?}: {output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(stderr.contains(&format!("Run `{retry}`")), "{stderr}");
        assert_eq!(
            stdout.matches("--yes").count() + stderr.matches("--yes").count(),
            1,
            "{stdout}{stderr}"
        );
        assert!(!stdout.contains("Nothing removed."), "{stdout}");
    }
}

#[test]
fn interactive_commands_refuse_captured_non_tty_output() {
    let e = env();
    e.cmd()
        .arg("config")
        .assert()
        .failure()
        .stderr(predicates::str::contains("needs a terminal"))
        .stderr(predicates::str::contains(
            e.cache.join("config.toml").display().to_string(),
        ))
        .stderr(predicates::str::contains("KACHE_"));
    e.cmd()
        .arg("monitor")
        .assert()
        .failure()
        .stderr(predicates::str::contains("kache stats --json"));
}

#[test]
fn json_rejects_interactive_or_mutating_commands() {
    let e = env();
    e.cmd()
        .args(["--json", "monitor"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("monitor` is interactive"));
    e.cmd()
        .args(["--json", "config"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("config` is interactive"));
    e.cmd()
        .args(["--json", "purge"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("kache purge"));
    e.cmd()
        .args(["--json", "sync"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("is supported on"))
        .stderr(predicates::str::contains("report").not())
        .stderr(predicates::str::contains("targets").not());
    e.cmd()
        .args(["--json", "doctor", "--fix"])
        .assert()
        .code(2)
        .stderr(predicates::str::contains("reports diagnostics only"));
}

/// Argument errors kache finds after parsing exit 2 like clap's own, in
/// human mode too.
#[test]
fn argument_errors_exit_two() {
    let e = env();
    for args in [
        vec!["sync", "--pull", "--push"],
        vec!["stats", "--format", "jsno"],
        vec!["report", "--format", "html"],
        vec!["list", "--sort", "sise"],
        vec!["telemetry", "write", "out", "--phase", "hot"],
        vec!["stats", "--since", "0"],
        vec!["stats", "--root", "."],
        vec!["clean", "--stale", "soon"],
        vec!["gc", "--max-age", "soon"],
    ] {
        let output = e.cmd().args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.starts_with("error:"), "{args:?}: {stderr}");
    }
}

#[test]
fn stale_takes_the_since_forms() {
    let e = env();
    e.cmd()
        .args(["clean", "--stale", "30m", "--dry-run"])
        .assert()
        .success();
}

/// `kache --json --help | head -c 10`: a reader that stops early is not an
/// error.
#[test]
fn a_closed_stdout_ends_quietly() {
    let e = env();
    for args in [["--json", "--help"], ["--json", "list"]] {
        let mut command = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache);
        command
            .args(args)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = command.spawn().unwrap();
        drop(child.stdout.take());
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{args:?}: {output:?}");
        assert!(output.stderr.is_empty(), "{args:?}: {output:?}");
    }
}

#[test]
fn test_runner_explains_itself() {
    let e = env();
    for help in ["--help", "-h"] {
        e.cmd()
            .args(["test-runner", help])
            .assert()
            .success()
            .stdout(predicates::str::contains("Usage: kache test-runner"));
    }
    e.cmd()
        .arg("test-runner")
        .assert()
        .code(101)
        .stderr(predicates::str::starts_with(
            "error: expected a test binary to run",
        ));
}

/// Each lifecycle command says what it found or did, and stopping a daemon
/// that is not running is not an error.
#[test]
fn daemon_lifecycle_commands_say_what_happened() {
    let e = env();
    let run = |command: &str| {
        let output = e.cmd().args(["daemon", command]).output().unwrap();
        assert!(output.status.success(), "daemon {command}: {output:?}");
        String::from_utf8_lossy(&output.stderr).into_owned()
    };
    assert!(run("stop").contains("daemon is not running"));
    assert!(run("restart").contains("daemon started"));
    let again = run("start");
    assert!(
        again.contains("daemon already running (version "),
        "{again}"
    );
    assert!(!again.contains("daemon started"), "{again}");
    assert!(run("restart").contains("daemon restarted"));
    assert!(run("stop").contains("daemon stopped"));
    assert!(run("stop").contains("daemon is not running"));
}

#[cfg(unix)]
#[test]
fn path_resolvable_unknown_subcommand_is_still_a_usage_error() {
    let e = env();
    e.cmd().arg("true").assert().failure().code(2);
}

/// Issue #656: Cargo keeps RUSTC_WRAPPER while Kani replaces rustc with its
/// own driver. Unknown-but-real compiler programs must execute uncached rather
/// than being parsed as kache subcommands.
#[cfg(unix)]
#[test]
fn kani_compiler_passthrough_executes_every_time() {
    let e = env();
    let driver_dir = TempDir::new().unwrap();
    let driver = driver_dir.path().join("kani-compiler");
    let invocations = driver_dir.path().join("invocations.txt");
    kache_fs::testutil::write_executable(
        &driver,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$KANI_INVOCATIONS\"\nprintf 'kani:%s\\n' \"$*\"\n",
    );

    for _ in 0..2 {
        e.cmd()
            .arg(&driver)
            .arg("-vV")
            .env("RUSTC", &driver)
            .env("KANI_INVOCATIONS", &invocations)
            .assert()
            .success()
            .stdout(predicates::str::diff("kani:-vV\n"));
    }

    assert_eq!(std::fs::read_to_string(invocations).unwrap(), "-vV\n-vV\n");
}

#[test]
fn subcommand_help_is_available() {
    for sub in [
        "list",
        "report",
        "gc",
        "purge",
        "doctor",
        "stats",
        "sync",
        "completions",
    ] {
        let e = env();
        e.cmd()
            .args([sub, "--help"])
            .assert()
            .success()
            .stdout(predicates::str::contains("Usage"));
    }
}

// ── shell completions ───────────────────────────────────────────────────────

#[test]
fn completions_zsh_emits_script() {
    let e = env();
    e.cmd()
        .args(["completions", "zsh"])
        .assert()
        .success()
        .stdout(predicates::str::contains("#compdef"))
        .stdout(predicates::str::contains("kache"));
}

#[test]
fn completions_bash_emits_script() {
    let e = env();
    e.cmd()
        .args(["completions", "bash"])
        .assert()
        .success()
        .stdout(predicates::str::contains("complete"))
        .stdout(predicates::str::contains("kache"));
}

#[test]
fn completions_fish_emits_script() {
    let e = env();
    e.cmd()
        .args(["completions", "fish"])
        .assert()
        .success()
        .stdout(predicates::str::contains("complete"))
        .stdout(predicates::str::contains("kache"));
}

#[test]
fn completions_invalid_shell_is_a_usage_error() {
    let e = env();
    e.cmd()
        .args(["completions", "not-a-shell"])
        .assert()
        .failure()
        .code(2);
}

#[test]
fn completions_work_with_broken_config() {
    let e = env();
    std::fs::write(e.cache.join("config.toml"), "{{{{ not toml").unwrap();
    e.cmd()
        .args(["completions", "zsh"])
        .assert()
        .success()
        .stdout(predicates::str::contains("#compdef"));
}

#[test]
fn broken_config_warns_once_on_stderr_and_keeps_json_clean() {
    let e = env();
    let config = e.cache.join("config.toml");
    std::fs::write(&config, "[cache]\nlocal_max_size = = \"1GiB\"\n").unwrap();
    let output = e.cmd().args(["--json", "stats"]).output().unwrap();
    assert!(output.status.success());
    let _: serde_json::Value = serde_json::from_slice(&output.stdout).expect("clean JSON");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(stderr.matches("warning:").count(), 1, "{stderr}");
    assert!(stderr.contains(&config.display().to_string()), "{stderr}");
    assert!(stderr.contains("line 2"), "{stderr}");
}

#[test]
fn doctor_fails_on_a_config_that_does_not_parse() {
    let e = env();
    let config = e.cache.join("config.toml");
    std::fs::write(&config, "[cache\n").unwrap();
    let output = e.cmd().args(["--json", "doctor"]).output().unwrap();
    assert!(output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("ignoring"),
        "doctor reports it as a check: {stderr}"
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let check = value["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["label"] == "Config file")
        .expect("a Config file check");
    assert_eq!(check["pass"], false, "{check}");
    assert!(
        check["detail"].as_str().unwrap().contains("config.toml"),
        "{check}"
    );
    assert!(value["issues"].as_u64().unwrap() >= 1, "{value}");
}

// ── empty-cache behavior ────────────────────────────────────────────────────

#[test]
fn list_on_empty_cache_reports_no_entries() {
    let e = env();
    e.cmd()
        .arg("list")
        .assert()
        .success()
        .stdout(predicates::str::contains("No cached entries"));
}

#[test]
fn list_accepts_all_sort_modes() {
    for sort in ["name", "size", "hits", "age"] {
        let e = env();
        e.cmd().args(["list", "--sort", sort]).assert().success();
    }
}

#[test]
fn list_no_pager_flag_is_accepted() {
    let e = env();
    e.cmd().args(["list", "--no-pager"]).assert().success();
}

#[test]
fn list_for_specific_missing_crate_succeeds() {
    let e = env();
    e.cmd().args(["list", "serde"]).assert().success();
}

#[test]
fn stats_on_empty_cache_succeeds() {
    let e = env();
    e.cmd().arg("stats").assert().success();
    let e = env();
    e.cmd().args(["stats", "--since", "1h"]).assert().success();
}

/// Rules for the plain object files the next test stores.
struct PlainArtifacts;

impl kache_store::ArtifactPolicy for PlainArtifacts {
    fn allow_hardlink(_: &str) -> bool {
        false
    }
    fn allow_empty(_: &str, _: &[String]) -> bool {
        false
    }
    fn emit_kind(_: &str) -> Option<&'static str> {
        None
    }
    fn stable_after_store(_: &str) -> bool {
        true
    }
}

/// Over the limit, stats says how much build outputs hold as GC counts it:
/// a blob two entries share is held too, but the limit counts it. Within the
/// limit there is no such row.
#[test]
fn stats_explains_a_store_over_its_limit_and_only_then() {
    for (limit, over) in [("5000", true), ("6144", false)] {
        let e = env();
        std::fs::write(
            e.cache.join("config.toml"),
            format!("[cache]\nlocal_max_size = \"{limit}\"\n"),
        )
        .unwrap();
        let store =
            kache_store::ArtifactStore::<PlainArtifacts>::open(kache_store::config::Config {
                cache_dir: e.cache.clone(),
                max_size: u64::MAX,
                gc_evict_shared: false,
                held_bytes_budget: Default::default(),
                upload_spool_max_jobs: 0,
                deferred_durability: false,
                index_mode: Default::default(),
            })
            .unwrap();
        for (name, size, keys) in [
            ("solo", 2048, &["solo"][..]),
            ("shared", 4096, &["shared-1", "shared-2"][..]),
        ] {
            let output = e.home.join(name);
            std::fs::write(&output, &name.as_bytes().repeat(size)[..size]).unwrap();
            for key in keys {
                let files = [(output.clone(), format!("{name}.o"))];
                store
                    .put(key, "demo", &[], &[], "host", "dev", &files, "", "")
                    .unwrap();
            }
            store.remove_clone_for_test(&output);
            let hash = &store.get(keys[0]).unwrap().unwrap().files[0].hash;
            std::fs::hard_link(store.blob_path(hash), &output).unwrap();
        }
        assert_eq!(store.physical_size().unwrap(), 6144);
        drop(store);

        let output = e.cmd().arg("stats").output().unwrap();
        assert!(output.status.success());
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("6.0 KiB cloned into target/"), "{text}");
        assert_eq!(text.contains("Over limit"), over, "{text}");
        assert_eq!(
            text.contains("build outputs hold 2.0 KiB that the limit leaves out"),
            over,
            "{text}"
        );
    }
}

/// Seeds sit outside the artifact store's size, so stats and the full clean
/// name them on their own.
#[test]
fn stats_and_the_full_clean_report_incremental_seed_bytes() {
    let e = env();
    let output = e.cmd().args(["--json", "stats"]).output().unwrap();
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(value.get("incremental_seed_bytes").is_none(), "{value}");

    let seed = e
        .cache
        .join("incremental-seeds/incremental.kache-auto/v2")
        .join("ab".repeat(32));
    std::fs::create_dir_all(seed.join("rustc")).unwrap();
    std::fs::write(seed.join("worktree-seed-v1"), "ab".repeat(32)).unwrap();
    std::fs::write(seed.join("rustc/dep-graph.bin"), [0u8; 936]).unwrap();

    let output = e.cmd().args(["--json", "stats"]).output().unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["incremental_seed_bytes"], 1000, "{value}");
    e.cmd()
        .arg("stats")
        .assert()
        .success()
        .stdout(predicates::str::contains("Incremental seeds"));
    e.cmd()
        .args(["clean", "--cache", "--dry-run"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "of incremental sessions kept for seeding",
        ));
}

/// #897: a sub-hour window is accepted and named as requested, and a value
/// that does not parse is an error rather than a silent 24h fallback.
#[test]
fn stats_and_report_label_the_requested_window() {
    let e = env();
    e.cmd()
        .args(["stats", "--since", "15m"])
        .assert()
        .success()
        .stdout(predicates::str::starts_with("kache · last 15m\n"));
    e.cmd()
        .args(["stats", "--full", "--since", "90m"])
        .assert()
        .success()
        .stdout(predicates::str::starts_with(
            "kache · last 90m · full report\n",
        ));
    // `report` stays for scripts and prints the same report.
    e.cmd()
        .args(["report", "--format", "text", "--since", "90m"])
        .assert()
        .success()
        .stdout(predicates::str::starts_with(
            "kache · last 90m · full report\n",
        ));
    e.cmd()
        .args(["stats", "--since", "soon"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("invalid --since \"soon\""));
    e.cmd()
        .args(["report", "--since", "1.5h"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("invalid --since"));
}

/// #689 end-to-end: `stats` announces a daemon auto-start on stderr, and a
/// later invocation pointing `KACHE_CONFIG` at a different file still renders
/// the daemon's values — now with a warning naming both values and both
/// config paths, instead of silently presenting daemon config as the CLI's.
#[test]
fn stats_announces_auto_start_and_warns_on_daemon_config_mismatch() {
    let e = env();
    std::fs::write(
        e.cache.join("config.toml"),
        "[cache]\nlocal_max_size = \"1GiB\"\n",
    )
    .unwrap();

    // No daemon yet: the fallback must say it is starting one (the
    // liveness-dependent semantics flip from #689, made visible). The daemon
    // it starts inherits THIS invocation's environment: 1 GiB cap.
    e.cmd()
        .arg("stats")
        .assert()
        .success()
        .stderr(
            predicates::str::contains("no daemon reachable at").and(predicates::str::contains(
                "starting one inheriting this process's environment",
            )),
        )
        .stdout(
            predicates::str::contains("1.0 GiB")
                .and(predicates::str::contains("registered blob budget")),
        );

    // Same daemon, different CLI config: the daemon's cap still renders (it
    // is the value in effect), and the divergence is named on stderr.
    let other = e.cache.join("other-config.toml");
    std::fs::write(&other, "[cache]\nlocal_max_size = \"2GiB\"\n").unwrap();
    e.cmd()
        .env("KACHE_CONFIG", &other)
        .arg("stats")
        .assert()
        .success()
        .stdout(
            predicates::str::contains("1.0 GiB")
                .and(predicates::str::contains("registered blob budget")),
        )
        .stderr(
            predicates::str::contains("local_max_size=1.0 GiB")
                .and(predicates::str::contains("says 2.0 GiB"))
                .and(predicates::str::contains("the daemon's value is in effect"))
                .and(predicates::str::contains(other.display().to_string()))
                .and(predicates::str::contains(
                    e.cache.join("config.toml").display().to_string(),
                )),
        );

    // The connected snapshot must remain entirely daemon-owned. Even an
    // unusable client store path cannot abort or mix its dedup/session data
    // into the daemon's counters when both processes share an explicit socket.
    let unusable_store = e.cache.join("not-a-directory");
    std::fs::write(&unusable_store, b"file, not a cache directory").unwrap();
    e.cmd()
        .env("KACHE_CONFIG", &other)
        .env("KACHE_CACHE_DIR", &unusable_store)
        .env("KACHE_SOCKET_PATH", e.socket())
        .arg("stats")
        .assert()
        .success()
        .stdout(
            predicates::str::contains("1.0 GiB")
                .and(predicates::str::contains("registered blob budget")),
        )
        .stderr(predicates::str::contains("local_store="));

    // A probe session must not leave its daemon behind.
    e.cmd().args(["daemon", "stop"]).assert().success();
}

/// #652 stats slice: the prefetch policy line may not disagree with the
/// daemon. The daemon here inherited prefetch enabled, so a later
/// `KACHE_PREFETCH_ENABLED=0` invocation gets a mismatch warning instead of
/// a wrong "disabled" line computed from its own environment.
#[test]
fn stats_warns_when_daemon_prefetch_policy_differs() {
    let e = env();
    e.cmd().arg("stats").assert().success();
    e.cmd()
        .env("KACHE_PREFETCH_ENABLED", "0")
        .arg("stats")
        .assert()
        .success()
        .stdout(predicates::str::contains("Prefetch:   disabled").not())
        .stderr(
            predicates::str::contains("prefetch_enabled=true")
                .and(predicates::str::contains("says false")),
        );
    e.cmd().args(["daemon", "stop"]).assert().success();
}

#[test]
fn report_emits_each_format() {
    for format in ["text", "json", "markdown", "github"] {
        let e = env();
        e.cmd()
            .args(["report", "--format", format])
            .assert()
            .success();
    }
}

#[test]
fn report_formats_and_full_index_diagnostics_are_distinct() {
    let e = env();
    let github = e
        .cmd()
        .args(["report", "--format", "github"])
        .output()
        .unwrap();
    assert!(github.status.success());
    let github = String::from_utf8(github.stdout).unwrap();
    assert!(github.starts_with("### kache build cache\n"), "{github}");
    assert!(!github.contains("Index diagnostics"), "{github}");
    let text = e
        .cmd()
        .args(["report", "--format", "text"])
        .output()
        .unwrap();
    assert!(text.status.success());
    let text = String::from_utf8(text.stdout).unwrap();
    assert!(text.contains("Index diagnostics"), "{text}");
    assert!(!text.starts_with("### kache build cache\n"), "{text}");
}

#[test]
fn doctor_human_groups_each_check_once() {
    let e = env();
    let output = e.cmd().arg("doctor").output().unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    let setup = text.find("\nSetup\n").unwrap();
    let storage = text.find("\nStorage\n").unwrap();
    let services = text.find("\nServices\n").unwrap();
    let rows = text
        .lines()
        .filter(|line| line.starts_with("  RUSTC_WRAPPER "))
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1, "{text}");
    assert!(text[setup..storage].contains(rows[0]), "{text}");
    assert!(!text[storage..].contains(rows[0]), "{text}");
    assert!(text[storage..services].contains("  Cache dir "), "{text}");
    assert!(text[services..].contains("  Daemon version "), "{text}");
}

#[test]
fn init_plan_matches_the_requested_components_and_keeps_prompt_lines_separate() {
    let e = env();
    let output = e
        .cmd()
        .args(["init", "--no-shell", "--no-service"])
        .write_stdin("n\n")
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("[Y/n] \n  Setup cancelled."), "{text}");
    assert!(!text.contains("  Shell "), "{text}");
    assert!(!text.contains("  Service "), "{text}");
    assert!(!e.home.join(".cargo").join("config.toml").exists());

    let output = e
        .cmd()
        .args(["init", "--check", "--no-shell", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let steps = plan["steps"].as_array().unwrap();
    assert!(!steps.iter().any(|step| step["component"] == "shell"));
    assert!(
        steps
            .iter()
            .any(|step| step["component"] == "login_service")
    );
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(!text.contains("Login service: skipped"), "{text}");
    // Windows has no shell step to skip.
    assert_eq!(
        text.contains("C/C++ caching: skipped (--no-shell)"),
        cfg!(unix),
        "{text}"
    );
    // A preview lists the changes once, with no plan table before them.
    assert!(!text.contains("Setup plan"), "{text}");
    assert_eq!(text.matches("Preview only").count(), 1, "{text}");
}

#[cfg(unix)]
#[test]
fn init_check_steps_follow_the_plans() {
    let e = env();
    let output = e
        .cmd()
        .args(["init", "--check", "--no-service", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let steps = plan["steps"].as_array().unwrap();
    let step = |component: &str| {
        steps
            .iter()
            .find(|step| step["component"] == component)
            .cloned()
    };
    assert!(step("login_service").is_none());
    let shell = step("shell").unwrap();
    assert_eq!(shell["action"], "configure");
    // The preview shows the build.rustdoc edit the real run makes.
    assert_eq!(step("rustdoc").unwrap()["action"], "configure");
    assert!(step("free_space_recovery").is_some());
    // Nothing exists yet, so nothing needs a backup.
    assert!(step("backup").is_none(), "{steps:?}");
    assert_eq!(plan["shell_activation_required"], true);
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(text.contains("Would set build.rustdoc to "), "{text}");
    assert!(
        text.contains("Login service: skipped (--no-service)"),
        "{text}"
    );
    assert!(
        text.contains("Preview only. Run kache init --no-service to apply."),
        "{text}"
    );
    let paths = shell["paths"].as_array().unwrap();
    assert!(!paths.is_empty());
    for path in paths {
        let path = std::path::Path::new(path.as_str().unwrap());
        let name = path.file_name().unwrap().to_str().unwrap();
        assert!(text.contains(&format!("Shell config: ~/{name}")), "{text}");
    }
    assert!(!e.home.join(".bashrc").exists());
}

/// The rustc on PATH, outside the test HOME that hides rustup's toolchains.
#[cfg(unix)]
fn real_rustc() -> std::path::PathBuf {
    let sysroot = std::process::Command::new("rustc")
        .args(["--print", "sysroot"])
        .output()
        .unwrap();
    Path::new(String::from_utf8(sysroot.stdout).unwrap().trim()).join("bin/rustc")
}

/// `component action [file name]` for each step.
#[cfg(unix)]
fn step_summary(plan: &serde_json::Value) -> Vec<String> {
    plan["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| {
            let name = step["paths"][0]
                .as_str()
                .and_then(|path| Path::new(path).file_name())
                .map(|name| format!(" {}", name.to_string_lossy()))
                .unwrap_or_default();
            format!(
                "{} {}{name}",
                step["component"].as_str().unwrap(),
                step["action"].as_str().unwrap()
            )
        })
        .collect()
}

/// A startup file that exists is backed up before each edit init plans for
/// it, and a terminal without the runner needs replacing.
#[cfg(unix)]
#[test]
fn init_preview_backs_up_existing_startup_files_before_each_edit() {
    let e = env();
    std::fs::write(e.home.join(".bashrc"), "# user rc\n").unwrap();
    let rustc = real_rustc();
    let version = std::process::Command::new(&rustc)
        .arg("-vV")
        .output()
        .unwrap();
    let version = String::from_utf8(version.stdout).unwrap();
    let host = version
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .unwrap();
    let var = format!(
        "CARGO_TARGET_{}_RUNNER",
        host.to_ascii_uppercase().replace(['-', '.'], "_")
    );
    let mut command = e.cmd();
    command
        .args(["init", "--check", "--no-service", "--json"])
        .env("RUSTC", &rustc)
        .env_remove(&var);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let steps = step_summary(&plan);
    let shell = steps
        .iter()
        .position(|step| step.starts_with("shell "))
        .unwrap();
    let tests = steps
        .iter()
        .position(|step| step.starts_with("test_runner "))
        .unwrap();
    let completions = steps
        .iter()
        .position(|step| step.starts_with("completions "))
        .unwrap();
    assert_eq!(steps[shell + 1], "backup create .bashrc", "{steps:?}");
    assert_eq!(steps[tests + 1], "backup create .bashrc", "{steps:?}");
    assert_eq!(steps[completions + 1], "backup create .bashrc", "{steps:?}");
    assert_eq!(
        steps
            .iter()
            .filter(|step| step.starts_with("backup "))
            .count(),
        3,
        "{steps:?}"
    );
    assert_eq!(plan["test_activation_required"], true, "{plan}");
}

#[cfg(unix)]
#[test]
fn init_installs_and_updates_shell_completions() {
    for (shell, relative_script, startup) in [
        (
            "bash",
            ".local/share/kache/completions/kache.bash",
            Some(".bashrc"),
        ),
        (
            "zsh",
            ".local/share/kache/completions/kache.zsh",
            Some(".zshrc"),
        ),
        ("fish", ".config/fish/completions/kache.fish", None),
    ] {
        let e = env();
        let script = e.home.join(relative_script);
        let run = |check| {
            let mut command = e.cmd();
            command
                .args(["init", "--yes", "--no-service", "--json"])
                .env("SHELL", format!("/bin/{shell}"));
            if check {
                command.arg("--check");
            }
            let output = command.output().unwrap();
            assert!(output.status.success(), "{shell}: {output:?}");
            serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
        };
        let completion_step = |result: &serde_json::Value| {
            result["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|step| step["component"] == "completions")
                .unwrap_or_else(|| panic!("completions missing: {result}"))
                .clone()
        };
        assert_eq!(completion_step(&run(true))["action"], "configure");
        assert!(!script.exists(), "preview wrote {script:?}");
        assert_eq!(completion_step(&run(false))["action"], "configure");
        let generated = e.cmd().args(["completions", shell]).output().unwrap();
        assert!(generated.status.success());
        assert_eq!(std::fs::read(&script).unwrap(), generated.stdout);
        if let Some(startup) = startup {
            let text = std::fs::read_to_string(e.home.join(startup)).unwrap();
            assert!(text.contains("# >>> kache shell completions >>>"), "{text}");
            assert!(text.contains(script.to_str().unwrap()), "{text}");
        }
        assert_eq!(completion_step(&run(true))["action"], "keep");
        assert_eq!(completion_step(&run(false))["action"], "keep");
        std::fs::write(&script, "# old completions\n").unwrap();
        assert_eq!(completion_step(&run(false))["action"], "configure");
        assert_eq!(std::fs::read(&script).unwrap(), generated.stdout);
        assert!(
            std::fs::read_dir(script.parent().unwrap())
                .unwrap()
                .any(|entry| {
                    let entry = entry.unwrap();
                    entry
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".kache-shell-backup-")
                        && std::fs::read(entry.path()).unwrap() == b"# old completions\n"
                })
        );
    }
}

#[cfg(unix)]
#[test]
fn init_leaves_completions_alone_when_shell_setup_is_skipped_or_cancelled() {
    let e = env();
    let output = e
        .cmd()
        .args(["init", "--yes", "--no-service", "--no-shell", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        !result["steps"]
            .as_array()
            .unwrap()
            .iter()
            .any(|step| step["component"] == "completions")
    );
    assert!(!e.home.join(".local/share/kache/completions").exists());
    assert!(!e.home.join(".bashrc").exists());

    let cancelled = env();
    cancelled
        .cmd()
        .args(["init", "--no-service"])
        .write_stdin("n\n")
        .assert()
        .success();
    assert!(
        !cancelled
            .home
            .join(".local/share/kache/completions")
            .exists()
    );
    assert!(!cancelled.home.join(".bashrc").exists());

    let unsupported = env();
    let output = unsupported
        .cmd()
        .args(["init", "--check", "--no-service", "--json"])
        .env("SHELL", "/bin/tcsh")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let completions = result["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|step| step["component"] == "completions")
        .unwrap();
    assert_eq!(completions["action"], "unsupported");
    assert!(
        !unsupported
            .home
            .join(".local/share/kache/completions")
            .exists()
    );
}

#[cfg(unix)]
#[test]
fn init_completions_follow_custom_shell_and_data_directories() {
    for shell in ["zsh", "fish"] {
        let e = env();
        let data = e.home.join("custom ' data");
        let config = e.home.join("custom ' config");
        let dots = e.home.join("dotfiles");
        let output = e
            .cmd()
            .args(["init", "--yes", "--no-service", "--json"])
            .env("SHELL", format!("/bin/{shell}"))
            .env("ZDOTDIR", &dots)
            .env("XDG_CONFIG_HOME", &config)
            .env("XDG_DATA_HOME", &data)
            .output()
            .unwrap();
        assert!(output.status.success(), "{shell}: {output:?}");
        let script = if shell == "zsh" {
            data.join("kache/completions/kache.zsh")
        } else {
            config.join("fish/completions/kache.fish")
        };
        assert!(script.exists(), "{script:?}");
        assert!(!e.home.join(".local/share/kache/completions").exists());
        if shell == "zsh" {
            assert!(
                std::fs::read_to_string(dots.join(".zshrc"))
                    .unwrap()
                    .contains("kache shell completions")
            );
            assert!(!e.home.join(".zshrc").exists());
        }
        let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let completion = receipt["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|step| step["component"] == "completions")
            .unwrap();
        assert!(
            completion["paths"]
                .as_array()
                .unwrap()
                .iter()
                .any(|path| path.as_str() == script.to_str())
        );
        assert_eq!(completion["action"], "configure");
    }
}

#[cfg(unix)]
#[test]
fn init_reports_completion_activation_even_when_compiler_shims_are_active() {
    let e = env();
    let original_path = std::env::var_os("PATH").unwrap();
    e.cmd()
        .args(["init", "--yes", "--no-service"])
        .env("PATH", &original_path)
        .assert()
        .success();
    let shims = e.home.join(".local/lib/kache/shims");
    let active_path =
        std::env::join_paths(std::iter::once(shims).chain(std::env::split_paths(&original_path)))
            .unwrap();
    let script = e.home.join(".local/share/kache/completions/kache.bash");
    let generated = std::fs::read(&script).unwrap();
    let run = |check, path: &std::ffi::OsStr| {
        let mut command = e.cmd();
        command
            .args(["init", "--yes", "--no-service", "--json"])
            .env("PATH", path);
        if check {
            command.arg("--check");
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };
    // A configured terminal needs no reload until the completion script changes.
    let ready = run(true, &active_path);
    assert_eq!(ready["shell_activation_required"], false, "{ready}");
    std::fs::write(&script, "# old completions\n").unwrap();
    let preview = run(true, &active_path);
    assert_eq!(preview["shell_activation_required"], true, "{preview}");
    let shell = preview["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|step| step["component"] == "shell")
        .unwrap();
    assert_eq!(shell["action"], "keep", "only completions need an update");
    assert_eq!(std::fs::read(&script).unwrap(), b"# old completions\n");
    let applied = run(false, &active_path);
    assert_eq!(applied["shell_activation_required"], true, "{applied}");
    assert_eq!(std::fs::read(&script).unwrap(), generated);
    // Compiler activation alone must still request a new terminal.
    let compiler_only = run(true, &original_path);
    assert_eq!(
        compiler_only["shell_activation_required"], true,
        "{compiler_only}"
    );
}

/// With a login shell init cannot set up, it installs no shims, so there is
/// no rustdoc shim to point Cargo at and no terminal to replace.
#[cfg(unix)]
#[test]
fn init_preview_for_an_unsupported_shell_plans_no_rustdoc_edit() {
    let e = env();
    let output = e
        .cmd()
        .args(["init", "--check", "--no-service", "--json"])
        .env("SHELL", "/bin/tcsh")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let plan: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let steps = step_summary(&plan);
    assert!(
        steps.contains(&"shell unsupported".to_string()),
        "{steps:?}"
    );
    assert!(
        !steps.iter().any(|step| step.starts_with("rustdoc ")),
        "{steps:?}"
    );
    assert_eq!(plan["shell_activation_required"], false, "{plan}");
    let text = String::from_utf8(output.stderr).unwrap();
    assert!(!text.contains("build.rustdoc"), "{text}");
}

/// With a login shell init cannot set up, the plan leaves out the shell rows.
#[cfg(unix)]
#[test]
fn init_plan_lists_shell_rows_only_for_a_supported_shell() {
    let e = env();
    let output = e
        .cmd()
        .args(["init", "--no-service"])
        .env("SHELL", "/bin/tcsh")
        .write_stdin("n\n")
        .output()
        .unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("Setup plan"), "{text}");
    assert!(!text.contains("  Shell "), "{text}");
    assert!(!text.contains("  Docs "), "{text}");
    let output = e
        .cmd()
        .args(["init", "--no-service"])
        .write_stdin("n\n")
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("  Shell "), "{text}");
    assert!(text.contains("  Docs "), "{text}");
}

#[cfg(unix)]
fn terminal_output(command: std::process::Command, columns: u16) -> String {
    let (text, status) = terminal_run(command, columns);
    assert!(status.success(), "{status:?}: {text}");
    text
}

/// [`terminal_output`] for a command that may fail.
#[cfg(unix)]
fn terminal_run(
    command: std::process::Command,
    columns: u16,
) -> (String, std::process::ExitStatus) {
    let (text, _, status) = terminal_session(command, columns, false);
    (text, status)
}

/// Run `command` with its stdout on a terminal `columns` wide, and its stdin
/// too when `stdin_terminal`. Returns the terminal's text, stderr and status.
#[cfg(unix)]
fn terminal_session(
    mut command: std::process::Command,
    columns: u16,
    stdin_terminal: bool,
) -> (String, String, std::process::ExitStatus) {
    use std::io::Read;
    use std::os::fd::FromRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    let (mut master, mut slave) = (-1, -1);
    let mut size = libc::winsize {
        ws_row: 24,
        ws_col: columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: openpty initializes both descriptors; size points to a valid
    // winsize. Null name and termios request the platform defaults.
    assert_eq!(
        unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &raw mut size,
            )
        },
        0
    );
    // SAFETY: both descriptors are open and owned by this function. Close on
    // exec prevents fixture children from retaining the master's descriptor.
    unsafe {
        assert_eq!(libc::fcntl(master, libc::F_SETFD, libc::FD_CLOEXEC), 0);
        assert_eq!(libc::fcntl(slave, libc::F_SETFD, libc::FD_CLOEXEC), 0);
    }
    // SAFETY: each descriptor is transferred to exactly one owning File.
    let (mut master, slave) = unsafe {
        (
            std::fs::File::from_raw_fd(master),
            std::fs::File::from_raw_fd(slave),
        )
    };
    // SAFETY: after fork, these system calls attach the child's session to its
    // stdout terminal. No allocation or shared Rust state is accessed here.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1
                || libc::ioctl(libc::STDOUT_FILENO, libc::TIOCSCTTY as _, 0) == -1
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let stdin = if stdin_terminal {
        Stdio::from(slave.try_clone().unwrap())
    } else {
        Stdio::null()
    };
    let child = command
        .stdin(stdin)
        .stdout(slave.try_clone().unwrap())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(command);
    drop(slave);
    // Nobody types at this terminal: a command that waits for input is
    // killed instead of hanging the test.
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let pid = child.id() as libc::pid_t;
    let watchdog = std::thread::spawn(move || {
        if finished
            .recv_timeout(std::time::Duration::from_secs(30))
            .is_err()
        {
            // SAFETY: the child has not been waited on yet, so the pid is
            // still the child's.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    });
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        match master.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => bytes.extend_from_slice(&buffer[..n]),
            Err(error) if error.raw_os_error() == Some(libc::EIO) => break,
            Err(error) => panic!("reading terminal output: {error}"),
        }
    }
    let output = child.wait_with_output().unwrap();
    drop(done);
    watchdog.join().unwrap();
    (
        String::from_utf8(bytes).unwrap().replace("\r\n", "\n"),
        String::from_utf8(output.stderr).unwrap(),
        output.status,
    )
}

#[cfg(unix)]
#[test]
fn stats_suggests_a_github_star_once_after_showing_cache_savings() {
    const PROMPT: &str = "Did Kache help? Star it on GitHub.";
    const LINK: &str = "https://github.com/kunobi-ninja/kache";
    let run = |fixture: &Env, args: &[&str], stdin_terminal: bool, ci: bool| {
        let mut command = kache_process_as(Path::new(KACHE_BIN), &fixture.home, &fixture.cache);
        command
            .args(args)
            .env_remove("GITHUB_ACTIONS")
            .env_remove("GITLAB_CI")
            .env("CI", if ci { "true" } else { "false" });
        let (text, stderr, status) = terminal_session(command, 40, stdin_terminal);
        assert!(status.success(), "{args:?}: {text}{stderr}");
        text
    };
    let fixture = env();
    let text = run(&fixture, &["stats"], true, false);
    assert!(!text.contains(PROMPT), "{text}");

    for args in [
        &["stats"][..],
        &["stats", "--last-build"],
        &["stats", "--full"],
    ] {
        let fixture = env();
        let event = serde_json::json!({
            "ts": jiff::Timestamp::now().to_string(),
            "root": fixture.home,
            "session_id": "cached-build",
            "crate_name": "fixture",
            "result": "local_hit",
            "elapsed_ms": 10,
            "compile_time_ms": 2000,
            "size": 128,
            "schema": 18,
        });
        std::fs::write(fixture.cache.join("events.jsonl"), format!("{event}\n")).unwrap();

        for args in [
            &["stats", "--json"][..],
            &["stats", "--format", "markdown"],
            &["report", "--format", "text"],
        ] {
            let text = run(&fixture, args, true, false);
            assert!(!text.contains(PROMPT), "{args:?}: {text}");
        }
        let text = run(&fixture, &["stats"], false, false);
        assert!(!text.contains(PROMPT), "{text}");
        let text = run(&fixture, &["stats"], true, true);
        assert!(!text.contains(PROMPT), "{text}");

        let text = run(&fixture, args, true, false);
        assert!(
            text.trim_end().ends_with(&format!("\n\n{PROMPT}\n{LINK}")),
            "{args:?}: {text}"
        );
        let text = run(&fixture, &["stats"], true, false);
        assert!(!text.contains(PROMPT), "{text}");
    }
}

/// A preview reports the free-space question an interactive run would ask;
/// `--yes` and a run without a terminal keep the default.
#[cfg(unix)]
#[test]
fn init_preview_reports_the_recovery_question_a_terminal_run_asks() {
    let e = env();
    let recovery = |args: &[&str], stdin_terminal: bool| {
        let mut command = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache);
        command
            .args(["init", "--check", "--no-service", "--no-shell", "--json"])
            .args(args)
            .env("KACHE_AUTO_RECOVER_MIN_FREE_BYTES", "1000000000")
            .env_remove("KACHE_AUTO_RECOVER_TARGETS")
            .env("NO_COLOR", "1");
        let (text, stderr, status) = terminal_session(command, 200, stdin_terminal);
        assert!(status.success(), "{text}{stderr}");
        let start = text.find('{').unwrap();
        let body: serde_json::Value = serde_json::from_str(&text[start..]).unwrap();
        let step = body["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|step| step["component"] == "free_space_recovery")
            .unwrap()
            .clone();
        (step["action"].as_str().unwrap().to_string(), stderr)
    };
    let (action, stderr) = recovery(&[], true);
    assert_eq!(action, "ask", "{stderr}");
    assert!(
        stderr.contains("Free-space recovery: would ask"),
        "{stderr}"
    );
    assert_eq!(recovery(&["--yes"], true).0, "keep");
    assert_eq!(recovery(&[], false).0, "keep");
    // A file that already decides leaves nothing to ask.
    std::fs::write(
        e.cache.join("config.toml"),
        "[cache]\nauto_recover_targets = false\n",
    )
    .unwrap();
    assert_eq!(recovery(&[], true).0, "keep");
}

#[cfg(unix)]
#[test]
fn terminal_color_policy_and_wrapping_match_the_actual_command() {
    let e = env();
    for (no_color, term, colored) in [
        (None, "xterm", true),
        (Some(""), "xterm", true),
        (Some("1"), "xterm", false),
        (None, "dumb", false),
    ] {
        let mut command = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache);
        command
            .args(["init", "--check", "--no-service", "--no-shell"])
            .env_remove("NO_COLOR")
            .env("TERM", term);
        if let Some(no_color) = no_color {
            command.env("NO_COLOR", no_color);
        }
        let text = terminal_output(command, 80);
        assert_eq!(
            text.contains('\x1b'),
            colored,
            "{no_color:?}, {term}: {text:?}"
        );
        assert!(text.contains("Proposed changes"), "{text}");
    }
    // The plan table comes before the question, which nobody answers here.
    let plan = |columns: u16, env_columns: Option<&str>| {
        let mut command = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache);
        command
            .args(["init", "--no-service", "--no-shell"])
            .env("NO_COLOR", "1")
            .env("TERM", "xterm")
            .env_remove("COLUMNS");
        if let Some(env_columns) = env_columns {
            command.env("COLUMNS", env_columns);
        }
        let (text, status) = terminal_run(command, columns);
        assert!(!status.success(), "{text}");
        text
    };
    let text = plan(35, None);
    assert!(text.contains("start or restart the\n"), "{text}");
    assert!(text.contains("cache if needed"), "{text}");
    // A terminal that reports no width falls back to $COLUMNS, then to no
    // wrapping, never one word per line.
    let text = plan(0, Some("35"));
    assert!(text.contains("start or restart the\n"), "{text}");
    let text = plan(0, None);
    assert!(
        text.contains("start or restart the cache if needed"),
        "{text}"
    );
}

#[test]
fn report_json_on_empty_cache_is_valid_json() {
    let e = env();
    let out = e
        .cmd()
        .args(["report", "--format", "json", "--since", "24h"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: serde_json::Value = serde_json::from_slice(&out).expect("valid json");
    assert_eq!(v["schema_version"].as_u64(), Some(1));
    assert_eq!(v["summary"]["misses"].as_u64(), Some(0));
    assert_eq!(v["summary"]["local_hits"].as_u64(), Some(0));

    let schema_text = include_str!("../docs/commands/report.schema.json");
    let schema: serde_json::Value = serde_json::from_str(schema_text).expect("valid schema json");
    assert_eq!(
        schema["properties"]["schema_version"]["enum"],
        serde_json::json!([1])
    );
}

#[test]
fn last_build_commands_select_one_root_and_describe_session_scope() {
    for recorded in [false, true] {
        let e = env();
        let root = e.home.canonicalize().unwrap();
        let other = e.cache.canonicalize().unwrap();
        let events = [
            (3, &root, "local_hit", "selected"),
            (1, &root, "miss", "older"),
            (4, &other, "miss", "selected"),
            (2, &root, "miss", "selected"),
        ]
        .map(|(minute, path, result, session)| {
            serde_json::json!({
                "ts": format!("2026-01-01T00:{:02}:00Z", minute * 10),
                "root": path,
                "session_id": if recorded { session } else { "" },
                "crate_name": format!("fixture{minute}"),
                "result": result,
                // The selected miss runs until 00:20; the hit at 00:30
                // starts at 00:19, so local activity remains contiguous.
                "elapsed_ms": if minute == 3 { 660_000 } else { 0 },
                "compile_time_ms": 100,
                "size": 128,
                "cache_key": "fixture-key",
                "schema": 18,
            })
            .to_string()
        });
        std::fs::write(e.cache.join("events.jsonl"), events.join("\n") + "\n").unwrap();

        for command in ["stats", "report"] {
            e.cmd()
                .args([command, "--last-build", "--root"])
                .arg(&root)
                .assert()
                .success()
                .stdout(predicates::str::contains("last build session"))
                .stdout(predicates::str::contains(
                    "May include multiple Cargo commands",
                ))
                .stdout(predicates::str::contains(if recorded {
                    "recorded selected"
                } else {
                    "inferred from activity"
                }));

            let mut cmd = e.cmd();
            cmd.args([command, "--last-build", "--root"]).arg(&root);
            if command == "stats" {
                cmd.arg("--json");
            } else {
                cmd.args(["--format", "json"]);
            }
            let output = cmd.assert().success().get_output().stdout.clone();
            let raw: serde_json::Value = serde_json::from_slice(&output).unwrap();
            let report = if command == "stats" {
                assert_eq!(raw["command"], "stats");
                assert_eq!(raw["schema_version"], 1);
                &raw["report"]
            } else {
                &raw
            };
            assert_eq!(report["summary"]["local_hits"], 1);
            assert_eq!(report["summary"]["misses"], 1);
            assert_eq!(report["timeline"]["event_count"], 2);
            assert_eq!(report["meta"]["session"]["root"], root.to_str().unwrap());
            assert_eq!(report["meta"]["session"]["inferred"], !recorded);
            assert!(report["network"].is_null());
        }

        let output = e
            .cmd()
            .args(["report", "--last-build", "--format", "json"])
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(report["meta"]["session"]["root"], other.to_str().unwrap());
        assert_eq!(report["timeline"]["event_count"], 1);
    }
}

#[test]
fn last_build_requires_recorded_events_and_conflicts_with_since() {
    let e = env();
    for command in ["stats", "report"] {
        e.cmd()
            .args([command, "--last-build"])
            .assert()
            .failure()
            .stderr(predicates::str::contains("no recorded compiler events"));
        e.cmd()
            .args([command, "--last-build", "--since", "24h"])
            .assert()
            .failure()
            .stderr(predicates::str::contains("cannot be used with"));
    }
    e.cmd()
        .args(["stats", "--root", "."])
        .assert()
        .failure()
        .stderr(predicates::str::contains("--last-build"));
}

#[test]
fn report_writes_to_output_file() {
    let e = env();
    let out = e.cache.join("report.json");
    e.cmd()
        .args(["report", "--format", "json", "--top", "3", "-o"])
        .arg(&out)
        .assert()
        .success();
    let body = std::fs::read_to_string(&out).expect("report file written");
    let _: serde_json::Value = serde_json::from_str(&body).expect("valid json on disk");
}

#[test]
fn gc_on_empty_cache_succeeds() {
    let e = env();
    e.cmd().arg("gc").assert().success();
    let e = env();
    e.cmd().args(["gc", "--max-age", "7d"]).assert().success();
    let e = env();
    e.cmd()
        .args(["gc", "--stale-schema"])
        .assert()
        .success()
        .stdout(predicates::str::contains("Stale-schema GC:"));
}

#[test]
fn gc_rejects_overlapping_explicit_policies() {
    let e = env();
    e.cmd()
        .args(["gc", "--max-age", "7d", "--stale-schema"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("cannot be used with"));
}

#[test]
fn purge_on_empty_cache_succeeds() {
    let e = env();
    e.cmd().arg("purge").assert().success();
    let e = env();
    e.cmd()
        .args(["purge", "--crate-name", "serde"])
        .assert()
        .success();
}

#[test]
fn why_miss_on_unknown_crate_succeeds() {
    let e = env();
    e.cmd().args(["why-miss", "serde"]).assert().success();
}

#[test]
fn why_miss_json_reports_the_last_recorded_miss() {
    let e = env();
    write_legacy_miss_events(&e, "serde", &["miss-key"]);
    let output = e
        .cmd()
        .args(["--json", "why-miss", "serde"])
        .output()
        .expect("run why-miss JSON");
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["command"], "explain");
    assert_eq!(value["crate_name"], "serde");
    assert_eq!(value["cache_key"], "miss-key");
    assert_eq!(value["diagnosis"], "never_cached");
    assert_eq!(value["stored_entries"], 0);
}

/// A compile kache passed through after the last miss is what `explain`
/// reports: the crate was compiled and is not cached.
#[test]
fn explain_reports_a_later_uncached_compile() {
    let e = env();
    let event = |second: u32, result: &str, reason: &str| {
        serde_json::json!({
            "ts": format!("2026-01-01T00:00:{second:02}Z"),
            "crate_name": "serde",
            "result": result,
            "elapsed_ms": 1,
            "size": 1,
            "cache_key": format!("{result}-key-0123456789"),
            "passthrough_reason": reason,
            "schema": 14
        })
        .to_string()
    };
    std::fs::write(
        e.cache.join("events.jsonl"),
        format!(
            "{}\n{}\n",
            event(0, "miss", ""),
            event(1, "passthrough", "adaptive seed")
        ),
    )
    .unwrap();
    let output = e
        .cmd()
        .args(["--json", "explain", "serde"])
        .output()
        .expect("run explain JSON");
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["command"], "explain");
    assert_eq!(value["last_result"], "miss");
    assert_eq!(value["latest_uncached_compile"]["reason"], "adaptive seed");
    assert!(
        value["latest_uncached_compile"]["why"]
            .as_str()
            .unwrap()
            .starts_with("edit rebuild:")
    );

    let output = e.cmd().args(["explain", "serde"]).output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("`serde` was compiled, not cached."),
        "{stdout}"
    );
    assert!(!stdout.contains("entry is now cached"), "{stdout}");

    // A crate that only ever passed through is not reported as all hits.
    std::fs::write(
        e.cache.join("events.jsonl"),
        format!("{}\n", event(0, "passthrough", "adaptive active")),
    )
    .unwrap();
    let output = e.cmd().args(["explain", "serde"]).output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("all events are hits"), "{stdout}");
    assert!(stdout.contains("adaptive active"), "{stdout}");
}

/// `kache stats` adds lifetime totals from `savings.json` and the event log,
/// and leaves them out while nothing is recorded.
#[test]
fn stats_reports_lifetime_totals_from_the_savings_ledger() {
    let e = env();
    let stats_json = |e: &Env| -> serde_json::Value {
        let output = e.cmd().args(["--json", "stats"]).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    };
    assert!(stats_json(&e).get("lifetime").is_none());
    e.cmd()
        .arg("stats")
        .assert()
        .success()
        .stdout(predicates::str::contains("  Since ").not());

    std::fs::write(
        e.cache.join("savings.json"),
        r#"{"schema":1,"since":"2026-09-12T08:00:00Z","hits":10,"hit_compile_time_ms":5000,
            "zero_copy_bytes":4096,"copied_bytes":1024,
            "pruned_automatic_bytes":3072,"pruned_requested_bytes":2048}"#,
    )
    .unwrap();
    let lifetime = stats_json(&e)["lifetime"].clone();
    assert_eq!(lifetime["since"], "2026-09-12T08:00:00Z");
    assert_eq!(lifetime["hits"], 10);
    assert_eq!(lifetime["hit_compile_time_ms"], 5000);
    assert_eq!(lifetime["zero_copy_bytes"], 4096);
    assert_eq!(lifetime["copied_bytes"], 1024);
    assert_eq!(lifetime["pruned_automatic_bytes"], 3072);
    assert_eq!(lifetime["pruned_requested_bytes"], 2048);
    e.cmd().arg("stats").assert().success().stdout(
        predicates::str::contains("Lifetime")
            .and(predicates::str::contains(
                "compile work avoided over 10 hits",
            ))
            .and(predicates::str::contains(
                "3.0 KiB automatically, 2.0 KiB on request",
            )),
    );
}

#[test]
fn machine_readable_commands_emit_one_json_document() {
    let e = env();
    let workdir = TempDir::new().unwrap();
    let commands: &[&[&str]] = &[
        &["--json", "list"],
        &["--json", "stats"],
        &["stats", "--full", "--json"],
        &["report", "--json"],
        &["init", "--check", "--no-service", "--no-shell", "--json"],
        &["--json", "gc"],
        &["--json", "clean"],
        &["--json", "targets"],
        &["--json", "doctor"],
        &["--json", "why-miss", "serde"],
        &["--json", "daemon", "status"],
    ];

    for args in commands {
        let output = e
            .cmd()
            .current_dir(workdir.path())
            .args(*args)
            .output()
            .expect("run JSON command");
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{args:?} did not emit clean JSON: {error}"));
        assert_eq!(value["schema_version"], 1, "{args:?}");
        assert_eq!(value["success"], true, "{args:?}");
        assert!(value["command"].is_string(), "{args:?}");
    }
}

#[test]
fn cache_clean_json_forms_emit_a_clean_document() {
    let e = env();
    for args in [
        &["--json", "clean", "--cache", "--dry-run"][..],
        &["--json", "clean", "--crate", "serde", "--dry-run"],
        &["--json", "clean", "--cache", "--stale-schema", "--dry-run"],
        &["--json", "clean", "--cache", "--stale", "7d", "--dry-run"],
        &["--json", "clean", "--cache", "--stale", "7d"],
    ] {
        let output = e.cmd().args(args).output().unwrap();
        assert!(output.status.success(), "{args:?}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{args:?} did not emit JSON: {error}"));
        assert_eq!(value["command"], "clean", "{args:?}");
    }
    e.cmd()
        .args(["clean", "--cache", "--dry-run"])
        .assert()
        .success()
        .stdout(predicates::str::starts_with("Would remove all"));
}

#[test]
fn gc_json_has_an_entries_failed_field() {
    let e = env();
    let output = e.cmd().args(["--json", "gc"]).output().unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(value["entries_failed"].is_u64(), "{value}");
}

#[test]
fn json_failures_emit_one_document_and_nonzero_exit() {
    let e = env();
    for (args, exit, code) in [
        (vec!["--json", "unknown-command"], 2, "invalid_arguments"),
        (
            vec!["stats", "--json", "--unknown-option"],
            2,
            "invalid_arguments",
        ),
        (
            vec!["stats", "--json", "--since", "soon"],
            2,
            "invalid_arguments",
        ),
        (
            vec!["stats", "--json", "--since", "0"],
            2,
            "invalid_arguments",
        ),
        (
            vec!["clean", "--json", "--stale", "soon"],
            2,
            "invalid_arguments",
        ),
        (
            vec!["gc", "--json", "--max-age", "x"],
            2,
            "invalid_arguments",
        ),
        (
            vec!["stats", "--json", "--root", "."],
            2,
            "invalid_arguments",
        ),
        (vec!["init", "--json"], 2, "invalid_arguments"),
        (vec!["monitor", "--json"], 2, "invalid_arguments"),
        (vec!["config", "--json"], 2, "invalid_arguments"),
        (vec!["sync", "--json"], 2, "invalid_arguments"),
        (
            vec!["stats", "--json", "--format", "github"],
            2,
            "invalid_arguments",
        ),
        (
            vec!["stats", "--json", "--format", "jsno"],
            2,
            "invalid_arguments",
        ),
    ] {
        let output = e.cmd().args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(exit), "{args:?}: {output:?}");
        let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(body["schema_version"], 1);
        assert_eq!(body["success"], false);
        assert_eq!(body["error"]["code"], code);
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|message| !message.is_empty())
        );
        assert!(body["error"]["causes"].is_array());
        assert!(body["command"].is_string());
    }
    let output = e
        .cmd()
        .args(["report", "--json", "--output"])
        .arg(&e.home)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["command"], "report");
    assert_eq!(body["success"], false);
}

#[test]
fn json_init_previews_without_writes_and_applies_without_prompts() {
    let e = env();
    let args = ["init", "--json", "--no-service", "--no-shell"];
    let preview = e.cmd().args(args).arg("--check").output().unwrap();
    assert!(preview.status.success(), "{preview:?}");
    let body: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(body["command"], "init");
    assert_eq!(body["preview"], true);
    assert_eq!(body["steps"][0]["action"], "configure");
    assert_eq!(
        body["steps"][0]["paths"][0],
        e.home.join(".cargo").join("config.toml").to_str().unwrap()
    );
    assert!(body["daemon_running"].is_null());
    assert!(
        !body["steps"]
            .as_array()
            .unwrap()
            .iter()
            .any(|step| step["component"] == "login_service")
    );
    let service_installed = body["service_installed"].clone();
    assert!(!e.home.join(".cargo/config.toml").exists());
    assert!(!e.socket().exists());
    let applied = e.cmd().args(args).arg("--yes").output().unwrap();
    assert!(applied.status.success(), "{applied:?}");
    let body: serde_json::Value = serde_json::from_slice(&applied.stdout).unwrap();
    assert_eq!(body["success"], true);
    assert_eq!(body["preview"], false);
    // The run reports what it did: Cargo configured in a file it created.
    let steps = body["steps"].as_array().unwrap();
    assert_eq!(steps[0]["component"], "cargo");
    assert_eq!(steps[0]["action"], "configure");
    assert!(
        !steps.iter().any(|step| step["component"] == "backup"),
        "{steps:?}"
    );
    assert!(
        !steps
            .iter()
            .any(|step| step["component"] == "login_service")
    );
    assert_eq!(body["cargo_configured"], true);
    assert_eq!(body["daemon_running"], true);
    assert_eq!(body["service_installed"], service_installed);
    assert!(e.home.join(".cargo/config.toml").exists());
    assert!(!e.home.join(".bashrc").exists());
    assert!(!String::from_utf8_lossy(&applied.stderr).contains("[Y/n]"));
}

#[test]
fn redirected_human_output_has_no_ansi_sequences() {
    let e = env();
    for args in [
        vec!["stats"],
        vec!["doctor"],
        vec!["daemon", "status"],
        vec!["init", "--check"],
    ] {
        let output = e.cmd().args(&args).output().unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        assert!(!output.stdout.contains(&0x1b), "{args:?}: {output:?}");
    }
}

#[test]
fn json_report_file_returns_a_receipt_on_stdout() {
    let e = env();
    let path = e.home.join("report.json");
    let output = e
        .cmd()
        .args(["stats", "--full", "--json", "--output"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(receipt["command"], "stats");
    assert_eq!(receipt["output"], path.to_str().unwrap());
    assert_eq!(receipt["format"], "json");
    let report: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert!(report["summary"].is_object());
}

#[test]
fn json_help_and_version_are_machine_readable() {
    let e = env();
    let output = e.cmd().args(["--json", "--help"]).output().unwrap();
    assert!(output.status.success());
    let help: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(help["command"], "help");
    assert_eq!(help["cli"]["name"], "kache");
    let commands = help["cli"]["subcommands"].as_array().unwrap();
    assert!(commands.iter().any(|command| command["name"] == "init"));
    assert!(
        !commands
            .iter()
            .any(|command| command["name"] == "test-runner")
    );
    let init = commands
        .iter()
        .find(|command| command["name"] == "init")
        .unwrap();
    assert!(
        init["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .any(|arg| arg["long"] == "yes")
    );
    let output = e.cmd().args(["--json", "--version"]).output().unwrap();
    assert!(output.status.success());
    let version: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(version["command"], "version");
    assert!(version["version"].is_string());
}

#[test]
fn tracked_clean_previews_and_removes_only_the_remembered_target() {
    let e = env();
    let project = scaffold_lib("trackedclean", "pub fn value() -> u8 { 1 }\n");
    let external = TempDir::new().unwrap();
    let target = external.path().join("cargo-output");
    let build = e.wrapper_build(project.path(), &target);
    assert!(
        build.status.success(),
        "wrapper build failed: {}",
        String::from_utf8_lossy(&build.stderr)
    );
    assert!(target.is_dir());

    let elsewhere = TempDir::new().unwrap();
    let preview = e
        .cmd()
        .current_dir(elsewhere.path())
        .args(["--json", "clean", "--tracked", "--stale", "0h"])
        .output()
        .expect("preview tracked clean");
    assert!(preview.status.success());
    let preview: serde_json::Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(preview["changed"], false);
    assert_eq!(preview["targets"][0]["path"], target.display().to_string());

    let clean = e
        .cmd()
        .current_dir(elsewhere.path())
        .args(["--json", "clean", "--tracked", "--stale", "0h", "--yes"])
        .output()
        .expect("run tracked clean");
    assert!(clean.status.success());
    let clean: serde_json::Value = serde_json::from_slice(&clean.stdout).unwrap();
    assert_eq!(clean["changed"], true);
    assert!(!target.exists(), "tracked target should be removed");
    assert!(
        project.path().join("Cargo.toml").is_file(),
        "tracked cleanup must not remove the source workspace"
    );

    let after = e
        .cmd()
        .current_dir(elsewhere.path())
        .args(["--json", "clean", "--tracked", "--stale", "0h"])
        .output()
        .expect("recheck tracked clean");
    assert!(after.status.success());
    let after: serde_json::Value = serde_json::from_slice(&after.stdout).unwrap();
    assert_eq!(after["targets"].as_array().unwrap().len(), 0);
}

#[test]
fn targets_lists_a_tracked_target_and_flags_its_deleted_worktree() {
    let e = env();
    let project = scaffold_lib("ledger", "pub fn value() -> u8 { 1 }\n");
    let external = TempDir::new().unwrap();
    let target = external.path().join("cargo-output");
    let build = e.wrapper_build(project.path(), &target);
    assert!(
        build.status.success(),
        "wrapper build failed: {}",
        String::from_utf8_lossy(&build.stderr)
    );
    let elsewhere = TempDir::new().unwrap();
    let targets = || {
        let output = e
            .cmd()
            .current_dir(elsewhere.path())
            .args(["--json", "targets"])
            .output()
            .expect("run kache targets");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };

    let live = targets();
    assert_eq!(live["command"], "targets");
    assert_eq!(live["targets"][0]["path"], target.display().to_string());
    assert_eq!(live["targets"][0]["state"], "live");
    assert!(live["apparent_bytes"].as_u64().unwrap() > 0, "{live}");
    assert!(live.get("next").is_none(), "{live}");
    let text = e
        .cmd()
        .current_dir(elsewhere.path())
        .arg("targets")
        .output()
        .expect("run kache targets");
    assert!(
        String::from_utf8_lossy(&text.stdout).contains("1 tracked target directory"),
        "{}",
        String::from_utf8_lossy(&text.stdout)
    );

    // Windows keeps the daemon's working directory open until it exits.
    stop_daemon(
        kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache).args(["daemon", "stop"]),
        &e.cache,
    );
    std::fs::remove_dir_all(project.path()).unwrap();
    let orphaned = targets();
    assert_eq!(orphaned["targets"][0]["state"], "worktree_deleted");
    assert_eq!(orphaned["next"][0]["argv"][2], "--orphans", "{orphaned}");
}

#[test]
fn clean_dry_run_reports_no_targets_in_empty_dir() {
    let e = env();
    // Nothing tracked, and nothing under an empty directory.
    let workdir = TempDir::new().unwrap();
    e.cmd()
        .current_dir(workdir.path())
        .args(["clean", "--dry-run"])
        .assert()
        .success()
        .stdout(predicates::str::starts_with(
            "Remove   nothing: no target matches",
        ));
    e.cmd()
        .arg("clean")
        .arg(workdir.path())
        .arg("--dry-run")
        .assert()
        .success()
        .stdout(predicates::str::contains("No target/ directories under"));
}

// A directory named to `clean` is scanned even under a macOS-protected
// prefix, which is where every macOS temp dir lives.
#[test]
fn clean_dry_run_reports_a_populated_target_dir() {
    // A cargo project with a non-empty target/ exercises the populated
    // branch of find_target_dirs -> compute_project_stats -> walk_project_dir ->
    // detect_profiles, plus the dry-run size reporting.
    let e = env();
    let project = TempDir::new().unwrap();
    let root = project.path();
    std::fs::write(root.join("Cargo.toml"), "[package]\nname=\"p\"\n").unwrap();
    for profile in ["debug", "release"] {
        let deps = root.join("target").join(profile).join("deps");
        std::fs::create_dir_all(&deps).unwrap();
        std::fs::write(deps.join("libfoo.rlib"), vec![0u8; 4096]).unwrap();
        std::fs::write(deps.join("libfoo.rmeta"), vec![0u8; 1024]).unwrap();
        std::fs::write(deps.join("foo.d"), b"foo.o: foo.rs\n").unwrap();
    }

    e.cmd()
        .arg("clean")
        .arg(root)
        .arg("--dry-run")
        .assert()
        .success()
        .stdout(predicates::str::starts_with(
            "Remove   1 target directory under",
        ))
        // Plain copies: everything on disk is freeable.
        .stdout(predicates::str::contains(
            " · 10.0 KiB on disk · 10.0 KiB freeable",
        ))
        .stdout(predicates::str::contains("target  [debug, release]"));
}

#[cfg(unix)]
#[test]
fn a_clean_that_cannot_remove_a_target_says_so_and_fails() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("skipping: running as root, mode 0555 does not deny removal");
        return;
    }
    // A sibling test can fork with this fixture's open descriptors and make
    // cleanup keep the target as busy. Create it in a process with one test.
    const CHILD: &str = "KACHE_TEST_CLEAN_DENIED_REMOVAL_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_clean_that_cannot_remove_a_target_says_so_and_fails",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("test result: ok. 1 passed;"),
            "the isolated test must run: {output:?}"
        );
        return;
    }
    let e = env();
    let project = TempDir::new().unwrap();
    let root = project.path();
    std::fs::write(root.join("Cargo.toml"), "[package]\nname=\"p\"\n").unwrap();
    let locked = root.join("target/debug/build");
    std::fs::create_dir_all(&locked).unwrap();
    std::fs::write(locked.join("out.rlib"), vec![0u8; 4096]).unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o555)).unwrap();

    let output = e
        .cmd()
        .args(["--json", "clean"])
        .arg(root)
        .arg("--yes")
        .output()
        .unwrap();
    let human = e
        .cmd()
        .arg("clean")
        .arg(root)
        .arg("--yes")
        .output()
        .unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["success"], false);
    // cli.schema.json: a failed document carries `error`.
    assert_eq!(
        value["error"],
        serde_json::json!({
            "code": "command_failed",
            "message": "could not remove 1 target directory",
            "causes": [],
        })
    );
    assert_eq!(
        value["failed"][0]["path"],
        root.join("target").display().to_string()
    );
    assert!(value["removed_paths"].as_array().unwrap().is_empty());
    assert_eq!(human.status.code(), Some(1), "{human:?}");
    assert!(String::from_utf8_lossy(&human.stdout).contains("  failed  "));
}

#[cfg(unix)]
#[test]
fn clean_dry_run_collapses_hardlinks_wholly_inside_target() {
    let e = env();
    let project = TempDir::new().unwrap();
    let root = project.path();
    std::fs::write(root.join("Cargo.toml"), "[package]\nname=\"p\"\n").unwrap();
    let deps = root.join("target/debug/deps");
    std::fs::create_dir_all(&deps).unwrap();
    let first = deps.join("libfoo.rlib");
    let second = deps.join("libfoo-copy.rlib");
    std::fs::write(&first, vec![0u8; 4096]).unwrap();
    std::fs::hard_link(&first, &second).unwrap();

    e.cmd()
        .arg("clean")
        .arg(root)
        .arg("--dry-run")
        .assert()
        .success()
        .stdout(predicates::str::contains(
            " · 8.0 KiB on disk · 4.0 KiB freeable",
        ));
}

#[test]
fn doctor_runs_readonly_diagnostics() {
    let e = env();
    e.cmd().arg("doctor").assert().success();
}

/// The store hardlinks the build tree into its staging area, so the link
/// layout check has to probe the directory a build writes to, not the
/// directory the command was run from.
#[test]
fn doctor_probes_the_cargo_target_dir_for_the_link_layout() {
    let e = env();
    let project = TempDir::new().unwrap();
    std::fs::create_dir_all(project.path().join(".cargo")).unwrap();
    std::fs::create_dir_all(project.path().join("target")).unwrap();
    // A relative target dir, so the config holds no path to escape.
    std::fs::write(
        project.path().join(".cargo/config.toml"),
        "[build]\ntarget-dir = \"target\"\n",
    )
    .unwrap();

    let output = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache)
        // The environment names the target dir too, and the check has to read
        // the config this test writes.
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .arg("doctor")
        .current_dir(project.path())
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    let check = text
        .lines()
        .find(|line| line.contains("Link layout"))
        .unwrap_or_else(|| panic!("the doctor reported no link layout check: {text}"));
    assert!(
        check.contains(&project.path().join("target").display().to_string()),
        "the link layout check probed the wrong directory: {check}"
    );
}

/// Fixtures rely on this to stay clear of the config in the home directory.
#[test]
fn doctor_stops_looking_for_cargo_config_where_cargo_does() {
    let e = env();
    let outer = TempDir::new().unwrap();
    let project = outer.path().join("root/project");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(outer.path().join(".cargo")).unwrap();
    std::fs::write(
        outer.path().join(".cargo/config.toml"),
        "[build]\nbuild-dir = \"{unknown}\"\n",
    )
    .unwrap();
    let resolved = |root: &Path| {
        let output = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache)
            .env(common::CARGO_SEARCH_ROOT, root)
            .arg("doctor")
            .current_dir(&project)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(text.contains("Link layout"), "{text}");
        !text.contains("could not be resolved")
    };
    let root = outer.path().canonicalize().unwrap().join("root");
    let root = if cfg!(unix) {
        root
    } else {
        outer.path().join("root")
    };
    assert!(resolved(&root));
    assert!(!resolved(outer.path().parent().unwrap()));
}

#[test]
fn doctor_reports_an_unresolved_output_directory_without_claiming_link_support() {
    let e = env();
    let project = TempDir::new().unwrap();
    let output = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache)
        .env("CARGO_TARGET_DIR", "")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .arg("doctor")
        .current_dir(project.path())
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    let check = text
        .lines()
        .find(|line| line.contains("Link layout"))
        .unwrap_or_else(|| panic!("missing link-layout result: {text}"));
    assert!(check.contains("could not be resolved"), "{check}");
    assert!(check.contains("probe skipped"), "{check}");
}

#[test]
fn doctor_does_not_prescribe_obsolete_build_script_for_extra_inputs() {
    let e = env();
    let project = TempDir::new().unwrap();
    std::fs::write(
        project.path().join("Cargo.toml"),
        "[package]\nname='doctor-extra-inputs'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(
        project.path().join("kache.toml"),
        "extra_inputs = [\"data/**/*.txt\"]\n",
    )
    .unwrap();

    e.cmd()
        .current_dir(project.path())
        .arg("doctor")
        .assert()
        .success()
        .stdout(predicates::str::contains("cargo:rerun-if-changed").not())
        .stdout(predicates::str::contains("no build.rs").not());
}

/// kunobi-ninja/kache#176: `doctor --verify` is meant to gate CI, so a store
/// with unrepairable corruption must exit NON-ZERO, and the same store must
/// exit zero once `--repair` has cleared it. Drives the real binary because
/// the exit status IS the contract.
#[test]
fn doctor_verify_exit_status_gates_on_corruption() {
    let e = env();

    // A clean (empty) store has nothing unresolved.
    e.cmd().args(["doctor", "--verify"]).assert().success();

    // Build a real entry through the wrapper, then corrupt its blob in place
    // (same length, so only the checksum can catch it).
    let project = TempDir::new().unwrap();
    std::fs::create_dir_all(project.path().join("src")).unwrap();
    std::fs::write(
        project.path().join("Cargo.toml"),
        "[package]\nname = \"verifygate\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[workspace]\n",
    )
    .unwrap();
    std::fs::write(
        project.path().join("src/lib.rs"),
        "pub fn f() -> u32 { 1 }\n",
    )
    .unwrap();
    let target = TempDir::new().unwrap();
    let out = e.wrapper_build(project.path(), target.path());
    assert!(out.status.success(), "fixture build must succeed");

    let blobs = e.cache.join("store").join("blobs");
    let mut corrupted = false;
    for shard in std::fs::read_dir(&blobs).into_iter().flatten().flatten() {
        for blob in std::fs::read_dir(shard.path())
            .into_iter()
            .flatten()
            .flatten()
        {
            let path = blob.path();
            let Ok(meta) = std::fs::metadata(&path) else {
                continue;
            };
            if !meta.is_file() || meta.len() == 0 {
                continue;
            }
            let mut perms = meta.permissions();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                perms.set_mode(0o644);
            }
            #[cfg(not(unix))]
            perms.set_readonly(false);
            std::fs::set_permissions(&path, perms).unwrap();
            std::fs::write(&path, vec![b'X'; meta.len() as usize]).unwrap();
            corrupted = true;
            break;
        }
        if corrupted {
            break;
        }
    }
    assert!(corrupted, "the fixture build should have stored a blob");

    // Corruption present and not repaired → non-zero, with a reason.
    e.cmd()
        .args(["doctor", "--checksums"])
        .assert()
        .failure()
        .stderr(predicates::str::contains("cache integrity check failed"));

    // Repair clears it → zero again, and stays zero on a re-check.
    e.cmd()
        .args(["doctor", "--checksums", "--repair"])
        .assert()
        .success();
    e.cmd().args(["doctor", "--checksums"]).assert().success();
}

#[test]
fn doctor_reports_wrapper_configured_via_env() {
    // RUSTC_WRAPPER=kache in the environment hits doctor's "kache via env"
    // (passing) wrapper-check branch.
    let e = env();
    e.cmd()
        .env("RUSTC_WRAPPER", "kache")
        .arg("doctor")
        .assert()
        .success()
        .stdout(predicates::str::contains("RUSTC_WRAPPER"));
}

#[test]
fn doctor_reports_wrapper_configured_via_cargo_config() {
    // An isolated ~/.cargo/config.toml with rustc-wrapper=kache hits doctor's
    // "kache via <cargo config>" wrapper-check branch (no env wrapper set).
    let e = env();
    let cargo_dir = e.home.join(".cargo");
    std::fs::create_dir_all(&cargo_dir).unwrap();
    std::fs::write(
        cargo_dir.join("config.toml"),
        "[build]\nrustc-wrapper = \"kache\"\n",
    )
    .unwrap();
    e.cmd()
        .current_dir(&e.home) // avoid picking up the repo's own cargo config
        .arg("doctor")
        .assert()
        .success()
        .stdout(predicates::str::contains("RUSTC_WRAPPER"));
}

#[test]
fn doctor_reports_local_only_mode() {
    // KACHE_LOCAL_ONLY hits doctor's local-only Remote-check branch.
    let e = env();
    e.cmd()
        .env("KACHE_LOCAL_ONLY", "1")
        .arg("doctor")
        .assert()
        .success()
        .stdout(predicates::str::contains("local-only"));
}

#[test]
fn doctor_reports_configured_remote() {
    // A configured S3 bucket hits doctor's "Remote s3://..." check branch.
    let e = env();
    e.cmd()
        .env("KACHE_S3_BUCKET", "my-remote-bucket")
        .arg("doctor")
        .assert()
        .success()
        .stdout(predicates::str::contains("my-remote-bucket"));
}

#[test]
fn doctor_reports_reachable_daemon_version() {
    // The daemon the wrapper build spawns is still alive when doctor queries
    // it, hitting the daemon-version "reachable + matching" check branch (vs
    // the not-reachable branch).
    let e = env();
    let project = scaffold_lib("kachedoc", "pub fn d() -> u8 { 1 }\n");
    let target_dir = project.path().join("target");
    let build = hermetic_command(env!("CARGO"), &e.cache, Some(&e.cache.join("config.toml")))
        .args(["build", "--lib"])
        .current_dir(project.path())
        .env("RUSTC_WRAPPER", KACHE_BIN)
        .env("KACHE_LOG", "off")
        .env("HOME", &e.home)
        .env("KACHE_DAEMON_IDLE_TIMEOUT", DAEMON_IDLE_BACKSTOP_SECS)
        .env("CARGO_TARGET_DIR", &target_dir)
        .env("CARGO_INCREMENTAL", "0")
        .output()
        .expect("run build");
    assert!(build.status.success(), "build failed");

    // doctor queries the live daemon; same binary -> version + epoch match.
    e.cmd()
        .arg("doctor")
        .assert()
        .success()
        .stdout(predicates::str::contains("Daemon version"));
    // `Env`'s `Drop` stops the daemon.
}

#[test]
fn doctor_verify_on_empty_cache_succeeds() {
    let e = env();
    e.cmd().args(["doctor", "--verify"]).assert().success();
    let e = env();
    e.cmd()
        .args(["doctor", "--verify", "--checksums"])
        .assert()
        .success();
}

#[test]
fn doctor_fix_in_isolated_home_succeeds() {
    // --fix may rewrite the (isolated) cargo wrapper config; with HOME and
    // CARGO_HOME pointed at temp dirs this never touches the real setup.
    let e = env();
    std::fs::create_dir_all(e.home.join(".cargo")).unwrap();
    e.cmd().args(["doctor", "--fix"]).assert().success();
}

// Unix-only: migrate resolves `~/.zshrc` via `dirs::home_dir()`, which on
// Windows reads the OS profile API and ignores the `HOME`/`CARGO_HOME` the test
// helper sets — so the test couldn't isolate (and would mutate the runner's real
// cargo config). The migration logic is platform-shared and covered here.
#[cfg(unix)]
#[test]
fn doctor_fix_migrates_sccache_cargo_config_to_kache() {
    // doctor --fix runs the sccache->kache migration. With an isolated HOME whose
    // ~/.cargo/config.toml references sccache (and a shell rc that does too),
    // migrate rewrites the cargo config to kache and reports the rc lines.
    let e = env();
    let cargo_dir = e.home.join(".cargo");
    std::fs::create_dir_all(&cargo_dir).unwrap();
    std::fs::write(
        cargo_dir.join("config.toml"),
        "[build]\nrustc-wrapper = \"sccache\"\n",
    )
    .unwrap();
    std::fs::write(
        e.home.join(".zshrc"),
        "export RUSTC_WRAPPER=sccache\n# sccache comment line\n",
    )
    .unwrap();

    e.cmd().args(["doctor", "--fix"]).assert().success();

    // The cargo config's sccache reference was rewritten to kache.
    let rewritten = std::fs::read_to_string(cargo_dir.join("config.toml")).unwrap();
    assert!(
        rewritten.contains("kache") && !rewritten.contains("sccache"),
        "migrate should replace sccache with kache: {rewritten}"
    );
}

#[test]
fn doctor_fix_migrates_sccache_config_in_custom_cargo_home() {
    // When $CARGO_HOME is set, migrate must rewrite the cargo config under it,
    // not under the `~/.cargo` default.
    let e = env();
    let cargo_home = e.home.join("custom-cargo-home");
    std::fs::create_dir_all(&cargo_home).unwrap();
    std::fs::write(
        cargo_home.join("config.toml"),
        "[build]\nrustc-wrapper = \"sccache\"\n",
    )
    .unwrap();

    e.cmd()
        .env("CARGO_HOME", &cargo_home)
        .args(["doctor", "--fix"])
        .assert()
        .success();

    let rewritten = std::fs::read_to_string(cargo_home.join("config.toml")).unwrap();
    assert!(
        rewritten.contains("kache") && !rewritten.contains("sccache"),
        "migrate should rewrite the $CARGO_HOME config: {rewritten}"
    );
    assert!(
        !e.home.join(".cargo").join("config.toml").exists(),
        "migrate must not touch ~/.cargo when CARGO_HOME points elsewhere"
    );
}

#[test]
fn init_check_is_a_dry_run() {
    // --check prints intended changes without modifying anything.
    let e = env();
    std::fs::create_dir_all(e.home.join(".cargo")).unwrap();
    let output = e
        .cmd()
        .args(["init", "--check", "--yes"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let output = String::from_utf8(output).unwrap();
    assert!(!output.contains("[Y/n]"));
    assert!(!e.home.join(".cargo/config.toml").exists());
    assert!(!e.home.join(".bashrc").exists());
    assert!(!e.home.join(".bash_profile").exists());
    assert!(!e.home.join(".local/lib/kache/shims").exists());
    assert!(!e.socket().exists());
}

#[test]
fn init_eof_does_not_accept_changes() {
    // With nobody to answer, init must not look like it succeeded (#1080).
    let e = env();
    let output = e.cmd().args(["init", "--no-service"]).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        stderr.contains("Run `kache init --no-service --yes`"),
        "{stderr}"
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(
        stdout.matches("--yes").count() + stderr.matches("--yes").count(),
        1,
        "{stdout}{stderr}"
    );
    assert!(!e.home.join(".cargo/config.toml").exists());
    assert!(!e.home.join(".bashrc").exists());
    assert!(!e.home.join(".local/lib/kache/shims").exists());
    assert!(!e.socket().exists());
}

/// A retiring daemon answers once, then keeps its run lock without a socket.
/// Init must not use that last response as proof that caching is running.
#[cfg(unix)]
#[test]
fn init_rejects_unavailable_daemon_replacement() {
    use std::io::{BufRead, Write};
    use std::os::unix::net::{UnixListener, UnixStream};
    let e = env();
    let socket = e.socket();
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(socket.parent().unwrap())
        .unwrap();
    let listener = UnixListener::bind(&socket).unwrap();
    let run_lock = std::fs::File::create(e.socket().with_extension("run.lock")).unwrap();
    run_lock.lock().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        let mut request = String::new();
        std::io::BufReader::new(&stream)
            .read_line(&mut request)
            .unwrap();
        assert!(request.contains("health"), "expected a health request");
        // Remove the listener before replying so restart cannot mistake it
        // for the replacement. No coordinator PID means recovery cannot kill
        // this test process, which owns the old daemon's run lock.
        drop(listener);
        let response = serde_json::json!({
            "ok": true, "health": { "version": "0.0.1", "build_epoch": 1 }
        });
        writeln!(stream, "{response}").unwrap();
    });
    let output = e
        .cmd()
        .args(["init", "--yes", "--no-service", "--no-shell"])
        .env("KACHE_SOCKET_PATH", &socket)
        .env("KACHE_LOG", "warn")
        .timeout(std::time::Duration::from_secs(60))
        .output()
        .unwrap();
    // Unblock accept if the CLI returned without sending a readiness request.
    drop(UnixStream::connect(&socket));
    server.join().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{stdout}");
    assert!(!stdout.contains("Background cache: running"), "{stdout}");
    assert!(stdout.contains("Background cache setup failed"), "{stdout}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("daemon did not start after recovery"),
        "{stderr}"
    );
}

/// The first compiler invocation after an upgrade must retire a v1 daemon,
/// even though its lifetime lock still reports a running process.
#[cfg(unix)]
#[test]
fn compiler_upgrades_a_legacy_daemon_without_another_init() {
    use std::io::{BufRead, Write};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let e = env();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&e.cache, std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket = e.cache.join("daemon.sock");
    let run_lock = std::fs::File::create(socket.with_extension("run.lock")).unwrap();
    assert_eq!(e.socket(), socket);
    let listener = UnixListener::bind(&socket).unwrap();
    run_lock.lock().unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let server_done = Arc::clone(&done);
    let server = std::thread::spawn(move || {
        let _run_lock = run_lock;
        for incoming in listener.incoming() {
            let mut stream = incoming.unwrap();
            if server_done.load(Ordering::SeqCst) {
                return false;
            }
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(10)))
                .unwrap();
            let mut request = String::new();
            std::io::BufReader::new(&stream)
                .read_line(&mut request)
                .unwrap();
            let request: serde_json::Value = serde_json::from_str(&request).unwrap();
            let shutdown = request == "shutdown";
            let response = if request == "health" {
                serde_json::json!({"ok": true, "health": {"version": "1.2.2", "build_epoch": 1}})
            } else {
                serde_json::json!({"ok": shutdown, "error": "legacy execution protocol"})
            };
            // Probes can disconnect as soon as they recognize a legacy reply.
            let _ = writeln!(stream, "{response}");
            if shutdown {
                return true;
            }
        }
        false
    });
    let output = e
        .cmd()
        .args(["rustc", "--version"])
        .timeout(std::time::Duration::from_secs(30))
        .output()
        .unwrap();
    done.store(true, Ordering::SeqCst);
    drop(UnixStream::connect(&socket));
    let retired = server.join().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(
        retired,
        "compiler left the legacy daemon running: {output:?}"
    );
    let status = e
        .cmd()
        .args(["daemon", "status", "--json"])
        .output()
        .unwrap();
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["daemon_running"], true);
    assert_eq!(status["daemon_version"], env!("CARGO_PKG_VERSION"));
    assert!(
        !e.home.join(".cargo/config.toml").exists(),
        "upgrade must not repeat setup"
    );
}

/// Services installed before the engine split remain valid entry points.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn init_recognizes_both_binaries_from_the_current_installation() {
    let e = env();
    let service = if cfg!(target_os = "macos") {
        e.home.join("Library/LaunchAgents/ninja.kunobi.kache.plist")
    } else {
        e.home.join(".config/systemd/user/kache.service")
    };
    std::fs::create_dir_all(service.parent().unwrap()).unwrap();
    let other = e.home.join("other-kache");
    std::fs::copy(KACHE_BIN, &other).unwrap();
    // A hardlinked frontend can belong to a different engine installation.
    // Keep the fixture on the binary's volume so the hardlink is portable.
    let foreign = tempfile::tempdir_in(Path::new(KACHE_BIN).parent().unwrap()).unwrap();
    let foreign_frontend = foreign.path().join("kache");
    std::fs::hard_link(KACHE_BIN, &foreign_frontend).unwrap();
    kache_fs::testutil::write_executable(
        &foreign.path().join("kache-engine"),
        "#!/bin/sh\nexit 1\n",
    );
    let fake_bin = e.home.join("bin");
    std::fs::create_dir(&fake_bin).unwrap();
    kache_fs::testutil::write_executable(&fake_bin.join("systemctl"), "#!/bin/sh\nexit 0\n");
    let path = std::env::join_paths(std::iter::once(fake_bin).chain(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    )))
    .unwrap();
    for (exe, action) in [
        (Path::new(KACHE_BIN), "keep"),
        (Path::new(env!("CARGO_BIN_EXE_kache-engine")), "keep"),
        (other.as_path(), "update"),
        (foreign_frontend.as_path(), "update"),
    ] {
        let content = if cfg!(target_os = "macos") {
            format!(
                "<plist><dict><key>ProgramArguments</key><array><string>{}</string><string>daemon</string><string>run</string></array></dict></plist>",
                exe.display()
            )
        } else {
            format!("[Service]\nExecStart={} daemon run\n", exe.display())
        };
        std::fs::write(&service, content).unwrap();
        let output = e
            .cmd()
            .args(["init", "--check", "--no-shell", "--json"])
            .env("PATH", &path)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let service = body["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|step| step["component"] == "login_service")
            .unwrap();
        assert_eq!(service["action"], action, "{}: {body}", exe.display());
    }
}

/// Service registration can succeed before the daemon is ready, or even when
/// it never starts. Init must report the health result in both cases.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn init_waits_for_a_new_service_and_rejects_failed_startup() {
    for fails in [false, true] {
        let e = env();
        let bin = e.home.join("bin");
        std::fs::create_dir(&bin).unwrap();
        let tool = if cfg!(target_os = "macos") {
            "launchctl"
        } else {
            "systemctl"
        };
        let script = r#"#!/bin/sh
case " $* " in
  *" bootstrap "*|*" enable "*)
    if [ "$KACHE_TEST_START_FAILS" = 0 ]; then
      (sleep 1.5; "$KACHE_TEST_BIN" daemon run) >/dev/null 2>&1 &
    fi
    ;;
esac
exit 0
"#;
        #[cfg(target_os = "linux")]
        let script = format!(
            "#!/bin/sh\n{}{}",
            systemd_probe_script(),
            script.strip_prefix("#!/bin/sh\n").unwrap()
        );
        kache_fs::testutil::write_executable(&bin.join(tool), script);
        kache_fs::testutil::write_executable(&bin.join("loginctl"), "#!/bin/sh\nexit 0\n");
        let path = std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        )))
        .unwrap();
        let user_config = e.home.join(".config/kache/config.toml");
        std::fs::create_dir_all(user_config.parent().unwrap()).unwrap();
        std::fs::write(
            &user_config,
            format!("[cache]\nlocal_store = {:?}\n", e.cache.to_str().unwrap()),
        )
        .unwrap();
        let output = e
            .cmd()
            .args(["init", "--yes", "--no-shell", "--json"])
            .env("PATH", path)
            .env("KACHE_TEST_BIN", KACHE_BIN)
            .env("KACHE_TEST_START_FAILS", if fails { "1" } else { "0" })
            .timeout(std::time::Duration::from_secs(30))
            .output()
            .unwrap();
        assert_eq!(output.status.success(), !fails, "{output:?}");
        let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(body["success"], !fails, "{body}");
        if !fails {
            assert_eq!(body["daemon_running"], true, "{body}");
            assert_eq!(body["service_installed"], true, "{body}");
        }
    }
}

/// A stale daemon must be replaced through the installed service manager.
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn init_upgrade_keeps_the_service_manager_in_charge() {
    use std::io::{BufRead, Write};
    use std::os::unix::net::UnixListener;
    let e = env();
    let socket = e.socket();
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(socket.parent().unwrap())
        .unwrap();
    let listener = UnixListener::bind(&socket).unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        let mut request = String::new();
        std::io::BufReader::new(&stream)
            .read_line(&mut request)
            .unwrap();
        assert!(request.contains("health"), "expected a health request");
        drop(listener);
        writeln!(
            stream,
            "{{\"ok\":true,\"health\":{{\"version\":\"0.0.1\",\"build_epoch\":1}}}}"
        )
        .unwrap();
    });
    let (tool, service_file) = if cfg!(target_os = "macos") {
        (
            "launchctl",
            e.home.join("Library/LaunchAgents/ninja.kunobi.kache.plist"),
        )
    } else {
        (
            "systemctl",
            e.home.join(".config/systemd/user/kache.service"),
        )
    };
    std::fs::create_dir_all(service_file.parent().unwrap()).unwrap();
    let definition = if cfg!(target_os = "linux") {
        format!("[Service]\nExecStart={KACHE_BIN} daemon run\n")
    } else {
        "installed test service".to_owned()
    };
    std::fs::write(service_file, definition).unwrap();
    // The installed manager owns the user-configured instance. A per-command
    // cache override alone must not redirect that service to another cache.
    let user_config = e.home.join(".config/kache/config.toml");
    std::fs::create_dir_all(user_config.parent().unwrap()).unwrap();
    std::fs::write(
        &user_config,
        format!("[cache]\nlocal_store = {:?}\n", e.cache.to_str().unwrap()),
    )
    .unwrap();
    let bin = e.home.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let manager = bin.join(tool);
    #[cfg(target_os = "linux")]
    let probe = systemd_probe_script();
    #[cfg(not(target_os = "linux"))]
    let probe = "";
    kache_fs::testutil::write_executable(
        &manager,
        format!(
            "#!/bin/sh\n{probe}printf '%s\\n' \"$@\" > \"$KACHE_TEST_SERVICE_ARGS\"\n\"$KACHE_TEST_BIN\" daemon run >/dev/null 2>&1 &\necho $! > \"$KACHE_TEST_SERVICE_PID\"\n"
        ),
    );
    let path = std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    )))
    .unwrap();
    let marker = e.home.join("service.pid");
    let output = e
        .cmd()
        .args(["init", "--yes", "--no-service", "--no-shell"])
        .env("PATH", path)
        .env("KACHE_TEST_BIN", KACHE_BIN)
        .env("KACHE_TEST_SERVICE_PID", &marker)
        .env("KACHE_TEST_SERVICE_ARGS", e.home.join("service.args"))
        .timeout(std::time::Duration::from_secs(30))
        .output()
        .unwrap();
    drop(std::os::unix::net::UnixStream::connect(&socket));
    server.join().unwrap();
    let state = std::fs::read(e.socket().with_extension("state.json"));
    e.cmd().args(["daemon", "stop"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("Background cache: running"));
    let pid: u32 = std::fs::read_to_string(marker)
        .expect("upgrade bypassed service manager")
        .trim()
        .parse()
        .unwrap();
    let state: serde_json::Value = serde_json::from_slice(&state.unwrap()).unwrap();
    assert_eq!(state["pid"], pid);
    let args = std::fs::read_to_string(e.home.join("service.args")).unwrap();
    assert!(!args.lines().any(|arg| arg == "-k" || arg == "restart"));
    if cfg!(target_os = "macos") {
        assert_eq!(args.lines().next(), Some("kickstart"));
    } else {
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            ["--user", "start", "kache.service"]
        );
    }
}

/// A shell whose `XDG_CONFIG_HOME` names a private config (a test rig's own
/// store and runtime folder) runs an instance the login service does not
/// own: the service reads the home folder's config. `daemon start` used to
/// take the private config for the service's, kick the service manager and
/// wait out its 8 s budget for a socket that never came ("daemon did not
/// start within timeout"); every compile's auto-start did the same.
#[cfg(target_os = "linux")]
#[test]
fn a_private_xdg_config_starts_its_own_daemon_beside_the_login_service() {
    let e = env();
    let unit = e.home.join(".config/systemd/user/kache.service");
    std::fs::create_dir_all(unit.parent().unwrap()).unwrap();
    std::fs::write(
        &unit,
        format!("[Service]\nExecStart={KACHE_BIN} daemon run\n"),
    )
    .unwrap();
    let xdg = e.home.join("rig/xdg");
    std::fs::create_dir_all(xdg.join("kache")).unwrap();
    std::fs::write(
        xdg.join("kache/config.toml"),
        format!(
            "[cache]\nlocal_store = {:?}\nruntime_dir = {:?}\n",
            e.cache.to_str().unwrap(),
            e.cache.to_str().unwrap()
        ),
    )
    .unwrap();
    let calls = e.home.join("systemctl.calls");
    let path = fake_systemd_path(
        &e.home.join("fake-bin"),
        &format!("echo \"$*\" >> {:?}; exit 0", calls.to_str().unwrap()),
    );
    let output = e
        .cmd()
        .args(["daemon", "start"])
        .env_remove("KACHE_CONFIG")
        .env("XDG_CONFIG_HOME", &xdg)
        .env("PATH", path)
        .timeout(std::time::Duration::from_secs(60))
        .output()
        .unwrap();
    let state = std::fs::read(e.socket().with_extension("state.json"));
    e.cmd().args(["daemon", "stop"]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let calls = std::fs::read_to_string(&calls).unwrap_or_default();
    assert!(
        !calls.lines().any(|call| call.contains("start")),
        "the service manager was asked to start the private instance: {calls}"
    );
    assert!(
        state.is_ok(),
        "the private instance's daemon recorded no state"
    );
}

#[test]
fn daemon_restart_preserves_another_cache_daemon() {
    let a = env();
    let b = env();
    b.cmd().args(["daemon", "start"]).assert().success();
    let before = std::fs::read(b.socket().with_extension("state.json")).unwrap();
    let before: serde_json::Value = serde_json::from_slice(&before).unwrap();
    a.cmd().args(["daemon", "start"]).assert().success();
    let own_before: serde_json::Value =
        serde_json::from_slice(&std::fs::read(a.socket().with_extension("state.json")).unwrap())
            .unwrap();
    let restart = a.cmd().args(["daemon", "restart"]).output().unwrap();
    let other = b
        .cmd()
        .args(["daemon", "status", "--json"])
        .output()
        .unwrap();
    let after = std::fs::read(b.socket().with_extension("state.json"));
    let own_after = std::fs::read(a.socket().with_extension("state.json"));
    // Clean both fixtures before assertions so failures leave no background work.
    a.cmd().args(["daemon", "stop"]).output().unwrap();
    b.cmd().args(["daemon", "stop"]).output().unwrap();
    assert!(
        restart.status.success(),
        "{}",
        String::from_utf8_lossy(&restart.stderr)
    );
    let other: serde_json::Value = serde_json::from_slice(&other.stdout).unwrap();
    assert_eq!(other["daemon_running"], true, "{other}");
    let after: serde_json::Value = serde_json::from_slice(&after.unwrap()).unwrap();
    assert_eq!(before["pid"], after["pid"]);
    let own_after: serde_json::Value = serde_json::from_slice(&own_after.unwrap()).unwrap();
    assert_ne!(
        own_before["pid"], own_after["pid"],
        "explicit restart must replace a compatible owner"
    );
}

/// `Env`'s `Drop` is what stops the daemons these tests start (#704). It has
/// to run when a test fails too, or every failing test would leave one behind.
#[test]
fn a_failing_test_still_stops_its_daemon() {
    let (lock_tx, lock_rx) = std::sync::mpsc::channel();
    let failed = std::thread::spawn(move || {
        let e = env();
        e.cmd().args(["daemon", "start"]).assert().success();
        let run_lock = std::fs::OpenOptions::new()
            .write(true)
            .open(e.socket().with_extension("run.lock"))
            .expect("opening the live daemon's lifetime lock");
        assert!(
            matches!(run_lock.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
            "the running daemon must hold its lifetime lock"
        );
        lock_tx.send(run_lock).unwrap();
        panic!("simulated test failure while the daemon runs");
    })
    .join();
    assert!(failed.is_err(), "the fixture thread must have panicked");

    let run_lock = lock_rx
        .recv()
        .expect("the daemon never started; see the fixture's panic above");
    run_lock
        .try_lock()
        .expect("Env's Drop must stop the daemon while the test unwinds");
    run_lock.unlock().unwrap();
}

/// PATH with a fake `systemctl` running `script` and a no-op `loginctl`
/// first, so service tests never reach the host's systemd.
#[cfg(target_os = "linux")]
fn fake_systemd_path(dir: &Path, script: &str) -> std::ffi::OsString {
    std::fs::create_dir_all(dir).unwrap();
    for (name, body) in [("systemctl", script), ("loginctl", "exit 0")] {
        let tool = dir.join(name);
        let probe = if name == "systemctl" {
            systemd_probe_script()
        } else {
            ""
        };
        kache_fs::testutil::write_executable(&tool, format!("#!/bin/sh\n{probe}{body}\n"));
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::env::join_paths(std::iter::once(dir.to_path_buf()).chain(std::env::split_paths(&path)))
        .unwrap()
}

/// The read-only systemd responses are independent of the build's XDG and
/// KACHE routing overrides. Remaining calls reach each test's manager script.
/// Like systemctl, they quote a value with a space as `$'...'` and print no
/// line for an empty `EnvironmentFiles`.
#[cfg(target_os = "linux")]
fn systemd_probe_script() -> &'static str {
    r#"if [ "$1" = --user ] && [ "$2" = --no-pager ]; then
  case "$3" in
    show-environment)
      printf 'HOME=%s\nKACHE_HOST_CONFIG=\n' "$HOME"
      printf '%s\n' "NIX_PROFILES=\$'/run/current-system/sw /nix/var/nix/profiles/default'"
      if [ "${KACHE_TEST_MANAGER_XDG_CACHE_HOME+x}" = x ]; then
        printf 'XDG_CACHE_HOME=%s\n' "$KACHE_TEST_MANAGER_XDG_CACHE_HOME"
      fi
      if [ "${KACHE_TEST_MANAGER_XDG_CONFIG_HOME+x}" = x ]; then
        printf 'XDG_CONFIG_HOME=%s\n' "$KACHE_TEST_MANAGER_XDG_CONFIG_HOME"
      fi
      exit 0 ;;
    show)
      unit="$HOME/.config/systemd/user/kache.service"
      exe=$(sed -n 's/^ExecStart=//p' "$unit" | sed 's/ daemon run$//')
      environment=$(sed -n 's/^Environment=//p' "$unit" | tr '\n' ' ' | sed 's/ $//')
      printf 'FragmentPath=%s\nDropInPaths=\nNeedDaemonReload=no\nEnvironment=%s\nUnsetEnvironment=\n' "$unit" "$environment"
      printf 'WorkingDirectory=!%s\n' "$HOME"
      printf 'ExecStart={ path=%s ; argv[]=%s daemon run ; ignore_errors=no ; }\n' "$exe" "$exe"
      exit 0 ;;
  esac
fi
"#
}

#[cfg(target_os = "linux")]
#[test]
fn daemon_start_distinguishes_manager_xdg_from_private_home_cache() {
    for (global_xdg, private_home_cache) in [(false, false), (true, false), (true, true)] {
        let e = env();
        let unit = e.home.join(".config/systemd/user/kache.service");
        std::fs::create_dir_all(unit.parent().unwrap()).unwrap();
        std::fs::write(
            &unit,
            format!("[Service]\nExecStart={KACHE_BIN} daemon run\n"),
        )
        .unwrap();
        let xdg = e.home.join("manager-cache");
        let manager_store = if global_xdg {
            xdg.join("kache")
        } else {
            e.home.join(".cache/kache")
        };
        let requested = if private_home_cache {
            e.home.join(".cache/kache")
        } else {
            manager_store.clone()
        };
        let calls = e.home.join("manager.calls");
        let path = fake_systemd_path(
            &e.home.join("bin"),
            r#"
printf 'start\n' >> "$KACHE_TEST_MANAGER_CALLS"
unset KACHE_CONFIG KACHE_CACHE_DIR KACHE_RUNTIME_DIR XDG_CONFIG_HOME XDG_CACHE_HOME
if [ "${KACHE_TEST_MANAGER_XDG_CACHE_HOME+x}" = x ]; then
  XDG_CACHE_HOME="$KACHE_TEST_MANAGER_XDG_CACHE_HOME"
  export XDG_CACHE_HOME
fi
cd "$HOME" || exit 1
"$KACHE_TEST_BIN" daemon run >/dev/null 2>&1 &
echo $! > "$KACHE_TEST_MANAGER_PID"
exit 0
"#,
        );
        let mut start = e.cmd();
        start
            .args(["daemon", "start"])
            .env_remove("KACHE_CONFIG")
            .env_remove("KACHE_CACHE_DIR")
            .env_remove("KACHE_RUNTIME_DIR")
            .env_remove("XDG_CACHE_HOME")
            .env("PATH", path)
            .env("KACHE_TEST_BIN", KACHE_BIN)
            .env("KACHE_TEST_MANAGER_CALLS", &calls)
            .env("KACHE_TEST_MANAGER_PID", e.home.join("manager.pid"))
            .timeout(std::time::Duration::from_secs(30));
        if global_xdg {
            start
                .env("XDG_CACHE_HOME", &xdg)
                .env("KACHE_TEST_MANAGER_XDG_CACHE_HOME", &xdg);
        }
        if private_home_cache {
            start
                .env("KACHE_CACHE_DIR", &requested)
                .env("KACHE_RUNTIME_DIR", &requested);
        }
        let output = start.output().unwrap();
        let socket = kache_config::config::default_daemon_socket(&requested, &requested, None);
        let state = std::fs::read(socket.with_extension("state.json"));
        // Both possible instances are task-owned; clean them even on failure.
        for store in [&requested, &manager_store] {
            e.cmd()
                .args(["daemon", "stop"])
                .env("KACHE_CACHE_DIR", store)
                .env("KACHE_RUNTIME_DIR", store)
                .output()
                .unwrap();
        }
        assert!(output.status.success(), "{output:?}");
        assert!(state.is_ok(), "requested instance did not become ready");
        assert_eq!(
            calls.exists(),
            !private_home_cache,
            "global={global_xdg}, private={private_home_cache}"
        );
        if !private_home_cache {
            let state: serde_json::Value = serde_json::from_slice(&state.unwrap()).unwrap();
            let pid: u32 = std::fs::read_to_string(e.home.join("manager.pid"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert_eq!(state["pid"], pid);
        }
    }
}

/// A unit declared outside `kache daemon install` names its own config and
/// store and adds a restart policy and resource limits. A build with another
/// config for the same store asks the manager to start it instead of
/// spawning a daemon with the build's config (kunobi-ninja/kache#2292). A
/// unit that names another store is not this build's.
#[cfg(target_os = "linux")]
#[test]
fn a_declared_unit_is_judged_by_the_environment_it_sets() {
    for same_store in [true, false] {
        let e = env();
        let unit = e.home.join(".config/systemd/user/kache.service");
        std::fs::create_dir_all(unit.parent().unwrap()).unwrap();
        let declared = e.home.join("declared.toml");
        std::fs::write(&declared, "").unwrap();
        let unit_store = if same_store {
            e.cache.clone()
        } else {
            e.home.join("another-store")
        };
        std::fs::write(
            &unit,
            format!(
                "[Service]\nExecStart={KACHE_BIN} daemon run\nRestart=always\nMemoryMax=8G\n\
                 Slice=build.slice\nEnvironment=KACHE_CONFIG={} KACHE_CACHE_DIR={store}\n\
                 Environment=KACHE_RUNTIME_DIR={store}\n",
                declared.display(),
                store = unit_store.display(),
            ),
        )
        .unwrap();
        let calls = e.home.join("manager.calls");
        // Start the daemon with the unit's own assignments, as systemd does.
        let path = fake_systemd_path(
            &e.home.join("bin"),
            r#"
printf 'start\n' >> "$KACHE_TEST_MANAGER_CALLS"
for assignment in $(sed -n 's/^Environment=//p' "$HOME/.config/systemd/user/kache.service"); do
  export "$assignment"
done
cd "$HOME" || exit 1
"$KACHE_TEST_BIN" daemon run >/dev/null 2>&1 &
echo $! > "$KACHE_TEST_MANAGER_PID"
exit 0
"#,
        );
        let output = e
            .cmd()
            .args(["daemon", "start"])
            .env("PATH", path)
            .env("KACHE_TEST_BIN", KACHE_BIN)
            .env("KACHE_TEST_MANAGER_CALLS", &calls)
            .env("KACHE_TEST_MANAGER_PID", e.home.join("manager.pid"))
            .timeout(std::time::Duration::from_secs(30))
            .output()
            .unwrap();
        let state = std::fs::read(e.socket().with_extension("state.json"));
        // Both possible instances are task-owned; clean them even on failure.
        for store in [&e.cache, &unit_store] {
            e.cmd()
                .args(["daemon", "stop"])
                .env("KACHE_CACHE_DIR", store)
                .env("KACHE_RUNTIME_DIR", store)
                .output()
                .unwrap();
        }
        assert!(output.status.success(), "{output:?}");
        assert!(state.is_ok(), "requested instance did not become ready");
        assert_eq!(calls.exists(), same_store, "same store: {same_store}");
        if same_store {
            let state: serde_json::Value = serde_json::from_slice(&state.unwrap()).unwrap();
            let pid: u32 = std::fs::read_to_string(e.home.join("manager.pid"))
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert_eq!(state["pid"], pid);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn init_without_user_systemd_skips_the_login_service() {
    // Containers and CI runners have no systemd user bus (#1080).
    let e = env();
    e.cmd()
        .env(
            "PATH",
            fake_systemd_path(&e.home.join("fake-bin"), "exit 1"),
        )
        .args(["init", "--no-shell"])
        .write_stdin("y\nn\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("Login service: unavailable"))
        .stdout(predicates::str::contains("Start Kache automatically at login?").not());
    assert!(e.home.join(".cargo/config.toml").exists());
    assert!(!e.home.join(".config/systemd/user/kache.service").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn init_with_user_systemd_installs_the_login_service() {
    let e = env();
    e.cmd()
        .env(
            "PATH",
            fake_systemd_path(&e.home.join("fake-bin"), "exit 0"),
        )
        .args(["init", "--no-shell"])
        .write_stdin("y\ny\nn\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("Service installed"))
        .stdout(predicates::str::contains("Background cache: started"));
    assert!(e.home.join(".config/systemd/user/kache.service").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn init_updates_a_login_service_that_runs_another_binary() {
    let e = env();
    let unit = e.home.join(".config/systemd/user/kache.service");
    std::fs::create_dir_all(unit.parent().unwrap()).unwrap();
    std::fs::write(&unit, "[Service]\nExecStart=/old/kache daemon run\n").unwrap();
    e.cmd()
        .env(
            "PATH",
            fake_systemd_path(&e.home.join("fake-bin"), "exit 0"),
        )
        .args(["init", "--no-shell"])
        .write_stdin("y\ny\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("Background service: update"))
        .stdout(predicates::str::contains("Service installed"));
    let updated = std::fs::read_to_string(&unit).unwrap();
    assert!(
        !updated.contains("/old/kache"),
        "unit was not rewritten: {updated}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn init_continues_when_the_login_service_cannot_be_installed() {
    // The same shape as Task Scheduler refusing a non-admin user on Windows:
    // the service install fails, and init must still finish (#1080).
    let e = env();
    let refuse_unit = r#"[ "$2" = show-environment ] && exit 0; echo refused >&2; exit 1"#;
    e.cmd()
        .env(
            "PATH",
            fake_systemd_path(&e.home.join("fake-bin"), refuse_unit),
        )
        .args(["init", "--no-shell"])
        .write_stdin("y\ny\nn\n")
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "Login service: not installed (systemctl --user daemon-reload failed: refused)",
        ))
        .stdout(predicates::str::contains("Background cache: running"));
    assert!(e.home.join(".cargo/config.toml").exists());
    assert!(!e.home.join(".config/systemd/user/kache.service").exists());
}

/// Test pacing: init exports the host runner variable from the shell
/// startup files, keeps the files as they are on a rerun, and leaves them
/// alone under `--check`, `--no-shell` or a declined prompt.
#[cfg(unix)]
#[test]
fn init_exports_the_test_runner_for_the_host() {
    // The test HOME hides rustup's toolchains, so hand init the real rustc.
    let sysroot = std::process::Command::new("rustc")
        .args(["--print", "sysroot"])
        .output()
        .unwrap();
    let rustc = Path::new(String::from_utf8(sysroot.stdout).unwrap().trim()).join("bin/rustc");
    let version = std::process::Command::new(&rustc)
        .arg("-vV")
        .output()
        .unwrap();
    let version = String::from_utf8(version.stdout).unwrap();
    let host = version
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .unwrap();
    let var = format!(
        "CARGO_TARGET_{}_RUNNER",
        host.to_ascii_uppercase().replace(['-', '.'], "_")
    );
    let export = format!("{var}='kache test-runner'; export {var}");
    let init = |e: &Env, args: &[&str], runner: Option<&str>, stdin: &str| {
        let mut command = e.cmd();
        command
            .arg("init")
            .args(args)
            .env("RUSTC", &rustc)
            .env_remove(&var)
            .write_stdin(stdin.to_owned());
        if let Some(runner) = runner {
            command.env(&var, runner);
        }
        let output = command.assert().success().get_output().stdout.clone();
        String::from_utf8(output).unwrap()
    };
    let bashrc = |e: &Env| std::fs::read_to_string(e.home.join(".bashrc")).unwrap_or_default();

    let e = env();
    let out = init(&e, &["--no-service", "--no-shell"], None, "y\nn\n");
    assert!(out.contains("Test pacing: skipped (--no-shell)"), "{out}");
    let out = init(&e, &["--no-service", "--check"], None, "");
    assert!(
        out.contains(&format!("Would set {var} in new terminals.")),
        "{out}"
    );
    assert!(!e.home.join(".bashrc").exists());

    // One answer enables the shell setup and test pacing together.
    let out = init(&e, &["--no-service"], None, "y\n");
    assert_eq!(out.matches("[Y/n]").count(), 1, "{out}");
    assert!(
        out.contains("Test pacing: configured for new terminals"),
        "{out}"
    );
    assert!(
        out.contains("Open a new terminal to pace test binaries."),
        "{out}"
    );
    let saved = bashrc(&e);
    assert!(saved.contains("# >>> kache test runner >>>"), "{saved}");
    assert!(saved.contains(&export), "{saved}");
    assert!(saved.contains("kache compiler cache"), "{saved}");
    let profile = std::fs::read_to_string(e.home.join(".bash_profile")).unwrap();
    assert!(profile.contains(&export), "{profile}");
    // The startup files this run created get no backup before the test
    // pacing edit; on a fresh machine nothing does.
    assert!(!out.contains("Backup: ~/.bash"), "{out}");
    let fresh = env();
    let fresh_out = init(&fresh, &["--no-service"], None, "y\n");
    assert!(!fresh_out.contains("Backup:"), "{fresh_out}");
    for dir in [fresh.home.clone(), fresh.home.join(".cargo")] {
        let backups: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().starts_with(".kache-"))
            .collect();
        assert!(backups.is_empty(), "{backups:?}");
    }
    // On a configured machine the preview keeps every step.
    let plan: serde_json::Value = serde_json::from_str(&init(
        &e,
        &["--no-service", "--check", "--json"],
        Some("kache test-runner"),
        "",
    ))
    .unwrap();
    for component in ["cargo", "shell", "rustdoc", "test_runner"] {
        let step = plan["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|step| step["component"] == component)
            .unwrap_or_else(|| panic!("{component}: {plan}"));
        assert_eq!(step["action"], "keep", "{component}: {plan}");
    }
    assert_eq!(plan["test_activation_required"], false, "{plan}");
    let out = init(
        &e,
        &["--no-service", "--check"],
        Some("kache test-runner"),
        "",
    );
    assert!(out.contains("Nothing to change."), "{out}");
    assert!(!out.contains("Proposed changes"), "{out}");

    // Nothing to change on a rerun; the terminal decides what init reports.
    let out = init(&e, &["--no-service"], Some("kache test-runner"), "y\n");
    assert!(out.contains("Test pacing: active"), "{out}");
    assert!(!out.contains("Pace test binaries"), "{out}");
    assert!(!out.contains("pace test binaries."), "{out}");
    let out = init(&e, &["--no-service"], Some("qemu-user"), "y\n");
    assert!(
        out.contains(&format!("sets {var}=\"qemu-user\", which stays")),
        "{out}"
    );
    assert_eq!(bashrc(&e), saved);

    let declined = env();
    let out = init(&declined, &["--no-service"], None, "n\n");
    assert!(out.contains("Setup cancelled"), "{out}");
    assert!(!bashrc(&declined).contains("kache test runner"));

    // No host triple, an unsupported shell, or a malformed block: no edit.
    let other = env();
    let mut command = other.cmd();
    command
        .args(["init", "--no-service"])
        .env("RUSTC", other.home.join("no-rustc"))
        .write_stdin("y\nn\nn\n");
    let out = command.assert().success().get_output().stdout.clone();
    let out = String::from_utf8(out).unwrap();
    assert!(
        out.contains("rustc did not report its host target"),
        "{out}"
    );
    let mut command = other.cmd();
    command
        .args(["init", "--no-service"])
        .env("RUSTC", &rustc)
        .env("SHELL", "/bin/tcsh")
        .write_stdin("y\n");
    let out = command.assert().success().get_output().stdout.clone();
    let out = String::from_utf8(out).unwrap();
    assert!(
        out.contains(&format!("Export {var}=\"kache test-runner\"")),
        "{out}"
    );
    std::fs::write(
        other.home.join(".bashrc"),
        "# >>> kache test runner >>>\nno end marker\n",
    )
    .unwrap();
    let out = init(&other, &["--no-service"], None, "y\n");
    assert!(out.contains("Test pacing changed no shell files."), "{out}");
    assert!(!bashrc(&other).contains(&export));
}

#[cfg(unix)]
#[test]
fn init_saves_shell_setup_preserves_cargo_choices_and_is_idempotent() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    let original = "[build]\nrustc-wrapper = \"sccache\"\n[env]\nHOST_CC = \"custom-cc\"\n";
    std::fs::write(&cargo, original).unwrap();
    std::fs::write(
        e.home.join(".bashrc"),
        "# user rc\nprintf 'user shell startup\\n'\n",
    )
    .unwrap();
    std::fs::write(e.home.join(".profile"), "# user profile\n").unwrap();
    let output = e
        .cmd()
        .args(["init", "--no-service"])
        .write_stdin("y\ny\ny\nn\n")
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let output = String::from_utf8(output).unwrap();
    // The existing startup file was copied before init edited it.
    let shell_backups: Vec<String> = std::fs::read_dir(&e.home)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".kache-shell-backup-")
        })
        .map(|path| std::fs::read_to_string(path).unwrap())
        .collect();
    assert!(
        shell_backups
            .iter()
            .any(|backup| backup == "# user rc\nprintf 'user shell startup\\n'\n"),
        "{shell_backups:?}"
    );
    assert!(output.contains("Replace sccache with kache for Cargo builds?"));
    assert_eq!(output.matches("[Y/n]").count(), 2, "{output}");
    assert!(!output.contains("Cache cargo doc as well?"));
    assert!(output.contains("Open a new terminal"));
    assert!(!output.contains("Setup complete"));
    assert!(!output.contains("PKGBUILD"));
    assert!(
        !e.home.join(".bash_profile").exists(),
        "must not shadow .profile"
    );
    let configured = std::fs::read_to_string(&cargo).unwrap();
    assert!(configured.contains("rustc-wrapper = \"kache\""));
    assert!(configured.contains("HOST_CC = \"custom-cc\""));
    assert!(configured.contains("HOST_CXX = \"kache c++\""));
    let parsed: toml::Value = toml::from_str(&configured).unwrap();
    let rustdoc = parsed["build"]["rustdoc"]
        .as_str()
        .expect("init sets build.rustdoc when the shim exists");
    let rustdoc_path = std::path::Path::new(rustdoc);
    assert!(rustdoc_path.is_absolute(), "{rustdoc}");
    assert_eq!(
        rustdoc_path.file_name().and_then(|name| name.to_str()),
        Some("rustdoc")
    );
    assert!(rustdoc_path.is_file(), "{rustdoc}");
    // One backup before each edit: the wrapper, then build.rustdoc.
    let mut backups: Vec<String> = std::fs::read_dir(cargo.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".kache-cargo-backup-")
        })
        .map(|path| std::fs::read_to_string(path).unwrap())
        .collect();
    backups.sort_by_key(|backup| backup.contains("rustc-wrapper = \"kache\""));
    assert_eq!(backups.len(), 2, "{backups:?}");
    assert_eq!(backups[0], original);
    assert!(backups[1].contains("rustc-wrapper = \"kache\""));
    assert!(!backups[1].contains("rustdoc"));
    let before = std::fs::read_to_string(e.home.join(".bashrc")).unwrap();
    assert!(before.starts_with("# user rc\n"));
    assert_eq!(before.matches("# >>> kache compiler cache >>>").count(), 1);
    for name in ["cc", "c++", "gcc", "g++", "clang", "clang++"] {
        assert_eq!(
            std::fs::canonicalize(e.home.join(".local/lib/kache/shims").join(name)).unwrap(),
            std::fs::canonicalize(KACHE_BIN).unwrap()
        );
    }
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("n\n")
        .assert()
        .success();
    assert_eq!(
        std::fs::read_to_string(e.home.join(".bashrc")).unwrap(),
        before
    );
    assert_eq!(std::fs::read_to_string(&cargo).unwrap(), configured);
    // System bashrc files can print a welcome banner before the user's rc.
    // Capture the resolved compiler separately from shell startup output.
    let resolved_cc = e.home.join("resolved-cc");
    // Nix provides Bash in its store, not at /bin/bash. Resolve it before
    // replacing the child's PATH.
    let bash = std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .map(|dir| dir.join("bash"))
        .find(|path| path.is_file())
        .expect("Bash on test PATH");
    let shell = std::process::Command::new(bash)
        .args([
            "--noprofile",
            "--rcfile",
            e.home.join(".bashrc").to_str().unwrap(),
            "-ic",
            "command -v cc > \"$KACHE_TEST_CC_PATH\"",
        ])
        .env("HOME", &e.home)
        .env("PATH", "/usr/bin:/bin")
        .env("KACHE_TEST_CC_PATH", &resolved_cc)
        .env_remove("BASH_ENV")
        .output()
        .unwrap();
    assert!(shell.status.success());
    assert_eq!(
        std::fs::read_to_string(resolved_cc).unwrap().trim(),
        e.home.join(".local/lib/kache/shims/cc").to_str().unwrap()
    );
}

#[cfg(unix)]
#[test]
fn init_zsh_uses_zdotdir_and_no_shell_skips_terminal_changes() {
    let e = env();
    let zdotdir = e.home.join("custom-zsh");
    e.cmd()
        .env("SHELL", "/bin/zsh")
        .env("ZDOTDIR", &zdotdir)
        .args(["init", "--no-service"])
        .write_stdin("y\ny\nn\n")
        .assert()
        .success();
    assert!(zdotdir.join(".zshrc").exists());
    assert!(!e.home.join(".zshrc").exists());
    if Path::new("/bin/zsh").exists() {
        let output = std::process::Command::new("/bin/zsh")
            .args(["-ic", "command -v cc"])
            .env("HOME", &e.home)
            .env("ZDOTDIR", &zdotdir)
            .env("PATH", "/usr/bin:/bin")
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8(output.stdout).unwrap().trim(),
            e.home.join(".local/lib/kache/shims/cc").to_str().unwrap()
        );
    }
    let skipped = env();
    skipped
        .cmd()
        .args(["init", "--no-service", "--no-shell"])
        .write_stdin("y\nn\n")
        .assert()
        .success();
    assert!(skipped.home.join(".cargo/config.toml").exists());
    assert!(!skipped.home.join(".local/lib/kache/shims").exists());
    assert!(!skipped.home.join(".bashrc").exists());
}

#[test]
fn init_noninteractive_writes_isolated_cargo_config() {
    // Interactive init writes the wrapper config, then skips daemon start.
    let e = env();
    let cargo_home = e.home.join(".cargo");
    std::fs::create_dir_all(&cargo_home).unwrap();
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("y\nn\n")
        .assert()
        .success();
    assert!(
        cargo_home.join("config.toml").exists(),
        "init should have written an isolated cargo config"
    );
}

#[cfg(unix)]
#[test]
fn init_repairs_each_half_of_terminal_setup_and_reports_activation() {
    let e = env();
    let shims = e.home.join(".local/lib/kache/shims");
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("\ny\nn\n")
        .assert()
        .success();
    let rc = e.home.join(".bashrc");
    let configured = std::fs::read_to_string(&rc).unwrap();
    std::fs::write(&rc, "# new user configuration\n").unwrap();
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("yes\nn\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("Apply this setup?"));
    assert!(std::fs::read_to_string(&rc).unwrap().ends_with(&configured));
    let repaired = std::fs::read_to_string(&rc).unwrap();

    std::fs::remove_file(shims.join("cc")).unwrap();
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("y\nn\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("Apply this setup?"));
    assert_eq!(std::fs::read_to_string(&rc).unwrap(), repaired);
    assert_eq!(
        std::fs::canonicalize(shims.join("cc")).unwrap(),
        std::fs::canonicalize(KACHE_BIN).unwrap()
    );
    e.cmd()
        .env(
            "PATH",
            // Shims first, then the compilers the earlier runs linked, so
            // none of their versioned shims counts as stale.
            std::env::join_paths(
                std::iter::once(shims.clone())
                    .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
            )
            .unwrap(),
        )
        .args(["init", "--no-service"])
        .write_stdin("y\n")
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "Cargo target protection and C/C++ caching: active",
        ))
        .stdout(predicates::str::contains("Open a new terminal to activate C/C++ caching.").not());

    std::fs::remove_file(shims.join("cc")).unwrap();
    std::fs::write(shims.join("cc"), "user-owned compiler").unwrap();
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("y\n")
        .assert()
        .failure()
        .stderr(predicates::str::contains("existing files"));
    assert_eq!(
        std::fs::read_to_string(shims.join("cc")).unwrap(),
        "user-owned compiler"
    );
    assert_eq!(std::fs::read_to_string(rc).unwrap(), repaired);
}

#[cfg(unix)]
#[test]
fn init_leaves_unsupported_shells_and_managed_dotfiles_alone() {
    let e = env();
    e.cmd()
        .env("SHELL", "/bin/unsupported")
        .args(["init", "--no-service"])
        .write_stdin("y\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("shell not supported"));
    assert!(!e.home.join(".local/lib/kache/shims").exists());
    let managed = e.home.join("managed-rc");
    std::fs::write(&managed, "# managed config\n").unwrap();
    std::os::unix::fs::symlink(&managed, e.home.join(".bashrc")).unwrap();
    e.cmd()
        .args(["init", "--no-service"])
        .write_stdin("y\n")
        .assert()
        .success()
        .stdout(predicates::str::contains("No shell files were changed."));
    assert_eq!(
        std::fs::read_to_string(managed).unwrap(),
        "# managed config\n"
    );
    assert!(!e.home.join(".bash_profile").exists());
    assert!(!e.home.join(".local/lib/kache/shims").exists());
}

/// A second kache binary at `link`: a hard link to the one under test, which
/// resolves to its own path as a separate install does. A copy when the
/// scratch directory is on another filesystem.
#[cfg(unix)]
fn second_kache_binary(link: &Path) {
    std::fs::create_dir_all(link.parent().unwrap()).unwrap();
    if std::fs::hard_link(KACHE_BIN, link).is_err() {
        std::fs::copy(KACHE_BIN, link).unwrap();
    }
    let engine = link.with_file_name("kache-engine");
    if std::fs::hard_link(env!("CARGO_BIN_EXE_kache-engine"), &engine).is_err() {
        std::fs::copy(env!("CARGO_BIN_EXE_kache-engine"), &engine).unwrap();
    }
}

/// A PATH layout for shim tests: `dirs` in order, then a directory with a
/// real `cc` that prints its arguments, then the system directories.
#[cfg(unix)]
fn shim_test_path(root: &Path, dirs: &[&Path]) -> std::ffi::OsString {
    let real = root.join("real");
    std::fs::create_dir_all(&real).unwrap();
    let cc = real.join("cc");
    kache_fs::testutil::write_executable(&cc, "#!/bin/sh\necho \"real cc: $*\"\n");
    let mut path: Vec<&Path> = dirs.to_vec();
    path.extend([real.as_path(), Path::new("/usr/bin"), Path::new("/bin")]);
    std::env::join_paths(path).unwrap()
}

/// Run a shim command that might loop, and assert on how it ended.
///
/// A loop that nothing stops is a chain of processes that each hold the
/// output open, so waiting on pipes, or killing only the first process, would
/// never return. The command runs in its own process group with its output in
/// files, and the whole group is killed if it outlives the timeout.
#[cfg(unix)]
fn run_shim_command(mut cmd: std::process::Command) -> assert_cmd::assert::Assert {
    use assert_cmd::assert::OutputAssertExt;
    use std::os::unix::process::CommandExt;
    use std::time::{Duration, Instant};
    let out = TempDir::new().unwrap();
    let stdout = out.path().join("stdout");
    let stderr = out.path().join("stderr");
    cmd.process_group(0)
        .stdin(std::process::Stdio::null())
        .stdout(std::fs::File::create(&stdout).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap());
    let mut child = cmd.spawn().unwrap();
    let timeout = Duration::from_secs(60);
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            // The child is not reaped yet, so its pid still names the group.
            unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
            child.wait().unwrap();
            panic!(
                "still running after {timeout:?}, killed its process group. stderr:\n{}",
                std::fs::read_to_string(&stderr).unwrap_or_default()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    std::process::Output {
        status,
        stdout: std::fs::read(&stdout).unwrap(),
        stderr: std::fs::read(&stderr).unwrap(),
    }
    .assert()
}

#[cfg(unix)]
#[test]
fn a_frontend_installed_as_its_own_engine_fails_without_recursing() {
    let e = env();
    let install = tempfile::tempdir().unwrap();
    let frontend = install.path().join("kache");
    copy_kache_binary(&frontend);
    let engine = install.path().join("kache-engine");
    std::fs::remove_file(&engine).unwrap();
    std::fs::hard_link(&frontend, &engine).unwrap();
    let mut command = kache_process_as(&frontend, &e.home, &e.cache);
    command.arg("--version");
    run_shim_command(command)
        .failure()
        .stderr(predicates::str::contains(
            "kache-engine points to the client",
        ));
}

/// Two kache installs, each with a shim farm on PATH, must both reach the
/// real compiler. Before the fix each resolved the other's shim as the real
/// `cc`, and the two ran each other without end.
#[cfg(unix)]
#[test]
fn two_kache_installs_on_path_do_not_run_each_other() {
    let e = env();
    let root = tempfile::Builder::new()
        .tempdir_in(Path::new(KACHE_BIN).parent().unwrap())
        .unwrap();
    let root = root.path();
    let other_kache = root.join("other-install/bin/kache");
    second_kache_binary(&other_kache);

    let shims_a = root.join("shims-a");
    let shims_b = root.join("shims-b");
    std::fs::create_dir_all(&shims_a).unwrap();
    std::fs::create_dir_all(&shims_b).unwrap();
    std::os::unix::fs::symlink(KACHE_BIN, shims_a.join("cc")).unwrap();
    std::os::unix::fs::symlink(&other_kache, shims_b.join("cc")).unwrap();
    let path = shim_test_path(root, &[&shims_a, &shims_b]);

    for shim in [&shims_a, &shims_b] {
        let mut cmd = kache_process_as(&shim.join("cc"), &e.home, &e.cache);
        cmd.env("PATH", &path).arg("--version");
        run_shim_command(cmd)
            .success()
            .stdout(predicates::str::contains("real cc: --version"));
    }
}

/// Shims kache cannot identify still loop: here a copy of kache named `cc`,
/// and a script named `cc` that runs another copy. The wrapper depth bound
/// must stop that loop with an error that names the fix, and the marker must
/// then break it. The script gives up after 32 rounds, so a broken bound
/// fails the test instead of starting processes until the timeout.
#[cfg(unix)]
#[test]
fn unidentifiable_shims_stop_at_the_depth_bound_until_marked() {
    let e = env();
    let root = tempfile::Builder::new()
        .tempdir_in(Path::new(KACHE_BIN).parent().unwrap())
        .unwrap();
    let root = root.path();
    let copies = root.join("copies");
    second_kache_binary(&copies.join("cc"));
    // Off PATH, so only the script reaches it.
    let hidden = root.join("hidden/cc");
    second_kache_binary(&hidden);
    let scripts = root.join("scripts");
    std::fs::create_dir_all(&scripts).unwrap();
    let script = scripts.join("cc");
    kache_fs::testutil::write_executable(
        &script,
        format!(
            "#!/bin/sh\n\
             n=$(cat '{rounds}' 2>/dev/null || echo 0)\n\
             n=$((n + 1))\n\
             echo \"$n\" > '{rounds}'\n\
             if [ \"$n\" -gt 32 ]; then echo 'shim test: gave up after 32 rounds' >&2; exit 97; fi\n\
             exec '{hidden}' \"$@\"\n",
            rounds = root.join("rounds").display(),
            hidden = hidden.display(),
        ),
    );
    let path = shim_test_path(root, &[&copies, &scripts]);
    let run = || {
        let mut cmd = kache_process_as(&copies.join("cc"), &e.home, &e.cache);
        cmd.env("PATH", &path).arg("--version");
        run_shim_command(cmd)
    };

    run()
        .failure()
        .stderr(predicates::str::contains("loop"))
        .stderr(predicates::str::contains(".kache-shims"))
        .stderr(predicates::str::contains("only Kache shims"))
        .stderr(predicates::str::contains("Do not mark a version manager"))
        .stderr(predicates::str::contains("KACHE_REAL_RUSTDOC").not());

    std::fs::write(scripts.join(".kache-shims"), "").unwrap();
    run()
        .success()
        .stdout(predicates::str::contains("real cc: --version"));
}

/// The automatic GC worker started by a wrapper behind a shim. On macOS its
/// executable is the shim path, and a Windows shim is a copy, so argv[0] can
/// name a compiler. The self-spawn marker must still route it to `kache gc`;
/// before the fix the real compiler got `gc` and GC never ran.
#[cfg(unix)]
#[test]
fn a_self_spawned_gc_behind_a_shim_runs_gc() {
    let e = env();
    let root = TempDir::new().unwrap();
    let shims = root.path().join("shims");
    std::fs::create_dir_all(&shims).unwrap();
    std::os::unix::fs::symlink(KACHE_BIN, shims.join("cc")).unwrap();
    let path = shim_test_path(root.path(), &[&shims]);

    kache_as(&shims.join("cc"), &e.home, &e.cache)
        .env("PATH", &path)
        .env("KACHE_AUTO_GC_WORKER", "1")
        .env("KACHE_SELF_SPAWN", "gc")
        .arg("gc")
        .timeout(std::time::Duration::from_secs(60))
        .assert()
        .success()
        .stdout(predicates::str::contains("real cc").not());

    // The same argv without the marker is a compile of a file named `gc`.
    kache_as(&shims.join("cc"), &e.home, &e.cache)
        .env("PATH", &path)
        .env("KACHE_AUTO_GC_WORKER", "1")
        .arg("gc")
        .timeout(std::time::Duration::from_secs(60))
        .assert()
        .stdout(predicates::str::contains("real cc: gc"));
}

#[test]
fn init_writes_config_to_custom_cargo_home() {
    // When $CARGO_HOME is set, init must write the wrapper config under it,
    // not under the `~/.cargo` default.
    let e = env();
    let cargo_home = e.home.join("custom-cargo-home");
    e.cmd()
        .env("CARGO_HOME", &cargo_home)
        .args(["init", "--no-service"])
        .write_stdin("y\nn\n")
        .assert()
        .success();
    assert!(
        cargo_home.join("config.toml").exists(),
        "init should write the wrapper config under $CARGO_HOME"
    );
    assert!(
        !e.home.join(".cargo").join("config.toml").exists(),
        "init must not touch ~/.cargo when CARGO_HOME points elsewhere"
    );
}

#[test]
fn init_adds_native_caching_to_an_existing_rust_setup() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    std::fs::write(&cargo, "[build]\nrustc-wrapper = \"kache\"\n").unwrap();
    e.cmd()
        .args(["init", "--no-service", "--no-shell"])
        .write_stdin("y\nn\n")
        .assert()
        .success();
    let config: toml::Value = toml::from_str(&std::fs::read_to_string(cargo).unwrap()).unwrap();
    assert_eq!(config["build"]["rustc-wrapper"].as_str(), Some("kache"));
    assert_eq!(
        config["env"]["CC_KNOWN_WRAPPER_CUSTOM"].as_str(),
        Some("kache")
    );
    #[cfg(unix)]
    {
        assert_eq!(config["env"]["HOST_CC"].as_str(), Some("kache cc"));
        assert_eq!(config["env"]["HOST_CXX"].as_str(), Some("kache c++"));
        assert!(config["build"].get("rustdoc").is_none());
    }
    #[cfg(windows)]
    {
        // Init leaves the choice between MSVC and clang-cl to the user.
        assert!(config["env"].get("HOST_CC").is_none());
        assert!(config["env"].get("HOST_CXX").is_none());
    }
}

#[cfg(unix)]
#[test]
fn init_preserves_a_commented_cargo_build_table() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    let original = "[build] # compiler settings\nrustc-wrapper = \"kache\"\n\
                    [env]\nHOST_CC = \"clang\"\nHOST_CXX = \"clang++\"\n\
                    CC_KNOWN_WRAPPER_CUSTOM = \"kache\"\n";
    toml::from_str::<toml::Value>(original).expect("valid original Cargo config");
    std::fs::write(&cargo, original).unwrap();
    e.cmd()
        .args(["init", "--yes", "--no-service"])
        .assert()
        .success();
    let edited = std::fs::read_to_string(&cargo).unwrap();
    let parsed: toml::Value = toml::from_str(&edited).expect("init preserves valid Cargo config");
    assert_eq!(parsed["build"]["rustc-wrapper"].as_str(), Some("kache"));
    let rustdoc = parsed["build"]["rustdoc"].as_str().unwrap();
    let rustdoc = Path::new(rustdoc);
    assert!(rustdoc.is_absolute());
    assert_eq!(rustdoc.file_name().unwrap(), "rustdoc");
    assert!(rustdoc.is_file());
    assert!(edited.contains("[build] # compiler settings"));
    assert_eq!(parsed["env"]["HOST_CC"].as_str(), Some("clang"));
}

#[cfg(unix)]
#[test]
fn init_preserves_cargo_config_when_the_rustdoc_text_edit_is_unsafe() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    let original = "[ build ]\nrustc-wrapper = \"kache\"\n\
                    [env]\nHOST_CC = \"clang\"\nHOST_CXX = \"clang++\"\n\
                    CC_KNOWN_WRAPPER_CUSTOM = \"kache\"\n";
    toml::from_str::<toml::Value>(original).expect("valid original Cargo config");
    std::fs::write(&cargo, original).unwrap();

    for mode in ["--yes", "--check"] {
        e.cmd()
            .args(["init", mode, "--no-service"])
            .assert()
            .success()
            .stdout(
                predicates::str::contains("could not safely set build.rustdoc")
                    .and(predicates::str::contains(cargo.display().to_string()))
                    .and(predicates::str::contains("set it to")),
            );

        assert_eq!(std::fs::read_to_string(&cargo).unwrap(), original);
    }
}

#[cfg(unix)]
#[test]
fn init_check_does_not_write_build_rustdoc() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    std::fs::write(&cargo, "[build]\nrustc-wrapper = \"kache\"\n").unwrap();
    e.cmd().args(["install-shims"]).assert().success();
    let before = std::fs::read_to_string(&cargo).unwrap();
    e.cmd()
        .args(["init", "--check", "--no-service", "--yes"])
        .assert()
        .success();
    assert_eq!(std::fs::read_to_string(&cargo).unwrap(), before);
    assert!(!before.contains("rustdoc"));
}

#[cfg(unix)]
#[test]
fn init_without_a_shell_edit_leaves_rustdoc_unset_even_when_the_shim_exists() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    std::fs::write(&cargo, "[build]\nrustc-wrapper = \"kache\"\n").unwrap();
    e.cmd().args(["install-shims"]).assert().success();
    e.cmd()
        .args(["init", "--no-service", "--no-shell", "--yes"])
        .assert()
        .success();
    let config: toml::Value = toml::from_str(&std::fs::read_to_string(&cargo).unwrap()).unwrap();
    assert!(config["build"].get("rustdoc").is_none());
}

#[cfg(unix)]
#[test]
fn init_leaves_an_existing_rustdoc_path_in_place() {
    let e = env();
    let cargo = e.home.join(".cargo/config.toml");
    std::fs::create_dir_all(cargo.parent().unwrap()).unwrap();
    std::fs::write(
        &cargo,
        "[build]\nrustc-wrapper = \"kache\"\nrustdoc = \"/usr/bin/rustdoc\"\n",
    )
    .unwrap();
    e.cmd().args(["install-shims"]).assert().success();
    e.cmd()
        .args(["init", "--no-service", "--yes"])
        .assert()
        .success();
    let config = std::fs::read_to_string(&cargo).unwrap();
    assert!(config.contains("rustdoc = \"/usr/bin/rustdoc\""));
    assert_eq!(config.matches("rustdoc =").count(), 1);
}

#[cfg(unix)]
#[test]
fn init_ignores_empty_shell_config_directory_overrides() {
    for (shell, config) in [
        ("/bin/zsh", ".zshrc"),
        ("/bin/fish", ".config/fish/config.fish"),
    ] {
        let e = env();
        e.cmd()
            .env("SHELL", shell)
            .env("ZDOTDIR", "")
            .env("XDG_CONFIG_HOME", "")
            .args(["init", "--no-service"])
            .write_stdin("y\ny\nn\n")
            .assert()
            .success();
        assert!(
            std::fs::read_to_string(e.home.join(config))
                .unwrap()
                .contains("# >>> kache compiler cache >>>")
        );
    }
}

#[test]
fn daemon_without_subcommand_succeeds() {
    // `kache daemon` (no subcommand) is allowed and reports daemon state
    // without contacting or starting any service.
    let e = env();
    e.cmd().arg("daemon").assert().success();
}

#[test]
fn daemon_status_subcommand_succeeds() {
    // `kache daemon status` does the same as bare `kache daemon`.
    // Pin the equivalence: both forms must exit identically and produce
    // byte-identical stdout in the same environment.
    let e = env();
    let bare = e.cmd().arg("daemon").output().unwrap();
    let explicit = e.cmd().args(["daemon", "status"]).output().unwrap();
    assert!(bare.status.success(), "bare `kache daemon` failed");
    assert_eq!(explicit.status, bare.status);
    assert_eq!(explicit.stdout, bare.stdout);
    let stdout = String::from_utf8_lossy(&bare.stdout);
    assert!(stdout.contains("  CLI "), "status body missing: {stdout}");
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("  Daemon ") && line.contains("not running")),
        "daemon state missing: {stdout}"
    );
}

#[test]
fn compiler_bootstrap_yields_to_another_starter_and_recovers() {
    let e = env();
    let runtime = e.cache.join("private-runtime");
    std::fs::create_dir_all(&runtime).unwrap();
    let lock = || {
        kunobi_daemon::ProcessLock::try_acquire(runtime.join("daemon.lock"))
            .unwrap()
            .unwrap()
    };
    let start = || {
        e.cmd()
            .env("KACHE_RUNTIME_DIR", &runtime)
            .args(["daemon", "start", "--if-idle"])
            .output()
            .unwrap()
    };
    let held = lock();
    let busy = start();
    assert!(!busy.status.success());
    assert!(
        String::from_utf8_lossy(&busy.stderr).contains("another process is starting the daemon")
    );
    drop(held);

    let ready = start();
    assert!(
        ready.status.success(),
        "{}",
        String::from_utf8_lossy(&ready.stderr)
    );
    let held = lock();
    let existing = start();
    drop(held);
    let stopped = e
        .cmd()
        .env("KACHE_RUNTIME_DIR", &runtime)
        .args(["daemon", "stop"])
        .output()
        .unwrap();
    assert!(stopped.status.success());
    assert!(existing.status.success());
    assert!(String::from_utf8_lossy(&existing.stderr).contains("daemon already running"));
}

/// kache-action looks for `<KACHE_RUNTIME_DIR>/daemon.sock`, spelled out in
/// full, in `kache daemon status` to tell whether a release honors the
/// runtime directory. On GitHub runners that directory is under $HOME, so the
/// socket must not be shortened to `~`.
#[test]
fn daemon_status_spells_out_the_socket_path_under_home() {
    let e = env();
    let runtime = e.home.join("work/_temp/kache");
    std::fs::create_dir_all(&runtime).unwrap();
    let out = e
        .cmd()
        .args(["daemon", "status"])
        .env("KACHE_RUNTIME_DIR", &runtime)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let socket = runtime.join("daemon.sock");
    assert!(
        stdout.contains(&socket.display().to_string()),
        "{socket:?} not in {stdout}"
    );
}

// ── populated-cache behavior ────────────────────────────────────────────────

/// Build a trivial library crate through the kache rustc wrapper so the cache
/// has real entries, then exercise the data-bearing command paths against it.
#[test]
fn commands_operate_on_a_populated_cache() {
    let e = env();
    let project = scaffold_lib("kachetestlib", "pub fn answer() -> u8 { 42 }\n");
    let target_dir = project.path().join("target");

    // Cold build populates the cache; a clean + rebuild produces a cache hit.
    let cold = e.wrapper_build(project.path(), &target_dir);
    assert!(
        cold.status.success(),
        "cold build failed: {}",
        String::from_utf8_lossy(&cold.stderr)
    );
    std::fs::remove_dir_all(&target_dir).ok();
    let warm = e.wrapper_build(project.path(), &target_dir);
    assert!(
        warm.status.success(),
        "warm build failed: {}",
        String::from_utf8_lossy(&warm.stderr)
    );

    // `list` now shows the crate we built. assert_cmd captures stdout through a
    // pipe, so this reaches populated non-TTY rendering with a pager configured.
    e.cmd()
        .arg("list")
        .env("KACHE_PAGER", "definitely-not-a-real-pager")
        .assert()
        .success()
        .stdout(predicates::str::contains("kachetestlib"));

    // `report --format json` reflects at least one cache entry.
    let out = e
        .cmd()
        .args(["report", "--format", "json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: serde_json::Value = serde_json::from_slice(&out).expect("valid json");
    assert_eq!(v["schema_version"].as_u64(), Some(1));
    // The clean+rebuild produced exactly one cache miss (cold) and one local
    // hit (warm) for our crate, with the artifact blobs stored.
    assert_eq!(v["summary"]["local_hits"].as_u64(), Some(1), "report: {v}");
    assert_eq!(v["summary"]["misses"].as_u64(), Some(1), "report: {v}");
    assert!(
        v["top_hits"]
            .as_array()
            .map(|a| !a.is_empty())
            .unwrap_or(false),
        "expected a non-empty top_hits list: {v}"
    );
    assert!(
        v["storage"]["store_blobs"].as_u64().unwrap_or(0) >= 1,
        "expected stored blobs: {v}"
    );

    // `stats` against real data renders the full summary end-to-end (drives the
    // real binary's stats() -> render_stats over a populated, deduped store).
    e.cmd()
        .arg("stats")
        .assert()
        .success()
        .stdout(predicates::str::contains("\n  Cache "))
        .stdout(predicates::str::contains("\n  Hit rate "))
        .stdout(predicates::str::contains("\n  Dedup "))
        .stdout(predicates::str::contains("\n  Time saved "));
    e.cmd()
        .args(["doctor", "--verify", "--checksums"])
        .assert()
        .success();
    // why-miss over real events renders the diagnosis for the crate (drives the
    // real binary's why_miss display, not just exit status).
    e.cmd()
        .args(["why-miss", "kachetestlib"])
        .assert()
        .success()
        .stdout(predicates::str::contains("kachetestlib"))
        .stdout(predicates::str::contains(
            "\nDiagnosis\n  first build with these inputs: the entry is now cached\n",
        ));

    // Listing the specific crate reaches the same populated non-TTY renderer.
    e.cmd()
        .args(["list", "kachetestlib"])
        .env("KACHE_PAGER", "definitely-not-a-real-pager")
        .assert()
        .success()
        .stdout(predicates::str::contains("Cache key:"))
        .stdout(predicates::str::contains("kachetestlib"));

    // Purging that crate empties the cache for it; a subsequent list is clean.
    e.cmd()
        .args(["purge", "--crate-name", "kachetestlib"])
        .assert()
        .success();
}

/// A source edit between builds changes the cache key, so the second build is a
/// fresh miss with a *different* key than the first entry. `why-miss` should
/// then take its key-mismatch diagnosis path and list what differs between
/// the stored entries, the richest part of the command.
#[test]
fn why_miss_reports_key_mismatch_after_source_edit() {
    let e = env();
    // First version -> first key/entry.
    let project = scaffold_lib("kachediff", "pub fn v() -> u8 { 1 }\n");
    let target_dir = project.path().join("target");
    assert!(
        e.wrapper_build(project.path(), &target_dir)
            .status
            .success(),
        "first build failed"
    );

    let first_diagnosis = e
        .cmd()
        .args(["--json", "why-miss", "kachediff"])
        .output()
        .unwrap();
    assert!(first_diagnosis.status.success());
    let first_diagnosis: serde_json::Value =
        serde_json::from_slice(&first_diagnosis.stdout).unwrap();
    let first_key = first_diagnosis["cache_key"].as_str().unwrap();

    // Edit the source -> different key -> a second miss + second stored entry.
    std::fs::remove_dir_all(&target_dir).ok();
    std::fs::write(
        project.path().join("src/lib.rs"),
        "pub fn v() -> u32 { 123456 }\n",
    )
    .unwrap();
    assert!(
        e.wrapper_build(project.path(), &target_dir)
            .status
            .success(),
        "second build failed"
    );

    // Two entries now exist for the crate under two different keys; why-miss
    // explains the mismatch.
    e.cmd()
        .args(["why-miss", "kachediff"])
        .assert()
        .success()
        .stdout(predicates::str::contains("kache · explain · kachediff"))
        .stdout(predicates::str::contains("\nDiagnosis\n  key mismatch: "))
        .stdout(predicates::str::contains(format!(
            "same config as {}: likely a source, dependency or rustc version change",
            &first_key[..12],
        )));

    // Two distinct stored entries are listed for the crate.
    e.cmd()
        .args(["list", "kachediff"])
        .assert()
        .success()
        .stdout(predicates::str::contains("kachediff"));
}

/// The setting is suggested only while it is off, and never for build script
/// runs, which record no details either way.
#[test]
fn explain_suggests_explain_miss_only_when_it_can_help() {
    let e = env();
    let log = |name: &str, key_fields: serde_json::Value| {
        let lines: String = [("s1", 1, "aa"), ("s2", 2, "bb")]
            .iter()
            .map(|(session, minute, key)| {
                serde_json::json!({
                    "ts": format!("2026-01-01T00:0{minute}:00Z"),
                    "crate_name": name,
                    "key_fields": key_fields,
                    "package": "native-sys",
                    "root": "/w",
                    "session_id": session,
                    "result": "miss",
                    "elapsed_ms": 1,
                    "size": 1,
                    "cache_key": key,
                    "schema": 32
                })
                .to_string()
                    + "\n"
            })
            .collect();
        std::fs::write(e.cache.join("events.jsonl"), lines).unwrap();
    };
    let suggested = || {
        let output = e.cmd().arg("explain").output().unwrap();
        assert!(output.status.success(), "{output:?}");
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("miss details were not recorded"), "{text}");
        text.contains("config set cache.explain_miss")
    };
    log("build_script_run", serde_json::json!({}));
    assert!(!suggested(), "it cannot help a build script run");
    log("native", serde_json::json!({"args": "digest"}));
    assert!(suggested(), "it is off");
    std::fs::write(
        e.cache.join("config.toml"),
        "[cache]\nexplain_miss = true\n",
    )
    .unwrap();
    assert!(!suggested(), "it is on");
}

/// A recorded change is named, and a C miss gets its candidates, so neither
/// report guesses at a source, dependency or compiler version change.
#[test]
fn explain_does_not_guess_past_a_recorded_change_or_for_c() {
    let e = env();
    let project = scaffold_lib("alone", "pub fn value() -> u32 { 42 }\n");
    let source = project.path().join("unit.c");
    std::fs::write(&source, "int unit(void) { return 1; }\n").unwrap();
    let target = project.path().join("target");
    for salt in ["one", "two"] {
        std::fs::write(
            e.cache.join("config.toml"),
            format!("[cache]\nexplain_miss = true\nscheduler = false\ndaemon_publish = false\nkey_salt = \"{salt}\"\n"),
        )
        .unwrap();
        let built = e.wrapper_build(project.path(), &target);
        assert!(built.status.success(), "{built:?}");
        std::fs::remove_dir_all(&target).unwrap();
        #[cfg(unix)]
        e.cmd()
            .args(["cc", "-c"])
            .arg(&source)
            .arg("-o")
            .arg(project.path().join("unit.o"))
            // Cargo sets it for this test; it would name the compile.
            .env_remove("CARGO_PKG_NAME")
            .assert()
            .success();
    }
    let explained = |name: &str, words: &str| {
        e.cmd()
            .args(["explain", name])
            .assert()
            .success()
            .stdout(predicates::str::contains("    - same config as "))
            .stdout(predicates::str::contains(words))
            .stdout(predicates::str::contains("likely a source").not());
    };
    explained("alone", "it can be the key salt");
    #[cfg(unix)]
    explained("unit.c", "`KACHE_LOG=trace`");
}

/// Two checkouts with different rustflags: the report says the flags differ. It
/// neither guesses at another reason nor claims a checkout path that is not
/// there, and it names an edit that came with the flags.
#[test]
fn explain_says_only_that_the_rustflags_differ() {
    let e = env();
    std::fs::write(
        e.cache.join("config.toml"),
        "[cache]\nexplain_miss = true\nscheduler = false\ndaemon_publish = false\n",
    )
    .unwrap();
    for (flags, value) in [("", 42), ("\"-Cdebug-assertions=no\"", 43)] {
        let project = scaffold_lib("flagged", &format!("pub fn value() -> u32 {{ {value} }}\n"));
        std::fs::create_dir_all(project.path().join(".cargo")).unwrap();
        std::fs::write(
            project.path().join(".cargo/config.toml"),
            format!("[build]\nrustflags = [{flags}]\n"),
        )
        .unwrap();
        let built = e.wrapper_build(project.path(), &project.path().join("target"));
        assert!(built.status.success(), "{built:?}");
    }
    e.cmd()
        .args(["explain", "flagged"])
        .assert()
        .success()
        .stdout(predicates::str::contains("    - same config as "))
        .stdout(predicates::str::contains(
            "the rustflags or `cargo rustc` arguments differ",
        ))
        .stdout(predicates::str::contains("Also differs: sources"))
        .stdout(predicates::str::contains("probably").not())
        .stdout(predicates::str::contains("likely a source").not());
}

#[test]
fn why_miss_compares_features_from_a_volume_shard() {
    let e = env();
    let project = scaffold_lib("shardfeatures", "pub fn value() -> u32 { 42 }\n");
    let target = project.path().join("target");
    let shard = e.cache.join("volume-store");
    let config = "[cache]\nlocal_only = true\nscheduler = false\ndaemon_publish = false\n";
    std::fs::write(e.cache.join("config.toml"), config).unwrap();
    let manifest_path = project.path().join("Cargo.toml");
    let manifest = std::fs::read_to_string(&manifest_path).unwrap();
    for feature in ["old", "new"] {
        if feature == "new" {
            // Keep the previous key on the main store and the latest key in a
            // shard, so reporting the wrong entry also reports the wrong path.
            std::fs::write(
                e.cache.join("config.toml"),
                format!(
                    "{config}[cache.volumes]\n{} = {}\n",
                    serde_json::to_string(&project.path().display().to_string()).unwrap(),
                    serde_json::to_string(&shard.display().to_string()).unwrap(),
                ),
            )
            .unwrap();
        }
        std::fs::write(
            &manifest_path,
            format!("{manifest}\n[features]\ndefault = [\"{feature}\"]\nold = []\nnew = []\n"),
        )
        .unwrap();
        let build = e.wrapper_build(project.path(), &target);
        assert!(
            build.status.success(),
            "{feature}: {}",
            String::from_utf8_lossy(&build.stderr)
        );
    }
    e.cmd()
        .args(["why-miss", "shardfeatures"])
        .assert()
        .success()
        .stdout(predicates::str::contains("different features vs"))
        .stdout(predicates::str::contains("  Features   default, new"))
        .stdout(predicates::str::contains(shard.display().to_string()));
    let output = e
        .cmd()
        .args(["why-miss", "shardfeatures", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let diagnosis: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(diagnosis["stored_entries"], 2);
    assert_eq!(diagnosis["store_dirs"], serde_json::json!([shard]));
}

#[test]
fn why_miss_legacy_repeated_same_key_does_not_claim_key_mismatch() {
    let e = env();
    write_legacy_miss_events(&e, "legacy-cc", &["same-key", "same-key"]);

    let output = e
        .cmd()
        .args(["why-miss", "legacy-cc"])
        .output()
        .expect("run why-miss");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("\nDiagnosis\n  repeated miss for the same cache key\n"),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("the miss was not caused by a cache-key change"),
        "stdout: {stdout}"
    );
    assert!(!stdout.contains("key mismatch"), "stdout: {stdout}");
}

#[test]
fn why_miss_legacy_different_keys_remain_a_cold_miss() {
    let e = env();
    write_legacy_miss_events(&e, "legacy-cc", &["old-key", "new-key"]);

    let output = e
        .cmd()
        .args(["why-miss", "legacy-cc"])
        .output()
        .expect("run why-miss");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("\nDiagnosis\n  never cached: first build of this crate\n"),
        "stdout: {stdout}"
    );
    assert!(
        !stdout.contains("repeated miss for the same cache key"),
        "stdout: {stdout}"
    );
}

#[test]
fn why_miss_legacy_nonconsecutive_same_key_does_not_claim_a_repeat() {
    let e = env();
    write_legacy_miss_events(&e, "legacy-cc", &["key-x", "key-y", "key-x"]);

    e.cmd()
        .args(["why-miss", "legacy-cc"])
        .assert()
        .success()
        .stdout(predicates::str::contains("repeated miss for the same cache key").not());
}

#[test]
fn why_miss_legacy_prior_hit_does_not_claim_a_repeated_miss() {
    let e = env();
    write_legacy_events(
        &e,
        "legacy-cc",
        &[("local_hit", "same-key"), ("miss", "same-key")],
    );

    e.cmd()
        .args(["why-miss", "legacy-cc"])
        .assert()
        .success()
        .stdout(predicates::str::contains("repeated miss for the same cache key").not());
}

#[test]
fn cc_link_invocation_passes_through() {
    // A compile+link cc invocation (no -c) isn't a cacheable single-source
    // compile, so kache refuses and passes through to the real compiler.
    // Covers run_cc's refuse->cc_passthrough path.
    if !cc_available() {
        eprintln!("skipping cc_link_invocation_passes_through: no cc on PATH");
        return;
    }
    let e = env();
    let project = TempDir::new().unwrap();
    std::fs::write(project.path().join("main.c"), "int main(void){return 0;}\n").unwrap();

    // `cc main.c -o app` compiles AND links in one step (no -c) -> passthrough.
    e.cmd()
        .current_dir(project.path())
        .args(["cc", "main.c", "-o", "app"])
        .assert()
        .success();
    // The real compiler names the binary `app` on Unix, `app.exe` on Windows.
    assert!(
        project.path().join("app").exists() || project.path().join("app.exe").exists(),
        "passthrough should have produced the linked binary"
    );

    // The passthrough was recorded as a bypass in the report.
    let out = e
        .cmd()
        .args(["report", "--format", "json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: serde_json::Value = serde_json::from_slice(&out).expect("valid json");
    assert!(
        v["summary"]["passthroughs"].as_u64().unwrap_or(0) >= 1,
        "report should record a passthrough: {v}"
    );
}

#[test]
fn cc_compile_roundtrips_through_cache() {
    // A real `-c` cc compile is cacheable: first run misses and stores,
    // second run is a local hit served from the cache. Exercises run_cc's
    // full happy path: cache_key, store.get/put, restore_cc_from_cache,
    // cc_cache_entry_satisfies_invocation, LocalHit logging.
    if !cc_available() {
        eprintln!("skipping cc_compile_roundtrips_through_cache: no cc on PATH");
        return;
    }
    let e = env();
    let project = TempDir::new().unwrap();
    std::fs::write(
        project.path().join("add.c"),
        "int add(int a, int b){return a + b;}\n",
    )
    .unwrap();
    settle_writes(&[project.path()]);

    // First compile: cache miss -> compile -> store.
    e.cmd()
        .current_dir(project.path())
        .args(["cc", "-c", "add.c", "-o", "add.o"])
        .assert()
        .success();
    assert!(
        project.path().join("add.o").exists(),
        "first compile output"
    );

    // Remove the object so the second run must restore it from cache.
    std::fs::remove_file(project.path().join("add.o")).unwrap();

    // Second compile: identical invocation -> local cache hit -> restore.
    e.cmd()
        .current_dir(project.path())
        .args(["cc", "-c", "add.c", "-o", "add.o"])
        .assert()
        .success();
    assert!(
        project.path().join("add.o").exists(),
        "second compile should restore the object from cache"
    );

    let out = e
        .cmd()
        .args(["report", "--format", "json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v: serde_json::Value = serde_json::from_slice(&out).expect("valid json");
    assert!(
        v["summary"]["local_hits"].as_u64().unwrap_or(0) >= 1,
        "report should record a local hit after the second compile: {v}"
    );
    assert_eq!(
        v["all_events"]
            .as_array()
            .and_then(|events| events.last())
            .and_then(|event| event["preprocessor_runs"].as_u64()),
        Some(0),
        "plain warm compiles should reuse the private dependency memo: {v}"
    );
}

#[test]
fn cc_compile_with_depinfo_roundtrips() {
    // A `-c` compile that also emits a dependency file (-MMD -MF) is how the
    // `cc` crate / make-based builds invoke the compiler. Both the object and
    // the .d file must be cached and restored. Exercises the depinfo branches:
    // cc_depinfo_rewrite_root (Some), rewrite_depinfo_outputs (Relativize on
    // store + Expand on restore), and cc_cache_entry_satisfies_invocation's
    // has_depinfo requirement.
    if !cc_available() {
        eprintln!("skipping cc_compile_with_depinfo_roundtrips: no cc on PATH");
        return;
    }
    let e = env();
    let project = TempDir::new().unwrap();
    std::fs::write(project.path().join("dep.c"), "int dep(void){return 7;}\n").unwrap();
    settle_writes(&[project.path()]);

    let args = ["cc", "-c", "dep.c", "-MMD", "-MF", "dep.d", "-o", "dep.o"];

    // First compile: miss -> compile -> store (object + depfile).
    e.cmd()
        .current_dir(project.path())
        .args(args)
        .assert()
        .success();
    assert!(project.path().join("dep.o").exists(), "object produced");
    assert!(project.path().join("dep.d").exists(), "depfile produced");

    // Drop both artifacts so the hit must restore them.
    std::fs::remove_file(project.path().join("dep.o")).unwrap();
    std::fs::remove_file(project.path().join("dep.d")).unwrap();

    // Second compile: local hit -> restore both artifacts.
    e.cmd()
        .current_dir(project.path())
        .args(args)
        .assert()
        .success();
    assert!(
        project.path().join("dep.o").exists(),
        "object restored from cache"
    );
    assert!(
        project.path().join("dep.d").exists(),
        "depfile restored from cache"
    );
}

#[test]
fn cc_entry_lacking_depfile_is_evicted_then_recached() {
    // Depinfo flags are stripped from the cc cache key, so a plain compile and
    // a -MMD compile of the same source share a key. When the cached entry
    // (object only) can't satisfy a later invocation that needs a depfile,
    // run_cc evicts it and recompiles, then re-caches a complete entry.
    // Covers the cc_cache_entry_satisfies_invocation==false eviction arm.
    if !cc_available() {
        eprintln!("skipping cc_entry_lacking_depfile_is_evicted_then_recached: no cc on PATH");
        return;
    }
    let e = env();
    let project = TempDir::new().unwrap();
    std::fs::write(project.path().join("ev.c"), "int ev(void){return 9;}\n").unwrap();
    settle_writes(&[project.path()]);

    // Run 1: no depfile -> caches object only.
    e.cmd()
        .current_dir(project.path())
        .args(["cc", "-c", "ev.c", "-o", "ev.o"])
        .assert()
        .success();

    // Run 2: same key, but now a depfile is required. The cached entry lacks
    // it -> evict + recompile, producing the depfile and re-caching.
    e.cmd()
        .current_dir(project.path())
        .args(["cc", "-c", "ev.c", "-MMD", "-MF", "ev.d", "-o", "ev.o"])
        .assert()
        .success();
    assert!(
        project.path().join("ev.d").exists(),
        "recompile after eviction should produce the depfile"
    );

    // Run 3: the re-cached entry now has the depfile -> clean local hit.
    std::fs::remove_file(project.path().join("ev.o")).unwrap();
    std::fs::remove_file(project.path().join("ev.d")).unwrap();
    e.cmd()
        .current_dir(project.path())
        .args(["cc", "-c", "ev.c", "-MMD", "-MF", "ev.d", "-o", "ev.o"])
        .assert()
        .success();
    assert!(
        project.path().join("ev.d").exists() && project.path().join("ev.o").exists(),
        "re-cached entry should satisfy the depfile invocation on hit"
    );
}

/// Find the first regular file under `dir` (recursively), if any.
fn first_file_under(dir: &Path) -> Option<std::path::PathBuf> {
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).ok()?.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

/// Corrupting a stored blob makes its blake3 no longer match the entry's
/// recorded hash, so `doctor --checksums --repair` must flag the entry as
/// corrupted and remove it — after which the cache lists empty.
#[test]
fn doctor_repair_removes_corrupted_entries() {
    let e = env();
    let project = scaffold_lib("repairlib", "pub fn r() -> u8 { 5 }\n");
    let target_dir = project.path().join("target");
    assert!(
        e.wrapper_build(project.path(), &target_dir)
            .status
            .success(),
        "build failed"
    );

    // Tamper with a stored blob so its checksum no longer matches. Stored
    // blobs are read-only, so make it writable first.
    let blobs = e.cache.join("store").join("blobs");
    let blob = first_file_under(&blobs).expect("a stored blob should exist");
    let mut perms = std::fs::metadata(&blob).unwrap().permissions();
    perms.set_readonly(false);
    std::fs::set_permissions(&blob, perms).unwrap();
    std::fs::write(&blob, b"this is not the original blob content").unwrap();

    e.cmd()
        .args(["doctor", "--checksums", "--repair"])
        .assert()
        .success()
        .stdout(predicates::str::contains("corrupted"))
        .stdout(predicates::str::contains("Repairing: removing"));

    // The corrupted entry was removed during repair.
    e.cmd()
        .arg("list")
        .assert()
        .success()
        .stdout(predicates::str::contains("No cached entries"));
}

/// Repair malformed metadata through its recorded blob mapping. Legacy
/// entries without a mapping still need the dropping index rebuild (#276).
#[test]
fn doctor_repair_drops_entries_with_unparseable_metadata() {
    for has_mapping in [true, false] {
        let e = env();
        let project = scaffold_lib("metarepair", "pub fn m() -> u8 { 6 }\n");
        let target_dir = project.path().join("target");
        assert!(
            e.wrapper_build(project.path(), &target_dir)
                .status
                .success(),
            "build failed"
        );
        let store = e.cache.join("store");
        let metas: Vec<_> = std::fs::read_dir(&store)
            .unwrap()
            .flatten()
            .map(|entry| entry.path().join("meta.json"))
            .filter(|meta| meta.is_file())
            .collect();
        assert!(!metas.is_empty(), "the build should have stored an entry");
        if !has_mapping {
            let db = rusqlite::Connection::open(e.cache.join("index.db")).unwrap();
            let removed = db.execute("DELETE FROM entry_blobs", []).unwrap();
            assert!(removed > 0, "the legacy fixture must remove a real mapping");
        }
        for meta in &metas {
            std::fs::write(meta, b"not json").unwrap();
        }

        let result = e.cmd().args(["doctor", "--repair"]).assert().success();
        let stdout = String::from_utf8(result.get_output().stdout.clone()).unwrap();
        assert!(
            stdout.contains(&format!(
                "Repairing: removing {} corrupted entries...",
                metas.len()
            )),
            "{stdout}"
        );
        let rebuild_message = format!(
            "Repairing: removed {} {} that failed verification.",
            metas.len(),
            if metas.len() == 1 { "entry" } else { "entries" }
        );
        assert_eq!(stdout.contains(&rebuild_message), !has_mapping, "{stdout}");
        assert!(stdout.contains("Blob index drift: 0"), "{stdout}");
        e.cmd()
            .arg("list")
            .assert()
            .success()
            .stdout(predicates::str::contains("No cached entries"));
    }
}

/// `gc --max-age` runs the eviction sweep (backfill, dedup, age eviction) over a
/// populated cache and reports the store summary.
#[test]
fn gc_max_age_runs_eviction_sweep_on_populated_cache() {
    let e = env();
    let project = scaffold_lib("kachegc", "pub fn g() -> u8 { 7 }\n");
    let target_dir = project.path().join("target");
    assert!(
        e.wrapper_build(project.path(), &target_dir)
            .status
            .success(),
        "build failed"
    );

    // Sanity: the entry is present before GC.
    e.cmd()
        .arg("list")
        .assert()
        .success()
        .stdout(predicates::str::contains("kachegc"));

    // gc --max-age runs the eviction sweep (via the daemon if one is reachable,
    // else locally) and reports the store summary. NOTE: we do NOT assert the
    // cache empties — whether a just-created entry is evicted at "0h" differs
    // between the daemon and local eviction paths (fresh-entry age rounds to 0),
    // which made an earlier "No cached entries" assertion flaky under coverage
    // (a build-spawned daemon makes the daemon path reachable). The eviction
    // code runs either way, which is what this test covers.
    e.cmd()
        .args(["gc", "--max-age", "0h"])
        .assert()
        .success()
        .stdout(predicates::str::contains("Store:"));
}

fn create_wrapper_script(dir: &Path, name: &str) -> std::path::PathBuf {
    if cfg!(windows) {
        let script_path = dir.join(format!("{}.bat", name));
        std::fs::write(&script_path, "@%*\n").unwrap();
        script_path
    } else {
        let script_path = dir.join(name);
        kache_fs::testutil::write_executable(&script_path, "#!/bin/sh\nexec \"$@\"\n");
        script_path
    }
}

#[test]
fn workspace_wrapper_via_cargo_build_env_and_path() {
    let e = env();
    let project = scaffold_lib("kachewrap1", "pub fn w() -> u8 { 1 }\n");
    let target_dir = project.path().join("target");

    // Create a bare wrapper script on PATH
    let path_dir = TempDir::new().unwrap();
    let _script = create_wrapper_script(path_dir.path(), "mydriver");

    let prev_path = std::env::var_os("PATH");
    let mut new_path = std::ffi::OsString::new();
    new_path.push(path_dir.path());
    if let Some(ref p) = prev_path {
        new_path.push(if cfg!(windows) { ";" } else { ":" });
        new_path.push(p);
    }

    let build = hermetic_command(env!("CARGO"), &e.cache, Some(&e.cache.join("config.toml")))
        .args(["build", "--lib"])
        .current_dir(project.path())
        .env("PATH", new_path)
        .env("RUSTC_WRAPPER", KACHE_BIN)
        .env("CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER", "mydriver")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env("KACHE_LOG", "off")
        .env("HOME", &e.home)
        .env("KACHE_DAEMON_IDLE_TIMEOUT", DAEMON_IDLE_BACKSTOP_SECS)
        .env("CARGO_TARGET_DIR", &target_dir)
        .env("CARGO_INCREMENTAL", "0")
        .output()
        .expect("run cargo build");

    assert!(
        build.status.success(),
        "build failed with stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&build.stdout),
        String::from_utf8_lossy(&build.stderr)
    );
}

#[test]
fn workspace_wrapper_via_cargo_config_and_path() {
    let e = env();
    let project = scaffold_lib("kachewrap2", "pub fn w() -> u8 { 2 }\n");
    let target_dir = project.path().join("target");

    // Create a bare wrapper script on PATH
    let path_dir = TempDir::new().unwrap();
    let _script = create_wrapper_script(path_dir.path(), "mydriver");

    // Add .cargo/config.toml to project
    let cargo_dir = project.path().join(".cargo");
    std::fs::create_dir_all(&cargo_dir).unwrap();
    std::fs::write(
        cargo_dir.join("config.toml"),
        "[build]\nrustc-workspace-wrapper = \"mydriver\"\n",
    )
    .unwrap();

    let prev_path = std::env::var_os("PATH");
    let mut new_path = std::ffi::OsString::new();
    new_path.push(path_dir.path());
    if let Some(ref p) = prev_path {
        new_path.push(if cfg!(windows) { ";" } else { ":" });
        new_path.push(p);
    }

    let build = hermetic_command(env!("CARGO"), &e.cache, Some(&e.cache.join("config.toml")))
        .args(["build", "--lib"])
        .current_dir(project.path())
        .env("PATH", new_path)
        .env("RUSTC_WRAPPER", KACHE_BIN)
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER")
        .env("KACHE_LOG", "off")
        .env("HOME", &e.home)
        .env("KACHE_DAEMON_IDLE_TIMEOUT", DAEMON_IDLE_BACKSTOP_SECS)
        .env("CARGO_TARGET_DIR", &target_dir)
        .env("CARGO_INCREMENTAL", "0")
        .output()
        .expect("run cargo build");

    assert!(
        build.status.success(),
        "build failed with stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&build.stdout),
        String::from_utf8_lossy(&build.stderr)
    );
}

#[test]
fn sync_help_includes_allow_partial() {
    let e = env();
    e.cmd()
        .args(["sync", "--help"])
        .assert()
        .success()
        .stdout(predicates::str::contains("--allow-partial"));
}

#[test]
fn why_miss_json_preserves_legacy_repeat_uncertainty() {
    let e = env();
    write_legacy_miss_events(&e, "legacy-cc", &["same-key", "same-key"]);
    let output = e
        .cmd()
        .args(["--json", "why-miss", "legacy-cc"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["diagnosis"], "repeated_same_key");
    assert_eq!(value["dependency_recording_missing"], false);
    assert!(value["dependency_chain"].is_null());
}

#[test]
fn why_miss_both_formats_prioritize_store_failure_over_lookup_and_cold_history() {
    let e = env();
    let event = serde_json::json!({
        "ts": "2026-01-01T00:00:00Z", "crate_name": "example",
        "result": "miss", "elapsed_ms": 1, "size": 1,
        "cache_key": "same-key", "schema": 15,
        "store_error": "disk full", "lookup_rejection": "invalid metadata"
    });
    std::fs::write(e.cache.join("events.jsonl"), format!("{event}\n")).unwrap();
    e.cmd()
        .args(["why-miss", "example"])
        .assert()
        .success()
        .stdout(predicates::str::contains("NOT CACHED"))
        .stdout(predicates::str::contains("disk full"))
        .stdout(predicates::str::contains("never cached").not())
        .stdout(predicates::str::contains("matching key").not());
    let output = e
        .cmd()
        .args(["--json", "why-miss", "example"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["diagnosis"], "not_cached");
    assert_eq!(value["store_error"], "disk full");
    assert_eq!(value["lookup_rejection"], "invalid metadata");
}

#[test]
fn why_miss_both_formats_include_unresolved_dependency_cascade() {
    let e = env();
    let events: Vec<_> = ["before", "after"]
        .iter()
        .enumerate()
        .map(|(index, digest)| {
            serde_json::json!({
                "ts": format!("2026-01-01T00:00:0{index}Z"), "crate_name": "example",
                "result": "miss", "elapsed_ms": 1, "size": 1,
                "cache_key": digest, "schema": 15, "root": "/project",
                "key_externs_recorded": true, "key_externs": {"dep": digest}
            })
            .to_string()
        })
        .collect();
    std::fs::write(
        e.cache.join("events.jsonl"),
        format!("{}\n", events.join("\n")),
    )
    .unwrap();
    e.cmd()
        .args(["why-miss", "example"])
        .assert()
        .success()
        .stdout(predicates::str::contains("\nDependency cascade\n"))
        .stdout(predicates::str::contains("  unresolved: dep, "));
    let output = e
        .cmd()
        .args(["--json", "why-miss", "example"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["dependency_recording_missing"], false);
    assert_eq!(value["dependency_chain"]["direct"][0]["name"], "dep");
    assert_eq!(value["dependency_chain"]["direct"][0]["from"], "before");
    assert_eq!(value["dependency_chain"]["direct"][0]["to"], "after");
    assert_eq!(value["dependency_chain"]["roots"][0]["crate_name"], "dep");
    assert_eq!(
        value["dependency_chain"]["roots"][0]["kind"]["kind"],
        "no_miss_recorded"
    );
    assert!(value["checkout_comparison"].is_null());
    assert!(value["dependency_chain"]["baseline_root"].is_null());
}

/// Events for one build of `app -> mid -> leaf` per `(root, leaf env digest,
/// leaf artifact digest)`, in order, as `[cache] explain_miss` records them.
/// Keys follow the inputs, and unit ids are the same in every build tree.
fn write_checkout_builds(e: &Env, builds: &[(&str, &str, &str)]) {
    let mut events = Vec::new();
    for (minute, (root, leaf_env, leaf_out)) in builds.iter().enumerate() {
        let mid_out = format!("mid-out-{leaf_out}");
        for (offset, name, env_deps, externs, extern_units, key) in [
            (
                0,
                "leaf",
                *leaf_env,
                serde_json::json!({}),
                serde_json::json!({}),
                format!("leaf-{leaf_env}"),
            ),
            (
                1,
                "mid",
                "e",
                serde_json::json!({"leaf": leaf_out}),
                serde_json::json!({"leaf": "uleaf"}),
                format!("mid-{leaf_out}"),
            ),
            (
                2,
                "app",
                "e",
                serde_json::json!({"mid": mid_out}),
                serde_json::json!({"mid": "umid"}),
                format!("app-{mid_out}"),
            ),
        ] {
            events.push(
                serde_json::json!({
                    "ts": format!("2026-01-01T00:0{minute}:0{offset}Z"), "crate_name": name,
                    "result": "miss", "elapsed_ms": 1, "size": 1,
                    "cache_key": key, "schema": 19, "root": root,
                    "key_fields": {"env_deps": env_deps, "sources": "s"},
                    "key_env_deps": {"BUILD_MODE": env_deps},
                    "key_externs_recorded": true, "key_externs": externs,
                    "unit_id": format!("u{name}"), "extern_units": extern_units
                })
                .to_string(),
            );
        }
    }
    std::fs::write(
        e.cache.join("events.jsonl"),
        format!("{}\n", events.join("\n")),
    )
    .unwrap();
}

/// The first build in a second checkout has no earlier build of its own, so
/// why-miss compares it with the other checkout's build of the same units and
/// names the crate whose inputs differ there.
#[test]
fn why_miss_compares_a_second_checkout_with_the_first() {
    let e = env();
    write_checkout_builds(
        &e,
        &[
            ("/checkouts/a", "e1", "leaf-out-e1"),
            ("/checkouts/b", "e2", "leaf-out-e2"),
        ],
    );

    e.cmd()
        .args(["why-miss", "app"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "\nOther build tree\n  no earlier build of this crate in /checkouts/b\n",
        ))
        .stdout(predicates::str::contains(
            "compared with the same unit built in: /checkouts/a",
        ))
        .stdout(predicates::str::contains("dependencies differ: mid"))
        .stdout(predicates::str::contains(
            "root: leaf, its own inputs changed: env_deps",
        ))
        .stdout(predicates::str::contains("via: app <- mid <- leaf"));

    let output = e
        .cmd()
        .args(["--json", "why-miss", "leaf"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["checkout_comparison"]["baseline_root"],
        "/checkouts/a"
    );
    assert_eq!(value["checkout_comparison"]["verdict"], "own_inputs");
    assert_eq!(value["checkout_comparison"]["groups"][0], "env_deps");
    assert_eq!(
        value["hints"][0],
        "BUILD_MODE differs: use the same value in both builds if they should produce the same output"
    );
    // `leaf` has no dependencies: its digests were recorded, just empty.
    assert_eq!(value["dependency_recording_missing"], false);

    let output = e
        .cmd()
        .args(["--json", "why-miss", "app"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["checkout_comparison"]["verdict"], "dependencies");
    assert_eq!(value["dependency_chain"]["baseline_root"], "/checkouts/a");
    assert_eq!(value["dependency_chain"]["roots"][0]["crate_name"], "leaf");
}

#[test]
fn why_miss_points_to_the_crate_whose_link_inputs_changed() {
    let e = env();
    write_checkout_builds(
        &e,
        &[
            ("/checkouts/a", "old", "one"),
            ("/checkouts/b", "new", "two"),
        ],
    );
    let events = e.cache.join("events.jsonl");
    let mut input = String::new();
    for line in std::fs::read_to_string(&events).unwrap().lines() {
        let mut event: serde_json::Value = serde_json::from_str(line).unwrap();
        let digest = event["key_fields"]["env_deps"].clone();
        event["key_fields"] = serde_json::json!({"link":digest});
        input.push_str(&event.to_string());
        input.push('\n');
    }
    std::fs::write(events, input).unwrap();
    for name in ["leaf", "app"] {
        let output = e.cmd().args(["--json", "explain", name]).output().unwrap();
        assert!(output.status.success());
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let links: Vec<_> = value["hints"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|hint| hint.as_str())
            .filter(|hint| hint.contains("--link-trace"))
            .collect();
        assert_eq!(links.len(), 1);
        assert!(links[0].contains("key diff --link-trace leaf first.log second.log"));
    }
}

/// `leaf` computes the same key in both checkouts but produces a different
/// artifact: the cascade ends there as `path_only`, and `leaf`'s own
/// comparison says the key is not why it missed.
#[test]
fn why_miss_reports_a_path_only_root_across_checkouts() {
    let e = env();
    write_checkout_builds(
        &e,
        &[
            ("/checkouts/a", "e1", "leaf-out-a"),
            ("/checkouts/b", "e1", "leaf-out-b"),
        ],
    );

    e.cmd()
        .args(["why-miss", "app"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "root: leaf, same key in both build trees but its artifact differs",
        ));
    e.cmd()
        .args(["why-miss", "leaf"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "same cache key in both build trees: no key input differs",
        ));

    let output = e
        .cmd()
        .args(["--json", "why-miss", "app"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["dependency_chain"]["roots"][0]["kind"]["kind"],
        "path_only"
    );
}

/// A runtime directory deep enough that its socket cannot fit in a Unix
/// socket address must stop `daemon start` with a message that says so and
/// how to fix it, not with a daemon that exits before readiness.
#[cfg(unix)]
#[test]
fn daemon_start_refuses_a_socket_path_too_long_for_a_unix_socket() {
    let home = TempDir::new().unwrap();
    let root = TempDir::new().unwrap();
    let deep = root.path().join("x".repeat(60)).join("y".repeat(60));
    std::fs::create_dir_all(&deep).unwrap();

    let output = kache(home.path(), &deep)
        .args(["daemon", "start"])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "daemon start must fail: {stderr}");
    assert!(
        stderr.contains("a Unix socket path can be at most"),
        "{stderr}"
    );
    assert!(stderr.contains("KACHE_SOCKET_PATH"), "{stderr}");
    assert!(!stderr.contains("exited before readiness"), "{stderr}");
    assert!(
        !kache_config::config::default_daemon_socket(&deep, &deep, None)
            .with_extension("state.json")
            .exists(),
        "no daemon may have started"
    );
}

/// The longest socket path this platform will bind, asked of the kernel rather
/// than hardcoded: 103 bytes on macOS, 107 on Linux.
#[cfg(unix)]
fn longest_bindable_socket_path(dir: &Path) -> usize {
    let mut longest = 0;
    for total in dir.as_os_str().len() + 2..=200 {
        let path = dir.join("s".repeat(total - dir.as_os_str().len() - 1));
        let Ok(listener) = std::os::unix::net::UnixListener::bind(&path) else {
            break;
        };
        drop(listener);
        std::fs::remove_file(&path).unwrap();
        longest = total;
    }
    assert!(longest > 0, "no socket binds under {}", dir.display());
    longest
}

/// A runtime directory whose own `daemon.sock` still fits a Unix socket address
/// must start a daemon. The lifecycle control endpoint is a second socket beside
/// it, and while it was named `daemon.control.v2.sock` it cost 11 bytes more —
/// enough to stop the daemon starting on CI runners that had always worked
/// (kunobi-ninja/kache#1216).
#[cfg(unix)]
#[test]
fn daemon_start_needs_no_more_path_than_its_own_socket() {
    let home = TempDir::new().unwrap();
    let root = TempDir::new().unwrap();
    let limit = longest_bindable_socket_path(root.path());
    for suffix in ["daemon.sock", "ipc/d.sock"] {
        let name = limit - root.path().as_os_str().len() - 2 - suffix.len();
        let runtime = root.path().join("d".repeat(name));
        std::fs::create_dir_all(&runtime).unwrap();
        assert_eq!(runtime.join(suffix).as_os_str().len(), limit);
        let socket = runtime.join("ipc/d.sock");

        let start = kache(home.path(), &runtime)
            .args(["daemon", "start"])
            .output()
            .unwrap();
        // Read before stopping: the daemon removes both sockets on a clean exit.
        let bound = socket.exists() && socket.with_extension("ctl").exists();
        kache(home.path(), &runtime)
            .args(["daemon", "stop"])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&start.stderr);
        assert!(start.status.success(), "{stderr}");
        assert!(bound, "the daemon must have bound both endpoints: {stderr}");
    }
}

#[cfg(unix)]
#[test]
fn cargo_metadata_leaves_the_first_seed_for_build() {
    let e = env();
    let shim = e.home.join("cargo");
    std::os::unix::fs::symlink(KACHE_BIN, &shim).unwrap();
    let cargo = |program: &Path, dir: &Path| {
        let mut command = kache_as(program, &e.home, &e.cache);
        command
            .current_dir(dir)
            .env("KACHE_SOCKET_PATH", e.socket())
            .env("KACHE_REAL_CARGO", env!("CARGO"))
            .env("RUSTC_WRAPPER", KACHE_BIN)
            .env_remove("RUSTC_WORKSPACE_WRAPPER")
            .env_remove("CARGO_CACHE_RUSTC_INFO");
        command
    };
    // A local directory source keeps the registry dependency offline.
    let dep = e.home.join("vendor/dep");
    std::fs::create_dir_all(dep.join("src")).unwrap();
    std::fs::write(dep.join("src/lib.rs"), "pub fn f() {}").unwrap();
    std::fs::write(
        dep.join("Cargo.toml"),
        "[package]\nname='dep'\nversion='1.0.0'\n",
    )
    .unwrap();
    std::fs::write(
        dep.join(".cargo-checksum.json"),
        r#"{"files":{},"package":null}"#,
    )
    .unwrap();
    std::fs::create_dir_all(e.home.join(".cargo")).unwrap();
    std::fs::write(
        e.home.join(".cargo/config.toml"),
        "[source.crates-io]\nreplace-with='local'\n[source.local]\ndirectory='vendor'\n",
    )
    .unwrap();
    let checkout = |name: &str| {
        let dir = e.home.join(name);
        std::fs::create_dir_all(dir.join("src")).unwrap();
        std::fs::write(dir.join("src/lib.rs"), "").unwrap();
        std::fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname='app'\nversion='0.1.0'\n[dependencies]\ndep='1'\n",
        )
        .unwrap();
        dir
    };
    let donor = checkout("donor");
    cargo(&shim, &donor).arg("build").assert().success();
    let fingerprint = common::cargo_fingerprints(&donor.join("target/debug"), "dep")
        .next()
        .unwrap();
    std::fs::write(fingerprint.join("from-donor"), "").unwrap();

    let fresh = checkout("fresh");
    std::fs::copy(donor.join("Cargo.lock"), fresh.join("Cargo.lock")).unwrap();
    // Cargo can save a probe in an existing empty directory.
    let target = fresh.join("target");
    std::fs::create_dir(&target).unwrap();
    cargo(Path::new(KACHE_BIN), &fresh)
        .args(["cargo", "--", "tree"])
        .assert()
        .success();
    assert!(!target.join("debug").exists());
    assert!(!target.join(".rustc_info.json").exists());
    cargo(&shim, &fresh)
        .args(["metadata", "--format-version=1"])
        .assert()
        .success();
    assert!(!target.join("debug").exists());
    assert!(!target.join(".rustc_info.json").exists());
    // Simulate a nested launch with the parent command's empty override.
    cargo(&shim, &fresh)
        .env("KACHE_CARGO_SEED_TARGET_DIR", "")
        .arg("build")
        .assert()
        .success();
    assert!(
        common::cargo_fingerprints(&target.join("debug"), "dep")
            .any(|dir| dir.join("from-donor").is_file())
    );
}

/// Cargo's first call for a target directory it has not built is its
/// target-info probe. Sent through the wrapper, it has the daemon copy the
/// registry units another checkout built (see `src/target_seed.rs`) before
/// the probe returns.
#[test]
fn the_target_info_probe_seeds_a_new_checkout() {
    let e = env();
    e.cmd().args(["daemon", "start"]).assert().success();
    let root = TempDir::new().unwrap();
    // A checkout built through kache: the daemon now tracks its target.
    let donor = root.path().join("donor");
    std::fs::create_dir_all(donor.join("src")).unwrap();
    let manifest = "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2021\"\n";
    std::fs::write(donor.join("Cargo.toml"), manifest).unwrap();
    std::fs::write(donor.join("src/lib.rs"), "pub fn f() {}\n").unwrap();
    let donor_target = donor.join("target");
    let built = e.wrapper_build(&donor, &donor_target);
    assert!(built.status.success(), "{built:?}");
    // A registry unit, as the toolchain lays it out.
    let profile = donor_target.join("debug");
    let hash = "0123456789abcdef";
    let per_unit = !profile.join(".fingerprint").is_dir();
    let marker = |target: &Path| {
        if per_unit {
            target.join("debug/build/dep").join(hash)
        } else {
            target
                .join("debug/.fingerprint")
                .join(format!("dep-{hash}"))
        }
    };
    let donor_marker = marker(&donor_target);
    std::fs::create_dir_all(donor_marker.join("fingerprint")).unwrap();
    std::fs::write(donor_marker.join("fingerprint/lib"), "fp").unwrap();
    // The new checkout's lockfile names the registry package.
    let lock = "[[package]]\nname = \"app\"\nversion = \"0.1.0\"\n\n\
                [[package]]\nname = \"dep\"\nversion = \"1.0.0\"\n\
                source = \"registry+https://github.com/rust-lang/crates.io-index\"\n";
    let probe = |checkout: &Path, seed: &str| {
        std::fs::create_dir_all(checkout).unwrap();
        std::fs::write(checkout.join("Cargo.toml"), manifest).unwrap();
        std::fs::write(checkout.join("Cargo.lock"), lock).unwrap();
        e.cmd()
            .current_dir(checkout)
            .env("KACHE_SEED_NEW_TARGETS", seed)
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("CARGO_BUILD_TARGET_DIR")
            .env_remove("CARGO_BUILD_BUILD_DIR")
            .args(["rustc", "-", "--crate-name", "___", "--print=file-names"])
            .args(["--crate-type", "lib"])
            .write_stdin("")
            .assert()
            .success();
    };
    let seeded = root.path().join("seeded");
    probe(&seeded, "1");
    if !marker(&seeded.join("target")).is_dir() {
        // Seeding needs a tracked donor built by the compiler the probe
        // reports; name both so a failure says which one differed.
        let recorded = std::fs::read_to_string(donor_target.join(".rustc_info.json"))
            .unwrap_or_else(|error| format!("unreadable: {error}"));
        let probed = std::process::Command::new("rustc")
            .arg("-vV")
            .current_dir(&seeded)
            .env("HOME", &e.home)
            .env("CARGO_HOME", e.home.join(".cargo"))
            .output()
            .map(|out| String::from_utf8_lossy(&out.stdout).into_owned())
            .unwrap_or_else(|error| format!("failed: {error}"));
        let tracked = e.cmd().args(["targets", "--json"]).output().unwrap();
        panic!(
            "the unit was not copied\n\
             donor .rustc_info.json: {recorded}\n\
             probe rustc -vV: {probed}\n\
             tracked targets: {}",
            String::from_utf8_lossy(&tracked.stdout)
        );
    }
    for (name, configuration, intermediate) in [
        (
            "configured-target",
            "[build]\ntarget-dir='custom'\n",
            "custom",
        ),
        (
            "configured-build",
            "[build]\ntarget-dir='outputs'\nbuild-dir='{workspace-root}/intermediate'\n",
            "intermediate",
        ),
    ] {
        let checkout = root.path().join(name);
        std::fs::create_dir_all(checkout.join(".cargo")).unwrap();
        std::fs::write(checkout.join(".cargo/config.toml"), configuration).unwrap();
        probe(&checkout, "1");
        assert!(
            marker(&checkout.join(intermediate)).is_dir(),
            "{name} was not seeded"
        );
        assert!(
            !checkout.join("target").exists(),
            "{name} seeded the default target"
        );
    }
    // Cargo alone knows where `{workspace-path-hash}` puts this checkout.
    let hashed = root.path().join("hashed");
    std::fs::create_dir_all(hashed.join(".cargo")).unwrap();
    std::fs::create_dir_all(hashed.join("src")).unwrap();
    std::fs::write(hashed.join("src/lib.rs"), "").unwrap();
    std::fs::write(hashed.join("Cargo.toml"), manifest).unwrap();
    std::fs::write(
        hashed.join(".cargo/config.toml"),
        "[build]\nbuild-dir='../builds/{workspace-path-hash}'\n",
    )
    .unwrap();
    let metadata = std::process::Command::new("cargo")
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .current_dir(&hashed)
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .output()
        .unwrap();
    assert!(metadata.status.success(), "{metadata:?}");
    let metadata: serde_json::Value = serde_json::from_slice(&metadata.stdout).unwrap();
    // Cargo reports the build directory since 1.91.
    if let Some(intermediate) = metadata["build_directory"].as_str() {
        probe(&hashed, "1");
        assert!(
            marker(Path::new(intermediate)).is_dir(),
            "{intermediate} was not seeded"
        );
        assert!(!hashed.join("target").exists());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        // A fake Cargo preserves the lockfile and invokes the real wrapper's
        // probe. This tests the Cargo-to-wrapper transport, not Cargo itself.
        let fake = root.path().join("fake-cargo");
        std::fs::write(&fake, "#!/bin/sh\nif [ \"$1\" = -V ]; then echo 'cargo 1.99.0'; exit 0; fi\nexec \"$KACHE_TEST_BINARY\" rustc - --crate-name ___ --print=file-names --crate-type lib\n").unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        let shim = root.path().join("shim/cargo");
        std::fs::create_dir_all(shim.parent().unwrap()).unwrap();
        symlink(KACHE_BIN, &shim).unwrap();
        for (name, program, prefix, intermediate) in [
            ("cargo-shim-target", shim.as_path(), vec![], "custom"),
            (
                "cargo-proxy-build",
                Path::new(KACHE_BIN),
                vec!["cargo", "--"],
                "target",
            ),
        ] {
            let checkout = root.path().join(name);
            std::fs::create_dir_all(&checkout).unwrap();
            std::fs::write(checkout.join("Cargo.toml"), manifest).unwrap();
            std::fs::write(checkout.join("Cargo.lock"), lock).unwrap();
            let command = kache_process_as(program, &e.home, &e.cache);
            let mut command = Command::from_std(command);
            command
                .current_dir(&checkout)
                .env("KACHE_REAL_CARGO", &fake)
                .env("KACHE_TEST_BINARY", KACHE_BIN)
                .env_remove("CARGO_TARGET_DIR")
                .env_remove("CARGO_BUILD_TARGET_DIR")
                .env_remove("CARGO_BUILD_BUILD_DIR")
                .args(prefix)
                .args(["check", "--target-dir=custom"])
                .write_stdin("")
                .assert()
                .success();
            assert!(
                marker(&checkout.join(intermediate)).is_dir(),
                "{name} was not seeded"
            );
            let unused = if intermediate == "custom" {
                "target"
            } else {
                "custom"
            };
            assert!(
                !checkout.join(unused).exists(),
                "{name} seeded the output directory instead of intermediates"
            );
        }
    }
    let off = root.path().join("off");
    probe(&off, "0");
    assert!(!off.join("target").exists());
}

#[test]
fn daemon_readiness_channel_precedes_a_fresh_running_status() {
    use kunobi_daemon::launch::DaemonCommand;
    use std::time::{Duration, Instant};
    let e = env();
    let configured = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache);
    let mut command = DaemonCommand::new(KACHE_BIN);
    command.args(["daemon", "run"]).readiness_channel();
    for (name, value) in configured.get_envs() {
        match value {
            Some(value) => {
                command.env(name, value);
            }
            None => {
                command.env_remove(name);
            }
        }
    }
    let mut child = command.spawn().unwrap();
    let mut readiness = child.take_readiness().unwrap();
    readiness.wait(Duration::from_secs(10)).unwrap();
    assert!(readiness.progress_reports() >= 1);
    let status = e
        .cmd()
        .args(["daemon", "status", "--json"])
        .output()
        .unwrap();
    let stopped = e.cmd().args(["daemon", "stop"]).output().unwrap();
    assert!(
        stopped.status.success(),
        "{}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    assert!(
        child
            .wait_until(Instant::now() + Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(
        status.status.success(),
        "{}",
        String::from_utf8_lossy(&status.stderr)
    );
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["daemon_running"], true, "{status}");
}

fn write_diff_sessions(e: &Env, sessions: &[(&str, &[&str])]) {
    let mut lines = Vec::new();
    let mut second = 1u32;
    for &(session, crates) in sessions {
        for crate_name in crates {
            lines.push(
                serde_json::json!({
                    "ts": format!("2026-01-01T00:00:{second:02}Z"),
                    "root": "/w",
                    "session_id": session,
                    "crate_name": crate_name,
                    "result": "miss",
                    "elapsed_ms": 1,
                    "size": 1,
                    "cache_key": crate_name,
                    "schema": 22
                })
                .to_string(),
            );
            second += 1;
        }
    }
    std::fs::write(e.cache.join("events.jsonl"), lines.join("\n") + "\n").unwrap();
}

#[test]
fn diff_exits_when_the_later_session_misses_more() {
    let e = env();
    write_diff_sessions(&e, &[("s1", &["a"]), ("s2", &["b", "c"])]);
    e.cmd()
        .arg("diff")
        .assert()
        .failure()
        .stdout(predicates::str::contains("EXCESS later misses 2 earlier 1"));
}

/// A reader that stops early does not turn a regression into success.
#[test]
fn diff_still_fails_when_stdout_is_closed() {
    let e = env();
    for (later, code) in [(&["b", "c"][..], 1), (&["b"][..], 0)] {
        write_diff_sessions(&e, &[("s1", &["a"]), ("s2", later)]);
        let mut command = kache_process_as(Path::new(KACHE_BIN), &e.home, &e.cache);
        command
            .args(["--json", "diff"])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = command.spawn().unwrap();
        drop(child.stdout.take());
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(code), "{later:?}: {output:?}");
    }
}

#[test]
fn diff_is_quiet_when_the_sessions_match() {
    let e = env();
    write_diff_sessions(&e, &[("s1", &["a"]), ("s2", &["b"])]);
    e.cmd()
        .arg("diff")
        .assert()
        .success()
        .stdout(predicates::str::contains("EXCESS").not())
        .stdout(predicates::str::contains("misses 1 -> 1"));
}

/// Copy both binaries. A child writes executable files on Unix so another
/// test thread cannot fork with a writable descriptor and cause ETXTBSY.
fn copy_kache_binary(path: &Path) {
    let engine = path.with_file_name(if cfg!(windows) {
        "kache-engine.exe"
    } else {
        "kache-engine"
    });
    for (source, destination) in [
        (KACHE_BIN, path),
        (env!("CARGO_BIN_EXE_kache-engine"), engine.as_path()),
    ] {
        #[cfg(unix)]
        {
            let status = std::process::Command::new("/bin/cp")
                .arg(source)
                .arg(destination)
                .status()
                .unwrap();
            assert!(status.success(), "copying {source} failed: {status}");
        }
        #[cfg(not(unix))]
        std::fs::copy(source, destination).unwrap();
    }
}

/// Copying a release changes its mtime, not the daemon release it requires.
#[test]
fn same_release_copy_keeps_the_running_daemon() {
    let e = env();
    e.cmd().args(["daemon", "start"]).assert().success();
    let status = || {
        let out = e
            .cmd()
            .args(["daemon", "status", "--json"])
            .output()
            .unwrap();
        assert!(out.status.success());
        let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(value["daemon_running"], true, "{value}");
        let socket = Path::new(value["socket"].as_str().unwrap());
        let state: serde_json::Value =
            serde_json::from_slice(&std::fs::read(socket.with_extension("state.json")).unwrap())
                .unwrap();
        state["pid"].as_u64().unwrap()
    };
    let before = status();
    let copied = e.home.join(if cfg!(windows) {
        "kache-copy.exe"
    } else {
        "kache-copy"
    });
    copy_kache_binary(&copied);
    filetime::set_file_mtime(
        &copied,
        filetime::FileTime::from_unix_time(2_000_000_000, 0),
    )
    .unwrap();
    kache_as(&copied, &e.home, &e.cache)
        .args(["daemon", "start"])
        .assert()
        .success();
    kache_as(&copied, &e.home, &e.cache)
        .arg("stats")
        .assert()
        .success();
    kache_as(&copied, &e.home, &e.cache)
        .arg("doctor")
        .assert()
        .success();
    let after = status();
    assert_eq!(before, after, "same release must retain the daemon PID");
}

/// With a runtime directory of its own, a daemon whose cache directory is
/// removed can still be reached. It must exit all the same, even if one of its
/// background writes creates the directory again first.
#[cfg(unix)]
#[test]
fn a_daemon_whose_cache_dir_is_removed_exits() {
    let e = env();
    let runtime = TempDir::new().unwrap();
    let _daemon = common::DaemonGuard::new(KACHE_BIN, runtime.path());
    e.cmd()
        .env("KACHE_RUNTIME_DIR", runtime.path())
        .args(["daemon", "start"])
        .assert()
        .success();
    assert!(common::daemon_is_running(runtime.path()));

    // The daemon can add a file between the walk and the last rmdir.
    let removed = (0..3).any(|_| std::fs::remove_dir_all(&e.cache).is_ok());
    assert!(removed, "could not remove {}", e.cache.display());

    common::wait_for_daemon_exit(runtime.path(), std::time::Duration::from_secs(30)).unwrap();
}

#[test]
fn doctor_probe_restores_a_rust_library_without_touching_the_configured_store() {
    let e = env();
    let rustup_home = std::env::var_os("RUSTUP_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dirs::home_dir().unwrap().join(".rustup"));
    let output = e
        .cmd()
        .env("RUSTUP_HOME", rustup_home)
        .args(["--json", "doctor", "--probe"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let check = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["label"] == "Cache probe")
        .unwrap();
    assert_eq!(check["pass"], true, "{check}");
    assert!(
        check["detail"]
            .as_str()
            .unwrap()
            .contains("identical bytes")
    );
    assert!(
        check["detail"]
            .as_str()
            .unwrap()
            .contains("isolated temporary cache")
    );
    let db = rusqlite::Connection::open(e.cache.join("index.db")).unwrap();
    let entries: i64 = db
        .query_row("SELECT count(*) FROM entries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        entries, 0,
        "probe artifacts must not enter the configured store"
    );
    assert!(
        !e.cache.join("events.jsonl").exists(),
        "probe events remain isolated"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn doctor_probe_removes_its_temporary_cache() {
    let e = env();
    // Not below the default temp dir: on macOS the probe's socket path would
    // pass the Unix limit there, and the probe would run without a daemon.
    let tmp = TempDir::new_in("/tmp").unwrap();
    let tmp_path = tmp.path().canonicalize().unwrap();
    let rustup_home = std::env::var_os("RUSTUP_HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| dirs::home_dir().unwrap().join(".rustup"));
    let output = e
        .cmd()
        .env("RUSTUP_HOME", rustup_home)
        .env("TMPDIR", &tmp_path)
        .env("KACHE_TRUST_DOMAIN", "probe-test")
        .args(["--json", "doctor", "--probe"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");

    let left: Vec<_> = std::fs::read_dir(&tmp_path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().starts_with("kache-doctor-"))
        .collect();
    assert!(left.is_empty(), "the probe left its cache behind: {left:?}");
}

#[test]
fn doctor_probe_reports_a_missing_compiler_without_polluting_json() {
    let e = env();
    let output = e
        .cmd()
        .env("PATH", &e.home)
        .args(["--json", "doctor", "--probe"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let check = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["label"] == "Cache probe")
        .unwrap();
    assert_eq!(check["pass"], false, "{check}");
    assert!(check["detail"].as_str().unwrap().contains("compilation"));
    assert!(check["fix"].as_str().unwrap().contains("Rust toolchain"));
    assert!(body["issues"].as_u64().unwrap() > 0);
}

#[test]
fn doctor_compares_the_running_daemons_context_with_this_invocation() {
    let e = env();
    e.cmd()
        .env("KACHE_PREFETCH_ENABLED", "1")
        .args(["daemon", "start"])
        .assert()
        .success();
    for enabled in ["1", "0"] {
        let output = e
            .cmd()
            .env("KACHE_PREFETCH_ENABLED", enabled)
            .args(["--json", "doctor"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let checks = body["checks"].as_array().unwrap();
        let config = checks
            .iter()
            .find(|check| check["label"] == "Daemon config")
            .unwrap();
        assert_eq!(config["pass"], enabled == "1", "{config}");
        if enabled == "0" {
            assert!(
                config["detail"]
                    .as_str()
                    .unwrap()
                    .contains("prefetch_enabled")
            );
        }
        let process = checks
            .iter()
            .find(|check| check["label"] == "Daemon process")
            .unwrap();
        assert!(
            process["detail"].as_str().unwrap().contains("pid "),
            "{process}"
        );
        #[cfg(unix)]
        assert!(
            process["detail"]
                .as_str()
                .unwrap()
                .contains("open-file limits at startup: soft"),
            "{process}"
        );
    }
}

#[test]
fn explain_json_distinguishes_uncached_compiles_hits_and_compiler_queries() {
    let e = env();
    for (result, reason, expected) in [
        ("passthrough", "store unavailable: fixture", "not_cached"),
        ("local_hit", "", "all_hits"),
        ("remote_hit", "", "all_hits"),
        ("prefetch_hit", "", "all_hits"),
        (
            "passthrough",
            "not-a-compile|--print cfg",
            "no_cache_lookups",
        ),
    ] {
        let event = serde_json::json!({"ts": kache_protocol::time::rfc3339_z(jiff::Timestamp::now()), "crate_name":"demo", "result":result, "elapsed_ms":1, "size":1, "passthrough_reason":reason, "schema":26});
        std::fs::write(e.cache.join("events.jsonl"), format!("{event}\n")).unwrap();
        let output = e
            .cmd()
            .args(["--json", "explain", "demo"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", output);
        let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(body["diagnosis"], expected, "{body}");
    }
}

#[test]
fn doctor_reports_recent_store_warning_when_database_is_healthy() {
    let e = env();
    let hash = blake3::hash(e.cache.as_os_str().as_encoded_bytes()).to_hex();
    let marker = e.home.join(format!("kache-store-warn-{}", &hash[..16]));
    let file = std::fs::File::create(&marker).unwrap();
    kache_store::markers::write_marker_timestamp(&file);
    drop(file);
    let marker_content = std::fs::read_to_string(&marker).unwrap();
    let timestamp = marker_content.trim().parse::<i64>().unwrap();
    let recorded_at = jiff::Timestamp::from_second(timestamp).unwrap();

    let output = e
        .cmd()
        .env("TMPDIR", &e.home)
        .env("TMP", &e.home)
        .env("TEMP", &e.home)
        .args(["--json", "doctor"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let checks = body["checks"].as_array().unwrap();
    for label in ["Store DB", "Store access"] {
        let check = checks.iter().find(|check| check["label"] == label).unwrap();
        assert_eq!(check["pass"], true, "{check}");
    }
    let warning = checks
        .iter()
        .find(|check| check["label"] == "Store warning history")
        .expect("doctor preserves the warning despite its successful database open");
    assert_eq!(warning["pass"], false);
    assert_eq!(warning["optional"], true);
    assert!(
        warning["detail"]
            .as_str()
            .unwrap()
            .contains(&kache_protocol::time::rfc3339(recorded_at))
    );
    assert!(
        warning["detail"]
            .as_str()
            .unwrap()
            .contains("no error details or Kache version")
    );
    assert!(warning["fix"].as_str().unwrap().contains("KACHE_LOG_FILE"));
    assert_eq!(std::fs::read_to_string(marker).unwrap(), marker_content);
}

#[test]
fn quarantine_backups_are_reported_and_only_removed_by_confirmed_full_clean() {
    let e = env();
    let names = [
        "index.db.corrupt-123-456",
        "index.db.corrupt-123-456-wal",
        "index.db.corrupt-123-456-shm",
    ];
    for name in names {
        std::fs::write(e.cache.join(name), b"saved evidence").unwrap();
    }
    let output = e.cmd().args(["--json", "doctor"]).output().unwrap();
    assert!(output.status.success());
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let check = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["label"] == "Store quarantine")
        .expect("doctor lists forensic copies");
    assert_eq!(check["pass"], false);
    assert!(
        check["detail"]
            .as_str()
            .unwrap()
            .starts_with("3 files (42 B) retained in ")
    );
    assert!(
        check["fix"]
            .as_str()
            .unwrap()
            .contains("`kache clean --cache`")
    );
    for (args, asks) in [
        (vec!["clean", "--cache", "--dry-run"], false),
        (vec!["clean", "--cache"], true),
        (vec!["clean", "--crate", "missing", "--yes"], false),
    ] {
        let output = e.cmd().args(&args).output().unwrap();
        assert_eq!(output.status.success(), !asks, "{args:?}: {output:?}");
        for name in names {
            assert_eq!(
                std::fs::read(e.cache.join(name)).unwrap(),
                b"saved evidence"
            );
        }
    }
    e.cmd()
        .args(["clean", "--cache", "--yes"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "Full cache removal also deletes 3 quarantined index files (42 B).",
        ));
    for name in names {
        assert!(!e.cache.join(name).exists());
    }
    assert!(e.cache.join("index.db").is_file());
    e.cmd().args(["--json", "list"]).assert().success();
}

/// The skips view must retain every reason and invocation, including fast
/// entries below the full report's slowest-table threshold.
#[test]
fn explain_all_lists_complete_history() {
    let e = env();
    let root_a = e.home.join("a").to_string_lossy().into_owned();
    let root_b = e.home.join("b").to_string_lossy().into_owned();
    let mut events = (0..15)
        .map(|index| {
            serde_json::json!({
                "ts": format!("2026-01-01T00:00:{index:02}Z"),
                "crate_name": format!("crate_{index}"),
                "root": root_a,
                "session_id": "earlier",
                "result": "passthrough",
                "passthrough_reason": format!("unsupported|flag {index}"),
                "elapsed_ms": index + 1,
                "size": 0,
                "cache_key": "",
                "schema": 14
            })
        })
        .collect::<Vec<_>>();
    let mut skipped = events[0].clone();
    skipped["ts"] = "2026-01-01T01:00:00Z".into();
    skipped["root"] = root_b.clone().into();
    skipped["session_id"] = "latest".into();
    skipped["crate_name"] = "store_declined".into();
    skipped["result"] = "skipped".into();
    skipped["skip_reason"] = "inputs-changed".into();
    events.push(skipped.clone());
    let mut probe = skipped.clone();
    probe["result"] = "passthrough".into();
    probe["crate_name"] = "rustc".into();
    probe["passthrough_reason"] = "not-a-compile|--print cfg".into();
    events.push(probe);
    let mut hit = skipped.clone();
    hit["result"] = "local_hit".into();
    events.push(hit);
    let mut repeated = skipped;
    repeated["crate_name"] = "another_declined".into();
    events.push(repeated);
    std::fs::write(
        e.cache.join("events.jsonl"),
        events
            .iter()
            .map(|event| format!("{event}\n"))
            .collect::<String>(),
    )
    .unwrap();

    let read = |args: &[&str]| {
        let output = e.cmd().args(args).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };
    let all = read(&["--json", "explain", "--all"]);
    assert_eq!(all["command"], "explain");
    assert_eq!(all["scope"], "retained history");
    assert_eq!(all["passthroughs"], 15);
    assert_eq!(all["skipped"], 2);
    assert_eq!(all["probes"], 1);
    assert_eq!(all["entries"].as_array().unwrap().len(), 18);
    assert_eq!(all["reasons"].as_array().unwrap().len(), 17);
    assert_eq!(all["reasons"][0]["reason"], "inputs-changed");
    assert_eq!(all["reasons"][0]["count"], 2);
    assert_eq!(all["entries"][0]["crate_name"], "crate_14");
    assert_eq!(all["entries"][0]["root"], root_a);

    let latest = read(&["--json", "explain"]);
    assert_eq!(latest["root"], root_b);
    assert_eq!(latest["misses"], 0);
    assert!(
        latest.get("entries").is_none(),
        "plain explain keeps its build summary"
    );
    let rooted = read(&["--json", "explain", "--all", "--root", &root_a]);
    assert_eq!(rooted["entries"].as_array().unwrap().len(), 15);
    assert_eq!(rooted["root"], root_a);
    let rooted_all = read(&["--json", "explain", "--all", "--root", &root_b]);
    assert_eq!(rooted_all["entries"].as_array().unwrap().len(), 3);
    let missing_root = e.home.join("missing");
    let empty = read(&[
        "--json",
        "explain",
        "--all",
        "--root",
        missing_root.to_str().unwrap(),
    ]);
    assert!(empty["entries"].as_array().unwrap().is_empty());

    e.cmd()
        .args(["explain", "--all"])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "15 passthroughs, 2 skipped, 1 compiler queries",
        ))
        .stdout(predicates::str::contains("crate_0"))
        .stdout(predicates::str::contains("crate_14"))
        .stdout(predicates::str::contains("store_declined"))
        .stdout(predicates::str::contains(
            "inputs changed, so this compile was not stored",
        ))
        .stdout(predicates::str::contains("--print cfg"))
        .stdout(predicates::str::contains(
            "These records describe past builds. Rebuild to check the installed version.",
        ))
        .stdout(predicates::str::contains("retained event-log history"));
    e.cmd()
        .args(["explain", "--all", "--root", missing_root.to_str().unwrap()])
        .assert()
        .success()
        .stdout(predicates::str::contains(
            "No skips or passthroughs recorded",
        ));
    for args in [
        vec!["explain", "serde", "--all"],
        vec!["explain", "--skips"],
    ] {
        e.cmd().args(args).assert().failure().code(2);
    }
}

#[test]
fn explain_all_includes_rotated_history() {
    let e = env();
    let archive = e.cache.join("events.jsonl.archive");
    std::fs::create_dir(&archive).unwrap();
    let event = serde_json::json!({
        "ts": "2026-01-01T00:00:00Z",
        "crate_name": "archived_crate",
        "root": e.home.to_str().unwrap(),
        "result": "passthrough",
        "passthrough_reason": "adaptive seed",
        "elapsed_ms": 2,
        "size": 0,
        "cache_key": "",
        "schema": 14
    });
    let compressed = zstd::stream::encode_all(format!("{event}\n").as_bytes(), 1).unwrap();
    std::fs::write(
        archive.join("1767225600-1767225600-1-1.jsonl.zst"),
        compressed,
    )
    .unwrap();
    // An archived-only history is still available after the live log is gone.
    let output = e
        .cmd()
        .args(["--json", "explain", "--all"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["entries"].as_array().unwrap().len(), 1);
    assert_eq!(value["entries"][0]["crate_name"], "archived_crate");
    e.cmd()
        .args(["explain", "--all"])
        .assert()
        .success()
        .stdout(predicates::str::contains("edit rebuild:"))
        .stdout(predicates::str::contains("archived_crate"));
    e.cmd()
        .args(["explain"])
        .assert()
        .success()
        .stdout(predicates::str::contains("no recorded build to explain"));
}

#[test]
fn explain_all_labels_fixed_bugs_by_producer_version_and_preserves_the_records() {
    let e = env();
    let reason = "refused|build-script cache bypassed: no such column: prediction_json in SELECT schema, prediction_json, last_used FROM input_predictions WHERE identity = ?1";
    let events = ["2.0.0-rc.2", "2.0.0-rc.3"]
        .into_iter()
        .enumerate()
        .map(|(index, version)| {
            format!(
                "{}\n",
                serde_json::json!({
                    "ts": format!("2026-01-01T00:00:0{index}Z"),
                    "crate_name": "build_script_run",
                    "root": e.home.to_str().unwrap(),
                    "result": "passthrough",
                    "version": version,
                    "passthrough_reason": reason,
                    "elapsed_ms": index + 1,
                    "size": 0,
                    "cache_key": "",
                    "schema": 26
                })
            )
        })
        .collect::<String>();
    let path = e.cache.join("events.jsonl");
    std::fs::write(&path, &events).unwrap();
    let output = e
        .cmd()
        .args(["--json", "explain", "--all"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["passthroughs"], 2);
    let reasons = value["reasons"].as_array().unwrap();
    assert_eq!(reasons.len(), 2);
    let fixed = reasons
        .iter()
        .find(|row| row["fixed_in"].is_string())
        .unwrap();
    assert_eq!(fixed["fixed_in"], "2.0.0-rc.3");
    assert_eq!(fixed["reason"], reason);
    assert_eq!(fixed["count"], 1);
    let current = reasons
        .iter()
        .find(|row| row["fixed_in"].is_null())
        .unwrap();
    assert_eq!(current["reason"], reason);
    assert_eq!(current["count"], 1);
    assert_eq!(value["entries"][0]["version"], "2.0.0-rc.3");
    assert_eq!(value["entries"][1]["version"], "2.0.0-rc.2");
    let output = e.cmd().args(["explain", "--all"]).output().unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("Earlier Kache bugs"), "{text}");
    assert!(text.contains("fixed in Kache 2.0.0-rc.3"), "{text}");
    assert!(text.contains("incompatible prediction metadata"), "{text}");
    assert!(text.contains("2.0.0-rc.2"), "{text}");
    assert!(!text.contains("SELECT"), "{text}");
    let summary = text
        .split_once("Reasons")
        .unwrap()
        .1
        .split_once("Earlier Kache bugs")
        .unwrap()
        .0;
    assert_eq!(
        summary.matches("incompatible prediction metadata").count(),
        1,
        "{text}"
    );
    assert!(!summary.contains("fixed in Kache"), "{text}");
    assert_eq!(std::fs::read_to_string(path).unwrap(), events);
}
