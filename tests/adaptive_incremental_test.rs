//! End-to-end coverage for Kache's automatic incremental adaptation.

#![cfg(unix)]

use filetime::FileTime;
use serde_json::Value;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// Only the env plumbing is shared; this file drives the Cargo-built binary,
// so the bootstrap helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::hermetic_command;

fn kache_binary() -> &'static str {
    env!("CARGO_BIN_EXE_kache")
}

fn fixture_events(cache_dir: &Path) -> Vec<Value> {
    fs::read_to_string(cache_dir.join("events.jsonl"))
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event["crate_name"] == "adaptive_fixture")
        .collect()
}

/// Create the fixture package and a fallback wrapper that leaves a marker
/// when it compiles the fixture. Returns the fallback's path.
fn create_fixture(project: &Path) -> PathBuf {
    let fallback = project.join("fallback");
    fs::create_dir(project.join("src")).unwrap();
    kache_fs::testutil::write_executable(
        &fallback,
        "#!/bin/sh\ncase \" $* \" in *\" --crate-name adaptive_fixture \"*) : > \"$FALLBACK_MARKER\";; esac\nexec \"$@\"\n",
    );
    fs::write(
        project.join("Cargo.toml"),
        "[package]\nname = \"adaptive-fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    )
    .unwrap();
    fallback
}

/// A source mtime an hour ahead. Future, monotonically increasing mtimes
/// force Cargo to revisit every variant without sleeps or deleting either
/// incremental-state directory.
fn future_mtime() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        + 3_600
}

// Cold discovery rejects inputs dated after compilation starts. These tests
// force Cargo to revisit old source timestamps by clearing its fingerprint.
fn past_mtime() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 3_600
}

fn reset_fixture_fingerprint(target_dir: &Path) {
    for fingerprint in common::cargo_fingerprints(&target_dir.join("debug"), "adaptive-fixture") {
        fs::remove_dir_all(fingerprint).unwrap();
    }
}

fn write_source(project: &Path, source_mtime: i64, body: &str) {
    let source = project.join("src/lib.rs");
    fs::write(&source, format!("pub fn answer() -> u64 {{ {body} }}\n")).unwrap();
    filetime::set_file_mtime(&source, FileTime::from_unix_time(source_mtime, 0)).unwrap();
}

fn run_cargo(
    project: &Path,
    cache_dir: &Path,
    target_dir: &Path,
    fallback: Option<&Path>,
) -> Output {
    let mut command = hermetic_command(
        "cargo",
        cache_dir,
        Some(&project.join("missing-kache.toml")),
    );
    command
        .args(["build", "--offline", "--quiet", "--lib"])
        .current_dir(project)
        .env("RUSTC_WRAPPER", kache_binary())
        .env("CARGO_TARGET_DIR", target_dir)
        .env("CARGO_BUILD_BUILD_DIR", target_dir)
        .env("CARGO_INCREMENTAL", "1")
        .env("KACHE_ADAPTIVE_INCREMENTAL", "1")
        .env("KACHE_SCHEDULER", "1")
        .env("FALLBACK_MARKER", project.join("fallback-used"))
        .env("KACHE_LOG", "kache=debug")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("KACHE_CLEAN_INCREMENTAL")
        .env_remove("KACHE_DISABLED")
        .env_remove("KACHE_PRESERVE_INCREMENTAL");
    if let Some(fallback) = fallback {
        command.env("KACHE_FALLBACK", fallback);
    } else {
        reset_fixture_fingerprint(target_dir);
        command.env_remove("KACHE_FALLBACK");
    }
    command.output().expect("failed to build adaptive fixture")
}

/// The one fixture event logged after the first `before` events.
fn only_new_event(cache_dir: &Path, before: usize) -> Value {
    let events = fixture_events(cache_dir);
    assert_eq!(
        events.len(),
        before + 1,
        "each source edit should compile the fixture exactly once; events:\n{}",
        fs::read_to_string(cache_dir.join("events.jsonl")).unwrap_or_default(),
    );
    events.into_iter().nth(before).unwrap()
}

fn build_variant(
    project: &Path,
    cache_dir: &Path,
    target_dir: &Path,
    fallback: &Path,
    source_mtime: i64,
    answer: u64,
) -> Value {
    build_variant_impl(
        project,
        cache_dir,
        target_dir,
        Some(fallback),
        source_mtime,
        answer,
    )
}

fn build_variant_impl(
    project: &Path,
    cache_dir: &Path,
    target_dir: &Path,
    fallback: Option<&Path>,
    source_mtime: i64,
    answer: u64,
) -> Value {
    write_source(project, source_mtime, &answer.to_string());
    let event_count = fixture_events(cache_dir).len();
    let output = run_cargo(project, cache_dir, target_dir, fallback);
    assert!(
        output.status.success(),
        "fixture build failed for variant {answer}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert_consumer(project, target_dir, answer);
    only_new_event(cache_dir, event_count)
}

fn assert_consumer(project: &Path, target_dir: &Path, answer: u64) {
    // Execute a tiny direct consumer of the produced rlib. Event transitions
    // alone would not catch stale incremental output.
    let rlib = target_dir.join("debug/libadaptive_fixture.rlib");
    let consumer_source = project.join("consumer.rs");
    let consumer_binary = project.join("consumer");
    fs::write(
        &consumer_source,
        "extern crate adaptive_fixture; fn main() { print!(\"{}\", adaptive_fixture::answer()); }\n",
    )
    .unwrap();
    let consumer_compile = Command::new("rustc")
        .arg(&consumer_source)
        .arg("--edition=2024")
        .arg("--extern")
        .arg(format!("adaptive_fixture={}", rlib.display()))
        .arg("-L")
        .arg(format!(
            "dependency={}",
            target_dir.join("debug/deps").display()
        ))
        .arg("-o")
        .arg(&consumer_binary)
        .output()
        .expect("failed to compile fixture consumer");
    assert!(
        consumer_compile.status.success(),
        "consumer compile failed: {}",
        String::from_utf8_lossy(&consumer_compile.stderr),
    );
    let consumer = Command::new(&consumer_binary)
        .output()
        .expect("failed to run fixture consumer");
    assert!(consumer.status.success());
    assert_eq!(
        String::from_utf8_lossy(&consumer.stdout),
        answer.to_string()
    );
}

#[test]
fn reverting_an_inlined_source_checks_the_original_inputs() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let project = project.path();
    let target = project.join("target");
    let fallback = create_fixture(project);
    let answer = project.join("src/answer.rs");
    let mut tick = future_mtime();
    let mut build = |body, expected| {
        tick += 1;
        write_source(project, tick, body);
        let before = fixture_events(cache.path()).len();
        let output = run_cargo(project, cache.path(), &target, Some(&fallback));
        assert!(output.status.success(), "{output:?}");
        assert_consumer(project, &target, expected);
        only_new_event(cache.path(), before)
    };
    let included = r#"include!("answer.rs")"#;
    fs::write(&answer, "41").unwrap();
    assert_eq!(build(included, 41)["result"], "miss");
    assert_lane_compiled(&build("42", 42));
    let restored = build(included, 41);
    assert_eq!(restored["result"], "local_hit", "{restored:#}");
    assert_eq!(restored["compiler_runs"], 0);
    assert_lane_compiled(&build("43", 43));
    fs::write(&answer, "44").unwrap();
    assert_ne!(build(included, 44)["result"], "local_hit");
}

/// Build a variant that fails to type-check and return its one event.
fn build_failing(
    project: &Path,
    cache_dir: &Path,
    target_dir: &Path,
    fallback: &Path,
    source_mtime: i64,
) -> Value {
    build_failing_impl(project, cache_dir, target_dir, Some(fallback), source_mtime)
}

fn build_failing_impl(
    project: &Path,
    cache_dir: &Path,
    target_dir: &Path,
    fallback: Option<&Path>,
    source_mtime: i64,
) -> Value {
    write_source(project, source_mtime, &format!("\"{source_mtime}\""));
    let event_count = fixture_events(cache_dir).len();
    let output = run_cargo(project, cache_dir, target_dir, fallback);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && stderr.contains("E0308"),
        "the fixture should fail with a type error\nstdout:\n{}\nstderr:\n{stderr}",
        String::from_utf8_lossy(&output.stdout),
    );
    only_new_event(cache_dir, event_count)
}

/// rustc's newest published session in the private state: the greatest
/// `s-*` directory name that is not still `-working`.
fn newest_finalized_session(policy_root: &Path) -> Option<PathBuf> {
    let children = |dir: &Path| -> Vec<PathBuf> {
        fs::read_dir(dir)
            .map(|entries| entries.filter_map(Result::ok).map(|e| e.path()).collect())
            .unwrap_or_default()
    };
    children(&policy_root.join("v2"))
        .iter()
        .flat_map(|unit| children(&unit.join("rustc")))
        .flat_map(|crate_dir| children(&crate_dir))
        .filter(|session| {
            let name = session.file_name().unwrap().to_string_lossy();
            name.starts_with("s-") && !name.ends_with("-working") && session.is_dir()
        })
        .max_by(|left, right| left.file_name().cmp(&right.file_name()))
}

fn assert_passthrough(event: &Value, reason: &str) {
    assert_eq!(event["result"], "passthrough", "event: {event:#}");
    assert!(
        event["passthrough_reason"]
            .as_str()
            .is_some_and(|value| value.contains(reason)),
        "expected passthrough reason containing {reason:?}; event: {event:#}",
    );
}

/// A successful seed or active compile: rustc ran once on the unit's private
/// incremental state, and the output was stored or, for a source stamped
/// ahead of the clock, refused by the store guard. A failed lane compile is
/// still a passthrough. A seed runs the dep-info pre-pass when its record no
/// longer applies; an active compile runs before its key and never does.
fn assert_lane_compiled(event: &Value) {
    assert_eq!(event["compiler_runs"], 1, "event: {event:#}");
    match event["result"].as_str() {
        Some("miss") => {}
        Some("skipped") => assert_eq!(event["skip_reason"], "inputs-changed", "event: {event:#}"),
        _ => panic!("expected a stored or refused lane compile; event: {event:#}"),
    }
}

/// A successful lane compile of a source stamped in the past: stored.
fn assert_lane_stored(event: &Value) {
    assert_eq!(event["compiler_runs"], 1, "event: {event:#}");
    assert_eq!(event["result"], "miss", "event: {event:#}");
}

fn assert_no_private_graph(policy_root: &Path) {
    for unit in fs::read_dir(policy_root.join("v2")).unwrap() {
        let rustc = unit.unwrap().path().join("rustc");
        if rustc.exists() {
            assert!(
                fs::read_dir(&rustc).unwrap().next().is_none(),
                "a cache hit retained a provisional graph in {}",
                rustc.display(),
            );
        }
    }
}

fn finished_output(mut child: Child, status: ExitStatus) -> Output {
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

fn wait_with_timeout(mut child: Child, timeout: Duration) -> Result<Output, String> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(finished_output(child, status)),
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            Ok(None) => {
                let _ = child.kill();
                let status = child.wait().map_err(|error| error.to_string())?;
                let output = finished_output(child, status);
                return Err(format!(
                    "child timed out\nstdout:\n{}\nstderr:\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr),
                ));
            }
            Err(error) => return Err(format!("polling child: {error}")),
        }
    }
}

#[test]
fn source_churn_adapts_then_returns_to_exact_cache_hits() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let fallback = create_fixture(project.path());
    let fallback_marker = project.path().join("fallback-used");
    let config_path = project.path().join("missing-kache.toml");

    let first_mtime = future_mtime();
    let mut tick = 0;
    let mut build = |answer| {
        let event = build_variant(
            project.path(),
            cache.path(),
            &target,
            &fallback,
            first_mtime + tick,
            answer,
        );
        tick += 1;
        event
    };

    let first = build(1);
    assert_eq!(first["result"], "miss", "event: {first:#}");
    assert_eq!(first["compiler_runs"], 1);

    // The edit changes the package's tree, so the record no longer applies
    // and the seed discovers its closure once. It must not run a second
    // pass to re-derive a key.
    let seed = build(2);
    assert_lane_compiled(&seed);
    assert_eq!(
        seed["dep_info_runs"], 1,
        "a seed discovers its closure once: {seed:#}"
    );
    assert!(!seed["fallback"].as_bool().unwrap_or(false));

    let active = build(3);
    assert_lane_compiled(&active);
    assert_eq!(active["dep_info_runs"], 0, "event: {active:#}");

    // A newly configured exclusion must win over already-active policy state
    // and preserve the ordinary fallback contract.
    fs::write(&config_path, "[cache]\nexclude = [\"src/lib.rs\"]\n").unwrap();
    let excluded = build(4);
    assert_passthrough(&excluded, "source excluded");
    assert!(excluded["fallback"].as_bool().unwrap_or(false));
    assert!(fallback_marker.exists(), "configured fallback was bypassed");
    fs::remove_file(&config_path).unwrap();
    fs::remove_file(&fallback_marker).unwrap();

    // Exclusion resets learned state. The next miss learns normally, then a
    // second source-only miss seeds a fresh adaptive run.
    let after_exclusion = build(5);
    assert_eq!(
        after_exclusion["result"], "miss",
        "event: {after_exclusion:#}"
    );
    let reseed = build(6);
    assert_lane_compiled(&reseed);

    for answer in 7..=14 {
        let active = build(answer);
        assert_lane_compiled(&active);
        assert!(!active["fallback"].as_bool().unwrap_or(false));
        assert_eq!(
            active["dep_info_runs"], 0,
            "active adaptation must run before cache-key work: {active:#}",
        );
    }

    let policy_root = target.join("debug/incremental.kache-auto");
    assert!(policy_root.is_dir(), "missing {}", policy_root.display());
    assert!(
        fs::read_dir(&policy_root).unwrap().next().is_some(),
        "adaptive policy tree is empty: {}",
        policy_root.display(),
    );

    let restored = build(1);
    assert_eq!(restored["result"], "local_hit", "event: {restored:#}");
    assert_eq!(restored["compiler_runs"], 0);

    // A hit discards the incremental state it could not have used, but it
    // is still a build of the unit: the next edit seeds state rather than
    // compiling once more without it. The consumer check in `build_variant`
    // proves the seeded compile produced the new answer.
    let after_hit = build(15);
    assert_lane_compiled(&after_hit);
    assert_eq!(
        after_hit["dep_info_runs"], 1,
        "the first edit after a hit discovers its closure once: {after_hit:#}"
    );

    // Returning to cached source inside the active window, as a revert or a
    // branch switch does, restores instead of compiling incrementally.
    let returned = build(1);
    assert_eq!(returned["result"], "local_hit", "event: {returned:#}");
    assert_eq!(returned["compiler_runs"], 0);

    // With policy state removed, the variant restores what its lane compile
    // stored, or misses where the store guard refused it.
    fs::remove_dir_all(&policy_root).unwrap();
    let unseeded = build(15);
    let expected = if after_hit["result"] == "miss" {
        "local_hit"
    } else {
        "miss"
    };
    assert_eq!(unseeded["result"], expected, "event: {unseeded:#}");
}

/// A type error keeps the private rustc state, as plain Cargo keeps its own
/// incremental directory, so the fix compiles on the same adaptive lane
/// instead of in full on the normal path.
#[test]
fn compile_errors_keep_adaptive_state_through_the_fix() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    let fallback = create_fixture(project.path());

    let mtime = std::cell::Cell::new(future_mtime());
    let next_mtime = || {
        let current = mtime.get();
        mtime.set(current + 1);
        current
    };
    let build = |answer| {
        build_variant(
            project.path(),
            cache.path(),
            &target,
            &fallback,
            next_mtime(),
            answer,
        )
    };
    let break_build = || {
        build_failing(
            project.path(),
            cache.path(),
            &target,
            &fallback,
            next_mtime(),
        )
    };

    let first = build(1);
    assert_eq!(first["result"], "miss", "event: {first:#}");

    // A failed seed leaves the unit as it found it, so the fix seeds.
    let failed_seed = break_build();
    assert_passthrough(&failed_seed, "adaptive seed");
    assert_eq!(failed_seed["exit_code"], 1, "event: {failed_seed:#}");
    assert_lane_compiled(&build(2));

    let active = build(3);
    assert_lane_compiled(&active);
    assert_eq!(active["dep_info_runs"], 0, "event: {active:#}");
    let kept = newest_finalized_session(&policy_root).expect("no finalized rustc session");

    let failed_active = break_build();
    assert_passthrough(&failed_active, "adaptive active");
    assert_eq!(failed_active["exit_code"], 1, "event: {failed_active:#}");
    assert!(
        kept.is_dir(),
        "the failed compile removed {}",
        kept.display()
    );
    assert_eq!(
        newest_finalized_session(&policy_root).as_ref(),
        Some(&kept),
        "a failed compile must not publish a session"
    );

    // The consumer check in `build_variant` proves the fix's output is current.
    let fixed = build(4);
    assert_lane_compiled(&fixed);
    assert_eq!(fixed["dep_info_runs"], 0, "event: {fixed:#}");
    // The fix compiled on the kept private state and published after it.
    let after_fix = newest_finalized_session(&policy_root).expect("no finalized rustc session");
    assert!(
        after_fix.file_name() > kept.file_name(),
        "the fix did not compile on the private state: {}",
        after_fix.display()
    );
    let next = build(5);
    assert_lane_compiled(&next);
    assert_eq!(next["dep_info_runs"], 0, "event: {next:#}");

    assert!(
        !project.path().join("fallback-used").exists(),
        "an adaptive compile used the fallback"
    );
}

#[test]
fn local_source_churn_seeds_from_emitted_dep_info_without_a_pre_pass() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    create_fixture(project.path());

    let first_mtime = past_mtime();
    let mut tick = 0;
    let mut build = |answer| {
        let event = build_variant_impl(
            project.path(),
            cache.path(),
            &target,
            None,
            first_mtime + tick,
            answer,
        );
        tick += 1;
        event
    };

    let first = build(1);
    assert_eq!(first["result"], "miss", "event: {first:#}");
    assert_eq!(first["compiler_runs"], 1, "event: {first:#}");

    let seed = build(2);
    assert_lane_stored(&seed);
    assert_eq!(seed["dep_info_runs"], 0, "event: {seed:#}");
    assert_eq!(
        seed["rebuilt_package"], "adaptive-fixture",
        "event: {seed:#}"
    );
    assert!(!seed["rebuilt_paths"].as_array().unwrap().is_empty());
    assert!(
        newest_finalized_session(&policy_root).is_some(),
        "the cold seed did not publish a private rustc session",
    );

    let active = build(3);
    assert_lane_stored(&active);
    assert_eq!(active["dep_info_runs"], 0, "event: {active:#}");

    // With policy state removed, the active compile's and the seed's stored
    // outputs restore. Each consumer checks the answer.
    fs::remove_dir_all(&policy_root).unwrap();
    let active_output = build(3);
    assert_eq!(
        active_output["result"], "local_hit",
        "event: {active_output:#}"
    );
    assert_eq!(active_output["compiler_runs"], 0);
    if policy_root.exists() {
        fs::remove_dir_all(&policy_root).unwrap();
    }
    let seed_output = build(2);
    assert_eq!(seed_output["result"], "local_hit", "event: {seed_output:#}");
    assert_eq!(seed_output["compiler_runs"], 0);
}

#[test]
fn source_churn_under_a_build_script_watched_path_adapts() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    create_fixture(project.path());
    // A build script that watches src: every edit also moves the unit's
    // declared build-script inputs. A path dependency keeps them in the key.
    fs::write(
        project.path().join("build.rs"),
        "fn main() { println!(\"cargo:rerun-if-changed=src\"); }\n",
    )
    .unwrap();
    fs::create_dir_all(project.path().join("dep/src")).unwrap();
    fs::write(
        project.path().join("dep/Cargo.toml"),
        "[package]\nname = \"fixture-dep\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    fs::write(
        project.path().join("dep/src/lib.rs"),
        "pub fn one() -> u64 { 1 }\n",
    )
    .unwrap();
    let manifest = project.path().join("Cargo.toml");
    let mut text = fs::read_to_string(&manifest).unwrap();
    text.push_str("\n[dependencies]\nfixture-dep = { path = \"dep\" }\n");
    fs::write(&manifest, text).unwrap();

    let first_mtime = past_mtime();
    let mut tick = 0;
    let mut build = |answer| {
        let event = build_variant_impl(
            project.path(),
            cache.path(),
            &target,
            None,
            first_mtime + tick,
            answer,
        );
        tick += 1;
        event
    };

    let first = build(1);
    assert_eq!(first["result"], "miss", "event: {first:#}");
    assert!(
        first["key_fields"]["build_script_inputs"].is_string(),
        "the watched sources should key the unit; event: {first:#}",
    );
    // The second build compiles cold with incremental on either way; only a
    // seed that qualified keeps its private rustc session.
    build(2);
    let seeded = newest_finalized_session(&policy_root).expect("the second build did not seed");
    // The third compiles on that session and publishes a newer one.
    build(3);
    let next = newest_finalized_session(&policy_root).expect("no finalized rustc session");
    assert!(
        next.file_name() > seeded.file_name(),
        "the third build did not compile on the private state: {}",
        next.display()
    );
}

#[test]
fn local_learning_cache_hit_discards_the_provisional_graph() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    create_fixture(project.path());

    let first_mtime = past_mtime();
    let mut tick = 0;
    let mut build = |answer| {
        let event = build_variant_impl(
            project.path(),
            cache.path(),
            &target,
            None,
            first_mtime + tick,
            answer,
        );
        tick += 1;
        event
    };

    let first = build(1);
    assert_eq!(first["result"], "miss", "event: {first:#}");
    assert_eq!(first["compiler_runs"], 1, "event: {first:#}");
    assert_no_private_graph(&policy_root);
    let weight = cache
        .path()
        .join("scheduler/weights")
        .join(blake3::hash(b"adaptive_fixture").to_hex().as_str());
    let initial_rss: u64 = fs::read_to_string(&weight).unwrap().parse().unwrap();
    assert!(initial_rss > 1024, "the first compile did not record RSS");
    fs::remove_file(&weight).unwrap();

    // The changed mtime invalidates the learned closure; the cleared Cargo
    // fingerprint forces a build. The compiler must stop at the exact hit.
    let restored = build(1);
    assert_eq!(restored["result"], "local_hit", "event: {restored:#}");
    assert_eq!(restored["dep_info_runs"], 1, "event: {restored:#}");
    assert_eq!(restored["compiler_runs"], 0, "event: {restored:#}");
    assert_no_private_graph(&policy_root);
    assert!(
        !weight.exists(),
        "an interrupted cache-hit compile recorded an incomplete RSS sample",
    );

    let seed = build(2);
    assert_lane_stored(&seed);
    assert_eq!(seed["dep_info_runs"], 0, "event: {seed:#}");
    assert!(
        newest_finalized_session(&policy_root).is_some(),
        "a cache hit prevented the next edit from seeding private state",
    );
}

#[test]
fn local_empty_cache_entry_does_not_stop_the_cold_compile() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    create_fixture(project.path());

    let first_mtime = past_mtime();
    let first = build_variant_impl(project.path(), cache.path(), &target, None, first_mtime, 1);
    assert_eq!(first["result"], "miss", "event: {first:#}");
    let metadata_path = cache
        .path()
        .join("store")
        .join(first["cache_key"].as_str().unwrap())
        .join("meta.json");
    let mut metadata: Value = serde_json::from_slice(&fs::read(&metadata_path).unwrap()).unwrap();
    assert!(!metadata["files"].as_array().unwrap().is_empty());
    metadata["files"] = serde_json::json!([]);
    fs::write(&metadata_path, serde_json::to_vec(&metadata).unwrap()).unwrap();

    // The store can read this metadata, but it has no artifact to restore.
    // Cold discovery must finish compilation and discard unqualified state.
    let compiled = build_variant_impl(
        project.path(),
        cache.path(),
        &target,
        None,
        first_mtime + 1,
        1,
    );
    assert_lane_stored(&compiled);
    assert_eq!(compiled["dep_info_runs"], 0, "event: {compiled:#}");
    assert_no_private_graph(&policy_root);
}

#[test]
fn local_unqualified_cold_seed_resets_learning_so_the_next_build_can_store() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    create_fixture(project.path());

    let first_mtime = past_mtime();
    let mut tick = 0;
    let mut build = || {
        let event = build_variant_impl(
            project.path(),
            cache.path(),
            &target,
            None,
            first_mtime + tick,
            1,
        );
        tick += 1;
        event
    };

    let first = build();
    assert_eq!(first["result"], "miss", "event: {first:#}");
    assert_eq!(first["compiler_runs"], 1, "event: {first:#}");
    let policy_state = fs::read_dir(policy_root.join("v2"))
        .unwrap()
        .map(|entry| entry.unwrap().path().join("state.json"))
        .find(|path| path.is_file())
        .expect("the first miss did not leave Learning state");

    // Eviction removes the exact artifact while preserving its learned key.
    // Unchanged inputs cannot qualify this cold compile as an adaptive seed.
    fs::remove_dir_all(cache.path().join("store")).unwrap();
    let unqualified = build();
    assert_lane_stored(&unqualified);
    assert_eq!(unqualified["dep_info_runs"], 0, "event: {unqualified:#}");
    assert_no_private_graph(&policy_root);
    assert!(
        !policy_state.exists(),
        "an unqualified cold seed retained Learning state in {}",
        policy_state.display(),
    );

    // The cold compile stored its output, so the next build restores it.
    let restored = build();
    assert_eq!(restored["result"], "local_hit", "event: {restored:#}");
    assert_eq!(restored["compiler_runs"], 0, "event: {restored:#}");
}

#[test]
fn local_failed_cold_seed_keeps_the_next_fix_on_the_seed_lane() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let policy_root = target.join("debug/incremental.kache-auto");
    create_fixture(project.path());

    let mtime = std::cell::Cell::new(past_mtime());
    let next_mtime = || {
        let current = mtime.get();
        mtime.set(current + 1);
        current
    };
    let build = |answer| {
        build_variant_impl(
            project.path(),
            cache.path(),
            &target,
            None,
            next_mtime(),
            answer,
        )
    };

    let first = build(1);
    assert_eq!(first["result"], "miss", "event: {first:#}");
    let failed_seed = build_failing_impl(project.path(), cache.path(), &target, None, next_mtime());
    assert_passthrough(&failed_seed, "adaptive seed");
    assert_eq!(failed_seed["exit_code"], 1, "event: {failed_seed:#}");
    assert_eq!(failed_seed["compiler_runs"], 1, "event: {failed_seed:#}");
    assert_eq!(failed_seed["dep_info_runs"], 0, "event: {failed_seed:#}");
    assert!(
        failed_seed.get("rebuilt_paths").is_none(),
        "event: {failed_seed:#}"
    );

    // The failed seed published no private session; the fix seeds one, and
    // the active compile after it publishes a newer one.
    assert_eq!(newest_finalized_session(&policy_root), None);
    let fixed = build(2);
    assert_lane_stored(&fixed);
    assert_eq!(fixed["dep_info_runs"], 0, "event: {fixed:#}");
    let seeded = newest_finalized_session(&policy_root).expect("the fix did not seed");
    let active = build(3);
    assert_lane_stored(&active);
    assert_eq!(active["dep_info_runs"], 0, "event: {active:#}");
    let after_active = newest_finalized_session(&policy_root).expect("no finalized rustc session");
    assert!(
        after_active.file_name() > seeded.file_name(),
        "the active compile did not publish a session after the seed's"
    );
}

/// `cargo check` of a binary and of its tests emits metadata only, no
/// executable, so both are cached even where executables are not
/// (`cache_executables` off, the Windows default): a second target directory
/// restores them.
#[test]
fn checks_of_executables_are_cached_when_executables_are_not() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    fs::create_dir(project.path().join("src")).unwrap();
    fs::write(
        project.path().join("Cargo.toml"),
        "[package]\nname = \"adaptive-fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    )
    .unwrap();
    fs::write(
        project.path().join("src/main.rs"),
        "fn main() { print!(\"checked\"); }\n\n#[test]\nfn checked() {}\n",
    )
    .unwrap();
    let check = |target: &str| {
        let output = hermetic_command(
            "cargo",
            cache.path(),
            Some(&project.path().join("missing-kache.toml")),
        )
        .args(["check", "--offline", "--quiet", "--all-targets"])
        .current_dir(project.path())
        .env("RUSTC_WRAPPER", kache_binary())
        .env("CARGO_TARGET_DIR", project.path().join(target))
        .env("CARGO_BUILD_BUILD_DIR", project.path().join(target))
        .env("KACHE_CACHE_EXECUTABLES", "0")
        .env("KACHE_ADAPTIVE_INCREMENTAL", "0")
        .env("KACHE_SEED_NEW_TARGETS", "0")
        .env_remove("KACHE_FALLBACK")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("KACHE_DISABLED")
        .output()
        .expect("failed to check the executable fixture");
        assert!(
            output.status.success(),
            "check failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    };
    check("first");
    check("second");
    let events = fixture_events(cache.path());
    let mut results: Vec<&str> = events
        .iter()
        .map(|event| event["result"].as_str().unwrap_or_default())
        .collect();
    results.sort_unstable();
    assert_eq!(
        results,
        ["local_hit", "local_hit", "miss", "miss"],
        "events: {events:#?}"
    );
}

#[test]
fn user_facing_executable_without_fallback_uses_default_immediate_adaptive_lane() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");

    fs::create_dir(project.path().join("src")).unwrap();
    fs::write(
        project.path().join("Cargo.toml"),
        "[package]\nname = \"adaptive-fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    )
    .unwrap();
    fs::write(
        project.path().join("src/main.rs"),
        "fn main() { print!(\"adaptive executable\"); }\n",
    )
    .unwrap();
    let output = hermetic_command(
        "cargo",
        cache.path(),
        Some(&project.path().join("missing-kache.toml")),
    )
    .args(["build", "--offline", "--quiet", "--bin", "adaptive-fixture"])
    .current_dir(project.path())
    .env("RUSTC_WRAPPER", kache_binary())
    .env("CARGO_TARGET_DIR", &target)
    .env("CARGO_BUILD_BUILD_DIR", &target)
    .env("CARGO_INCREMENTAL", "1")
    .env("KACHE_CACHE_EXECUTABLES", "0")
    .env_remove("KACHE_FALLBACK")
    .env_remove("RUSTC_WORKSPACE_WRAPPER")
    .env_remove("KACHE_ADAPTIVE_INCREMENTAL")
    .env_remove("KACHE_CLEAN_INCREMENTAL")
    .env_remove("KACHE_DISABLED")
    .env_remove("KACHE_PRESERVE_INCREMENTAL")
    .output()
    .expect("failed to build adaptive executable fixture");
    assert!(
        output.status.success(),
        "adaptive executable build failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let executable = target.join("debug/adaptive-fixture");
    let run = Command::new(&executable)
        .output()
        .expect("failed to run adaptive executable fixture");
    assert!(run.status.success());
    assert_eq!(String::from_utf8_lossy(&run.stdout), "adaptive executable");

    let events = fixture_events(cache.path());
    assert_eq!(events.len(), 1, "unexpected fixture events: {events:#?}");
    let event = &events[0];
    assert_passthrough(event, "adaptive passthrough");
    assert_eq!(event["compiler_runs"], 1, "event: {event:#}");
    assert!(
        !event["fallback"].as_bool().unwrap_or(false),
        "event: {event:#}"
    );

    let policy_version = target.join("debug/incremental.kache-auto/v2");
    let unit_dirs: Vec<_> = fs::read_dir(&policy_version)
        .unwrap_or_else(|error| panic!("missing {}: {error}", policy_version.display()))
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    assert_eq!(unit_dirs.len(), 1, "adaptive unit dirs: {unit_dirs:#?}");
    let rustc_dir = unit_dirs[0].join("rustc");
    assert!(rustc_dir.is_dir(), "missing {}", rustc_dir.display());
    assert!(
        fs::read_dir(&rustc_dir).unwrap().next().is_some(),
        "isolated rustc incremental state is empty: {}",
        rustc_dir.display(),
    );
}

#[test]
fn user_facing_executable_preserves_configured_fallback_contract() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let target = project.path().join("target");
    let fallback = project.path().join("fallback");
    let fallback_marker = project.path().join("fallback-used");

    fs::create_dir(project.path().join("src")).unwrap();
    kache_fs::testutil::write_executable(
        &fallback,
        "#!/bin/sh\ncase \" $* \" in *\" --crate-name adaptive_fixture \"*) : > \"$FALLBACK_MARKER\";; esac\nexec \"$@\"\n",
    );
    fs::write(
        project.path().join("Cargo.toml"),
        "[package]\nname = \"adaptive-fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    )
    .unwrap();
    fs::write(
        project.path().join("src/main.rs"),
        "fn main() { print!(\"fallback executable\"); }\n",
    )
    .unwrap();

    let output = hermetic_command(
        "cargo",
        cache.path(),
        Some(&project.path().join("missing-kache.toml")),
    )
    .args(["build", "--offline", "--quiet", "--bin", "adaptive-fixture"])
    .current_dir(project.path())
    .env("RUSTC_WRAPPER", kache_binary())
    .env("CARGO_TARGET_DIR", &target)
    .env("CARGO_BUILD_BUILD_DIR", &target)
    .env("CARGO_INCREMENTAL", "1")
    .env("KACHE_CACHE_EXECUTABLES", "0")
    .env("KACHE_FALLBACK", &fallback)
    .env("FALLBACK_MARKER", &fallback_marker)
    .env_remove("RUSTC_WORKSPACE_WRAPPER")
    .env_remove("KACHE_ADAPTIVE_INCREMENTAL")
    .env_remove("KACHE_CLEAN_INCREMENTAL")
    .env_remove("KACHE_DISABLED")
    .env_remove("KACHE_PRESERVE_INCREMENTAL")
    .output()
    .expect("failed to build fallback executable fixture");
    assert!(
        output.status.success(),
        "fallback executable build failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(fallback_marker.exists(), "configured fallback was bypassed");

    let events = fixture_events(cache.path());
    assert_eq!(events.len(), 1, "unexpected fixture events: {events:#?}");
    let event = &events[0];
    assert_passthrough(event, "user-facing executable");
    assert!(
        event["fallback"].as_bool().unwrap_or(false),
        "event: {event:#}"
    );

    // Direct rustc callers may omit --crate-type; rustc still defaults to bin.
    fs::remove_file(&fallback_marker).unwrap();
    let output = hermetic_command(
        kache_binary(),
        cache.path(),
        Some(&project.path().join("missing-kache.toml")),
    )
    .args([
        "rustc",
        "--crate-name",
        "adaptive_fixture",
        "src/main.rs",
        "--out-dir",
        "target",
    ])
    .current_dir(project.path())
    .env("KACHE_CACHE_EXECUTABLES", "0")
    .env("KACHE_ADAPTIVE_INCREMENTAL", "0")
    .env("KACHE_FALLBACK", &fallback)
    .env("FALLBACK_MARKER", &fallback_marker)
    .output()
    .expect("failed to build default-bin executable fixture");
    assert!(
        output.status.success(),
        "default-bin build failed: {}",
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(
        fallback_marker.exists(),
        "default-bin invocation bypassed the configured fallback"
    );
    let event = only_new_event(cache.path(), 1);
    assert_passthrough(&event, "user-facing executable");
    assert_eq!(event["fallback"], true, "event: {event:#}");
}

#[test]
fn contended_immediate_lane_never_shares_incremental_state() {
    let project = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let profile = project.path().join("target/debug");
    let deps = profile.join("deps");
    let incremental = profile.join("incremental");
    fs::create_dir_all(&deps).unwrap();
    fs::create_dir(&incremental).unwrap();

    let source = project.path().join("main.rs");
    let fake_rustc = project.path().join("rustc");
    let owner = project.path().join("compiler-owner");
    let ready = project.path().join("first-ready");
    let release = project.path().join("release-first");
    let contender = project.path().join("contender-seen");
    let first_argv = project.path().join("first-argv.txt");
    let second_argv = project.path().join("second-argv.txt");
    fs::write(&source, "fn main() {}\n").unwrap();
    kache_fs::testutil::write_executable(
        &fake_rustc,
        r#"#!/bin/sh
printf '%s\n' "$@" > "$ARGV_DUMP"
incremental=
for arg in "$@"; do
    case "$arg" in
        -Cincremental=*) incremental=${arg#-Cincremental=} ;;
        --codegen=incremental=*) incremental=${arg#--codegen=incremental=} ;;
    esac
done
if mkdir "$OWNER_DIR" 2>/dev/null; then
    if [ -n "$incremental" ]; then
        mkdir -p "$incremental" || exit 91
        printf 'seeded' > "$incremental/fake-state" || exit 92
    fi
    : > "$READY_FILE"
    attempts=0
    while [ ! -f "$RELEASE_FILE" ] && [ "$attempts" -lt 600 ]; do
        sleep 0.05
        attempts=$((attempts + 1))
    done
    [ -f "$RELEASE_FILE" ] || exit 93
else
    : > "$CONTENDER_FILE"
fi
exit 0
"#,
    );

    let wrapper = |argv_dump: &Path| {
        let mut command = hermetic_command(
            kache_binary(),
            cache.path(),
            Some(&project.path().join("missing-kache.toml")),
        );
        command
            .arg(&fake_rustc)
            .args(["--crate-name", "adaptive_fixture", "--crate-type", "bin"])
            .arg(&source)
            .arg("--out-dir")
            .arg(&deps)
            .arg("--emit=link")
            .arg("-Cextra-filename=-1234abcd")
            .arg(format!("-Cincremental={}", incremental.display()))
            .current_dir(project.path())
            .env("ARGV_DUMP", argv_dump)
            .env("OWNER_DIR", &owner)
            .env("READY_FILE", &ready)
            .env("RELEASE_FILE", &release)
            .env("CONTENDER_FILE", &contender)
            .env_remove("CARGO_PRIMARY_PACKAGE")
            .env("CARGO_INCREMENTAL", "1")
            .env("KACHE_CACHE_EXECUTABLES", "0")
            .env("KACHE_LOG", "kache=warn")
            .env_remove("RUSTC_WORKSPACE_WRAPPER")
            .env_remove("KACHE_ADAPTIVE_INCREMENTAL")
            .env_remove("KACHE_CLEAN_INCREMENTAL")
            .env_remove("KACHE_DISABLED")
            .env_remove("KACHE_FALLBACK")
            .env_remove("KACHE_PRESERVE_INCREMENTAL")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    let mut first = wrapper(&first_argv).spawn().unwrap();
    let ready_deadline = Instant::now() + Duration::from_secs(30);
    while !ready.exists() {
        if let Some(status) = first.try_wait().unwrap() {
            let output = finished_output(first, status);
            panic!(
                "first wrapper exited before holding incremental state\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
        if Instant::now() >= ready_deadline {
            let _ = first.kill();
            let status = first.wait().unwrap();
            let output = finished_output(first, status);
            panic!(
                "first fake rustc did not reach its blocking point\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
        thread::sleep(Duration::from_millis(20));
    }

    let second = wrapper(&second_argv).spawn().unwrap();
    // A cold local-store/daemon fallback can consume its own five-second
    // deadline. Keep the process bound above that without relying on the fake
    // compiler's longer self-release deadline.
    let second_output = match wait_with_timeout(second, Duration::from_secs(20)) {
        Ok(output) => output,
        Err(error) => {
            fs::write(&release, b"release").unwrap();
            let _ = first.kill();
            let _ = first.wait();
            panic!("contending wrapper did not fall back promptly: {error}");
        }
    };
    fs::write(&release, b"release").unwrap();
    let first_output = wait_with_timeout(first, Duration::from_secs(10)).unwrap();

    assert!(
        first_output.status.success(),
        "first wrapper failed: {}",
        String::from_utf8_lossy(&first_output.stderr),
    );
    assert!(
        second_output.status.success(),
        "contending wrapper failed: {}",
        String::from_utf8_lossy(&second_output.stderr),
    );
    assert!(contender.exists(), "fake rustc never saw the contender");

    let first_args = fs::read_to_string(&first_argv).unwrap();
    assert!(
        first_args.lines().any(|arg| {
            arg.starts_with("-Cincremental=")
                && arg.contains("/incremental.kache-auto/v2/")
                && arg.ends_with("/rustc")
        }),
        "first wrapper did not hold isolated incremental state: {first_args:?}",
    );
    let second_args = fs::read_to_string(&second_argv).unwrap();
    assert!(
        !second_args.lines().any(|arg| arg.contains("incremental=")),
        "contender reused incremental state instead of falling back: {second_args:?}",
    );
}
