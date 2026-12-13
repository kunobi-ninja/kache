//! A rustc store handed to the daemon is a hit for the next build.
#[allow(dead_code)]
mod common;

use common::{DaemonGuard, hermetic_command, kache_binary, stop_daemon};
use serde_json::Value;
use std::path::Path;
use std::time::{Duration, Instant};

fn write(root: &Path, relative: &str, content: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, content).unwrap();
}

fn cargo(project: &Path, cache: &Path, args: &[&str]) {
    let output = hermetic_command("cargo", cache, Some(&cache.join("missing-kache.toml")))
        .args(args)
        .args(["--offline", "--quiet"])
        .current_dir(project)
        .env("RUSTC_WRAPPER", kache_binary())
        .env("CARGO_TARGET_DIR", project.join("target"))
        .env("CARGO_INCREMENTAL", "0")
        .env("KACHE_LOCAL_ONLY", "1")
        .env("KACHE_DAEMON_PUBLISH", "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "cargo {args:?} failed:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn find<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    match value {
        Value::Object(map) => map
            .get(key)
            .or_else(|| map.values().find_map(|v| find(v, key))),
        Value::Array(items) => items.iter().find_map(|v| find(v, key)),
        _ => None,
    }
}

/// Wait until no hand-off is waiting in the daemon's store queue, then stop
/// the daemon, whose shutdown finishes the job its worker may still hold.
fn drain(cache: &Path) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let output = hermetic_command(
            kache_binary(),
            cache,
            Some(&cache.join("missing-kache.toml")),
        )
        .args(["daemon", "status", "--json"])
        .output()
        .unwrap();
        let status: Value = serde_json::from_slice(&output.stdout).unwrap();
        let queued = find(&status, "store_queue")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| panic!("no store_queue in {status}"));
        if queued == 0 {
            let config = cache.join("missing-kache.toml");
            let mut stop = hermetic_command(kache_binary(), cache, Some(&config));
            stop_daemon(stop.args(["daemon", "stop"]), cache);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the queue never drained: {status}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn compile_results(cache: &Path, skip: usize) -> Vec<(String, String)> {
    std::fs::read_to_string(cache.join("events.jsonl"))
        .unwrap_or_default()
        .lines()
        .skip(skip)
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| {
            event["cache_key"]
                .as_str()
                .is_some_and(|key| !key.is_empty())
        })
        .map(|event| {
            (
                event["crate_name"].as_str().unwrap_or_default().to_owned(),
                event["result"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

#[test]
fn a_handed_off_workspace_is_all_hits_after_a_clean() {
    let cache = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let root = project.path();
    write(
        root,
        "Cargo.toml",
        "[package]\nname = \"handoff_root\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\
         [dependencies]\nhandoff_leaf = { path = \"leaf\" }\n[workspace]\nmembers = [\"leaf\"]\n",
    );
    write(
        root,
        "src/lib.rs",
        "pub fn answer() -> u64 { handoff_leaf::base() + 1 }\n",
    );
    write(
        root,
        "leaf/Cargo.toml",
        "[package]\nname = \"handoff_leaf\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    );
    write(root, "leaf/src/lib.rs", "pub fn base() -> u64 { 41 }\n");
    let _daemon = DaemonGuard::new(kache_binary(), cache.path());

    cargo(root, cache.path(), &["build"]);
    drain(cache.path());
    let first = compile_results(cache.path(), 0);
    assert!(
        first.iter().filter(|(_, result)| result == "miss").count() >= 2,
        "{first:?}"
    );
    let handed_off = std::fs::read_to_string(cache.path().join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .any(|event| event["store_handed_off"] == true);
    assert!(handed_off, "the daemon stored the first build's units");
    let mark = std::fs::read_to_string(cache.path().join("events.jsonl"))
        .unwrap()
        .lines()
        .count();

    cargo(root, cache.path(), &["clean"]);
    cargo(root, cache.path(), &["build"]);
    let second = compile_results(cache.path(), mark);
    assert!(!second.is_empty());
    assert!(
        second.iter().all(|(_, result)| result == "local_hit"),
        "every unit stored through the daemon is a hit: {second:?}"
    );
}
