//! An adaptive incremental compile is stored as well, so the same sources
//! restore it once its private incremental state is gone, while the unit
//! itself keeps compiling incrementally.
//!
//! One test drives two fixture packages through one daemon and store, each
//! in its own thread: the store-up cost of a fresh cache is paid once, and the
//! phases overlap.

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};

#[allow(dead_code)]
mod common;
use common::hermetic_command;

fn kache_binary() -> &'static str {
    env!("CARGO_BIN_EXE_kache")
}

/// One fixture package and how its builds run.
struct Fixture<'a> {
    package: &'static str,
    project: PathBuf,
    cache: &'a Path,
    /// `KACHE_DEFERRED_DISCOVERY`: off keys every unit before it compiles,
    /// so a seed takes the lane after the key's lookups.
    deferred: bool,
}

impl Fixture<'_> {
    fn new<'a>(root: &Path, cache: &'a Path, package: &'static str, deferred: bool) -> Fixture<'a> {
        let project = root.join(package);
        fs::create_dir_all(project.join("src")).unwrap();
        fs::write(
            project.join("Cargo.toml"),
            format!(
                "[package]\nname = \"{package}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n"
            ),
        )
        .unwrap();
        Fixture {
            package,
            project,
            cache,
            deferred,
        }
    }

    fn crate_name(&self) -> String {
        self.package.replace('-', "_")
    }

    fn target(&self) -> PathBuf {
        self.project.join("target")
    }

    fn events(&self) -> Vec<Value> {
        let crate_name = self.crate_name();
        fs::read_to_string(self.cache.join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|event| event["crate_name"] == crate_name.as_str())
            .collect()
    }

    /// Build the variant answering `answer` and return its one event and the
    /// wrapper's debug log. The source keeps an mtime before the build, as
    /// an edit has, and Cargo's fingerprint is cleared so it runs the
    /// compiler for every variant.
    fn build(&self, tick: i64, answer: u64) -> (Value, String) {
        let source = self.project.join("src/lib.rs");
        fs::write(&source, format!("pub fn answer() -> u64 {{ {answer} }}\n")).unwrap();
        let mtime = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            - 3_600
            + tick;
        filetime::set_file_mtime(&source, filetime::FileTime::from_unix_time(mtime, 0)).unwrap();
        for fingerprint in common::cargo_fingerprints(&self.target().join("debug"), self.package) {
            fs::remove_dir_all(fingerprint).unwrap();
        }
        let before = self.events().len();
        let output = hermetic_command(
            "cargo",
            self.cache,
            Some(&self.project.join("missing-kache.toml")),
        )
        .args(["build", "--offline", "--quiet", "--lib"])
        .current_dir(&self.project)
        .env("RUSTC_WRAPPER", kache_binary())
        .env("CARGO_TARGET_DIR", self.target())
        // A configured `build.build-dir` would move the policy state.
        .env("CARGO_BUILD_BUILD_DIR", self.target())
        .env("CARGO_INCREMENTAL", "1")
        .env("KACHE_ADAPTIVE_INCREMENTAL", "1")
        .env(
            "KACHE_DEFERRED_DISCOVERY",
            if self.deferred { "1" } else { "0" },
        )
        .env("KACHE_SCHEDULER", "1")
        .env("KACHE_LOG", "kache=debug")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("KACHE_CLEAN_INCREMENTAL")
        .env_remove("KACHE_DISABLED")
        .env_remove("KACHE_PRESERVE_INCREMENTAL")
        .env_remove("KACHE_INCREMENTAL_CRATES")
        .env_remove("KACHE_FALLBACK")
        .output()
        .expect("cargo runs");
        let log = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(
            output.status.success(),
            "{} variant {answer} failed\n{log}",
            self.package
        );
        // A store the daemon finishes logs its event after Cargo returns.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let events = loop {
            let events = self.events();
            if events.len() > before || std::time::Instant::now() > deadline {
                break events;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        assert_eq!(
            events.len(),
            before + 1,
            "{} variant {answer} should log one event:\n{log}",
            self.package
        );
        (events.into_iter().nth(before).unwrap(), log)
    }

    /// Drop the unit's private incremental state.
    fn forget_private_state(&self) {
        fs::remove_dir_all(self.target().join("debug/incremental.kache-auto")).unwrap();
    }
}

fn assert_result(event: &Value, result: &str) {
    assert_eq!(event["result"], result, "event: {event:#}");
}

/// The compile ran in the unit's private incremental state and was stored.
fn assert_stored_incremental((event, log): &(Value, String)) {
    assert_result(event, "miss");
    assert_eq!(event["compiler_runs"], 1, "compiled once: {event:#}");
    assert!(
        log.contains("incremental.kache-auto"),
        "not compiled incrementally:\n{log}"
    );
}

fn assert_restored(fixture: &Fixture<'_>, tick: i64, answer: u64) {
    let (event, _) = fixture.build(tick, answer);
    assert_result(&event, "local_hit");
    assert_eq!(event["compiler_runs"], 0, "event: {event:#}");
}

/// A deferred seed and the next edit (the active lane) are each stored; the
/// active edit restores once the private state is gone.
fn deferred_seed_and_active_edit(fixture: &Fixture<'_>) {
    assert_result(&fixture.build(0, 1).0, "miss");
    assert_stored_incremental(&fixture.build(1, 2));
    assert_stored_incremental(&fixture.build(2, 3));
    fixture.forget_private_state();
    assert_restored(fixture, 3, 3);
}

/// A seed keyed before its compile is stored and restores.
fn keyed_seed(fixture: &Fixture<'_>) {
    assert_result(&fixture.build(0, 1).0, "miss");
    assert_stored_incremental(&fixture.build(1, 2));
    fixture.forget_private_state();
    assert_restored(fixture, 2, 2);
}

#[test]
fn an_adaptive_incremental_compile_is_stored_in_each_lane() {
    let root = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let deferred = Fixture::new(root.path(), cache.path(), "store-deferred", true);
    let keyed = Fixture::new(root.path(), cache.path(), "store-keyed", false);
    std::thread::scope(|scope| {
        let phases = [
            scope.spawn(|| deferred_seed_and_active_edit(&deferred)),
            scope.spawn(|| keyed_seed(&keyed)),
        ];
        for phase in phases {
            if let Err(panic) = phase.join() {
                std::panic::resume_unwind(panic);
            }
        }
    });
}
