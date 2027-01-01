//! Every managed incremental compile is stored: a deferred seed, a seed keyed
//! before its compile and an active edit, whatever they produce. The unit
//! keeps its private state.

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
    /// Cargo's `build.build-dir`: the package's own `target`, or a
    /// directory outside the checkout.
    build_dir: PathBuf,
    /// Source the library starts with, before the edited function.
    prelude: &'static str,
    /// The Cargo command that compiles the library.
    command: &'static [&'static str],
    /// How the fingerprint of the unit under test starts.
    fingerprint: &'static str,
    /// Whether the compiler may take the lane that maps only the checkout.
    portable: bool,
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
            build_dir: project.join("target"),
            project,
            cache,
            deferred,
            prelude: "",
            command: &["check"],
            fingerprint: "lib-",
            portable: false,
        }
    }

    /// Build the library on the portable lane, as a default setup does.
    fn portable_build(mut self) -> Self {
        self.command = &["build"];
        self.portable = true;
        self
    }

    /// Link the library as a test harness instead.
    fn test_harness(mut self) -> Self {
        self.command = &["test", "--no-run"];
        self.fingerprint = "test-lib-";
        self
    }

    /// Build the library as `target`, a line of its `[lib]` table.
    fn with_target(self, target: &str) -> Self {
        let manifest = self.project.join("Cargo.toml");
        let package = fs::read_to_string(&manifest).unwrap();
        fs::write(manifest, format!("{package}\n[lib]\n{target}\n")).unwrap();
        self
    }

    /// The package with a build script that generates a source file into
    /// `OUT_DIR`, which the library includes, and its build directory
    /// outside the checkout, as `build.build-dir` puts it.
    fn with_generated_source_outside(mut self, root: &Path) -> Self {
        self.build_dir = root.join(format!("{}-build", self.package));
        // Run once: an edit of the library does not rerun it.
        fs::write(
            self.project.join("build.rs"),
            "fn main() {\n    println!(\"cargo:rerun-if-changed=build.rs\");\n    let generated = std::path::Path::new(&std::env::var(\"OUT_DIR\").unwrap()).join(\"generated.rs\");\n    std::fs::write(generated, \"pub fn generated() -> u64 { 7 }\\n\").unwrap();\n}\n",
        )
        .unwrap();
        self.prelude = "include!(concat!(env!(\"OUT_DIR\"), \"/generated.rs\"));\n";
        self
    }

    /// The package with a build script whose library keeps its `OUT_DIR`
    /// as a value, which no path remap reaches, and its build directory
    /// outside the checkout.
    fn with_baked_out_dir_outside(mut self, root: &Path) -> Self {
        self = self.with_generated_source_outside(root);
        self.prelude = "pub const OUT_DIR: &str = env!(\"OUT_DIR\");\n";
        self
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
    /// an edit has, and the library's Cargo fingerprint is cleared so it runs
    /// the compiler for every variant; a build script's stays.
    fn build(&self, tick: i64, answer: u64) -> (Value, String) {
        self.build_with_temp(None, tick, answer)
    }

    /// [`Self::build`] with `temp` as the system's temporary folder.
    fn build_with_temp(&self, temp: Option<&Path>, tick: i64, answer: u64) -> (Value, String) {
        let source = self.project.join("src/lib.rs");
        fs::write(
            &source,
            if self.package == "store-macro" {
                format!(
                    "extern crate proc_macro;\n#[proc_macro]\npub fn answer(_: proc_macro::TokenStream) -> proc_macro::TokenStream {{ \"{answer}\".parse().unwrap() }}\n"
                )
            } else {
                format!(
                    "{}pub const fn answer() -> u64 {{ {answer} }}\n",
                    self.prelude
                )
            },
        )
        .unwrap();
        let mtime = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            - 3_600
            + tick;
        filetime::set_file_mtime(&source, filetime::FileTime::from_unix_time(mtime, 0)).unwrap();
        let library = |dir: &Path| {
            fs::read_dir(dir).unwrap().any(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(self.fingerprint)
            })
        };
        for fingerprint in common::cargo_fingerprints(&self.build_dir.join("debug"), self.package)
            .filter(|dir| library(dir))
        {
            fs::remove_dir_all(fingerprint).unwrap();
        }
        let before = self.events().len();
        let mut command = hermetic_command(
            "cargo",
            self.cache,
            Some(&self.project.join("missing-kache.toml")),
        );
        if let Some(temp) = temp {
            fs::create_dir_all(temp).unwrap();
            command.envs(["TMPDIR", "TMP", "TEMP"].map(|name| (name, temp)));
        }
        if self.portable {
            command.env_remove("RUSTC_BOOTSTRAP");
        } else {
            // Keep the compiler on its target-local path even on nightly.
            command.env("RUSTC_BOOTSTRAP", "-1");
        }
        let output = command
            .args(self.command)
            .args(["--offline", "--quiet", "--lib"])
            .current_dir(&self.project)
            .env("RUSTC_WRAPPER", kache_binary())
            .env("CARGO_TARGET_DIR", self.target())
            // A configured `build.build-dir` would move the policy state.
            .env("CARGO_BUILD_BUILD_DIR", &self.build_dir)
            .env("CARGO_INCREMENTAL", "1")
            .env("KACHE_ADAPTIVE_INCREMENTAL", "1")
            .env("KACHE_BASE_DIR", &self.project)
            .env(
                "KACHE_DEFERRED_DISCOVERY",
                if self.deferred { "1" } else { "0" },
            )
            .env("KACHE_CACHE_EXECUTABLES", "1")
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
        fs::remove_dir_all(self.build_dir.join("debug/incremental.kache-auto")).unwrap();
    }

    /// When each object in the unit's private incremental sessions was
    /// written. A session takes over an unchanged object as it is.
    fn session_objects(&self) -> Vec<std::time::SystemTime> {
        fn walk(dir: &Path, found: &mut Vec<std::time::SystemTime>) {
            for entry in fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    walk(&entry.path(), found);
                } else if entry.path().extension().is_some_and(|ext| ext == "o") {
                    found.push(entry.metadata().unwrap().modified().unwrap());
                }
            }
        }
        let mut found = Vec::new();
        walk(
            &self.build_dir.join("debug/incremental.kache-auto"),
            &mut found,
        );
        found
    }

    /// The stored file of the entry `event` names with this extension.
    fn stored(&self, event: &Value, extension: &str) -> Vec<u8> {
        let store = self.cache.join("store");
        let key = event["cache_key"].as_str().expect("a keyed event");
        let meta: Value =
            serde_json::from_slice(&fs::read(store.join(key).join("meta.json")).unwrap()).unwrap();
        let hash = meta["files"]
            .as_array()
            .unwrap()
            .iter()
            .find(|file| {
                file["name"]
                    .as_str()
                    .is_some_and(|name| name.ends_with(extension))
            })
            .and_then(|file| file["hash"].as_str())
            .unwrap_or_else(|| panic!("no stored {extension}: {meta:#}"));
        fs::read(store.join("blobs").join(&hash[..2]).join(hash)).unwrap()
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

/// The deferred seed and the active edit after it both restore once private
/// state has been removed.
fn deferred_seed(fixture: &Fixture<'_>) {
    assert_result(&fixture.build(0, 1).0, "miss");
    assert_stored_incremental(&fixture.build(1, 2));
    assert_stored_incremental(&fixture.build(2, 3));
    fixture.forget_private_state();
    assert_restored(fixture, 3, 2);
    assert_restored(fixture, 4, 3);

    // A second checkout must see variant 2, even after the later edit to 3.
    let other = tempfile::tempdir().unwrap();
    let receiver = Fixture::new(other.path(), fixture.cache, fixture.package, true);
    assert_restored(&receiver, 4, 2);
    let metadata = common::cargo_unit_outputs(&receiver.build_dir.join("debug"))
        .find(|path| path.extension().is_some_and(|ext| ext == "rmeta"))
        .expect("restored library metadata");
    fs::write(
        receiver.project.join("consumer.rs"),
        "extern crate store_deferred; const _: () = assert!(store_deferred::answer() == 2);",
    )
    .unwrap();
    let output = std::process::Command::new("rustc")
        .current_dir(&receiver.project)
        .args(["--crate-type=lib", "--emit=metadata", "--extern"])
        .arg(format!("store_deferred={}", metadata.display()))
        .arg("consumer.rs")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A generated source under a build directory outside the checkout reaches
/// the stored metadata only through Kache's remap: the stored copy names no
/// build directory, so every checkout that restores it holds the same bytes.
fn generated_source_outside_the_checkout(fixture: &Fixture<'_>) {
    assert_result(&fixture.build(0, 1).0, "miss");
    let stored = fixture.build(1, 2);
    assert_stored_incremental(&stored);
    let metadata = fixture.stored(&stored.0, ".rmeta");
    // macOS spells a temporary directory under `/private` once resolved.
    let canonical = fs::canonicalize(&fixture.build_dir).unwrap();
    let canonical = canonical.to_str().unwrap();
    let canonical = canonical.strip_prefix(r"\\?\").unwrap_or(canonical);
    let build_dir = fixture.build_dir.to_str().unwrap();
    for spelling in [build_dir, canonical]
        .into_iter()
        .flat_map(|path| [path.to_owned(), path.replace('\\', "/")])
    {
        assert!(
            memchr::memmem::find(&metadata, spelling.as_bytes()).is_none(),
            "the stored metadata names the build directory {spelling}"
        );
    }
    fixture.forget_private_state();
    assert_restored(fixture, 2, 2);
}

/// Metadata that still names the build directory, here through a constant no
/// remap rewrites, is compiled incrementally but not stored.
fn baked_build_dir_is_not_stored(fixture: &Fixture<'_>) {
    assert_result(&fixture.build(0, 1).0, "miss");
    let (event, log) = fixture.build(1, 2);
    assert_result(&event, "skipped");
    let reason = event["skip_reason"].as_str().unwrap_or_default();
    assert!(
        reason.contains("names the build directory"),
        "event: {event:#}"
    );
    assert!(
        log.contains("incremental.kache-auto"),
        "not compiled incrementally:\n{log}"
    );
}

/// A seed keyed before its compile is stored and restores.
fn keyed_seed(fixture: &Fixture<'_>) {
    assert_result(&fixture.build(0, 1).0, "miss");
    assert_stored_incremental(&fixture.build(1, 2));
    fixture.forget_private_state();
    assert_restored(fixture, 2, 2);
}

/// A library built on the portable lane is stored from the seed and from the
/// edit after it.
#[test]
fn a_portable_library_is_published_from_the_seed_and_the_next_edit() {
    let root = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let fixture = &Fixture::new(root.path(), cache.path(), "store-library", true).portable_build();
    assert_result(&fixture.build(0, 1).0, "miss");
    let seed = fixture.build(1, 2);
    assert_stored_incremental(&seed);
    // Another checkout maps its own cwd and the same registry and toolchain.
    for rule in ["remap-cwd-prefix", "=/kache/.cargo"] {
        assert!(seed.1.contains(rule), "no {rule}: {}", seed.1);
    }
    assert_eq!(seed.0["incremental_seed_attempt"], "no-donor");
    assert_stored_incremental(&fixture.build(2, 3));

    // The event of a stored compile still tells where its state came from.
    let other = tempfile::tempdir().unwrap();
    let receiver = Fixture::new(other.path(), cache.path(), "store-library", true).portable_build();
    assert_restored(&receiver, 4, 3);
    // An edit another checkout already compiled is restored, not compiled
    // again from an imported seed.
    assert_restored(&receiver, 5, 2);
    let seeded = receiver.build(6, 4);
    assert_stored_incremental(&seeded);
    assert_eq!(seeded.0["incremental_seed_attempt"], "imported");

    fixture.forget_private_state();
    assert_restored(fixture, 3, 3);
}

/// Runs often give every build a temporary folder of its own. A unit that
/// keeps Kache's own remap, here for a source generated outside the checkout,
/// keeps its incremental state through that: rustc discards it whole when a
/// remap option differs from the previous session's. Its output is stored,
/// names nothing of this checkout and restores in another one.
#[test]
fn a_new_temporary_folder_costs_neither_the_state_nor_the_stored_output() {
    let root = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let checkout = |root: &Path| {
        let mut fixture = Fixture::new(root, cache.path(), "store-outside", true)
            .with_generated_source_outside(root)
            .portable_build();
        // A module no edit touches, so its object can be taken over.
        fixture.prelude = "include!(concat!(env!(\"OUT_DIR\"), \"/generated.rs\"));\npub mod kept { pub fn kept(v: &[u32]) -> String { format!(\"{v:?}\") } }\n";
        fixture
    };
    let fixture = checkout(root.path());
    let build = |temp: &str, tick, answer| {
        // Newer Cargo versions delete a stale unit's outputs before rustc runs.
        for output in common::cargo_unit_outputs(&fixture.build_dir.join("debug")) {
            if output.extension().is_some_and(|extension| extension == "d") {
                fs::remove_file(output).unwrap();
            }
        }
        fixture.build_with_temp(Some(&root.path().join(temp)), tick, answer)
    };
    assert_result(&build("temp-a", 0, 1).0, "miss");
    assert_stored_incremental(&build("temp-a", 1, 2));
    let before = fixture.session_objects().into_iter().max().unwrap();
    let stored = build("temp-b", 2, 3);
    assert_stored_incremental(&stored);
    assert!(
        fixture.session_objects().iter().any(|at| *at <= before),
        "no object was taken over from the previous session:\n{}",
        stored.1
    );

    let folder = root.path().file_name().unwrap().to_str().unwrap();
    for extension in [".rmeta", ".rlib"] {
        assert!(
            memchr::memmem::find(&fixture.stored(&stored.0, extension), folder.as_bytes())
                .is_none(),
            "the stored {extension} names this checkout"
        );
    }
    assert_restored(&checkout(other.path()), 3, 3);
}

/// Tests and dynamic libraries are stored from both lanes too.
#[test]
fn linked_outputs_are_published_from_the_seed_and_the_next_edit() {
    let root = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let fixture = |package| Fixture::new(root.path(), cache.path(), package, true).portable_build();
    for fixture in [
        fixture("store-harness").test_harness(),
        fixture("store-cdylib").with_target("crate-type = [\"cdylib\"]"),
        fixture("store-macro").with_target("proc-macro = true"),
    ] {
        assert_result(&fixture.build(0, 1).0, "miss");
        assert_stored_incremental(&fixture.build(1, 2));
        assert_stored_incremental(&fixture.build(2, 3));
        fixture.forget_private_state();
        assert_restored(&fixture, 3, 3);
    }
}

#[test]
fn target_local_checks_publish_clean_metadata_from_each_lane() {
    let root = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), cache.path());
    let deferred = Fixture::new(root.path(), cache.path(), "store-deferred", true);
    let keyed = Fixture::new(root.path(), cache.path(), "store-keyed", false);
    let generated = Fixture::new(root.path(), cache.path(), "store-generated", true)
        .with_generated_source_outside(root.path());
    let baked = Fixture::new(root.path(), cache.path(), "store-baked", true)
        .with_baked_out_dir_outside(root.path());
    std::thread::scope(|scope| {
        let phases = [
            scope.spawn(|| deferred_seed(&deferred)),
            scope.spawn(|| keyed_seed(&keyed)),
            scope.spawn(|| generated_source_outside_the_checkout(&generated)),
            scope.spawn(|| baked_build_dir_is_not_stored(&baked)),
        ];
        for phase in phases {
            if let Err(panic) = phase.join() {
                std::panic::resume_unwind(panic);
            }
        }
    });
}
