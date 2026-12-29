use super::*;
use std::time::Duration;

const REGISTRY: &str = "/home/u/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f";

fn write(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn set_mtime(path: &Path, at: SystemTime) {
    filetime::set_file_mtime(path, filetime::FileTime::from_system_time(at)).unwrap();
}

/// Where a unit's files go, in either layout.
#[derive(Clone, Copy)]
pub(crate) enum Layout {
    Shared,
    PerUnit,
}

/// A unit of `package` with unit hash `hash` and fingerprint hash
/// `fingerprint`, built on the fingerprint hashes `deps`, whose dep-info
/// names `sources`. Returns its fingerprint directory.
fn unit(
    layout: Layout,
    profile: &Path,
    package: &str,
    hash: &str,
    fingerprint: u64,
    deps: &[u64],
    sources: &[String],
) -> PathBuf {
    let crate_name = package.replace('-', "_");
    let (fingerprint_dir, out) = match layout {
        Layout::Shared => (
            profile
                .join(".fingerprint")
                .join(format!("{package}-{hash}")),
            profile.join("deps"),
        ),
        Layout::PerUnit => {
            let dir = profile.join("build").join(package).join(hash);
            (dir.join("fingerprint"), dir.join("out"))
        }
    };
    let deps: Vec<String> = deps
        .iter()
        .map(|dep| format!("[1,\"dep\",false,{dep}]"))
        .collect();
    write(
        &fingerprint_dir.join(format!("lib-{crate_name}.json")),
        &format!(
            "{{\"rustc\":1,\"features\":\"[]\",\"deps\":[{}],\"local\":[]}}",
            deps.join(",")
        ),
    );
    write(
        &fingerprint_dir.join(format!("lib-{crate_name}")),
        &fingerprint_hex(fingerprint),
    );
    let rlib = out.join(format!("lib{crate_name}-{hash}.rlib"));
    write(&rlib, "rlib");
    write(
        &out.join(format!("{crate_name}-{hash}.d")),
        &format!("{}: {}\n", rlib.display(), sources.join(" ")),
    );
    fingerprint_dir
}

fn registry_source(package: &str, version: &str) -> String {
    format!("{REGISTRY}/{package}-{version}/src/lib.rs")
}

const LOCK: &str = r#"version = 4

[[package]]
name = "demo"
version = "0.1.0"
dependencies = ["itoa"]

[[package]]
name = "itoa"
version = "1.0.11"
source = "registry+https://github.com/rust-lang/crates.io-index"
"#;

/// A workspace whose lockfile names itoa 1.0.11, and a target holding units
/// of itoa 1.0.10 and 1.0.11 and of `demo` built on each. Returns the
/// workspace, the fingerprint directories of the old itoa and the demo built
/// on it, and those of the units that stay.
pub(crate) fn bumped_workspace(layout: Layout) -> (tempfile::TempDir, [PathBuf; 2], Vec<PathBuf>) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write(&root.join("Cargo.toml"), "[package]\nname = \"demo\"\n");
    write(&root.join("Cargo.lock"), LOCK);
    let lock_time = SystemTime::now() - Duration::from_secs(600);
    set_mtime(&root.join("Cargo.lock"), lock_time);
    let profile = root.join("target/debug");
    let old_itoa = unit(
        layout,
        &profile,
        "itoa",
        "b5ae4afc3f33b411",
        11,
        &[],
        &[registry_source("itoa", "1.0.10")],
    );
    let new_itoa = unit(
        layout,
        &profile,
        "itoa",
        "ccb7daa3428d6a0d",
        12,
        &[],
        &[registry_source("itoa", "1.0.11")],
    );
    let demo_source = root.join("src/lib.rs").display().to_string();
    let old_demo = unit(
        layout,
        &profile,
        "demo",
        "2f3010ede414d20b",
        21,
        &[11],
        std::slice::from_ref(&demo_source),
    );
    let new_demo = unit(
        layout,
        &profile,
        "demo",
        "7f1b377035c53bc0",
        22,
        &[12],
        &[demo_source],
    );
    for fingerprint in [&old_itoa, &old_demo] {
        for file in unit_prune::entries(fingerprint) {
            set_mtime(&file, lock_time - Duration::from_secs(600));
        }
    }
    (dir, [old_itoa, old_demo], vec![new_itoa, new_demo])
}

#[test]
fn a_bumped_version_and_what_was_built_on_it_go() {
    for layout in [Layout::Shared, Layout::PerUnit] {
        let cache = tempfile::tempdir().unwrap();
        let (dir, gone, stay) = bumped_workspace(layout);
        let target = dir.path().join("target");
        let preview = preview(&target, dir.path());
        assert_eq!(preview.units, 2);
        let pruned = prune(cache.path(), &target, dir.path());
        assert_eq!(pruned, preview, "the preview matches what goes");
        for fingerprint in &gone {
            assert!(!fingerprint.exists(), "{} stays", fingerprint.display());
        }
        for fingerprint in &stay {
            assert!(fingerprint.exists(), "{} went", fingerprint.display());
        }
        let deps = target.join("debug/deps");
        if let Layout::Shared = layout {
            assert!(!deps.join("libitoa-b5ae4afc3f33b411.rlib").exists());
            assert!(!deps.join("demo-2f3010ede414d20b.d").exists());
            assert!(deps.join("libitoa-ccb7daa3428d6a0d.rlib").exists());
        }
        assert_eq!(prune(cache.path(), &target, dir.path()).units, 0);
    }
}

#[test]
fn propagation_reaches_indirect_dependents_unless_interrupted() {
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path();
    let locked = locked_packages(LOCK).unwrap();
    let outputs = [Outputs::new()];
    // Visit b before a so b only becomes stale in the second round.
    let judged = [
        ("b", 3, vec![2], vec![]),
        ("a", 2, vec![1], vec![]),
        ("itoa", 1, vec![], vec![registry_source("itoa", "1.0.10")]),
    ]
    .map(|(name, fingerprint, deps, sources)| {
        let hash = fingerprint_hex(fingerprint);
        let path = unit(
            Layout::PerUnit,
            profile,
            name,
            &hash,
            fingerprint,
            &deps,
            &sources,
        );
        let dir = path.parent().unwrap().to_path_buf();
        (judge(Unit::PerUnit { dir }), 0)
    });
    assert_eq!(
        stale(&judged, &outputs, &locked, || Some(())),
        Some(vec![true, true, true])
    );

    // Allow indexing, version checks and one propagation round.
    let mut budget = (0..3 * judged.len()).map(|_| ());
    assert_eq!(stale(&judged, &outputs, &locked, || budget.next()), None);
}

#[test]
fn cancellation_stops_seeding_but_leaves_cleanup_alone() {
    use crate::invocation::process::{Cancellation, CancellationScope};

    let (dir, _, _) = bumped_workspace(Layout::PerUnit);
    let target = dir.path().join("target");
    let deadline = Instant::now() + Duration::from_secs(60);
    let cancelled = Cancellation::default();
    cancelled.cancel();
    let _scope = CancellationScope::enter(Some(cancelled));
    assert_eq!(unusable(&target.join("debug"), LOCK, deadline), None);
    assert_eq!(preview(&target, dir.path()).units, 2);
}

/// Another checkout's lockfile judges a profile without a build against it:
/// what it cannot use is named by package and unit hash, in either layout,
/// until the deadline passes.
#[test]
fn a_lockfile_names_the_units_it_cannot_use() {
    for layout in [Layout::Shared, Layout::PerUnit] {
        let (dir, _, _) = bumped_workspace(layout);
        let profile = dir.path().join("target/debug");
        let named = |pairs: &[(&str, &str)]| -> BTreeSet<(String, String)> {
            pairs
                .iter()
                .map(|(package, hash)| (package.to_string(), hash.to_string()))
                .collect()
        };
        let later = Instant::now() + Duration::from_secs(60);
        assert_eq!(
            unusable(&profile, LOCK, later),
            Some(named(&[
                ("demo", "2f3010ede414d20b"),
                ("itoa", "b5ae4afc3f33b411")
            ]))
        );
        let older = LOCK.replace("1.0.11", "1.0.10");
        assert_eq!(
            unusable(&profile, &older, later),
            Some(named(&[
                ("demo", "7f1b377035c53bc0"),
                ("itoa", "ccb7daa3428d6a0d")
            ]))
        );
        assert_eq!(
            unusable(&profile, "version = 4\n", later),
            Some(BTreeSet::new())
        );
        assert_eq!(unusable(&profile, LOCK, Instant::now()), None);
        assert_eq!(unusable(&profile, "", Instant::now()), None);
    }
}

#[test]
fn nothing_goes_before_a_build_against_the_current_lockfile() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    // A checkout rewrote the lockfile after the last build.
    set_mtime(
        &dir.path().join("Cargo.lock"),
        SystemTime::now() + Duration::from_secs(60),
    );
    let target = dir.path().join("target");
    assert_eq!(preview(&target, dir.path()), Pruned::default());
    assert_eq!(prune(cache.path(), &target, dir.path()), Pruned::default());
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

#[test]
fn a_target_directory_away_from_the_lockfile_is_left_alone() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    let shared = dir.path().join("shared-target");
    std::fs::rename(dir.path().join("target"), &shared).unwrap();
    assert_eq!(prune(cache.path(), &shared, dir.path()), Pruned::default());
    let moved: Vec<_> = gone
        .iter()
        .map(|fingerprint| {
            shared.join(fingerprint.strip_prefix(dir.path().join("target")).unwrap())
        })
        .collect();
    assert!(moved.iter().all(|fingerprint| fingerprint.exists()));
    // Another workspace's build recorded the target beside this lockfile.
    let other = tempfile::tempdir().unwrap();
    assert_eq!(own_lockfile(&dir.path().join("target"), other.path()), None);
}

#[test]
fn a_profile_building_the_standard_library_is_left_alone() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    let profile = dir.path().join("target/debug");
    unit(
        Layout::Shared,
        &profile,
        "core",
        "00000000000000aa",
        99,
        &[],
        &[],
    );
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()),
        Pruned::default()
    );
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

#[test]
fn a_busy_profile_keeps_every_unit() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    let _build = unit_prune::hold(&dir.path().join("target/debug")).unwrap();
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()),
        Pruned::default()
    );
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

/// Tested directly: on Linux the open lock files already make the target look
/// used by a program, so a busy target never gets as far as the locks.
#[test]
fn every_profile_is_held_or_none_is() {
    let dir = tempfile::tempdir().unwrap();
    let profiles = ["debug", "release"].map(|name| dir.path().join(name));
    for profile in &profiles {
        std::fs::create_dir(profile).unwrap();
    }
    let held = hold(&profiles).expect("no build holds a profile");
    for profile in &profiles {
        assert!(unit_prune::hold(profile).is_none());
    }
    drop(held);

    let build = unit_prune::hold(&profiles[1]).unwrap();
    assert!(hold(&profiles).is_none());
    assert!(unit_prune::hold(&profiles[0]).is_some(), "let go again");
    drop(build);
    assert!(hold(&profiles).is_some());
}

/// Unused-unit cleanup and pressure recovery take a moved access time for a
/// build's read.
#[test]
fn judging_units_does_not_count_as_a_build_using_them() {
    for layout in [Layout::Shared, Layout::PerUnit] {
        let cache = tempfile::tempdir().unwrap();
        let (dir, gone, stay) = bumped_workspace(layout);
        if !unit_prune::reads_visible(dir.path()) {
            return;
        }
        let target = dir.path().join("target");
        let armed = SystemTime::now() - Duration::from_secs(60);
        for file in stay.iter().flat_map(|unit| unit_prune::entries(unit)) {
            set_mtime(&file, armed - Duration::from_secs(60));
        }
        unit_prune::watch(cache.path(), &target, armed, armed);
        let since = unit_prune::unused_since(cache.path(), &target);
        assert!(since.is_some(), "armed, and no build since");

        assert_eq!(preview(&target, dir.path()).units, 2);
        assert_eq!(unit_prune::unused_since(cache.path(), &target), since);
        assert_eq!(prune(cache.path(), &target, dir.path()).units, 2);
        assert!(gone.iter().all(|fingerprint| !fingerprint.exists()));
        assert_eq!(unit_prune::unused_since(cache.path(), &target), since);

        // What a build read stays read.
        let read = unit_prune::entries(&stay[0]).remove(0);
        filetime::set_file_atime(&read, filetime::FileTime::now()).unwrap();
        prune(cache.path(), &target, dir.path());
        assert_eq!(unit_prune::unused_since(cache.path(), &target), None);
    }
}

#[test]
fn a_preview_leaves_a_busy_profile_unread() {
    let (dir, _, _) = bumped_workspace(Layout::Shared);
    let target = dir.path().join("target");
    let build = unit_prune::hold(&target.join("debug")).unwrap();
    assert_eq!(preview(&target, dir.path()), Pruned::default());
    drop(build);
    assert_eq!(preview(&target, dir.path()).units, 2);
}

#[test]
fn a_version_comes_only_from_a_registry_source_of_the_same_package() {
    let version = |path: &str, package| registry_source_version(Path::new(path), package);
    assert_eq!(
        version(&registry_source("itoa", "1.0.11"), "itoa").as_deref(),
        Some("1.0.11")
    );
    assert_eq!(
        version(&registry_source("proc-macro2", "1.0.86"), "proc-macro2").as_deref(),
        Some("1.0.86")
    );
    assert_eq!(
        version(
            &registry_source("wasm-bindgen-shared", "0.2.93"),
            "wasm-bindgen"
        )
        .as_deref(),
        None,
        "a longer name is another package"
    );
    assert_eq!(
        version(
            &registry_source("windows-sys", "0.59.0-rc.1"),
            "windows-sys"
        )
        .as_deref(),
        Some("0.59.0-rc.1")
    );
    assert_eq!(version("/src/itoa-1.0.11/src/lib.rs", "itoa"), None);
    assert_eq!(
        version(
            "/h/.cargo/registry/cache/index/itoa-1.0.11/src/lib.rs",
            "itoa"
        ),
        None
    );
    assert_eq!(
        version("/h/.cargo/vendor/src/index/itoa-1.0.11/lib.rs", "itoa"),
        None
    );
    assert_eq!(
        version("/home/u/.cargo/git/checkouts/itoa-1/abc/src/lib.rs", "itoa"),
        None
    );
}

#[test]
fn two_versions_of_one_package_in_a_dep_info_give_none() {
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("debug");
    unit(
        Layout::PerUnit,
        &profile,
        "itoa",
        "b5ae4afc3f33b411",
        1,
        &[],
        &[
            registry_source("itoa", "1.0.10"),
            registry_source("itoa", "1.0.11"),
        ],
    );
    let units = unit_prune::units(&profile);
    assert_eq!(registry_version(&units[0], &Outputs::new(), "itoa"), None);
}

#[test]
fn fingerprint_hashes_are_written_least_significant_byte_first() {
    // Read off a Cargo 1.99 target: a dependency entry's hash and the file
    // the dependency's fingerprint directory holds.
    assert_eq!(
        fingerprint_hex(9_472_918_968_482_734_293),
        "d52079b69c917683"
    );
}

#[test]
fn a_lockfile_with_no_packages_judges_nothing() {
    assert_eq!(locked_packages("version = 4\n"), None);
    assert_eq!(locked_packages("not toml ["), None);
    assert!(
        locked_packages(LOCK)
            .unwrap()
            .contains(&("itoa".to_owned(), "1.0.11".to_owned()))
    );
}

#[test]
fn a_crate_from_another_lockfile_keeps_every_unit() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    let profile = dir.path().join("target/debug");
    let tool = dir
        .path()
        .join("tools/gen/src/main.rs")
        .display()
        .to_string();
    unit(
        Layout::Shared,
        &profile,
        "gen",
        "00000000000000bb",
        98,
        &[],
        &[tool],
    );
    assert_eq!(
        preview(&dir.path().join("target"), dir.path()),
        Pruned::default()
    );
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()),
        Pruned::default()
    );
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

#[test]
fn a_dropped_dependency_goes_with_its_build_script_run() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, _, _) = bumped_workspace(Layout::PerUnit);
    let profile = dir.path().join("target/debug");
    // `libc` is no longer a dependency: its compiled build script names a
    // registry source, and the script's run has no dep-info of its own.
    let script = unit(
        Layout::PerUnit,
        &profile,
        "libc",
        "00000000000000c1",
        31,
        &[],
        &[format!("{REGISTRY}/libc-0.2.150/build.rs")],
    );
    let run = profile.join("build/libc/00000000000000c2/fingerprint");
    write(
        &run.join("run-build-script-build-script-build.json"),
        "{\"rustc\":1,\"deps\":[[1,\"build_script_build\",false,31]],\"local\":[]}",
    );
    write(
        &run.join("run-build-script-build-script-build"),
        &fingerprint_hex(32),
    );
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()).units,
        4
    );
    assert!(!script.exists() && !run.exists());
}

#[test]
fn a_failed_build_since_the_lockfile_changed_removes_nothing() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, stay) = bumped_workspace(Layout::Shared);
    let lockfile = dir.path().join("Cargo.lock");
    set_mtime(&lockfile, SystemTime::now() - Duration::from_secs(60));
    for fingerprint in gone.iter().chain(&stay) {
        for file in unit_prune::entries(fingerprint) {
            set_mtime(&file, SystemTime::now() - Duration::from_secs(1200));
        }
    }
    // Cargo writes this as a compile starts, and the hash file only once it
    // succeeds.
    write(&stay[1].join("invoked.timestamp"), "");
    let target = dir.path().join("target");
    assert_eq!(prune(cache.path(), &target, dir.path()), Pruned::default());
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

#[test]
fn a_fingerprint_directory_goes_only_when_every_target_in_it_is_outdated() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    // A second target in the old demo directory, built on the current itoa.
    write(
        &gone[1].join("bin-demo.json"),
        "{\"rustc\":1,\"deps\":[[1,\"itoa\",false,12]],\"local\":[]}",
    );
    write(&gone[1].join("bin-demo"), &fingerprint_hex(23));
    let target = dir.path().join("target");
    assert_eq!(prune(cache.path(), &target, dir.path()).units, 1);
    assert!(!gone[0].exists() && gone[1].exists());
}

#[test]
fn a_build_at_the_lockfile_s_own_moment_does_not_count_as_after_it() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, stay) = bumped_workspace(Layout::Shared);
    let lock_time = std::fs::metadata(dir.path().join("Cargo.lock"))
        .unwrap()
        .modified()
        .unwrap();
    for fingerprint in &stay {
        for file in unit_prune::entries(fingerprint) {
            set_mtime(&file, lock_time);
        }
    }
    let target = dir.path().join("target");
    assert_eq!(prune(cache.path(), &target, dir.path()), Pruned::default());
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

#[test]
fn a_malformed_hash_file_is_no_evidence_of_a_build() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, stay) = bumped_workspace(Layout::Shared);
    let past = SystemTime::now() - Duration::from_secs(1200);
    for fingerprint in &stay {
        for file in unit_prune::entries(fingerprint) {
            set_mtime(&file, past);
        }
    }
    // Sixteen characters, not hex; and hex, not sixteen characters.
    write(&stay[0].join("lib-itoa"), "zzzzzzzzzzzzzzzz");
    write(&stay[1].join("lib-demo"), "0123abcd");
    let target = dir.path().join("target");
    assert_eq!(prune(cache.path(), &target, dir.path()), Pruned::default());
    assert!(gone.iter().all(|fingerprint| fingerprint.exists()));
}

#[test]
fn what_was_built_on_an_outdated_unit_goes_however_deep() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    let profile = dir.path().join("target/debug");
    // demo's old unit is built on the old itoa; app on demo; cli on app.
    let source = dir.path().join("src/main.rs").display().to_string();
    let app = unit(
        Layout::Shared,
        &profile,
        "demo",
        "00000000000000a1",
        41,
        &[21],
        std::slice::from_ref(&source),
    );
    let cli = unit(
        Layout::Shared,
        &profile,
        "demo",
        "00000000000000a2",
        42,
        &[41],
        &[source],
    );
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()).units,
        4
    );
    assert!(!gone[1].exists() && !app.exists() && !cli.exists());
}

#[test]
fn a_fingerprint_directory_with_no_target_is_never_outdated() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, _, _) = bumped_workspace(Layout::Shared);
    // A compile that never finished leaves only Cargo's timestamp.
    let empty = dir
        .path()
        .join("target/debug/.fingerprint/demo-00000000000000e1");
    write(&empty.join("invoked.timestamp"), "");
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()).units,
        2
    );
    assert!(empty.exists());
}

#[test]
fn only_dep_info_files_name_a_unit_s_version() {
    let cache = tempfile::tempdir().unwrap();
    let (dir, gone, _) = bumped_workspace(Layout::Shared);
    // A build script's stdout beside the old unit names another version.
    write(
        &dir.path()
            .join("target/debug/build/itoa-b5ae4afc3f33b411/output"),
        &format!("cargo:rerun-if-changed={REGISTRY}/itoa-1.0.11/build.rs\n"),
    );
    assert_eq!(
        prune(cache.path(), &dir.path().join("target"), dir.path()).units,
        2
    );
    assert!(gone.iter().all(|fingerprint| !fingerprint.exists()));
}

/// A profile may link `build/`, `deps/` or `.fingerprint/` to a directory
/// other targets build into. This target's locks do not cover it.
#[cfg(unix)]
#[test]
fn a_profile_linked_to_a_shared_directory_keeps_every_unit() {
    for (layout, linked) in [
        (Layout::PerUnit, "build"),
        (Layout::Shared, ".fingerprint"),
        (Layout::Shared, "deps"),
    ] {
        let cache = tempfile::tempdir().unwrap();
        let (dir, old, _) = bumped_workspace(layout);
        let target = dir.path().join("target");
        let shared = dir.path().join("shared");
        std::fs::rename(target.join("debug").join(linked), &shared).unwrap();
        std::os::unix::fs::symlink(&shared, target.join("debug").join(linked)).unwrap();
        assert_eq!(preview(&target, dir.path()), Pruned::default(), "{linked}");
        assert_eq!(
            prune(cache.path(), &target, dir.path()),
            Pruned::default(),
            "{linked}"
        );
        for fingerprint in &old {
            assert!(fingerprint.exists(), "{linked}: {}", fingerprint.display());
        }
    }
}
