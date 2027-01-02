mod hit;
mod rustc_hit;

use super::*;
use crate::cache_key::FileHasher;
use crate::transport::{ListenerOptions, socket_name};
use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[test]
fn only_target_local_remapped_checks_can_publish_a_seed() {
    let metadata = [String::from("metadata")];
    assert!(can_publish_seed(false, false, &metadata));
    assert!(!can_publish_seed(true, false, &metadata));
    assert!(!can_publish_seed(false, true, &metadata));

    let eligible = |outputs: &[&str]| {
        let emit = outputs.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        can_publish_seed(false, false, &emit)
    };
    assert!(eligible(&["dep-info", "metadata"]));
    assert!(!eligible(&[]));
    assert!(!eligible(&["dep-info"]));
    assert!(!eligible(&["metadata", "link"]));
    assert!(!eligible(&["obj", "metadata"]));
}

#[test]
fn a_leftover_read_error_stops_rustc_without_fallback() {
    let stopped =
        anyhow::anyhow!("leftover reader").context(crate::build_script::leftovers::CompileStopped);
    assert_eq!(leftover_reader_exit(&stopped), Some(1));
    assert_eq!(leftover_reader_exit(&anyhow::anyhow!("other error")), None);
}

struct TestEnvGuard {
    key: &'static str,
    previous: Option<OsString>,
}

impl TestEnvGuard {
    fn set(key: &'static str, value: &str) -> Self {
        let previous = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, previous }
    }

    fn remove(key: &'static str) -> Self {
        let previous = std::env::var_os(key);
        unsafe {
            std::env::remove_var(key);
        }
        Self { key, previous }
    }
}

impl Drop for TestEnvGuard {
    fn drop(&mut self) {
        unsafe {
            match &self.previous {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

fn s(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| (*arg).to_string()).collect()
}

fn rustc_args(args: &[&str]) -> RustcArgs {
    RustcCompiler::new().parse(&s(args)).unwrap()
}

#[cfg(unix)]
#[test]
fn build_script_store_inputs_are_frozen_before_another_install_replaces_them() {
    let dir = tempfile::tempdir().unwrap();
    let unit = dir.path().join("debug/build/pkg-1");
    std::fs::create_dir_all(&unit).unwrap();
    let executable = unit.join("build_script_build-1");
    kache_fs::testutil::write_executable(&executable, "#!/bin/sh\necho real\n");
    let outputs = ArtifactSet::new(vec![crate::compiler::Artifact {
        path: executable.clone(),
        store_name: "build_script_build-1".into(),
        kind: ArtifactKind::Executable,
        required: true,
    }]);
    let prepared = prepare_rustc_store_files_for(
        &outputs,
        None,
        dir.path(),
        None,
        &[],
        &crate::invocation::InvocationEnv::capture(),
        dir.path(),
        true,
    )
    .unwrap();
    assert_ne!(prepared.files[0].0, executable);
    crate::build_script::install(&executable).unwrap();
    assert_eq!(
        std::fs::read(&prepared.files[0].0).unwrap(),
        b"#!/bin/sh\necho real\n"
    );
    let error = prepare_rustc_store_files_for(
        &outputs,
        None,
        dir.path(),
        None,
        &[],
        &crate::invocation::InvocationEnv::capture(),
        dir.path(),
        true,
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("refusing to cache"));
    let ordinary = prepare_rustc_store_files_for(
        &outputs,
        None,
        dir.path(),
        None,
        &[],
        &crate::invocation::InvocationEnv::capture(),
        dir.path(),
        false,
    )
    .unwrap();
    assert_eq!(ordinary.files[0].0, executable);
}

/// The rule that keeps a prediction from ever being an authority.
///
/// Reached only once both lookups have missed, so it is not asking "did we
/// find it" — a hit has already returned. It asks whether this key is
/// still a guess, and a guess may not claim or store.
#[test]
fn a_predicted_key_owes_a_rederivation_until_it_has_had_one() {
    assert!(
        owes_rederivation(true, false),
        "a key that came from a record and matched nothing is still a guess"
    );
    assert!(
        !owes_rederivation(true, true),
        "one re-derivation is enough; a second would be the same pre-pass"
    );
    assert!(
        !owes_rederivation(false, false),
        "a key that was never predicted is already the discovered one"
    );
    assert!(!owes_rederivation(false, true));
}

/// Once both lookups missed and no incremental lane took the miss, a key
/// taken before the compile is kept only where the compile cannot run first:
/// a guess on a linking unit, which is re-derived through the pre-pass, and
/// the discovered key of a unit that never keyed first for a lane.
#[test]
fn a_miss_no_lane_took_compiles_before_its_key_unless_that_key_must_stay() {
    // (deferral allowed, stop on hit allowed, owes a re-derivation, keyed first)
    let cases = [
        // A guess re-derives from the running compile, which can stop.
        ((true, true, true, false), Some(true)),
        ((true, true, true, true), Some(true)),
        // A linking compile cannot stop, so a guess takes the pre-pass first.
        ((true, false, true, false), None),
        ((true, false, true, true), None),
        // The lane a unit keyed first for declined: compile first, linking
        // or not.
        ((true, true, false, true), Some(true)),
        ((true, false, false, true), Some(false)),
        // Any other discovered key is the one the compile runs under.
        ((true, true, false, false), None),
        ((true, false, false, false), None),
    ];
    for ((deferral, stop, owes, keyed_first), expected) in cases {
        assert_eq!(
            compile_before_key_after_miss(deferral, stop, owes, keyed_first),
            expected,
            "deferral {deferral}, stop on hit {stop}, owes {owes}, keyed first {keyed_first}"
        );
        assert_eq!(
            compile_before_key_after_miss(false, stop, owes, keyed_first),
            None,
            "nothing compiles before its key where deferral is off"
        );
    }
}

#[test]
fn only_a_fresh_closure_is_worth_recording() {
    assert!(
        should_record_closure(false, false),
        "a closure discovered by the pre-pass is what the record is for"
    );
    assert!(
        !should_record_closure(true, false),
        "a closure that CAME from the record is already in it; rewriting \
             it would be a database write per compile for nothing"
    );
    assert!(
        should_record_closure(true, true),
        "a re-derivation is what repairs a stale row"
    );
    assert!(should_record_closure(false, true));
}

/// Recording is opt-in and needs somewhere to record.
#[test]
fn input_predictions_record_only_when_enabled_and_backed_by_a_store() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let args = rustc_args(&["rustc", "src/lib.rs", "--crate-name", "demo"]);
    let closure = crate::cache_key::DepInfo {
        source_files: vec![std::path::PathBuf::from("src/lib.rs")],
        env_deps: Vec::new(),
    };
    let key = crate::cache_key::KeyOutputs {
        dep_info: Some(closure.clone()),
        ..Default::default()
    };
    let identity = crate::cache_key::rustc_prediction_identity(&args)
        .expect("an invocation with a crate root has an identity");
    let recorded = |store: &Store| store.file_hasher().input_prediction(&identity).is_some();

    // Off by default, which is the state every user is in today.
    assert!(!config.input_predictions);
    record_input_prediction(&config, Some(&store), &args, true, &key);
    assert!(
        !recorded(&store),
        "the feature is off; nothing may be written"
    );

    // On, but with no store to record into: the daemon's store-free path.
    config.input_predictions = true;
    record_input_prediction(&config, None, &args, true, &key);
    assert!(!recorded(&store));

    // On, with a store, and a closure to record.
    record_input_prediction(&config, Some(&store), &args, true, &key);
    assert!(
        recorded(&store),
        "an enabled build with a store must remember what it discovered"
    );
    let record = store.file_hasher().input_prediction(&identity).unwrap();
    assert_eq!(record.sources, closure.source_files);

    // And with no closure there is nothing to record: an invocation that
    // never ran a pre-pass must not write an empty closure over a good one.
    record_input_prediction(
        &config,
        Some(&store),
        &args,
        true,
        &crate::cache_key::KeyOutputs::default(),
    );
    assert_eq!(
        store
            .file_hasher()
            .input_prediction(&identity)
            .unwrap()
            .sources,
        closure.source_files,
        "a recording with no closure must leave the existing one alone"
    );
}

/// A registry unit whose closure reads its own OUT_DIR cannot have the
/// shared row, so it gets the relocated one; without such a source it
/// gets the shared row.
#[test]
fn a_registry_unit_reading_its_out_dir_records_a_relocated_row() {
    if std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipped: no rustc");
        return;
    }
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.input_predictions = true;
    let store = Store::open(&config).unwrap();
    let package = dir.path().join("home/registry/src/index-1/kt-1.0.0");
    std::fs::create_dir_all(package.join("src")).unwrap();
    let target = dir.path().join("a/target");
    let out = target.join("debug/build/kt-1/out");
    std::fs::create_dir_all(&out).unwrap();
    std::fs::write(out.join("gen.rs"), "pub fn g() {}\n").unwrap();
    let _manifest =
        crate::config::tests::set_env_for_test("CARGO_MANIFEST_DIR", Some(package.as_os_str()));
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", Some(out.as_os_str()));
    let lib = package.join("src/lib.rs");
    let args = rustc_args(&[
        "rustc",
        "--crate-name",
        "kt",
        lib.to_str().unwrap(),
        "--out-dir",
        target.join("debug/deps").to_str().unwrap(),
    ]);
    let shared = crate::cache_key::rustc_shared_prediction_identity(&args)
        .expect("a registry unit with an absolute target has a shared identity");
    let reads_out_dir = crate::cache_key::DepInfo {
        source_files: vec![lib.clone(), out.join("gen.rs")],
        env_deps: Vec::new(),
    };
    let (relocatable, _) =
        crate::cache_key::relocatable_record(&args, &reads_out_dir, Some("tree")).unwrap();

    let key = |dep_info, tree: &str| crate::cache_key::KeyOutputs {
        dep_info: Some(dep_info),
        tree_guard: Some(crate::cache_key::TreeGuard::stamping(tree, &out)),
        ..Default::default()
    };
    record_input_prediction(
        &config,
        Some(&store),
        &args,
        true,
        &key(reads_out_dir, "tree"),
    );
    let hasher = store.file_hasher();
    assert!(hasher.input_prediction(&shared).is_none());
    let record = hasher.portable_prediction(&relocatable).unwrap();
    assert_eq!(record.tree, "tree");

    let package_only = crate::cache_key::DepInfo {
        source_files: vec![lib],
        env_deps: Vec::new(),
    };
    record_input_prediction(
        &config,
        Some(&store),
        &args,
        true,
        &key(package_only.clone(), "tree-2"),
    );
    assert_eq!(
        hasher.input_prediction(&shared).unwrap().sources,
        package_only.source_files
    );
}

/// A workspace unit's rows in this checkout, the local one and the shared
/// one, carry the workspace guard only while it covers the closure: a macro
/// could list the directory of a file the guard does not see.
#[test]
fn a_workspace_units_rows_carry_the_guard_only_while_it_covers_the_closure() {
    if std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipped: no rustc");
        return;
    }
    let mut lock = crate::test_support::process_state_test_lock();
    let base = lock.enter();
    let mut config = test_config(base.join("cache"));
    config.input_predictions = true;
    let store = Store::open(&config).unwrap();
    let root = base.join("w");
    std::fs::create_dir_all(root.join("kt/src")).unwrap();
    std::fs::create_dir_all(root.join("target/debug/deps")).unwrap();
    std::fs::write(root.join("Cargo.toml"), "[workspace]\n").unwrap();
    std::fs::write(root.join("kt/src/lib.rs"), "").unwrap();
    std::fs::write(base.join("outside.txt"), "").unwrap();
    std::env::set_current_dir(&root).unwrap();
    let manifest_dir = root.join("kt");
    let _manifest = crate::config::tests::set_env_for_test(
        "CARGO_MANIFEST_DIR",
        Some(manifest_dir.as_os_str()),
    );
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", None);
    let deps = root.join("target/debug/deps");
    let args = rustc_args(&[
        "rustc",
        "--crate-name",
        "kt",
        "kt/src/lib.rs",
        "--out-dir",
        deps.to_str().unwrap(),
    ]);
    let local = crate::cache_key::rustc_prediction_identity(&args).unwrap();
    let shared = crate::cache_key::rustc_shared_prediction_identity(&args).unwrap();
    let key = |sources: Vec<PathBuf>| crate::cache_key::KeyOutputs {
        dep_info: Some(crate::cache_key::DepInfo {
            source_files: sources,
            env_deps: Vec::new(),
        }),
        tree_guard: Some(crate::cache_key::TreeGuard::stamping("tree", &root)),
        ..Default::default()
    };
    let trees = || {
        let hasher = store.file_hasher();
        let tree = |identity: &str| hasher.input_prediction(identity).unwrap().tree;
        (tree(&local), tree(&shared))
    };
    let lib = PathBuf::from("kt/src/lib.rs");
    record_input_prediction(&config, Some(&store), &args, true, &key(vec![lib.clone()]));
    let guarded = Some("tree".to_string());
    assert_eq!(trees(), (guarded.clone(), guarded));
    record_input_prediction(
        &config,
        Some(&store),
        &args,
        true,
        &key(vec![lib, base.join("outside.txt")]),
    );
    assert_eq!(trees(), (None, None), "a file outside the workspace");
}

/// A guard is recorded only while the trees it read have not moved since it
/// was taken: rustc reports what it saw later, and a listed file removed in
/// between would be missing from the closure while the digest matches again
/// once the file is back.
#[test]
fn a_record_keeps_no_guard_once_its_tree_moved() {
    if std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipped: no rustc");
        return;
    }
    let mut lock = crate::test_support::process_state_test_lock();
    let base = lock.enter();
    let mut config = test_config(base.join("cache"));
    config.input_predictions = true;
    let store = Store::open(&config).unwrap();
    let root = base.join("w");
    std::fs::create_dir_all(root.join("kt/src")).unwrap();
    std::fs::create_dir_all(root.join("target/debug/deps")).unwrap();
    std::fs::write(root.join("Cargo.toml"), "[workspace]\n").unwrap();
    std::fs::write(root.join("kt/src/lib.rs"), "").unwrap();
    std::fs::write(root.join("kt/a.txt"), "a").unwrap();
    std::env::set_current_dir(&root).unwrap();
    let manifest_dir = root.join("kt");
    let _manifest = crate::config::tests::set_env_for_test(
        "CARGO_MANIFEST_DIR",
        Some(manifest_dir.as_os_str()),
    );
    let _out = crate::config::tests::set_env_for_test("OUT_DIR", None);
    let deps = root.join("target/debug/deps");
    let args = rustc_args(&[
        "rustc",
        "--crate-name",
        "kt",
        "kt/src/lib.rs",
        "--out-dir",
        deps.to_str().unwrap(),
    ]);
    let dep_info = crate::cache_key::DepInfo {
        source_files: vec![PathBuf::from("kt/src/lib.rs")],
        env_deps: Vec::new(),
    };
    let local = crate::cache_key::rustc_prediction_identity(&args).unwrap();
    let shared = crate::cache_key::rustc_shared_prediction_identity(&args).unwrap();
    let (portable, _) = crate::cache_key::workspace_record(&args, &dep_info, Some("tree")).unwrap();
    let record = |guard: crate::cache_key::TreeGuard| {
        let key = crate::cache_key::KeyOutputs {
            dep_info: Some(dep_info.clone()),
            tree_guard: Some(guard),
            ..Default::default()
        };
        record_input_prediction(&config, Some(&store), &args, true, &key);
        let hasher = store.file_hasher();
        let tree = |identity: &str| hasher.input_prediction(identity).unwrap().tree;
        (
            tree(&local),
            tree(&shared),
            hasher.portable_prediction(&portable).map(|row| row.tree),
        )
    };

    let taken = crate::cache_key::TreeGuard::stamping("before", &root);
    std::fs::remove_file(root.join("kt/a.txt")).unwrap();
    assert_eq!(record(taken), (None, None, None), "a file removed since");
    let taken = crate::cache_key::TreeGuard::stamping("after", &root);
    let after = Some("after".to_string());
    assert_eq!(record(taken), (after.clone(), after.clone(), after));
}

fn eligible_incremental_args(temp: &tempfile::TempDir, crate_name: &str) -> RustcArgs {
    let profile = temp.path().join("target/debug");
    let out_dir = profile.join("deps");
    let incremental = profile.join("incremental");
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::create_dir_all(&incremental).unwrap();
    RustcCompiler::new()
        .parse(&[
            "rustc".to_string(),
            "--crate-name".to_string(),
            crate_name.to_string(),
            temp.path()
                .join("src/lib.rs")
                .to_string_lossy()
                .into_owned(),
            "--out-dir".to_string(),
            out_dir.to_string_lossy().into_owned(),
            "-C".to_string(),
            format!("incremental={}", incremental.display()),
            "-Cextra-filename=-1234abcd".to_string(),
        ])
        .unwrap()
}

#[test]
fn store_unavailable_message_names_the_os_error() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let index = config.index_db_path();
    std::fs::create_dir(&index).unwrap();

    let err =
        match Store::open_with_options(&config, crate::store::StoreOptions::from_env(|_| None)) {
            Ok(_) => panic!("a directory is not an index"),
            Err(err) => err,
        };
    let msg = store_unavailable_message(&err);
    let expected = format!(
        "(a direct check reports: opening {} read/write: ",
        index.display()
    );
    assert!(msg.contains(&expected), "msg = {msg}");
}

#[test]
fn store_unavailable_message_is_actionable() {
    let err = anyhow::anyhow!("disk I/O error")
        .context("opening index database /mnt/c/Users/x/kache/index.db");
    let msg = store_unavailable_message(&err);

    // Surfaces the real underlying error so users can diagnose.
    assert!(msg.contains("disk I/O error"), "msg = {msg}");
    // States the impact plainly.
    assert!(
        msg.to_lowercase().contains("caching is disabled"),
        "msg = {msg}"
    );
    // Points at the general cause (locking / multi-machine) — not anything
    // specific to containers/cross/podman.
    assert!(
        msg.contains("locking") || msg.contains("more than one machine"),
        "msg = {msg}"
    );
    // Gives the actionable remediation.
    assert!(msg.contains("KACHE_CACHE_DIR"), "msg = {msg}");
    assert!(msg.contains("kache doctor"), "msg = {msg}");
    assert!(msg.contains("permissions and file limits"), "msg = {msg}");
    // Reassures the build still succeeds.
    assert!(
        msg.contains("uncached") || msg.contains("succeeds"),
        "msg = {msg}"
    );
    // Stays generic: must NOT name the specific reporter's environment.
    assert!(!msg.to_lowercase().contains("podman"), "msg = {msg}");
    assert!(!msg.to_lowercase().contains("container"), "msg = {msg}");
}

#[test]
fn store_warn_marker_is_local_and_keyed_by_cache_dir() {
    let a = warn_marker_path("store", Path::new("/mnt/c/Users/x/kache"));
    let b = warn_marker_path("store", Path::new("/home/y/.cache/kache"));
    let tmp = std::env::temp_dir();

    // Lives in the OS temp dir (local), NOT under the (possibly broken)
    // cache dir — the whole point is that the cache mount can't be relied
    // on for locking, so the dedup marker must not live there.
    assert!(a.starts_with(&tmp), "marker {a:?} not under temp {tmp:?}");
    assert!(
        !a.starts_with("/mnt/c"),
        "marker must not live on the cache mount: {a:?}"
    );
    // Distinct cache dirs get distinct markers (independent dedup).
    assert_ne!(a, b);
    // Same cache dir is stable across calls, so the 300+ parallel wrapper
    // processes all agree on one marker and only one of them warns.
    assert_eq!(
        a,
        warn_marker_path("store", Path::new("/mnt/c/Users/x/kache"))
    );
}

#[test]
fn store_unavailable_warning_dedups_within_session() {
    // Unique synthetic cache dir so this test's marker can't collide with
    // other tests running in the same binary. The dir need not exist — the
    // warning only ever touches the local marker, never the cache dir.
    let cache_dir = PathBuf::from("/nonexistent/kache-469-dedup-test-cache-dir-7f3a2b1c");
    let marker = warn_marker_path("store", &cache_dir);
    let _ = std::fs::remove_file(&marker);
    assert!(
        !marker_is_fresh(&marker, 300),
        "precondition: no marker yet"
    );

    let cfg = test_config(cache_dir);
    let err = anyhow::anyhow!("disk I/O error");

    warn_store_unavailable_once(&cfg, &err);

    // After the first warning the marker is fresh, so the remaining parallel
    // wrappers in the same session stay silent.
    assert!(
        marker_is_fresh(&marker, 300),
        "marker should be fresh after the first warning"
    );

    let _ = std::fs::remove_file(&marker);
}

/// A package keyed without its files says so once a session, in the log,
/// with the package and the reason.
#[test]
fn a_package_keyed_without_its_files_is_reported_once_a_session() {
    struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);
    impl Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let profile = dir.path().join("target/debug");
    let out_dir = profile.join("build/app-0123456789abcdef/out");
    let manifest_dir = dir.path().join("app");
    let var = |name: &str| match name {
        "OUT_DIR" => Some(out_dir.clone().into_os_string()),
        "CARGO_MANIFEST_DIR" => Some(manifest_dir.clone().into_os_string()),
        "CARGO_PKG_NAME" => Some(OsString::from("app")),
        _ => None,
    };
    let deps = profile.join("deps").to_string_lossy().into_owned();
    let args = rustc_args(&["rustc", "--out-dir", &deps, "src/lib.rs"]);
    let located = crate::build_script_inputs::locate(&args, &var, None, false)
        .expect("the package's own run");
    let package = blake3::hash(located.manifest_dir.as_os_str().as_encoded_bytes()).to_hex();
    let marker = warn_marker_path(
        &format!("build-script-package-{}", &package[..16]),
        &config.cache_dir,
    );
    let output = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = Arc::clone(&output);
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || Capture(Arc::clone(&writer)))
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        for _ in 0..2 {
            warn_build_script_package_unkeyed(&config, &located, "it holds too many entries");
        }
    });
    let marked = marker_is_fresh(&marker, 300);
    let _ = std::fs::remove_file(&marker);
    let log = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    assert_eq!(
        log.matches("app: its build script declares no inputs and it holds too many entries")
            .count(),
        1,
        "{log}"
    );
    assert!(marked);
}

#[test]
#[cfg(unix)]
fn maybe_trigger_prefetch_refuses_symlinked_build_session() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::TempDir::new().unwrap();
    let _isolated = isolate_daemon_autostart(temp.path());
    let target = temp.path().join("target_file");
    std::fs::write(&target, "target content").unwrap();

    let marker = temp.path().join(".build-session");
    std::os::unix::fs::symlink(&target, &marker).unwrap();

    let mut config = test_config(temp.path().to_path_buf());
    // Enable remote so prefetch actually triggers its path
    config.remote = Some(crate::config::RemoteConfig::test_s3(
        "test-bucket",
        "kache/",
    ));

    // Use dummy args
    let args = rustc_args(&["rustc", "foo.rs"]);

    // This must NOT modify the target file
    super::maybe_trigger_prefetch(&config, &args);

    // Verify target file remains completely untouched
    let content = std::fs::read_to_string(&target).unwrap();
    assert_eq!(content, "target content");
}

// ── Opportunistic size-pressure GC (kunobi-ninja/kache#497) ─────────────

#[test]
fn volume_route_path_rustc_prefers_out_dir_then_output_parent() {
    let mut args = rustc_args(&["rustc", "foo.rs"]);
    args.out_dir = Some(PathBuf::from("/mnt/biglake/target/debug"));
    args.output = Some(PathBuf::from("/other/libfoo.rlib"));
    assert_eq!(
        super::volume_route_path_rustc(&args),
        PathBuf::from("/mnt/biglake/target/debug")
    );
    args.out_dir = None;
    assert_eq!(
        super::volume_route_path_rustc(&args),
        PathBuf::from("/other")
    );
    args.output = Some(PathBuf::from("libfoo.rlib"));
    assert_eq!(
        super::volume_route_path_rustc(&args),
        PathBuf::from("libfoo.rlib")
    );
}

#[test]
fn volume_route_path_cc_uses_output_parent() {
    let mut parsed = crate::compiler::cc::CcArgs {
        invocation_env: crate::invocation::InvocationEnv::capture(),
        program: "cc".into(),
        rest: Vec::new(),
        sources: vec![PathBuf::from("a.c")],
        output: Some(PathBuf::from("/mnt/biglake/build/a.o")),
        mode: crate::compiler::cc::CompileMode::Compile,
        includes: Vec::new(),
        defines: Vec::new(),
        optimization: None,
        debug_level: None,
        std: None,
        pic: None,
        depinfo: None,
        language_override: None,
        family: crate::compiler::cc::ToolFamily::Gnu,
        depinfo_roots: Vec::new(),
    };
    assert_eq!(
        super::volume_route_path_cc(&parsed),
        PathBuf::from("/mnt/biglake/build")
    );
    parsed.output = Some(PathBuf::from("a.o"));
    assert_eq!(super::volume_route_path_cc(&parsed), PathBuf::from("a.o"));
}

#[test]
fn volume_cache_dirs_match_is_path_equality() {
    assert!(super::volume_cache_dirs_match(
        Path::new("/cache/main"),
        Path::new("/cache/main")
    ));
    assert!(!super::volume_cache_dirs_match(
        Path::new("/cache/shard"),
        Path::new("/cache/main")
    ));
}

#[test]
fn open_primary_and_fallback_skips_fallback_when_unmapped() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path().to_path_buf());
    let (_, fallback) =
        super::open_primary_and_fallback(&cfg, Path::new("/unmapped/out.rlib")).unwrap();
    assert!(
        fallback.is_empty(),
        "the main store must not open itself as a fallback"
    );
}

#[test]
fn lookup_local_entry_prefers_primary_then_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let primary_cfg = test_config(dir.path().join("primary"));
    let main_cfg = test_config(dir.path().join("main"));
    let primary = Store::open(&primary_cfg).unwrap();
    let fallback = Store::open(&main_cfg).unwrap();
    put_test_entry(&fallback, dir.path(), "vol-fallback-key");
    let miss = super::lookup_local_entry(&primary, std::slice::from_ref(&fallback), "no-such-key")
        .unwrap();
    assert!(miss.is_none());
    let hit = super::lookup_local_entry(
        &primary,
        std::slice::from_ref(&fallback),
        "vol-fallback-key",
    )
    .unwrap()
    .expect("fallback must serve a key the shard does not have");
    assert_eq!(hit.1.crate_name, "test-crate");
    put_test_entry(&primary, dir.path(), "vol-primary-key");
    let primary_hit =
        super::lookup_local_entry(&primary, std::slice::from_ref(&fallback), "vol-primary-key")
            .unwrap();
    assert!(primary_hit.is_some());
}

fn busy_index_error() -> anyhow::Error {
    anyhow::Error::new(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
        Some("database is locked".to_string()),
    ))
}

fn millis(values: &[u64]) -> Vec<std::time::Duration> {
    values
        .iter()
        .map(|&ms| std::time::Duration::from_millis(ms))
        .collect()
}

/// A busy index is waited for. The lookup answers once the other writer lets
/// go, so the unit is the hit it would have been.
#[test]
fn lookup_or_miss_waits_for_a_busy_index() {
    let mut calls = 0;
    let mut naps = Vec::new();
    let found = super::lookup_or_miss(
        "kt",
        std::time::Duration::from_secs(30),
        |nap| naps.push(nap),
        || {
            calls += 1;
            if calls <= 3 {
                Err(busy_index_error().context("reading entry"))
            } else {
                Ok(Some("entry"))
            }
        },
    );
    assert_eq!(found, Some("entry"));
    assert_eq!(naps, millis(&[20, 40, 80]));
}

/// An index that stays busy past the budget is a miss (`None`, the remapped
/// compile path), never a passthrough. Without lookup overhead, the pauses
/// double, stop growing at 500 ms and add up to exactly the budget.
#[test]
fn lookup_or_miss_gives_a_busy_index_up_as_a_miss_after_the_budget() {
    let mut naps = Vec::new();
    let expected_naps = millis(&[20, 40, 80, 160, 320, 500, 500, 380]);
    let clock = std::cell::Cell::new(std::time::Duration::ZERO);
    let found = super::lookup_or_miss_with_clock(
        "kt",
        std::time::Duration::from_secs(2),
        || clock.get(),
        |nap| {
            // Check before advancing fake time: a shrinking delay can reach
            // zero and otherwise leave the retry loop running forever.
            assert_eq!(nap, expected_naps[naps.len()], "retry backoff changed");
            naps.push(nap);
            clock.set(clock.get() + nap);
        },
        || -> Result<Option<&str>> { Err(busy_index_error()) },
    );
    assert_eq!(found, None);
    assert_eq!(naps, expected_naps);
    assert_eq!(clock.get(), std::time::Duration::from_secs(2));
}

/// SQLite's busy timeout is part of the retry budget. A lookup that blocks
/// for five seconds must not get thirty seconds of sleeps on top.
#[test]
fn lookup_retry_budget_counts_time_inside_the_lookup() {
    let clock = std::cell::Cell::new(std::time::Duration::ZERO);
    let mut calls = 0;
    let mut naps = Vec::new();
    let found = super::lookup_or_miss_with_clock(
        "kt",
        std::time::Duration::from_secs(30),
        || clock.get(),
        |nap| {
            naps.push(nap);
            clock.set(clock.get() + nap);
        },
        || -> Result<Option<&str>> {
            calls += 1;
            clock.set(clock.get() + std::time::Duration::from_secs(5));
            Err(busy_index_error())
        },
    );
    assert_eq!(found, None);
    assert_eq!(calls, 6);
    assert_eq!(naps, millis(&[20, 40, 80, 160, 320]));
    // The last in-flight lookup may finish after the retry deadline.
    assert_eq!(clock.get(), std::time::Duration::from_millis(30_620));
}

#[test]
fn lookup_retry_does_not_start_another_attempt_at_the_deadline() {
    let clock = std::cell::Cell::new(std::time::Duration::ZERO);
    let mut calls = 0;
    let found = super::lookup_or_miss_with_clock(
        "kt",
        std::time::Duration::from_millis(20),
        || clock.get(),
        |nap| clock.set(clock.get() + nap),
        || -> Result<Option<&str>> {
            calls += 1;
            Err(busy_index_error())
        },
    );
    assert_eq!(found, None);
    assert_eq!(calls, 1);
    assert_eq!(clock.get(), std::time::Duration::from_millis(20));
}

/// Any other lookup error is a miss at once: there is nothing to wait for.
#[test]
fn lookup_or_miss_turns_any_other_error_into_a_miss_without_waiting() {
    let mut naps = 0;
    let found = super::lookup_or_miss(
        "kt",
        std::time::Duration::from_secs(30),
        |_| naps += 1,
        || -> Result<Option<&str>> { Err(anyhow::anyhow!("Permission denied (os error 13)")) },
    );
    assert_eq!(found, None);
    assert_eq!(naps, 0);
}

/// The real failure: another connection holds the index's write lock while a
/// hit refreshes its access stamp. `Store::get` fails with `SQLITE_BUSY` after
/// the connection's busy timeout; on its own that error used to make the unit
/// a passthrough. Through `lookup_or_miss` the lookup is tried again once the
/// writer commits, and the entry is served.
#[test]
fn a_hit_behind_a_held_index_write_lock_is_served_after_the_writer_commits() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path().join("store"));
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "held-key");
    let writer = rusqlite::Connection::open(cfg.cache_dir.join("index.db")).unwrap();
    // An old stamp makes the hit write a new one.
    writer
        .execute(
            "UPDATE entries SET last_accessed = datetime('now', '-1 hour') WHERE cache_key = ?1",
            ["held-key"],
        )
        .unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();

    // One pause means the first lookup failed as busy; the pause commits.
    let mut writer = Some(writer);
    let mut naps = 0;
    let found = super::lookup_or_miss(
        "held",
        std::time::Duration::from_secs(30),
        |_| {
            naps += 1;
            if let Some(writer) = writer.take() {
                writer.execute_batch("COMMIT").unwrap();
            }
        },
        || super::lookup_local_entry(&store, &[], "held-key"),
    );
    let (_, meta) = found.expect("served once the writer commits");
    assert_eq!(meta.crate_name, "test-crate");
    assert_eq!(naps, 1);
}

/// Store a small entry so the store has a nonzero size.
fn put_test_entry(store: &Store, dir: &std::path::Path, key: &str) {
    let src = dir.join(format!("{key}.o"));
    std::fs::write(&src, vec![0xABu8; 4096]).unwrap();
    store
        .put(
            key,
            "test-crate",
            &[],
            &[],
            "host",
            "dev",
            &[(src.clone(), format!("{key}.o"))],
            "",
            "",
        )
        .unwrap();
    // The store may have cloned it: left in place, the output would hold
    // the entry's blocks the way a target directory does.
    store.remove_clone_for_test(&src);
}

#[test]
fn auto_gc_wanted_fires_only_over_budget_and_respects_throttle() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "auto-gc-key-1");

    // Under budget (max_size = 1 MiB, entry = 4 KiB): no GC wanted,
    // but the stamp is written to throttle future check intervals.
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "under budget must not trigger"
    );
    let stamp = auto_gc_stamp_path(&cfg.cache_dir);
    assert!(stamp.exists(), "under budget must create the stamp");

    // Over budget but with a fresh stamp: check is throttled.
    cfg.max_size = 1024; // 1 KiB budget, store holds 4 KiB (> +10% slack)
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "fresh stamp must throttle the check even if over budget"
    );

    // Age the stamp past the interval → over-budget check now fires.
    let old = std::time::SystemTime::now() - (AUTO_GC_CHECK_INTERVAL * 2);
    let stamp_file = std::fs::OpenOptions::new()
        .write(true)
        .open(&stamp)
        .unwrap();
    stamp_file.set_modified(old).unwrap();
    drop(stamp_file);
    assert!(
        auto_gc_wanted(&cfg, &store),
        "over budget with an expired stamp must trigger"
    );
    // ... and the successful check re-stamps, throttling the next one.
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "the triggering check must re-claim the stamp"
    );
}

#[test]
#[cfg(unix)]
fn disk_pressure_hints_even_below_cache_budget_and_the_detached_worker_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::test_support::test_config(dir.path().to_path_buf());
    config.max_size = u64::MAX;
    let store = Store::open(&config).unwrap();
    let source = dir.path().join("old.rlib");
    std::fs::write(&source, b"old artifact").unwrap();
    store
        .put(
            "old",
            "old",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(source.clone(), "old.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&source);
    store.set_last_accessed_for_test("old", "-1 hour");
    let _volume = kache_fs::testutil::VolumeUsageGuard::new(
        dir.path(),
        Some(kache_fs::VolumeUsage {
            total: 1000,
            free: 10,
        }),
    );
    config.auto_recover_min_free_bytes = 100;
    config.auto_gc = false;
    assert!(!auto_gc_wanted(&config, &store));
    crate::disk_recovery::run(&config);
    assert!(store.contains("old"));
    config.auto_gc = true;
    assert!(auto_gc_wanted(&config, &store));
    crate::cli::run_auto_gc_worker(&config, std::time::Duration::ZERO);
    assert!(!store.contains("old"));
    expire_auto_gc_stamp(&config);
    assert!(
        !auto_gc_wanted(&config, &store),
        "recovery backs off separately from cache size"
    );
}

#[test]
fn auto_gc_wanted_respects_disable_and_slack() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "auto-gc-key-2");

    // Disabled: never triggers, regardless of size.
    cfg.auto_gc = false;
    cfg.max_size = 1;
    assert!(!auto_gc_wanted(&cfg, &store), "auto_gc=false must disable");

    // Enabled but within the +10% slack band: no trigger. The store holds
    // exactly 4096 bytes; max_size 4000 → threshold 4400 ≥ 4096.
    cfg.auto_gc = true;
    cfg.max_size = 4000;
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "inside the slack band must not trigger"
    );
}

/// Age the auto-GC throttle stamp past the check interval.
fn expire_auto_gc_stamp(cfg: &Config) {
    let stamp = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(auto_gc_stamp_path(&cfg.cache_dir))
        .unwrap();
    stamp
        .set_modified(std::time::SystemTime::now() - AUTO_GC_CHECK_INTERVAL * 2)
        .unwrap();
}

/// Store an idle entry whose blob a target directory still hardlinks:
/// eviction reaches it and cannot free it.
fn put_retained_entry(store: &Store, dir: &std::path::Path, key: &str) {
    let src = dir.join(format!("{key}.o"));
    std::fs::write(&src, &key.as_bytes().repeat(4096)[..4096]).unwrap();
    store
        .put(
            key,
            "test-crate",
            &[],
            &[],
            "host",
            "dev",
            &[(src, format!("{key}.o"))],
            "",
            "",
        )
        .unwrap();
    let meta = store.get(key).unwrap().unwrap();
    std::fs::hard_link(
        store.blob_path(&meta.files[0].hash),
        dir.join(format!("{key}-target.o")),
    )
    .unwrap();
    store.set_last_accessed_for_test(key, "-1 hour");
}

/// An entry a build is using right now: no sweep may evict it, and no
/// target directory holds its blocks.
fn put_in_use_entry(store: &Store, dir: &std::path::Path, key: &str) {
    let src = dir.join(format!("{key}.o"));
    std::fs::write(&src, &key.as_bytes().repeat(4096)[..4096]).unwrap();
    store
        .put(
            key,
            "test-crate",
            &[],
            &[],
            "host",
            "dev",
            &[(src.clone(), format!("{key}.o"))],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&src);
    store.set_last_accessed_for_test(key, "+0 seconds");
}

/// The production thrash: a store over budget on bytes target
/// directories hold. Every sweep freed nothing and the next check, five
/// minutes later, spawned another one around the clock, evicting
/// whatever else it could each time (#1206). The sweep now records what
/// it found held and the trigger leaves it out until the figure expires.
#[test]
fn auto_gc_leaves_bytes_target_directories_hold_out_of_the_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_retained_entry(&store, dir.path(), "retained-1");
    put_retained_entry(&store, dir.path(), "retained-2");

    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert!(store.contains("retained-1") && store.contains("retained-2"));
    let record = read_auto_gc_backoff(&cfg.cache_dir).expect("held bytes recorded");
    assert_eq!((record.held, record.size_after), (8192, 8192));
    assert_eq!(record.interval_secs, 0, "nothing to back off from");

    expire_auto_gc_stamp(&cfg);
    assert!(!auto_gc_wanted(&cfg, &store));

    // A deleted worktree frees what it held without changing the size:
    // the figure expires, and the next check measures again.
    age_auto_gc_record_for_test(&cfg.cache_dir, AUTO_GC_HELD_TTL.as_secs());
    expire_auto_gc_stamp(&cfg);
    assert!(auto_gc_wanted(&cfg, &store));
}

/// Bytes no sweep may evict yet, such as entries builds are using, still
/// back the trigger off, so a sweep that could not clear the pressure is
/// not re-run at every check.
#[test]
fn auto_gc_backs_off_while_a_sweep_leaves_the_store_over_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_in_use_entry(&store, dir.path(), "retained-1");
    put_in_use_entry(&store, dir.path(), "retained-2");

    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert!(store.contains("retained-1") && store.contains("retained-2"));
    let backoff = read_auto_gc_backoff(&cfg.cache_dir).expect("backoff recorded");
    assert_eq!(backoff.interval_secs, 600);
    assert_eq!(backoff.size_after, 8192);

    expire_auto_gc_stamp(&cfg);
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "a sweep that could not clear the pressure must not re-run at the next check"
    );

    // The worker honours the backoff too: nothing to double yet.
    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert_eq!(auto_gc_backoff_interval_for_test(&cfg.cache_dir), Some(600));

    expire_auto_gc_backoff_for_test(&cfg.cache_dir);
    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert_eq!(
        read_auto_gc_backoff(&cfg.cache_dir).unwrap().interval_secs,
        1200,
        "another fruitless sweep doubles the wait"
    );

    // New bytes past the slack may be reclaimable: the backoff yields.
    put_test_entry(&store, dir.path(), "fresh");
    expire_auto_gc_stamp(&cfg);
    assert!(auto_gc_wanted(&cfg, &store));
}

#[test]
fn auto_gc_worker_leaves_the_backoff_alone_when_it_did_not_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_retained_entry(&store, dir.path(), "retained");

    let gc_lock = store.try_gc_lock().unwrap().expect("gc lock");
    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert_eq!(read_auto_gc_backoff(&cfg.cache_dir), None);

    drop(gc_lock);
    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert!(read_auto_gc_backoff(&cfg.cache_dir).is_some());
}

/// Store an idle entry of exactly `size` bytes.
fn put_sized_entry(store: &Store, dir: &std::path::Path, key: &str, size: usize) {
    let src = dir.join(format!("{key}.o"));
    std::fs::write(&src, &key.as_bytes().repeat(size)[..size]).unwrap();
    store
        .put(
            key,
            "test-crate",
            &[],
            &[],
            "host",
            "dev",
            &[(src.clone(), format!("{key}.o"))],
            "",
            "",
        )
        .unwrap();
    // A source left behind can share the blob's blocks and retain it.
    store.remove_clone_for_test(&src);
    store.set_last_accessed_for_test(key, "-1 hour");
}

/// Sweeps the recorder has seen, one line each.
fn recorded_gc_runs(cfg: &Config) -> usize {
    std::fs::read_to_string(crate::report::gc_runs_log_path(&cfg.cache_dir))
        .map_or(0, |log| log.lines().count())
}

/// Under a compiler shim `current_exe` can be the shim. The worker must
/// still run as `kache gc`: before the fix it ran as `cc gc`, the real
/// compiler failed on it, and automatic GC never ran.
#[test]
fn auto_gc_worker_runs_gc_even_from_a_shim_path() {
    let exe = Path::new("/x/shims/cc");
    let cmd = auto_gc_worker_command(exe);
    assert_eq!(cmd.get_program(), exe.as_os_str());
    let args: Vec<&std::ffi::OsStr> = cmd.get_args().collect();
    assert_eq!(args, ["gc"]);
    let env = |name: &str| {
        cmd.get_envs()
            .find(|(key, _)| *key == name)
            .and_then(|(_, value)| value)
    };
    assert_eq!(env("KACHE_AUTO_GC_WORKER"), Some(std::ffi::OsStr::new("1")));
    let argv = ["/x/shims/cc".to_string(), "gc".to_string()];
    assert!(
        crate::platform::is_self_spawn(&argv, env(crate::platform::SELF_SPAWN_ENV)),
        "the child must route to the CLI despite its shim-named argv[0]"
    );
    // argv[0] has no getter. The worker must be `self_command` plus its
    // own variable, and platform's tests check that command's argv[0]
    // with a real child. Comparing the two Debug strings does not depend
    // on how std formats them.
    let mut expected = crate::platform::self_command(exe, "gc");
    expected.env("KACHE_AUTO_GC_WORKER", "1");
    assert_eq!(format!("{cmd:?}"), format!("{expected:?}"));
}

#[test]
fn auto_gc_constants_are_pinned() {
    assert_eq!(AUTO_GC_CHECK_INTERVAL.as_secs(), 300);
    assert_eq!(AUTO_GC_SLACK_PERCENT, 10);
    assert_eq!(AUTO_GC_MAX_BACKOFF.as_secs(), 7200);
    assert_eq!(AUTO_GC_HELD_TTL.as_secs(), 600);
    // Start above 110% of max_size, stop at 90%.
    assert_eq!(auto_gc_threshold(1000), 1100);
    assert_eq!(kache_store::eviction::eviction_target(1000), 900);
}

#[test]
fn the_outcome_line_mentions_a_wait_only_when_there_is_one() {
    let held_only = AutoGcBackoff {
        since: 1,
        interval_secs: 0,
        size_after: 5000,
        held: 3900,
        took_ms: 0,
    };
    let line = auto_gc_outcome_line(&held_only, 1000);
    assert!(
        line.contains("3900 of it held") && line.contains("no sweep can free"),
        "{line}"
    );
    assert!(!line.contains("next automatic sweep"), "{line}");
    let backoff = AutoGcBackoff {
        interval_secs: 1,
        ..held_only
    };
    let line = auto_gc_outcome_line(&backoff, 1000);
    assert!(line.contains("next automatic sweep in 1s"), "{line}");
}

/// max 1000, so the trigger is 1100.
#[test]
fn held_bytes_are_left_out_of_the_trigger_until_they_expire() {
    let ttl = AUTO_GC_HELD_TTL.as_secs();
    // Under the trigger only once the held bytes are left out: no
    // backoff, but a record that carries them.
    let record =
        next_auto_gc_backoff(None, 50, 5000, (3900, 0), 1000, HeldBytesBudget::LeftOut).unwrap();
    assert_eq!(
        record,
        AutoGcBackoff {
            since: 50,
            interval_secs: 0,
            size_after: 5000,
            held: 3900,
            took_ms: 0,
        }
    );
    assert_eq!(
        next_auto_gc_backoff(None, 50, 5000, (0, 0), 1000, HeldBytesBudget::LeftOut)
            .map(|r| r.interval_secs),
        Some(600)
    );
    assert_eq!(
        next_auto_gc_backoff(None, 50, 1100, (0, 0), 1000, HeldBytesBudget::LeftOut),
        None
    );
    // Over it even so: a backoff, carrying the held bytes, doubling from
    // the check interval after a record that had none.
    let backoff = next_auto_gc_backoff(
        Some(record),
        60,
        5000,
        (3899, 0),
        1000,
        HeldBytesBudget::LeftOut,
    )
    .unwrap();
    assert_eq!((backoff.interval_secs, backoff.held), (600, 3899));

    assert_eq!(recent_held_bytes(None, 50), 0);
    assert_eq!(recent_held_bytes(Some(record), 50 + ttl - 1), 3900);
    assert_eq!(recent_held_bytes(Some(record), 50 + ttl), 0);

    // Twenty times what a slow sweep took, between ten minutes and six hours.
    let slow = |took_ms| Some(AutoGcBackoff { took_ms, ..record });
    assert_eq!(recent_held_bytes(slow(30_000), 50 + 600), 0);
    assert_eq!(recent_held_bytes(slow(60_000), 50 + 1199), 3900);
    assert_eq!(recent_held_bytes(slow(60_000), 50 + 1200), 0);
    assert_eq!(recent_held_bytes(slow(u64::MAX), 50 + 21_599), 3900);
    assert_eq!(recent_held_bytes(slow(u64::MAX), 50 + 21_600), 0);

    assert!(!auto_gc_due_at(
        Some(record),
        60,
        5000,
        1000,
        HeldBytesBudget::LeftOut
    ));
    assert!(
        auto_gc_due_at(Some(record), 60, 5001, 1000, HeldBytesBudget::LeftOut),
        "new bytes past the trigger"
    );
    assert!(
        auto_gc_due_at(Some(record), 50 + ttl, 5000, 1000, HeldBytesBudget::LeftOut),
        "the figure expired"
    );
    assert!(auto_gc_due_at(
        None,
        60,
        1101,
        1000,
        HeldBytesBudget::LeftOut
    ));
    assert!(!auto_gc_due_at(
        None,
        60,
        1100,
        1000,
        HeldBytesBudget::LeftOut
    ));
}

/// Counted toward `max_size`, held bytes keep a store over the trigger,
/// so the next sweep evicts other entries to make up for them; and a sweep
/// that left the store over only on held bytes still backs off.
#[test]
fn counted_held_bytes_keep_the_store_over_the_trigger() {
    let counted = HeldBytesBudget::Counted;
    let record = next_auto_gc_backoff(None, 50, 5000, (3900, 0), 1000, counted).unwrap();
    assert_eq!((record.interval_secs, record.held), (600, 3900));
    let expired = AutoGcBackoff {
        interval_secs: 0,
        ..record
    };
    assert!(auto_gc_due_at(Some(expired), 60, 5000, 1000, counted));
    assert!(!auto_gc_due_at(
        Some(expired),
        60,
        5000,
        1000,
        HeldBytesBudget::LeftOut
    ));
}

#[test]
fn auto_gc_sweep_due_starts_above_the_trigger_and_honours_the_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1000;
    assert!(!auto_gc_sweep_due(&cfg, 1099));
    assert!(!auto_gc_sweep_due(&cfg, 1100));
    assert!(auto_gc_sweep_due(&cfg, 1101));

    record_auto_gc_outcome(&cfg, 1101, &Default::default());
    assert!(!auto_gc_sweep_due(&cfg, 1101), "a held backoff defers");
    assert!(!auto_gc_sweep_due(&cfg, 1201));
    assert!(auto_gc_sweep_due(&cfg, 1202), "growth past the slack");
    expire_auto_gc_backoff_for_test(&cfg.cache_dir);
    assert!(auto_gc_sweep_due(&cfg, 1101));
}

#[test]
fn auto_gc_wanted_starts_one_byte_above_the_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1000;
    let store = Store::open(&cfg).unwrap();
    put_sized_entry(&store, dir.path(), "at-the-trigger", 1100);
    assert_eq!(store.physical_size().unwrap(), 1100);
    assert!(!auto_gc_wanted(&cfg, &store));

    put_sized_entry(&store, dir.path(), "x", 1);
    assert_eq!(store.physical_size().unwrap(), 1101);
    expire_auto_gc_stamp(&cfg);
    assert!(auto_gc_wanted(&cfg, &store));
}

/// A build that stored into a `[cache.volumes]` shard asks whether that
/// shard is over its own budget, not the main store's (#974).
#[test]
fn auto_gc_wanted_judges_a_shard_against_its_own_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().join("main"));
    cfg.max_size = 1_000_000;
    let shard = crate::config::VolumeStore {
        volume: "/mnt/shard/".into(),
        store: dir.path().join("shard"),
        max_size: Some(1000),
    };
    let shard_cfg = cfg.for_volume_store(&shard, |_| None);
    cfg.volume_stores = vec![shard];
    let main = Store::open(&cfg).unwrap();
    let store = Store::open(&shard_cfg).unwrap();
    put_sized_entry(&main, dir.path(), "main-entry", 1200);
    put_sized_entry(&store, dir.path(), "shard-entry", 1200);

    expire_auto_gc_stamp(&cfg);
    assert!(!auto_gc_wanted(&cfg, &main), "main is far under its budget");
    expire_auto_gc_stamp(&cfg);
    assert!(
        auto_gc_wanted(&cfg, &store),
        "the shard is over its 1000 bytes"
    );
}

#[test]
fn auto_gc_check_hints_a_reachable_daemon_and_spawns_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "over-budget");
    let daemon =
        RemoteCheckReplyDaemon::with_reply(cfg.socket_path(), serde_json::json!({ "ok": true }));
    wait_until_reachable(&cfg.socket_path());

    let spawned = AtomicUsize::new(0);
    let spawn = |_: &Config| {
        spawned.fetch_add(1, Ordering::SeqCst);
    };
    run_auto_gc_check(&cfg, &store, crate::daemon::send_gc_hint, spawn);
    assert_eq!(daemon.request_count(), 1);
    assert_eq!(spawned.load(Ordering::SeqCst), 0);

    // A fresh stamp: the rest of the build sends nothing.
    run_auto_gc_check(&cfg, &store, crate::daemon::send_gc_hint, spawn);
    assert_eq!(daemon.request_count(), 1);
    assert_eq!(spawned.load(Ordering::SeqCst), 0);
}

#[test]
fn auto_gc_check_spawns_the_worker_when_no_daemon_listens() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "over-budget");

    let spawned = AtomicUsize::new(0);
    let spawn = |_: &Config| {
        spawned.fetch_add(1, Ordering::SeqCst);
    };
    run_auto_gc_check(&cfg, &store, crate::daemon::send_gc_hint, spawn);
    assert_eq!(spawned.load(Ordering::SeqCst), 1);

    run_auto_gc_check(&cfg, &store, crate::daemon::send_gc_hint, spawn);
    assert_eq!(spawned.load(Ordering::SeqCst), 1, "fresh stamp");
}

/// A daemon from before the hint answers it with an error.
#[test]
fn auto_gc_check_spawns_the_worker_when_the_daemon_rejects_the_hint() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "over-budget");
    let daemon = RemoteCheckReplyDaemon::with_reply(
        cfg.socket_path(),
        serde_json::json!({ "ok": false, "error": "invalid request: unknown variant" }),
    );
    wait_until_reachable(&cfg.socket_path());

    let spawned = AtomicUsize::new(0);
    run_auto_gc_check(&cfg, &store, crate::daemon::send_gc_hint, |_: &Config| {
        spawned.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(daemon.request_count(), 1);
    assert_eq!(spawned.load(Ordering::SeqCst), 1);
}

#[test]
fn auto_gc_check_does_nothing_under_the_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = test_config(dir.path().to_path_buf());
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "fits");
    let called = AtomicUsize::new(0);
    let hint = |_: &Config| {
        called.fetch_add(1, Ordering::SeqCst);
        false
    };
    let spawn = |_: &Config| {
        called.fetch_add(1, Ordering::SeqCst);
    };
    run_auto_gc_check(&cfg, &store, hint, spawn);
    assert_eq!(called.load(Ordering::SeqCst), 0);
}

/// A volume too full to rewrite the throttle stamp still gets its sweep
/// once a free-space floor is set. Without a floor the check gives up, as
/// it always has.
#[test]
fn an_unwritable_stamp_drops_the_check_only_without_a_floor() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "over-budget");
    // A directory in the stamp's place refuses the write, as a full volume
    // would, but still takes a new mtime.
    let stamp = auto_gc_stamp_path(&cfg.cache_dir);
    std::fs::create_dir(&stamp).unwrap();
    let expired = std::time::SystemTime::now() - AUTO_GC_CHECK_INTERVAL * 2;
    filetime::set_file_mtime(&stamp, filetime::FileTime::from_system_time(expired)).unwrap();
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "no floor: dropped, as before"
    );

    cfg.auto_recover_min_free_bytes = 1;
    assert!(auto_gc_wanted(&cfg, &store));
    assert!(
        !auto_gc_wanted(&cfg, &store),
        "the touched stamp keeps the interval"
    );

    // Neither written nor touched: an empty stamp takes its place, and that
    // keeps the interval.
    #[cfg(unix)]
    {
        std::fs::remove_dir(&stamp).unwrap();
        std::os::unix::fs::symlink(dir.path().join("missing/stamp"), &stamp).unwrap();
        assert!(auto_gc_wanted(&cfg, &store));
        assert!(
            !auto_gc_wanted(&cfg, &store),
            "the new stamp keeps the interval"
        );
    }
}

/// A stamp that can be neither written, touched nor replaced drops the
/// check even with a floor: one that claimed nothing would go ahead after
/// every put.
#[cfg(unix)]
#[test]
fn a_stamp_that_cannot_be_claimed_drops_the_check() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: plain libc call with no arguments.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().join("cache"));
    cfg.auto_recover_min_free_bytes = 1;
    let sealed = dir.path().join("sealed");
    std::fs::create_dir(&sealed).unwrap();
    let mode = |mode| std::fs::set_permissions(&sealed, std::fs::Permissions::from_mode(mode));
    mode(0o555).unwrap();
    let claimed = claim_auto_gc_check(&cfg, &sealed.join("auto-gc-check.stamp"));
    mode(0o755).unwrap();
    assert!(!claimed);
}

/// Run [`after_store_with`] after `failure`, with a daemon that takes the
/// hint when `daemon` is set. Returns the hints sent and the workers spawned.
fn follow_up(
    cfg: &Config,
    store: &Store,
    failure: Option<&anyhow::Error>,
    daemon: bool,
) -> (usize, usize) {
    let hints = AtomicUsize::new(0);
    let spawned = AtomicUsize::new(0);
    after_store_with(
        cfg,
        store,
        failure,
        |_: &Config| {
            hints.fetch_add(1, Ordering::SeqCst);
            daemon
        },
        |_: &Config| {
            spawned.fetch_add(1, Ordering::SeqCst);
        },
    );
    (hints.into_inner(), spawned.into_inner())
}

#[test]
fn a_stored_entry_gets_the_size_check() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    let store = Store::open(&cfg).unwrap();
    put_test_entry(&store, dir.path(), "over-budget");
    assert_eq!(follow_up(&cfg, &store, None, true), (1, 0));
    assert_eq!(follow_up(&cfg, &store, None, true), (0, 0), "fresh stamp");
}

/// Staging or a put that the volume refused for lack of space stored
/// nothing, so no size check follows it. It asks for recovery instead: only
/// with a free-space floor set, once per check interval, and spawning
/// nothing when the daemon takes the hint.
#[test]
#[cfg(unix)]
fn a_store_refused_for_lack_of_space_asks_for_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    let store = Store::open(&cfg).unwrap();
    let full = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::StorageFull))
        .context("copying out.o into store staging");
    let denied = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
    assert_eq!(
        follow_up(&cfg, &store, Some(&full), true),
        (0, 0),
        "no floor"
    );

    cfg.auto_recover_min_free_bytes = kache_fs::volume_usage(dir.path()).unwrap().total;
    assert_eq!(
        follow_up(&cfg, &store, Some(&denied), true),
        (0, 0),
        "not a full volume"
    );
    assert_eq!(follow_up(&cfg, &store, Some(&full), true), (1, 0));
    assert_eq!(
        follow_up(&cfg, &store, Some(&full), true),
        (0, 0),
        "one request per check interval"
    );
    expire_auto_gc_stamp(&cfg);
    assert_eq!(
        follow_up(&cfg, &store, Some(&full), false),
        (1, 1),
        "no daemon: the worker"
    );
}

#[test]
fn only_a_volume_out_of_space_counts_as_full() {
    let io = |kind| anyhow::Error::new(std::io::Error::from(kind));
    assert!(is_storage_full(
        &io(std::io::ErrorKind::StorageFull).context("copying out.o into store staging")
    ));
    assert!(!is_storage_full(&io(std::io::ErrorKind::PermissionDenied)));
    let sqlite = |code| {
        anyhow::Error::new(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            None,
        ))
    };
    assert!(is_storage_full(
        &sqlite(rusqlite::ffi::SQLITE_FULL).context("registering the entry")
    ));
    assert!(!is_storage_full(&sqlite(rusqlite::ffi::SQLITE_BUSY)));
    assert!(!is_storage_full(&anyhow::anyhow!(
        "refusing to cache zero-byte artifact"
    )));
}

/// Another driver's fruitless sweep holds the worker back as well.
#[test]
fn auto_gc_worker_waits_out_a_backoff_another_driver_left() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    cfg.record_sessions = true;
    let store = Store::open(&cfg).unwrap();
    put_sized_entry(&store, dir.path(), "evictable", 4096);
    record_auto_gc_outcome(&cfg, 4096, &Default::default());

    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert!(store.contains("evictable"));
    assert_eq!(recorded_gc_runs(&cfg), 0);
    assert_eq!(auto_gc_backoff_interval_for_test(&cfg.cache_dir), Some(600));

    // Once it expires the worker sweeps, fits the store and clears it.
    expire_auto_gc_backoff_for_test(&cfg.cache_dir);
    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert!(!store.contains("evictable"));
    assert_eq!(
        recorded_gc_runs(&cfg),
        1,
        "a store that fits needs no retry"
    );
    assert_eq!(auto_gc_backoff_interval_for_test(&cfg.cache_dir), None);
}

/// The second sweep exists for entries a live build pins. Entries a
/// target directory retains stay retained, so the worker sweeps once.
#[test]
fn auto_gc_worker_retries_only_for_pinned_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1024;
    cfg.record_sessions = true;
    let store = Store::open(&cfg).unwrap();
    put_retained_entry(&store, dir.path(), "retained");
    crate::cli::run_auto_gc_worker(&cfg, std::time::Duration::ZERO);
    assert_eq!(recorded_gc_runs(&cfg), 1);

    let pinned_dir = tempfile::tempdir().unwrap();
    let mut pinned_cfg = test_config(pinned_dir.path().to_path_buf());
    pinned_cfg.max_size = 1024;
    pinned_cfg.record_sessions = true;
    let pinned_store = Store::open(&pinned_cfg).unwrap();
    // Just stored: inside the idle grace, so eviction pins it.
    put_test_entry(&pinned_store, pinned_dir.path(), "pinned");
    crate::cli::run_auto_gc_worker(&pinned_cfg, std::time::Duration::ZERO);
    assert_eq!(recorded_gc_runs(&pinned_cfg), 2);
    assert_eq!(
        auto_gc_backoff_interval_for_test(&pinned_cfg.cache_dir),
        Some(600),
        "two sweeps of one worker record one outcome"
    );
}

/// The backoff is stored and read back across processes, so its clock
/// must be the wall clock, not a constant every process agrees on.
#[test]
fn unix_now_secs_reads_the_wall_clock() {
    let wall = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let before = wall();
    let now = unix_now_secs();
    let after = wall();
    assert!(
        before <= now && now <= after,
        "{before} <= {now} <= {after}"
    );
}

#[test]
fn next_auto_gc_backoff_doubles_to_the_cap_and_clears_under_budget() {
    // max 1000: the trigger is 1100.
    assert_eq!(
        next_auto_gc_backoff(None, 50, 1100, (0, 0), 1000, HeldBytesBudget::LeftOut),
        None
    );
    let first =
        next_auto_gc_backoff(None, 50, 1101, (0, 0), 1000, HeldBytesBudget::LeftOut).unwrap();
    assert_eq!(
        first,
        AutoGcBackoff {
            since: 50,
            interval_secs: 600,
            size_after: 1101,
            held: 0,
            took_ms: 0,
        }
    );
    let second = next_auto_gc_backoff(
        Some(first),
        90,
        2000,
        (0, 0),
        1000,
        HeldBytesBudget::LeftOut,
    )
    .unwrap();
    assert_eq!(
        second,
        AutoGcBackoff {
            since: 90,
            interval_secs: 1200,
            size_after: 2000,
            held: 0,
            took_ms: 0,
        }
    );
    let long = AutoGcBackoff {
        interval_secs: 5000,
        ..second
    };
    assert_eq!(
        next_auto_gc_backoff(Some(long), 90, 2000, (0, 0), 1000, HeldBytesBudget::LeftOut)
            .unwrap()
            .interval_secs,
        7200
    );
    assert_eq!(
        next_auto_gc_backoff(
            Some(second),
            100,
            900,
            (0, 0),
            1000,
            HeldBytesBudget::LeftOut
        ),
        None
    );
}

#[test]
fn auto_gc_backoff_holds_until_it_expires_or_the_store_grows() {
    let backoff = Some(AutoGcBackoff {
        since: 1000,
        interval_secs: 600,
        size_after: 5000,
        held: 0,
        took_ms: 0,
    });
    // max 1000: the slack is 100 bytes.
    assert!(!auto_gc_backoff_holds(None, 1000, 5000, 1000));
    assert!(auto_gc_backoff_holds(backoff, 1599, 5000, 1000));
    assert!(!auto_gc_backoff_holds(backoff, 1600, 5000, 1000));
    assert!(auto_gc_backoff_holds(backoff, 1000, 5100, 1000));
    assert!(!auto_gc_backoff_holds(backoff, 1000, 5101, 1000));
    assert!(auto_gc_backoff_holds(backoff, 1000, 4000, 1000));
}

#[test]
fn record_auto_gc_outcome_persists_the_backoff_until_the_store_fits() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_config(dir.path().to_path_buf());
    cfg.max_size = 1000;
    let before = unix_now_secs();
    record_auto_gc_outcome(&cfg, 5000, &Default::default());
    let backoff = read_auto_gc_backoff(&cfg.cache_dir).unwrap();
    assert_eq!((backoff.interval_secs, backoff.size_after), (600, 5000));
    assert!(backoff.since >= before && backoff.since <= unix_now_secs());
    assert!(!auto_gc_sweep_due(&cfg, 5000));

    record_auto_gc_outcome(&cfg, 5000, &Default::default());
    assert_eq!(
        read_auto_gc_backoff(&cfg.cache_dir).unwrap().interval_secs,
        1200
    );

    let slow = crate::store::GcStats {
        bytes_held: 4200,
        duration_ms: 60_000,
        ..Default::default()
    };
    record_auto_gc_outcome(&cfg, 5000, &slow);
    let record = read_auto_gc_backoff(&cfg.cache_dir).unwrap();
    assert_eq!((record.held, record.took_ms), (4200, 60_000));

    record_auto_gc_outcome(&cfg, 900, &Default::default());
    assert!(!auto_gc_backoff_path(&cfg.cache_dir).exists());
    assert!(auto_gc_sweep_due(&cfg, 5000));
}

/// #131: explain_miss names exactly the key groups whose digests changed
/// vs the crate's last hit in the same tree — and stays silent (and
/// log-read-free) when disabled, on hits, or with no prior hit.
#[test]
fn explain_miss_diff_names_changed_groups() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().to_path_buf());
    config.explain_miss = true;

    let fields_now: std::collections::BTreeMap<String, String> = [
        ("args".to_string(), "bbbb".to_string()),
        ("sources".to_string(), "ssss".to_string()),
    ]
    .into();

    // No prior hit in the log → nothing to diff against.
    assert!(
        explain_miss_diff(
            &config,
            "/w",
            "gkrust",
            "unit",
            EventResult::Miss,
            "newkey",
            &fields_now
        )
        .is_empty()
    );

    let hit: crate::events::BuildEvent = serde_json::from_str(
        r#"{"ts":"2026-07-23T00:00:00Z","crate_name":"gkrust","root":"/w","unit_id":"unit",
                "result":"local_hit","elapsed_ms":1,"size":1,
                "key_fields":{"args":"aaaa","sources":"ssss","link":"llll"}}"#,
    )
    .unwrap();
    events::log_event(&config.event_log_path(), &hit).unwrap();

    let diff = explain_miss_diff(
        &config,
        "/w",
        "gkrust",
        "unit",
        EventResult::Miss,
        "newkey",
        &fields_now,
    );
    assert_eq!(
        diff,
        vec!["args".to_string(), "link".to_string()],
        "changed digest + group missing from the new key both count"
    );

    // The hit has no such group: it did not record one, so nothing changed.
    let mut rendered = fields_now.clone();
    rendered.insert("diagnostic_presentation".to_string(), "pppp".to_string());
    assert_eq!(
        explain_miss_diff(
            &config,
            "/w",
            "gkrust",
            "unit",
            EventResult::Miss,
            "newkey",
            &rendered,
        ),
        ["args", "link"]
    );

    // Same fields as the hit → the difference must be in post-hoc folds.
    let unchanged: std::collections::BTreeMap<String, String> = [
        ("args".to_string(), "aaaa".to_string()),
        ("sources".to_string(), "ssss".to_string()),
        ("link".to_string(), "llll".to_string()),
    ]
    .into();
    assert_eq!(
        explain_miss_diff(
            &config,
            "/w",
            "gkrust",
            "unit",
            EventResult::Miss,
            "newkey",
            &unchanged
        ),
        vec!["salt_or_extra_inputs".to_string()],
    );

    // Off by default / hits: no diagnostics.
    assert!(
        explain_miss_diff(
            &config,
            "/w",
            "gkrust",
            "unit",
            EventResult::LocalHit,
            "newkey",
            &fields_now
        )
        .is_empty()
    );
    config.explain_miss = false;
    assert!(
        explain_miss_diff(
            &config,
            "/w",
            "gkrust",
            "unit",
            EventResult::Miss,
            "newkey",
            &fields_now
        )
        .is_empty()
    );
}

#[test]
fn explain_miss_diff_uses_the_current_compilation_unit() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().to_path_buf());
    config.explain_miss = true;
    let fields =
        |link: &str| std::collections::BTreeMap::from([("link".to_string(), link.to_string())]);
    let hit: crate::events::BuildEvent = serde_json::from_str(
        r#"{"ts":"2026-07-23T00:00:00Z","crate_name":"typst","root":"/w",
            "unit_id":"binary","result":"local_hit","cache_key":"oldkey",
            "elapsed_ms":1,"size":1,"key_fields":{"link":"old"}}"#,
    )
    .unwrap();
    events::log_event(&config.event_log_path(), &hit).unwrap();

    // More recent hits for sibling units or legacy records must not shadow
    // the binary's own baseline, even when their key matches this miss.
    for unit in ["library", "host", "other-version", ""] {
        let mut sibling = hit.clone();
        sibling.unit_id = unit.to_string();
        sibling.cache_key = "newkey".to_string();
        sibling.key_fields = fields("new");
        events::log_event(&config.event_log_path(), &sibling).unwrap();
    }
    for result in [EventResult::Miss, EventResult::Dup] {
        let event = build_event_details(
            &config,
            EventInputs::new("/w", "typst", result, 1)
                .keyed("newkey", 0, FileHashStats::default())
                .key_record(KeyEventRecord {
                    fields: Some(fields("new")),
                    externs: Some(Default::default()),
                    unit_id: Some("binary".to_string()),
                    ..Default::default()
                }),
        );
        assert_eq!(event.key_diff, ["link"]);
    }

    // With no hit for this unit, don't borrow a sibling's or legacy hit.
    assert!(
        explain_miss_diff(
            &config,
            "/w",
            "typst",
            "unseen",
            EventResult::Miss,
            "newkey",
            &fields("new")
        )
        .is_empty()
    );
    // Two empty ids are not evidence that the compilation units match.
    assert!(
        explain_miss_diff(
            &config,
            "/w",
            "typst",
            "",
            EventResult::Miss,
            "newkey",
            &fields("new")
        )
        .is_empty()
    );

    for (unit_id, record_externs) in [(None, true), (Some("binary"), false), (Some(""), true)] {
        let event = build_event_details(
            &config,
            EventInputs::new("/w", "typst", EventResult::Miss, 1)
                .keyed("newkey", 0, FileHashStats::default())
                .key_record(KeyEventRecord {
                    fields: Some(fields("new")),
                    externs: record_externs.then(Default::default),
                    unit_id: unit_id.map(str::to_string),
                    ..Default::default()
                }),
        );
        assert!(event.unit_id.is_empty());
        assert!(event.key_diff.is_empty());
    }
}

#[test]
fn explain_miss_diff_keeps_the_units_name_root_and_hit_policy() {
    for result in [
        EventResult::LocalHit,
        EventResult::PrefetchHit,
        EventResult::RemoteHit,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().to_path_buf());
        config.explain_miss = true;
        let mut hit: crate::events::BuildEvent = serde_json::from_str(
            r#"{"ts":"2026-07-23T00:00:00Z","crate_name":"app","root":"/w",
                "unit_id":"binary","result":"local_hit","cache_key":"oldkey",
                "elapsed_ms":1,"size":1,"key_fields":{"link":"old"}}"#,
        )
        .unwrap();
        hit.result = result;
        events::log_event(&config.event_log_path(), &hit).unwrap();
        for (root, name, result, fields) in [
            ("/other", "app", EventResult::LocalHit, true),
            ("/w", "other", EventResult::LocalHit, true),
            ("/w", "app", EventResult::Miss, true),
            ("/w", "app", EventResult::Dup, true),
            ("/w", "app", EventResult::LocalHit, false),
        ] {
            let mut distractor = hit.clone();
            distractor.root = root.into();
            distractor.crate_name = name.into();
            distractor.result = result;
            distractor.cache_key = "newkey".into();
            distractor.key_fields = if fields {
                std::collections::BTreeMap::from([("link".into(), "new".into())])
            } else {
                Default::default()
            };
            events::log_event(&config.event_log_path(), &distractor).unwrap();
        }
        let current = std::collections::BTreeMap::from([("link".into(), "new".into())]);
        assert_eq!(
            explain_miss_diff(
                &config,
                "/w",
                "app",
                "binary",
                EventResult::Miss,
                "newkey",
                &current
            ),
            ["link"],
        );
        assert_eq!(
            explain_miss_diff(
                &config,
                "/w",
                "app",
                "binary",
                EventResult::Miss,
                "oldkey",
                &current
            ),
            ["none:entry-evicted"],
        );
        assert!(
            explain_miss_diff(
                &config,
                "/w",
                "app",
                "binary",
                EventResult::Miss,
                "newkey",
                &Default::default()
            )
            .is_empty()
        );
    }
}

/// After a deferred compile the keyed flow must never run the compiler
/// again: Cargo has already consumed the first run's artifact
/// notifications, and a second set makes it finish the unit twice.
#[test]
fn a_passthrough_after_a_deferred_compile_keeps_the_first_exit_code() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let args = RustcArgs::parse(&[
        dir.path().join("no-such-rustc").display().to_string(),
        "--crate-name".into(),
        "kt".into(),
        "src/lib.rs".into(),
    ])
    .unwrap();
    let mut key_record = KeyEventRecord::default();
    key_record.absorb(&crate::cache_key::KeyOutputs {
        fields: Some(std::collections::BTreeMap::from([(
            "args".to_string(),
            "aaaa".to_string(),
        )])),
        ..Default::default()
    });
    PRECOMPILED_EXIT.with(|cell| cell.set(Some(0)));
    let exit = passthrough_with_event(
        &config,
        &args,
        "kt",
        "root",
        std::time::Instant::now(),
        "build lock wait failed",
        key_record,
    );
    PRECOMPILED_EXIT.with(|cell| cell.set(None));
    assert_eq!(exit.unwrap(), 0, "the compiler must not run a second time");
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].result, EventResult::Skipped);
    assert_eq!(events[0].skip_reason, "build lock wait failed");
    assert_eq!(
        events[0].key_fields.get("args").map(String::as_str),
        Some("aaaa"),
        "the skipped event keeps the key the compile was keyed with"
    );
    assert!(
        passthrough_with_event(
            &config,
            &args,
            "kt",
            "root",
            std::time::Instant::now(),
            "build lock wait failed",
            KeyEventRecord::default(),
        )
        .is_err(),
        "without a deferred compile the passthrough runs the (missing) compiler"
    );
}

#[test]
fn a_skipped_compile_reports_a_peer_commit_separately_from_an_unavailable_lock() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().to_path_buf());
    for (peer_committed, expected) in [
        (true, "peer-already-committed"),
        (false, "build-lock-unavailable"),
    ] {
        log_event(
            &config,
            EventInputs::new("root", "lib", EventResult::Skipped, 12)
                .keyed("shared-key", 0, FileHashStats::default())
                .skip_reason(compiled_without_lock_reason(peer_committed)),
        );
        let events = crate::events::read_events(&config.event_log_path()).unwrap();
        let event = events.last().unwrap();
        assert_eq!(event.result, EventResult::Skipped);
        assert_eq!(event.cache_key, "shared-key");
        assert_eq!(event.skip_reason, expected);
    }
}

/// The failure handling after a passthrough reads rustc's words only: the
/// key error a failed pre-pass left in the reason, never kache's own.
#[test]
fn only_an_uncacheable_reason_quotes_rustc_output() {
    let error = anyhow::anyhow!("writing /x: Permission denied (os error 13)")
        .context("dep-info pre-pass failed");
    let reason = uncacheable_reason(&error);
    assert_eq!(
        reason,
        "uncacheable|dep-info pre-pass failed: writing /x: Permission denied (os error 13)"
    );
    assert_eq!(
        rustc_output_in(&reason),
        "dep-info pre-pass failed: writing /x: Permission denied (os error 13)"
    );
    for reason in [
        "store lookup failed: Permission denied (os error 13)",
        "adaptive passthrough: uncacheable|x",
        "",
    ] {
        assert_eq!(rustc_output_in(reason), "", "{reason}");
    }
}

#[test]
fn native_runtime_warmup_reason_survives_error_contexts() {
    assert_eq!(
        crate::cache_key::NativeRuntimeHashesWarming.to_string(),
        "native runtime warmup"
    );
    let error = anyhow::Error::new(crate::cache_key::NativeRuntimeHashesWarming)
        .context("preparing selected runtime libraries")
        .context("determining native Windows MSVC link identity");
    let reason = uncacheable_reason(&error);
    assert_eq!(reason, "native runtime warmup");
    assert_eq!(rustc_output_in(&reason), "");
    assert!(
        error
            .downcast_ref::<crate::cache_key::NativeRuntimeHashesWarming>()
            .is_some()
    );
}

#[cfg(unix)]
#[test]
fn native_runtime_warmup_passthrough_runs_the_compiler_and_keeps_its_exit_status() {
    let dir = tempfile::tempdir().unwrap();
    let compiler = dir.path().join("rustc");
    let marker = dir.path().join("compiler-ran");
    kache_fs::testutil::write_executable(
        &compiler,
        "#!/bin/sh\nprintf ran > \"$KACHE_TEST_RUNTIME_MARKER\"\nexit 37\n",
    );
    let invocation = crate::invocation::InvocationEnv::from_parts(
        [("KACHE_TEST_RUNTIME_MARKER", marker.as_os_str().to_owned())],
        Some(dir.path().to_path_buf()),
        None,
        dir.path().to_path_buf(),
    );
    let args = RustcArgs::parse_for(
        &[
            compiler.display().to_string(),
            "--crate-name".into(),
            "warmup".into(),
            "input.rs".into(),
        ],
        &invocation,
    )
    .unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.scheduler = true;
    let reason = uncacheable_reason(&anyhow::Error::new(
        crate::cache_key::NativeRuntimeHashesWarming,
    ));
    let status = passthrough_with_event(
        &config,
        &args,
        "warmup",
        "root",
        std::time::Instant::now(),
        reason,
        KeyEventRecord::default(),
    )
    .unwrap();
    assert_eq!(status, 37);
    assert_eq!(std::fs::read(&marker).unwrap(), b"ran");
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].result, EventResult::Passthrough);
    assert_eq!(events[0].passthrough_reason, "native runtime warmup");
    assert_eq!(events[0].exit_code, Some(37));
    assert!(config.cache_dir.join("scheduler").is_dir());
}

#[test]
fn restore_events_keep_the_debug_bundle_limit_cause() {
    use crate::compiler::{PostRestoreAction, platform::tests::CountingPlatform};

    let dir = tempfile::tempdir().unwrap();
    let tar_path = dir.path().join("oversized.dsym.tar");
    let mut header = tar::Header::new_gnu();
    header
        .set_path("Contents/Resources/DWARF/oversized")
        .unwrap();
    header.set_mode(0o644);
    header.set_size(8_589_934_593);
    header.set_cksum();
    std::fs::write(&tar_path, header.as_bytes()).unwrap();
    let error = PostRestoreAction::UnpackDebugBundle
        .apply(
            &tar_path,
            &CountingPlatform::new(),
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
        )
        .unwrap_err()
        .context("rustc restore: applying UnpackDebugBundle");

    let config = test_config(dir.path().join("cache"));
    log_event(
        &config,
        EventInputs::new("root", "oversized", EventResult::Skipped, 0)
            .skip_reason(restore_failure_reason(&error)),
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(
        events.last().unwrap().skip_reason,
        "restore failed: rustc restore: applying UnpackDebugBundle: debug bundle exceeds the 8589934592-byte extraction cap"
    );
}

/// A restore failure can quote a tar entry name from a remote archive. Its
/// newline becomes a space, so the persisted reason cannot break the row
/// `kache report` prints it in.
#[test]
fn restore_failure_reasons_flatten_archive_text() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let mut header = tar::Header::new_gnu();
    header.set_size(0);
    header.set_mode(0o644);
    header.set_entry_type(tar::EntryType::Symlink);
    let mut builder = tar::Builder::new(Vec::new());
    builder
        .append_link(&mut header, "dwarf\nforged row", "/etc/passwd")
        .unwrap();
    let bundle = builder.into_inner().unwrap();
    let hash = blake3::hash(&bundle).to_hex().to_string();
    create_blob(&store, &hash, &bundle);
    let deps = dir.path().join("target").join("debug").join("deps");
    std::fs::create_dir_all(&deps).unwrap();

    let error = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached_file("foo.dsym.tar", &hash),
        &deps.join("foo.dsym.tar"),
        ArtifactKind::DebugBundle,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform::current(),
        "rustc restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap_err();

    assert_eq!(
        restore_failure_reason(&error),
        "restore failed: rustc restore: applying UnpackDebugBundle: \
         debug bundle entry is a link (rejected): dwarf forged row"
    );
}

#[test]
fn a_prestage_candidate_is_a_stored_file_of_at_least_the_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str, len: u64| {
        let path = dir.path().join(name);
        std::fs::File::create(&path).unwrap().set_len(len).unwrap();
        (path, name.to_string())
    };
    let below = file("below", crate::prestage::MIN_BYTES - 1);
    let at = file("at", crate::prestage::MIN_BYTES);
    assert!(!stores_prestage_candidate(std::slice::from_ref(&below)));
    assert!(stores_prestage_candidate(&[below, at]));
}

/// A staged copy is taken only for a large file restored as a private
/// copy; a linked restore leaves it alone.
#[test]
fn only_a_large_private_copy_takes_a_staged_copy() {
    let dir = tempfile::tempdir().unwrap();
    let blob = dir.path().join("blob");
    std::fs::write(&blob, b"an executable").unwrap();
    let hash = blake3::hash(b"an executable").to_hex().to_string();
    let dest = dir.path().join("app-0123456789abcdef");
    crate::prestage::stage_for_test(&dest, &blob, &hash);
    let staged = crate::prestage::staged_path(&dest, &hash).unwrap();
    let mut file = cached_file("app-0123456789abcdef", &hash);

    file.size = crate::prestage::MIN_BYTES;
    assert!(!take_prestaged(link::LinkStrategy::Hardlink, &file, &dest));
    assert!(staged.exists() && !dest.exists());
    file.size = crate::prestage::MIN_BYTES - 1;
    assert!(!take_prestaged(link::LinkStrategy::Copy, &file, &dest));
    assert!(staged.exists() && !dest.exists());
    file.size = crate::prestage::MIN_BYTES;
    assert!(take_prestaged(link::LinkStrategy::Copy, &file, &dest));
    assert_eq!(std::fs::read(&dest).unwrap(), b"an executable");
}

/// Only large executables restored as private copies are recorded: not
/// small ones, and not large outputs that restore as links.
#[test]
fn only_large_private_copies_are_recorded_for_prestaging() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let out_dir = dir.path().join("target/debug/deps");
    let args = rustc_args(&[
        "rustc",
        "main.rs",
        "--crate-name",
        "app",
        "--crate-type",
        "bin",
        "--out-dir",
        out_dir.to_str().unwrap(),
        "-C",
        "extra-filename=-0123456789abcdef",
    ]);
    let file = |name: &str, size: u64, executable: bool| {
        let mut file = cached_file(name, &"a".repeat(64));
        file.size = size;
        file.executable = executable;
        file
    };
    let meta = entry_meta(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        vec![
            file("app-0123456789abcdef", crate::prestage::MIN_BYTES, true),
            file(
                "tool-0123456789abcdef",
                crate::prestage::MIN_BYTES - 1,
                true,
            ),
            file(
                "libapp-0123456789abcdef.rlib",
                crate::prestage::MIN_BYTES,
                false,
            ),
        ],
        &["link"],
    );
    remember_prestaged_executables(&config, &RustcCompiler::new(), &args, &out_dir, None, &meta);
    assert_eq!(
        crate::prestage::recorded_dests(&config.cache_dir),
        vec![out_dir.join("app-0123456789abcdef")]
    );
}

/// In `-o` mode the primary output goes to the exact `-o` path, and
/// every other output into the output directory.
#[test]
fn artifact_target_path_keeps_the_exact_output_path() {
    let args = rustc_args(&["rustc", "main.rs", "--crate-name", "app", "-o", "out/app"]);
    let elsewhere = Path::new("/elsewhere");
    assert_eq!(
        artifact_target_path(&args, elsewhere, "app"),
        PathBuf::from("out/app")
    );
    assert_eq!(
        artifact_target_path(&args, elsewhere, "app.d"),
        elsewhere.join("app.d")
    );
    assert_eq!(rustc_output_dir(&args), Some(PathBuf::from("out")));
}

#[test]
fn prestaging_relative_outputs_keeps_each_invocations_worktree() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let mut expected = Vec::new();
    std::thread::scope(|threads| {
        for (client, output_dir, name) in [
            ("ordinary", "target/debug/deps", "app"),
            (
                "build-script",
                "target/debug/build/unit",
                "build_script_build",
            ),
        ] {
            let root = dir.path().join(client);
            std::fs::create_dir(&root).unwrap();
            let output = format!("{output_dir}/{name}");
            expected.push(root.join(&output));
            let config = &config;
            threads.spawn(move || {
                let env = crate::invocation::InvocationEnv::from_parts(
                    std::iter::empty::<(String, String)>(),
                    Some(root.clone()),
                    None,
                    root,
                );
                let args = RustcArgs::parse_for(
                    &s(&[
                        "rustc",
                        "main.rs",
                        "--crate-name",
                        name,
                        "--crate-type",
                        "bin",
                        "--out-dir",
                        output_dir,
                        "-o",
                        &output,
                    ]),
                    &env,
                )
                .unwrap();
                let mut file = cached_file(name, &"a".repeat(64));
                file.size = crate::prestage::MIN_BYTES;
                file.executable = true;
                let meta = entry_meta(&"b".repeat(64), vec![file], &["link"]);
                remember_prestaged_executables(
                    config,
                    &RustcCompiler::new(),
                    &args,
                    Path::new(output_dir),
                    None,
                    &meta,
                );
            });
        }
    });
    let mut recorded = crate::prestage::recorded_dests(&config.cache_dir);
    expected.sort();
    recorded.sort();
    assert_eq!(recorded, expected);
}

/// Prestage records and hints go to the target directory itself, also
/// for a build script compiled into `<profile>/build/<unit>`, where
/// `RustcArgs::target_dir` answers the profile directory.
#[test]
fn only_a_workspace_records_the_target_it_builds_into() {
    let home = Path::new("/home/dev/.cargo");
    assert!(owns_its_target(Path::new("/src/app"), Some(home)));
    assert!(owns_its_target(Path::new("/src/app"), None));
    // `cargo build -p rand_chacha`: a registry package is primary too.
    let registry = home.join("registry/src/index.crates.io-1949cf8c6b5b557f/rand_chacha-0.9.0");
    assert!(!owns_its_target(&registry, Some(home)));
    assert!(
        !owns_its_target(&registry, None),
        "known by its layout alone"
    );
    // A Git dependency's checkout, possibly a member below the repository.
    let git = home.join("git/checkouts/serde-1a2b3c/4d5e6f7/serde_derive");
    assert!(!owns_its_target(&git, Some(home)));
}

#[test]
fn prestage_target_dir_is_the_target_root_for_every_unit() {
    let dir = tempfile::tempdir().unwrap();
    let target_root = dir.path().join("target");
    let parse = |out_dir: &str, target: Option<&str>| {
        let mut argv = vec![
            "rustc".to_string(),
            "--crate-name".to_string(),
            "build_script_build".to_string(),
            "build.rs".to_string(),
            "--out-dir".to_string(),
            target_root.join(out_dir).to_string_lossy().into_owned(),
        ];
        if let Some(target) = target {
            argv.extend(["--target".to_string(), target.to_string()]);
        }
        RustcArgs::parse(&argv).unwrap()
    };
    let root = Some(target_root.clone());
    for (out_dir, target) in [
        ("debug/build/app-0123456789abcdef", None),
        ("debug/build/app/0123456789abcdef/out", None),
        ("debug/deps", None),
        (
            "x86_64-unknown-linux-gnu/debug/deps",
            Some("x86_64-unknown-linux-gnu"),
        ),
    ] {
        assert_eq!(
            prestage_target_dir(&parse(out_dir, target)),
            root,
            "{out_dir}"
        );
    }
    assert_eq!(
        parse("debug/build/app-0123456789abcdef", None).target_dir(),
        Some(target_root.join("debug")),
        "the case prestage_target_dir corrects"
    );
}

#[test]
fn compile_before_key_needs_a_local_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().to_path_buf());
    let parse = |argv: &[&str]| {
        RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let cargo_like = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--emit=dep-info,metadata",
        "--out-dir",
        "/t/debug/deps",
    ]);
    let no_dep_info = parse(&[
        "rustc",
        "--crate-name",
        "kt",
        "src/lib.rs",
        "--emit=link",
        "--out-dir",
        "/t/debug/deps",
    ]);
    assert!(
        deferral_allowed(&config, &cargo_like, false, None),
        "predictions off still defers a provable miss"
    );
    config.input_predictions = true;
    assert!(deferral_allowed(&config, &cargo_like, false, None));
    assert!(
        !deferral_allowed(&config, &no_dep_info, false, None),
        "nothing to key from"
    );
    config.deferred_discovery = false;
    assert!(
        !deferral_allowed(&config, &cargo_like, false, None),
        "switched off"
    );
    config.deferred_discovery = true;
    assert!(
        !deferral_allowed(&config, &cargo_like, true, None),
        "a managed unit that must key first"
    );
    config.fallback = Some("sccache".to_string());
    assert!(
        !deferral_allowed(&config, &cargo_like, false, None),
        "fallback store"
    );
    config.fallback = None;
    config.readonly_store = Some(PathBuf::from("/srv/host-store"));
    assert!(
        !deferral_allowed(&config, &cargo_like, false, None),
        "a read-only store may hold the entry: key before compiling"
    );
    config.readonly_store = None;
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    assert!(
        !deferral_allowed(&config, &cargo_like, false, None),
        "remote configured"
    );
}

fn test_config(cache_dir: PathBuf) -> Config {
    crate::test_support::test_config(cache_dir)
}

#[test]
fn rows_are_asked_of_the_remote_only_with_predictions_and_a_remote() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().to_path_buf());
    config.remote = None;
    config.input_predictions = true;
    assert!(!fetches_remote_predictions(&config));
    config.remote = Some(crate::config::RemoteConfig {
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".to_string(),
        backend: crate::config::RemoteBackendConfig::Filesystem(
            crate::config::FilesystemRemoteConfig {
                root: dir.path().join("remote"),
                atomic_write_dir: dir.path().join("staging"),
            },
        ),
    });
    assert!(fetches_remote_predictions(&config));
    config.input_predictions = false;
    assert!(!fetches_remote_predictions(&config));
}

#[test]
fn configured_rustc_depinfo_roots_cover_every_restorable_anchor() {
    // This is the set the store side relativizes dep-info against. Losing a
    // root leaves a live producer path in the stored `.d`, so a relocated
    // hit lets cargo validate freshness against the donor's worktree
    // instead of the consumer's (#760).
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().canonicalize().unwrap();
    let workspace = base.join("workspace");
    let cwd = workspace.join("member");
    let target = base.join("shared-target");
    let vendored = base.join("vendored-sources");
    for path in [&workspace, &cwd, &target, &vendored] {
        std::fs::create_dir_all(path).unwrap();
    }

    let config = Config {
        base_dirs: vec![vendored.to_string_lossy().into_owned()],
        ..test_config(base.join("cache"))
    };
    let env = crate::invocation::InvocationEnv::from_parts(
        std::iter::empty::<(String, String)>(),
        Some(cwd.clone()),
        None,
        base.clone(),
    );
    let roots =
        configured_rustc_depinfo_roots(&config, Some(&workspace), Some(&target), None, &env);

    let found = |root: &Path, sentinel: &str| {
        roots
            .iter()
            .any(|(path, depinfo_sentinel, _)| path == root && depinfo_sentinel == sentinel)
    };
    assert!(
        found(&workspace, "__kache_workspace__/"),
        "workspace root missing from {roots:?}"
    );
    assert!(found(&cwd, "__kache_cwd__/"), "cwd missing from {roots:?}");
    assert!(
        found(&target, "__kache_target_rule__/"),
        "external target root missing from {roots:?}"
    );
    assert!(
        found(&vendored, "__kache_base_dir_0__/"),
        "configured base dir missing from {roots:?}"
    );

    // Priorities are what break ties when roots nest, so they must be the
    // real ranks rather than a uniform placeholder.
    let workspace_priority = roots
        .iter()
        .find(|(path, _, _)| path == &workspace)
        .map(|(_, _, priority)| *priority)
        .unwrap();
    let target_priority = roots
        .iter()
        .find(|(path, _, _)| path == &target)
        .map(|(_, _, priority)| *priority)
        .unwrap();
    assert!(
        workspace_priority > target_priority,
        "the workspace must outrank an external target ({workspace_priority} vs {target_priority})"
    );
}

#[test]
fn input_race_store_suppression_truth_table() {
    for extra_inputs_racy in [false, true] {
        for sources_changed in [false, true] {
            for guard_enabled in [false, true] {
                for key_inputs_changed in [false, true] {
                    assert_eq!(
                        should_skip_cache_store_for_input_race(
                            extra_inputs_racy,
                            sources_changed,
                            guard_enabled,
                            key_inputs_changed,
                        ),
                        extra_inputs_racy
                            || sources_changed
                            || (guard_enabled && key_inputs_changed),
                        "racy={extra_inputs_racy} sources={sources_changed} \
                         guard={guard_enabled} changed={key_inputs_changed}"
                    );
                }
            }
        }
    }
}

#[test]
fn key_inputs_changed_excuses_skewed_clocks_but_not_real_changes() {
    use crate::cache_key::ObservedFingerprint;

    // No tripped flag: nothing to excuse, whatever was recorded.
    assert!(!key_inputs_changed_during_compile(
        false,
        &crate::cache_key::GuardedInputs::default()
    ));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    let recorded = ObservedFingerprint::from_path(&file).unwrap();
    assert!(!key_inputs_changed_during_compile(
        false,
        &vec![recorded.clone()].into()
    ));
    // Tripped flag with nothing verifiable stays a refusal.
    assert!(key_inputs_changed_during_compile(
        true,
        &crate::cache_key::GuardedInputs::default()
    ));
    #[cfg(unix)]
    {
        // Tripped flag, untouched inputs: a skewed clock, not a race.
        assert!(!key_inputs_changed_during_compile(
            true,
            &vec![recorded.clone()].into()
        ));
        // Tripped flag, rewritten inputs: a real race.
        std::fs::write(&file, b"pub fn x() { 1 }").unwrap();
        assert!(key_inputs_changed_during_compile(
            true,
            &vec![recorded.clone()].into()
        ));
    }
}

/// A save that lands after a key taken before the compile, and before rustc
/// reads the file, trips no wall-clock flag: the stamp was old when the key
/// read it. With the guard on, the moved fingerprint refuses the store by
/// itself. A link to the file moves only its change time and does not.
#[test]
fn a_keyed_input_moved_since_the_key_refuses_without_a_tripped_flag() {
    use crate::cache_key::ObservedFingerprint;

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("input.rs");
    std::fs::write(&file, b"pub fn x() {}").unwrap();
    // Old, so the save below gets another write time on any clock.
    filetime::set_file_mtime(&file, filetime::FileTime::from_unix_time(1_000_000, 0)).unwrap();
    let recorded = ObservedFingerprint::from_path(&file).unwrap();
    let changed = || key_inputs_changed_during_compile(false, &vec![recorded.clone()].into());
    assert!(!changed(), "nothing moved");
    #[cfg(unix)]
    {
        std::fs::hard_link(&file, dir.path().join("linked.rs")).unwrap();
        assert!(!changed(), "a new link changes no byte");
        // Same size and write time, another inode.
        let replacement = dir.path().join("replacement.rs");
        std::fs::write(&replacement, b"pub fn z() {}").unwrap();
        filetime::set_file_mtime(
            &replacement,
            filetime::FileTime::from_unix_time(1_000_000, 0),
        )
        .unwrap();
        std::fs::rename(&replacement, &file).unwrap();
        assert!(changed(), "a replacement with the same size and write time");
        std::fs::remove_file(&file).unwrap();
        std::fs::rename(dir.path().join("linked.rs"), &file).unwrap();
        assert!(!changed(), "the original file is back");
    }
    std::fs::write(&file, b"pub fn y() {}").unwrap();
    assert!(changed(), "a save of the same length moved the write time");
    std::fs::remove_file(&file).unwrap();
    assert!(changed(), "a file gone since the key read it");
}

/// A key derived after the compile hashed its inputs after rustc read them.
/// A dep-info source written since the invocation began refuses its store
/// with the modified-input guard off, unless a fingerprint of that file taken
/// before the compile still matches it and had settled when it was taken. An
/// extern whose ctime moved, as store ingest moves it on a filesystem without
/// reflinks, does not. A write can carry a stamp a clock tick below the
/// start.
#[test]
fn a_source_written_during_the_compile_refuses_a_key_derived_after_it() {
    use crate::cache_key::{FileFingerprint, ObservedFingerprint};

    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("lib.rs");
    let module = dir.path().join("a.rs");
    let rmeta = dir.path().join("libdep.rmeta");
    std::fs::write(&source, b"mod a;").unwrap();
    std::fs::write(&module, b"pub fn g() {}").unwrap();
    std::fs::write(&rmeta, b"metadata").unwrap();
    let fingerprint = |path: &Path| FileFingerprint::from_path(path).unwrap();
    let sources: std::collections::HashSet<String> = [&source, &module]
        .iter()
        .map(|path| fingerprint(path).path)
        .collect();
    let before_writes = [fingerprint(&source), fingerprint(&module)];
    let last_write = before_writes
        .iter()
        .map(|input| input.mtime_ns.max(input.ctime_ns))
        .max()
        .unwrap();
    // Past every stamp window, and off any 10 ms boundary, so the stamps
    // below get the fine window.
    let start = (last_write / 1_000_000_000 + 3) * 1_000_000_000 + 500_000_007;
    let at = |input: &FileFingerprint, ns: i64| FileFingerprint {
        mtime_ns: ns,
        ctime_ns: ns,
        ..input.clone()
    };
    // What the key hashed after the compile.
    let hashed_after = |fingerprint: FileFingerprint| ObservedFingerprint {
        fingerprint,
        observed_ns: start + 10,
    };

    // Only the extern moved: nothing the compile read was written.
    let hashed = [
        hashed_after(fingerprint(&source)),
        hashed_after(fingerprint(&module)),
        hashed_after(at(&fingerprint(&rmeta), start + 5)),
    ];
    assert!(sources_written_since(&hashed, &sources, start).is_empty());

    // A written source with no fingerprint from before the compile refuses,
    // although its own fingerprint matches the file.
    let hashed = [
        hashed_after(fingerprint(&source)),
        hashed_after(at(&fingerprint(&module), start + 5)),
    ];
    let written = sources_written_since(&hashed, &sources, start);
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(emitted_sources_changed_during_compile(
        &written,
        &crate::cache_key::GuardedInputs::default()
    ));
    assert!(sources_written_since(&hashed, &sources, 0).is_empty());

    // A source the hasher recorded nothing for counts as written.
    let unrecorded = sources_written_since(&[hashed_after(fingerprint(&source))], &sources, start);
    assert_eq!(unrecorded.len(), 1, "{unrecorded:?}");
    assert_eq!(unrecorded[0].path, fingerprint(&module).path);

    let edge = at(
        &fingerprint(&module),
        start - crate::cache_key::FINE_STAMP_WINDOW_NS,
    );
    let edge_hashed = [
        hashed_after(fingerprint(&source)),
        hashed_after(edge.clone()),
    ];
    assert_eq!(sources_written_since(&edge_hashed, &sources, start), [edge]);
    let below = at(
        &fingerprint(&module),
        start - crate::cache_key::FINE_STAMP_WINDOW_NS - 1,
    );
    let below_hashed = [hashed_after(fingerprint(&source)), hashed_after(below)];
    assert!(sources_written_since(&below_hashed, &sources, start).is_empty());

    #[cfg(unix)]
    {
        // Taken before the compile, `late` nanoseconds after the stamp
        // settled.
        let taken = |path: &Path, late: i64| {
            let fingerprint = fingerprint(path);
            let changed = fingerprint.mtime_ns.max(fingerprint.ctime_ns);
            ObservedFingerprint {
                fingerprint,
                observed_ns: changed + crate::cache_key::HASH_SETTLE_NS + late,
            }
        };
        // A settled fingerprint that still matches excuses it: a skewed
        // clock, not a race.
        let earlier = [taken(&module, 0)];
        assert!(!emitted_sources_changed_during_compile(
            &written,
            &earlier.to_vec().into()
        ));
        // One taken inside the window does not: a write in the same tick
        // would have kept it matching.
        assert!(emitted_sources_changed_during_compile(
            &written,
            &vec![taken(&module, -1)].into()
        ));
        // One of another file does not.
        assert!(emitted_sources_changed_during_compile(
            &written,
            &vec![taken(&source, 0)].into()
        ));
        // A file rewritten since its earlier fingerprint refuses.
        std::fs::write(&module, b"pub fn g() { 1 }").unwrap();
        assert!(emitted_sources_changed_during_compile(
            &written,
            &earlier.to_vec().into()
        ));
    }
}

#[test]
fn key_measurements_include_extra_input_time_stats_and_races() {
    let local = FileHashStats {
        cache_hits: 11,
        cache_misses: 13,
        bytes_hashed: 17,
    };
    let extra = FileHashStats {
        cache_hits: 2,
        cache_misses: 3,
        bytes_hashed: 5,
    };

    let (key_ms, combined, too_new) = combine_key_measurements(19, 7, local, extra, false, true);
    assert_eq!(key_ms, 26);
    assert_eq!(combined.cache_hits, 13);
    assert_eq!(combined.cache_misses, 16);
    assert_eq!(combined.bytes_hashed, 22);
    assert!(too_new, "an extra input race must propagate");

    assert!(combine_key_measurements(0, 0, local, extra, true, false).2);
    assert!(!combine_key_measurements(0, 0, local, extra, false, false).2);
}

#[test]
fn only_active_extra_inputs_make_unreadable_cached_dep_info_immediately_fatal() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.d");
    assert_eq!(read_cached_dep_info_blob(&missing, false).unwrap(), None);
    assert!(read_cached_dep_info_blob(&missing, true).is_err());

    let readable = dir.path().join("readable.d");
    std::fs::write(&readable, "foo: src/lib.rs\n").unwrap();
    assert_eq!(
        read_cached_dep_info_blob(&readable, true).unwrap(),
        Some("foo: src/lib.rs\n".to_string())
    );
}

#[test]
fn adaptive_mode_requires_opt_in_without_explicit_preservation() {
    let mut config = test_config(PathBuf::from("cache"));
    for (adaptive, preserve, expected) in [
        (false, false, false),
        (false, true, false),
        (true, true, false),
        (true, false, true),
    ] {
        config.adaptive_incremental = adaptive;
        config.preserve_incremental = preserve;
        assert_eq!(adaptive_mode_enabled(&config), expected);
    }

    let without_incremental = rustc_args(&["rustc", "src/lib.rs"]);
    let with_incremental = rustc_args(&["rustc", "src/lib.rs", "-Cincremental=incremental"]);
    config.preserve_incremental = false;
    assert!(!preserve_incremental_requested(&config, &with_incremental));
    config.preserve_incremental = true;
    assert!(!preserve_incremental_requested(
        &config,
        &without_incremental
    ));
    assert!(preserve_incremental_requested(&config, &with_incremental));
}

#[test]
fn incremental_force_list_requires_incremental_and_managed_layout() {
    let mut config = test_config(PathBuf::from("cache"));
    config.adaptive_incremental = false;
    assert!(
        !config.incremental_crate_forced("tap_lib"),
        "empty force-list must force nothing"
    );
    config.incremental_crates =
        crate::config::normalize_incremental_crates(["tap-lib".to_string()]);
    // Matching is against rustc's crate name; spelling normalization does
    // not make the Cargo package name authoritative.
    assert!(config.incremental_crate_forced("tap_lib"));
    assert!(config.incremental_crate_forced("tap-lib"));
    assert!(!config.incremental_crate_forced("other"));

    let no_incremental = rustc_args(&["rustc", "--crate-name", "tap_lib", "src/lib.rs"]);
    assert!(!force_incremental_requested(&config, &no_incremental));
    assert!(
        managed_incremental_unit(&config, &no_incremental, || {
            panic!("hidden-input discovery must not run for an ineligible invocation")
        })
        .is_none()
    );

    let temp = tempfile::tempdir().unwrap();
    let args = eligible_incremental_args(&temp, "tap_lib");
    assert!(force_incremental_requested(&config, &args));
    let unit = managed_incremental_unit(&config, &args, || false).unwrap();
    let lease = unit.try_immediate().unwrap();
    let compiler_args = lease.compiler_args(&args);
    let original = args.incremental.as_ref().unwrap().display().to_string();
    assert!(
        compiler_args
            .iter()
            .any(|arg| arg.contains("incremental.kache-auto") && arg.ends_with("rustc")),
        "force-list must use policy-owned incremental state: {compiler_args:?}"
    );
    assert!(
        !compiler_args.iter().any(|arg| arg.ends_with(&original)),
        "the original Cargo incremental path must never reach rustc"
    );
    assert!(!lease.finish(CompileOutcome::Abnormal));
}

#[test]
fn force_list_never_retries_through_adaptive_seed_policy() {
    let mut config = test_config(PathBuf::from("cache"));
    config.adaptive_incremental = true;
    config.incremental_crates = vec!["tap_lib".to_string()];
    let args = rustc_args(&[
        "rustc",
        "--crate-name",
        "tap_lib",
        "src/lib.rs",
        "-Cincremental=incremental",
    ]);

    assert!(force_incremental_requested(&config, &args));
    assert!(adaptive_mode_enabled(&config));
    assert!(
        !adaptive_seed_allowed(&config, &args),
        "a force-listed invocation must not enter adaptive seed policy"
    );

    config.incremental_crates.clear();
    assert!(adaptive_seed_allowed(&config, &args));
    config.adaptive_incremental = false;
    assert!(!adaptive_seed_allowed(&config, &args));
}

#[test]
fn only_a_unit_that_can_take_an_incremental_lane_keys_first() {
    for (managed, force_listed, policy_state, expected) in [
        (false, true, true, false),
        (true, false, false, false),
        (true, true, false, true),
        (true, false, true, true),
    ] {
        assert_eq!(
            managed_unit_keys_first(managed, force_listed, policy_state),
            expected,
            "managed={managed} force_listed={force_listed} policy_state={policy_state}"
        );
    }
}

#[test]
fn both_deferred_compile_reentries_are_recognized() {
    for (precompiled, emitted_closure_waiting, expected) in [
        (false, false, false),
        (true, false, true),
        (false, true, true),
        (true, true, true),
    ] {
        assert_eq!(
            reentered_after_deferred_compile(precompiled, emitted_closure_waiting),
            expected,
            "precompiled={precompiled} emitted_closure_waiting={emitted_closure_waiting}"
        );
    }
}

#[test]
fn force_list_hidden_inputs_and_cache_exclusions_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let mut config = test_config(temp.path().join("cache"));
    config.adaptive_incremental = false;
    config.incremental_crates = vec!["tap_lib".to_string()];
    let args = eligible_incremental_args(&temp, "tap_lib");

    assert!(managed_incremental_unit(&config, &args, || true).is_none());
    assert!(incremental_fast_path_allowed(false, false, false, false));
    assert!(!incremental_fast_path_allowed(false, true, false, false));
    assert!(!incremental_fast_path_allowed(false, false, true, false));
    assert!(!incremental_fast_path_allowed(true, false, false, false));
    assert!(
        !incremental_fast_path_allowed(false, false, false, true),
        "a re-entry after a deferred compile must not start a second compile"
    );
    // Either refusal alone keeps a unit off the fast path.
    assert!(!unit_refuses_caching(false, false));
    assert!(unit_refuses_caching(true, false));
    assert!(unit_refuses_caching(false, true));
    assert!(unit_refuses_caching(true, true));

    let stripped: Vec<_> = compile::strip_incremental_flags(&args.all_args)
        .into_iter()
        .cloned()
        .collect();
    assert!(
        !stripped.iter().any(|arg| arg.contains("incremental=")),
        "a rejected force-list invocation must retain the safe cache argv"
    );
}

#[test]
fn incremental_cleanup_requires_opt_in_without_preservation() {
    let mut config = test_config(PathBuf::from("cache"));
    for (clean, preserve, expected) in [
        (false, false, false),
        (false, true, false),
        (true, true, false),
        (true, false, true),
    ] {
        config.clean_incremental = clean;
        config.preserve_incremental = preserve;
        assert_eq!(incremental_cleanup_enabled(&config), expected);
    }

    assert!(disable_incremental_env(false));
    assert!(!disable_incremental_env(true));
}

#[test]
fn adaptive_policy_guard_tracks_kache_semantic_inputs() {
    const ENV_KEY: &str = "KACHE_WRAPPER_POLICY_GUARD_TEST";

    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    let baseline = adaptive_policy_guard(&config);

    config.seed_incremental = false;
    assert_ne!(adaptive_policy_guard(&config), baseline);
    config.seed_incremental = true;

    config.key_salt = Some("salt-a".to_string());
    assert_ne!(adaptive_policy_guard(&config), baseline);
    config.key_salt = None;

    let _env = TestEnvGuard::set(ENV_KEY, "value-a");
    config.key_env_vars = vec![ENV_KEY.to_string()];
    let env_a = adaptive_policy_guard(&config);
    unsafe { std::env::set_var(ENV_KEY, "value-b") };
    assert_ne!(adaptive_policy_guard(&config), env_a);
    config.key_env_vars.clear();

    config.base_dirs = vec![dir.path().display().to_string()];
    assert_ne!(adaptive_policy_guard(&config), baseline);
}

#[cfg(unix)]
#[test]
fn only_plain_rustc_and_clippy_look_for_a_seed() {
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let _cache =
        crate::config::tests::set_env_for_test("KACHE_CACHE_DIR", Some(temp.path().as_os_str()));
    let config = test_config(temp.path().join("cache"));
    let program = |name: &str, version: &str| {
        let path = temp.path().join(name);
        let script = format!("#!/bin/sh\nprintf '{version}\\n'\n");
        kache_fs::testutil::write_executable(&path, &script);
        path.display().to_string()
    };
    let rustc = program("rustc", "rustc 1.98.0 (test)");
    let old_rustc = program("rustc-old", "rustc 1.97.0 (test)");
    let clippy = program("clippy-driver", "clippy 0.1.98 (test)");
    let other = program("dylint-driver", "rustc 1.98.0 (test)");
    let looks = |chain: &[&str]| {
        let argv: Vec<String> = chain
            .iter()
            .chain(&["--crate-name", "sample", "src/lib.rs"])
            .map(|arg| (*arg).to_owned())
            .collect();
        automatic_seeding_enabled(&config, &RustcArgs::parse(&argv).unwrap())
    };
    assert!(looks(&[&rustc]));
    assert!(looks(&[&clippy, &rustc]));
    assert!(!looks(&[&clippy, &old_rustc]), "the inner rustc decides");
    assert!(
        !looks(&[&other, &rustc]),
        "another driver's inputs are unknown"
    );
}

#[test]
fn automatic_donors_are_every_other_live_built_target_most_recent_first() {
    let temp = tempfile::tempdir().unwrap();
    let current = temp.path().join("current");
    std::fs::create_dir(&current).unwrap();
    let entry = |path: PathBuf, discovered| crate::store::TrackedTargetRoot {
        identity: kache_store::filesystem::directory_identity(&path).unwrap(),
        workspace_root: temp.path().to_path_buf(),
        path,
        first_seen: 0,
        last_seen: 0,
        rustc: None,
        discovered,
    };
    let mut targets = Vec::new();
    for index in 0..10 {
        let path = temp.path().join(format!("target-{index}"));
        std::fs::create_dir(&path).unwrap();
        targets.push(entry(path, false));
    }
    let discovered = temp.path().join("discovered");
    std::fs::create_dir(&discovered).unwrap();
    targets.push(entry(discovered, true));
    let stale = temp.path().join("replaced");
    std::fs::create_dir(&stale).unwrap();
    let mut stale = entry(stale, false);
    stale.identity.inode = stale.identity.inode.wrapping_add(1);
    targets.push(stale);
    targets.push(entry(current.clone(), false));
    targets.push(entry(current.join("."), false));
    assert_eq!(MAX_SEED_DONOR_TARGETS, 128);
    let chosen = worktree_donor_profiles(&current, Path::new("debug"), targets.clone());
    let expected: Vec<PathBuf> = (0..10)
        .rev()
        .map(|index| temp.path().join(format!("target-{index}")).join("debug"))
        .collect();
    assert_eq!(chosen, expected);
    assert!(
        worktree_donor_profiles(&temp.path().join("missing"), Path::new("debug"), targets)
            .is_empty()
    );
}

/// A checkout whose Cargo build directory lies outside it, one per workspace,
/// as `build.build-dir` can place it.
struct SeedCheckout {
    profile: PathBuf,
    args: RustcArgs,
}

impl SeedCheckout {
    /// `outside` puts the build directory beside the checkouts, under one
    /// name per checkout; `{deps}` in `extra` names its `debug/deps`.
    fn new(root: &Path, name: &str, extra: &[&str], outside: bool) -> Self {
        let checkout = root.join("work").join(name);
        std::fs::create_dir_all(checkout.join("src")).unwrap();
        std::fs::write(checkout.join("Cargo.toml"), "[workspace]\n").unwrap();
        std::fs::write(checkout.join("src/lib.rs"), "").unwrap();
        let target = if outside {
            root.join("build").join(name)
        } else {
            checkout.join("target")
        };
        let profile = target.join("debug");
        std::fs::create_dir_all(profile.join("deps")).unwrap();
        std::fs::write(
            target.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        // The real rustc on PATH, and nothing of the suite's Cargo or Kache.
        let vars = std::env::vars_os().filter(|(name, _)| {
            let name = name.to_string_lossy().to_uppercase();
            !["KACHE_", "CARGO_", "RUSTC"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        });
        let env = crate::invocation::InvocationEnv::from_parts(
            vars.chain(
                [
                    ("KACHE_CACHE_DIR", root.join("cache").into_os_string()),
                    ("CARGO_PRIMARY_PACKAGE", "1".into()),
                ]
                .map(|(name, value)| (name.into(), value)),
            ),
            Some(checkout),
            None,
            root.to_path_buf(),
        );
        let deps = profile.join("deps");
        let deps_text = deps.display().to_string();
        let mut argv: Vec<String> = vec![
            "rustc".into(),
            "--crate-name".into(),
            "sample".into(),
            "src/lib.rs".into(),
            "--out-dir".into(),
            deps.display().to_string(),
            "--extern".into(),
            format!("dep={}", deps.join("libdep.rlib").display()),
            "-L".into(),
            format!("dependency={}", deps.display()),
            "-Cincremental=".to_owned() + profile.join("incremental").to_str().unwrap(),
            "-Cextra-filename=-1234abcd".into(),
        ];
        argv.extend(extra.iter().map(|flag| flag.replace("{deps}", &deps_text)));
        Self {
            args: RustcArgs::parse_for(&argv, &env).unwrap(),
            profile,
        }
    }

    /// A managed compile that succeeds: how it looked for a seed, the donor
    /// it imported, and the state rustc would have started from.
    fn compile(&self, config: &Config) -> (SeedAttempt, Option<PathBuf>, Option<String>) {
        let unit = AdaptiveUnit::eligible(&self.args, b"guard").unwrap();
        let mut lease = unit.try_immediate().unwrap();
        let (argv, attempt) = prepare_worktree_compiler_args(config, &self.args, &mut lease);
        let donor = lease.worktree_seed_donor().map(Path::to_path_buf);
        let graph = argv
            .iter()
            .find_map(|arg| arg.strip_prefix("-Cincremental="))
            .map(|state| Path::new(state).join("graph"))
            .unwrap();
        let found = std::fs::read_to_string(&graph).ok();
        std::fs::write(&graph, self.profile.display().to_string()).unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        (attempt, donor, found)
    }
}

fn seed_scenario() -> (tempfile::TempDir, PathBuf, Config) {
    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let root =
        PathBuf::from(kache_fs::paths::strip_verbatim_prefix(root.to_str().unwrap()).into_owned());
    let config = test_config(root.join("cache"));
    (temp, root, config)
}

/// The donor is the least recent of ten build directories. The others hold
/// finished state too, but for other flags.
#[test]
fn a_fresh_checkout_seeds_from_the_one_matching_build_directory_of_many() {
    let _lock = crate::test_support::process_state_test_lock();
    let (_temp, root, config) = seed_scenario();
    let donor = SeedCheckout::new(&root, "a-donor", &[], false);
    assert_eq!(donor.compile(&config), (SeedAttempt::NoDonor, None, None));
    for index in 0..9 {
        let other = SeedCheckout::new(&root, &format!("b{index}"), &["-Copt-level=1"], false);
        other.compile(&config);
    }
    let receiver = SeedCheckout::new(&root, "c-receiver", &[], false);
    let donor_state = donor.profile.display().to_string();
    assert_eq!(
        receiver.compile(&config),
        (
            SeedAttempt::Imported,
            Some(donor.profile.clone()),
            Some(donor_state)
        )
    );
    // The receiver now has state of its own, and is the more recent donor.
    let (attempt, seed, _) = receiver.compile(&config);
    assert_eq!((attempt, seed), (SeedAttempt::NotTried, None));

    let optimized = SeedCheckout::new(&root, "d-other-flags", &["-Copt-level=2"], false);
    assert_eq!(
        optimized.compile(&config),
        (SeedAttempt::NoDonor, None, None),
        "no build directory holds state for these flags"
    );
}

#[test]
fn an_attached_lint_flag_seeds_only_from_state_built_with_it() {
    let _lock = crate::test_support::process_state_test_lock();
    let (_temp, root, config) = seed_scenario();
    let flag = "-Adead_code_pub_in_binary";
    let donor = SeedCheckout::new(&root, "a-donor", &[flag], false);
    assert_eq!(donor.compile(&config), (SeedAttempt::NoDonor, None, None));
    let plain = SeedCheckout::new(&root, "b-plain", &[], false);
    assert_eq!(plain.compile(&config), (SeedAttempt::NoDonor, None, None));
    let receiver = SeedCheckout::new(&root, "c-receiver", &[flag], false);
    let (attempt, seed, _) = receiver.compile(&config);
    assert_eq!(
        (attempt, seed),
        (SeedAttempt::Imported, Some(donor.profile))
    );
}

/// Each checkout's build directory lies outside it, at its own path: the
/// state still matches by what the operands name under it.
#[test]
fn a_build_directory_outside_the_checkout_seeds_like_one_inside_it() {
    let _lock = crate::test_support::process_state_test_lock();
    let (_temp, root, config) = seed_scenario();
    let dep = "--extern=extra={deps}/libextra-1111.rlib";
    let donor = SeedCheckout::new(&root, "a-donor", &[dep], true);
    assert_eq!(donor.compile(&config), (SeedAttempt::NoDonor, None, None));
    let receiver = SeedCheckout::new(&root, "b-receiver", &[dep], true);
    let (attempt, seed, found) = receiver.compile(&config);
    assert_eq!(
        (attempt, seed, found),
        (
            SeedAttempt::Imported,
            Some(donor.profile.clone()),
            Some(donor.profile.display().to_string())
        )
    );

    let other_dep = "--extern=extra={deps}/libextra-2222.rlib";
    let changed = SeedCheckout::new(&root, "c-other-dependency", &[other_dep], true);
    assert_eq!(
        changed.compile(&config),
        (SeedAttempt::NoDonor, None, None),
        "another dependency file under the build directory is another key"
    );
    let inside = SeedCheckout::new(&root, "d-inside", &[dep], false);
    let (attempt, seed, _) = inside.compile(&config);
    assert_eq!(
        (attempt, seed),
        (SeedAttempt::Imported, Some(receiver.profile)),
        "a build directory inside the checkout shares the target-relative seed key with one outside it"
    );
}

#[test]
fn bootstrap_retry_requires_fresh_dep_info_and_retires_discarded_outputs() {
    let temp = tempfile::tempdir().unwrap();
    let args = RustcArgs::parse(&[
        "rustc".into(),
        "--crate-name".into(),
        "probe".into(),
        "src/lib.rs".into(),
        "--out-dir".into(),
        temp.path().display().to_string(),
        "-Cextra-filename=-1234abcd".into(),
        "--emit=dep-info,metadata".into(),
    ])
    .unwrap();
    let dep_info = args.dep_info_path().unwrap();
    std::fs::write(&dep_info, b"old bootstrap observation").unwrap();
    assert!(clear_incremental_bootstrap_dep_info(&args));
    assert!(!dep_info.exists());
    assert!(clear_incremental_bootstrap_dep_info(&args));
    std::fs::create_dir(&dep_info).unwrap();
    assert!(!clear_incremental_bootstrap_dep_info(&args));
    let no_dep_info = RustcArgs::parse(&["rustc".into(), "src/main.rs".into()]).unwrap();
    assert!(!clear_incremental_bootstrap_dep_info(&no_dep_info));

    let output = temp.path().join("discarded-program");
    std::fs::write(&output, b"bootstrap-dependent output").unwrap();
    let artifacts =
        ArtifactSet::from_output_files(vec![(output.clone(), "program".into())], |_| {
            ArtifactKind::Executable
        });
    assert!(discard_bootstrap_outputs(&artifacts));
    assert!(!output.exists());
    assert!(discard_bootstrap_outputs(&artifacts));
    std::fs::create_dir(output).unwrap();
    assert!(!discard_bootstrap_outputs(&artifacts));
}

#[test]
fn adaptive_metadata_delivery_failure_retires_private_state_without_retry() {
    let _lock = crate::test_support::process_state_test_lock();
    for delivered in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let args = eligible_incremental_args(&temp, "tap_lib");
        let config = test_config(temp.path().join("cache"));
        let unit = managed_incremental_unit(&config, &args, || false).unwrap();
        let lease = unit.try_immediate().unwrap();
        let compiler_args = lease.compiler_args(&args);
        let private = compiler_args
            .iter()
            .find_map(|arg| arg.strip_prefix("incremental="))
            .map(PathBuf::from)
            .unwrap();
        assert_ne!(Some(&private), args.incremental.as_ref());
        std::fs::create_dir_all(&private).unwrap();
        std::fs::write(private.join("partial-graph"), "incomplete").unwrap();
        let error = anyhow::anyhow!("injected compiler IO failure");
        let error = if delivered {
            error.context(crate::compile::MetadataMayBeVisible)
        } else {
            error
        }
        .context("executing compiler");
        let retried = std::cell::Cell::new(false);
        let result = recover_adaptive_compile_error(lease, error, |error| {
            assert!(!private.exists(), "retire private state before retrying");
            assert!(!unit.has_policy_state());
            assert!(!error.is::<crate::compile::MetadataMayBeVisible>());
            retried.set(true);
            Ok(23)
        });
        if delivered {
            assert!(
                result
                    .unwrap_err()
                    .is::<crate::compile::MetadataMayBeVisible>()
            );
        } else {
            assert_eq!(result.unwrap(), 23);
        }
        assert_eq!(retried.get(), !delivered);
        assert!(!private.exists(), "failed private graph must be retired");
        assert!(
            !unit.has_policy_state(),
            "failed attempt must not remain active"
        );
        let next = unit
            .try_immediate()
            .expect("the failed lease released its lock");
        assert!(!next.finish(CompileOutcome::Abnormal));
    }
}

#[test]
fn adaptive_hit_routing_cannot_ignore_visible_metadata_errors() {
    let _lock = crate::test_support::process_state_test_lock();
    for case in ["stopped", "pre-delivery-error", "visible-error"] {
        let temp = tempfile::tempdir().unwrap();
        let args = eligible_incremental_args(&temp, "tap_lib");
        let config = test_config(temp.path().join("cache"));
        let unit = managed_incremental_unit(&config, &args, || false).unwrap();
        let lease = unit.try_immediate().unwrap();
        let outcome = match case {
            "stopped" => Ok(()),
            "pre-delivery-error" => Err(anyhow::anyhow!("read failed before metadata")),
            "visible-error" => Err(anyhow::anyhow!("read failed after metadata")
                .context(crate::compile::MetadataMayBeVisible)),
            _ => unreachable!(),
        };
        let restored = std::cell::Cell::new(false);
        let result = finish_adaptive_attempt(lease, outcome, |_| {
            assert!(
                !unit.has_policy_state(),
                "retire the lease before restoring"
            );
            restored.set(true);
            Ok(0)
        });
        if case == "visible-error" {
            assert!(
                result
                    .unwrap_err()
                    .is::<crate::compile::MetadataMayBeVisible>()
            );
            assert!(
                !restored.get(),
                "never reroute to a hit after visible failure"
            );
        } else {
            assert_eq!(result.unwrap(), 0);
            assert!(restored.get());
        }
        assert!(!unit.has_policy_state());
    }
}

#[test]
fn visible_metadata_errors_block_normal_hit_and_fallback_routing() {
    for route in ["hit", "fallback"] {
        for visible in [false, true] {
            let error = anyhow::anyhow!("injected native compiler IO failure");
            let error = if visible {
                error.context(crate::compile::MetadataMayBeVisible)
            } else {
                error
            }
            .context("executing native compiler");
            let resumed = std::cell::Cell::new(false);
            let result = if route == "hit" {
                resume_after_compile(Err::<(), _>(error), |_| {
                    resumed.set(true);
                    Ok(0)
                })
            } else {
                recover_compile_error(error, |_| {
                    resumed.set(true);
                    Ok(23)
                })
            };
            if visible {
                assert!(
                    result
                        .unwrap_err()
                        .is::<crate::compile::MetadataMayBeVisible>()
                );
                assert!(!resumed.get(), "{route} must not replace visible outputs");
            } else {
                assert_eq!(result.unwrap(), if route == "hit" { 0 } else { 23 });
                assert!(resumed.get());
            }
        }
    }
    let restored = std::cell::Cell::new(false);
    assert_eq!(
        resume_after_compile(Ok(()), |_| {
            restored.set(true);
            Ok(0)
        })
        .unwrap(),
        0
    );
    assert!(
        restored.get(),
        "a legitimate pre-metadata stop can restore a hit"
    );
}

fn meta_with_diagnostics(stdout: &str, stderr: &str) -> crate::store::EntryMeta {
    crate::store::EntryMeta {
        cache_key: "k".to_string(),
        key_schema: crate::cache_key::CACHE_KEY_VERSION,
        rustc_version: None,
        crate_name: "c".to_string(),
        crate_types: vec![],
        files: vec![],
        stdout: stdout.to_string(),
        stderr: stderr.to_string(),
        features: vec![],
        target: String::new(),
        profile: String::new(),
        compile_time_ms: 0,
        emit_kinds: vec![],
    }
}

fn entry_meta_with_files(names: &[&str]) -> crate::store::EntryMeta {
    let mut meta = meta_with_diagnostics("", "");
    meta.files = names
        .iter()
        .map(|name| crate::store::CachedFile {
            name: (*name).to_string(),
            size: 1,
            hash: "0123456789abcdef".to_string(),
            executable: false,
        })
        .collect();
    meta
}

#[test]
fn replay_cached_diagnostics_writes_nonempty_and_skips_empty() {
    // Non-empty streams are replayed verbatim, each to its own sink. This is
    // the contract the coalesced-restore (and every cache-hit) path relies on
    // to avoid swallowing the original compiler warnings/notes.
    let m = meta_with_diagnostics("warning: unused\n", "error: boom\n");
    let mut out = Vec::new();
    let mut err = Vec::new();
    replay_cached_diagnostics(&m, &mut out, &mut err);
    assert_eq!(out, b"warning: unused\n");
    assert_eq!(err, b"error: boom\n");

    // Empty streams write nothing — the `!is_empty()` guard is load-bearing:
    // dropping it (as a mutant does) would make the non-empty case above emit
    // nothing, which the assertions catch.
    let empty = meta_with_diagnostics("", "");
    let mut out2 = Vec::new();
    let mut err2 = Vec::new();
    replay_cached_diagnostics(&empty, &mut out2, &mut err2);
    assert!(out2.is_empty(), "empty stdout must not be written");
    assert!(err2.is_empty(), "empty stderr must not be written");
}

#[test]
fn cc_hit_validates_both_diagnostic_streams_before_restoring_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();
    let producer = dir.path().join("producer");
    let consumer = dir.path().join("consumer");
    std::fs::create_dir_all(&producer).unwrap();
    std::fs::create_dir_all(&consumer).unwrap();
    let input = producer.join("unit.o");
    let output = consumer.join("unit.o");
    std::fs::write(&input, b"cached object").unwrap();
    std::fs::write(&output, b"original output").unwrap();
    let roots = vec![(producer.clone(), "checkout".into(), 5)];
    let stdout = format!("{}/unit.c:1: warning: stdout\n", producer.display());
    let stderr = format!("{}/unit.c:2: warning: stderr\n", producer.display());
    store
        .put(
            "diagnostic-hit",
            "unit",
            &[],
            &[],
            "",
            "",
            &[(input, "__kache_cc_object.o".into())],
            &cc_diagnostics::store(&stdout, &roots),
            &cc_diagnostics::store(&stderr, &roots),
        )
        .unwrap();
    let meta = store.get("diagnostic-hit").unwrap().unwrap();
    let mut parsed = crate::compiler::cc::CcArgs::parse(&s(&[
        "cc",
        "-c",
        consumer.join("unit.c").to_str().unwrap(),
        "-o",
        output.to_str().unwrap(),
    ]))
    .unwrap();
    parsed.depinfo_roots = vec![(consumer.clone(), "checkout".into(), 5)];
    for stream in ["stdout", "stderr"] {
        let mut invalid = meta.clone();
        let malformed = "\u{1e}kache-cc-diagnostics-v1:not json".to_string();
        if stream == "stdout" {
            invalid.stdout = malformed;
        } else {
            invalid.stderr = malformed;
        }
        assert!(
            restore_cc_hit(
                crate::config::DEFAULT_RESTORE_MAX_SIZE,
                &store,
                &parsed,
                invalid
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&output).unwrap(), b"original output");
    }
    let mut missing_roots = parsed.clone();
    missing_roots.depinfo_roots.clear();
    assert!(
        restore_cc_hit(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &store,
            &missing_roots,
            meta.clone()
        )
        .is_err()
    );
    assert_eq!(std::fs::read(&output).unwrap(), b"original output");

    let restored = restore_cc_hit(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        meta,
    )
    .unwrap();
    let mut out = Vec::new();
    let mut err = Vec::new();
    replay_cached_diagnostics(&restored, &mut out, &mut err);
    let rebase = |text: &str| text.replace(producer.to_str().unwrap(), consumer.to_str().unwrap());
    assert_eq!(String::from_utf8(out).unwrap(), rebase(&stdout));
    assert_eq!(String::from_utf8(err).unwrap(), rebase(&stderr));
    assert_eq!(std::fs::read(&output).unwrap(), b"cached object");
}

#[test]
fn replay_diagnostics_forwards_both_compiler_streams() {
    let mut out = Vec::new();
    let mut err = Vec::new();
    replay_diagnostics("compiler stdout\n", "compiler stderr\n", &mut out, &mut err);
    assert_eq!(out, b"compiler stdout\n");
    assert_eq!(err, b"compiler stderr\n");
}

#[test]
fn passthrough_direct_args_preserve_only_unchanged_response_transport() {
    let dir = tempfile::tempdir().unwrap();
    let response = dir.path().join("rustc.args");
    std::fs::write(&response, "--crate-name\nfixture\nsrc/lib.rs\n").unwrap();
    let response_arg = format!("@{}", response.display());
    let args = RustcArgs::parse(&["rustc".to_string(), response_arg.clone()]).unwrap();

    let unchanged = passthrough_direct_args(&args, &args.all_args, false);
    assert!(!compiler_args_changed(&args, &args.all_args));
    assert_eq!(stripped_incremental_count(&args, &args.all_args), None);
    assert_eq!(
        unchanged.iter().map(|arg| arg.as_str()).collect::<Vec<_>>(),
        vec![response_arg.as_str()]
    );

    let rewritten = vec!["--crate-name".to_string(), "rewritten".to_string()];
    assert!(compiler_args_changed(&args, &rewritten));
    assert_eq!(stripped_incremental_count(&args, &rewritten), Some(1));
    let changed = passthrough_direct_args(&args, &rewritten, true);
    assert_eq!(
        changed.iter().map(|arg| arg.as_str()).collect::<Vec<_>>(),
        vec!["--crate-name", "rewritten"]
    );

    assert!(
        handle_response_file_error(anyhow::anyhow!("unchanged transport"), false)
            .unwrap()
            .is_none()
    );
    assert!(handle_response_file_error(anyhow::anyhow!("rewritten transport"), true).is_err());
}

fn cached_file(name: &str, hash: &str) -> crate::store::CachedFile {
    crate::store::CachedFile {
        name: name.to_string(),
        size: 1,
        hash: hash.to_string(),
        executable: false,
    }
}

fn entry_meta(
    cache_key: &str,
    files: Vec<crate::store::CachedFile>,
    emit_kinds: &[&str],
) -> crate::store::EntryMeta {
    crate::store::EntryMeta {
        cache_key: cache_key.to_string(),
        key_schema: crate::cache_key::CACHE_KEY_VERSION,
        rustc_version: None,
        crate_name: "foo".to_string(),
        crate_types: vec!["lib".to_string()],
        files,
        stdout: String::new(),
        stderr: String::new(),
        features: Vec::new(),
        target: "host".to_string(),
        profile: "dev".to_string(),
        compile_time_ms: 7,
        emit_kinds: emit_kinds.iter().map(|kind| (*kind).to_string()).collect(),
    }
}

fn create_blob(store: &Store, hash: &str, content: &[u8]) {
    let blob = store.blob_path(hash);
    std::fs::create_dir_all(blob.parent().unwrap()).unwrap();
    std::fs::write(blob, content).unwrap();
}

#[test]
fn active_extra_inputs_store_requires_the_expected_dep_info_artifact() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    let out_dir = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(project.join("kache.toml"), "extra_inputs = []\n").unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();

    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);
    let snapshot = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        args.source_file.as_deref(),
        "foo",
        args.is_primary,
        &FileHasher::new(),
    )
    .unwrap()
    .unwrap();
    let artifacts = ArtifactSet::new(Vec::new());
    let error = validate_extra_inputs_dep_info_before_store(&args, &artifacts, &snapshot)
        .expect_err("active extra_inputs requires the dep-info Cargo requested");
    assert!(
        format!("{error:#}").contains("no expected dep-info artifact"),
        "{error:#}"
    );
}

#[test]
fn active_extra_inputs_store_accepts_the_expected_dep_info_artifact() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    let out_dir = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(project.join("kache.toml"), "extra_inputs = []\n").unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();

    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);
    let snapshot = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        args.source_file.as_deref(),
        "foo",
        args.is_primary,
        &FileHasher::new(),
    )
    .unwrap()
    .unwrap();
    let metadata = out_dir.join("libfoo.rmeta");
    std::fs::write(&metadata, b"metadata").unwrap();
    let dep_info = out_dir.join("foo.d");
    std::fs::write(&dep_info, format!("foo: {}\n", source.display())).unwrap();
    let artifacts = ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: metadata,
            store_name: "libfoo.rmeta".to_string(),
            kind: ArtifactKind::Metadata,
            required: true,
        },
        crate::compiler::Artifact {
            path: dep_info,
            store_name: "foo.d".to_string(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
    ]);

    validate_extra_inputs_dep_info_before_store(&args, &artifacts, &snapshot)
        .expect("the expected producer dep-info artifact is valid");
}

#[test]
fn restore_rejects_dep_info_with_no_dependencies() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    let out_dir = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();

    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);
    let dep_info = "foo: \n";
    let hash = blake3::hash(dep_info.as_bytes()).to_hex().to_string();
    create_blob(&store, &hash, dep_info.as_bytes());
    let mut file = cached_file("foo.d", &hash);
    file.size = dep_info.len() as u64;
    let meta = entry_meta("empty-dependencies", vec![file], &["dep-info"]);

    let error = restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .expect_err("empty dependency rules must be evicted");
    assert!(
        format!("{error:#}").contains("has no dependencies"),
        "{error:#}"
    );
}

/// kunobi-ninja/kache#1326: an entry stored while rustc could not strip the
/// binary is evicted on lookup so the recompile replaces it.
#[test]
fn restore_evicts_entries_built_with_a_failed_strip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let out_dir = dir.path().join("target/release/deps");
    std::fs::create_dir_all(&out_dir).unwrap();
    let args = rustc_args(&[
        "rustc",
        "src/main.rs",
        "--crate-name",
        "foo",
        "--crate-type",
        "bin",
        "--emit",
        "link",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);

    let hash = blake3::hash(b"unstripped").to_hex().to_string();
    create_blob(&store, &hash, b"unstripped");
    let mut meta = entry_meta("degraded-key", vec![cached_file("foo", &hash)], &["link"]);
    meta.crate_types = vec!["bin".to_string()];
    meta.stderr =
        "warning: stripping debug info with `rust-objcopy` failed: signal: 6 (SIGABRT)\n".into();
    let entry_dir = store.entry_dir(&meta.cache_key);
    std::fs::create_dir_all(&entry_dir).unwrap();
    std::fs::write(
        entry_dir.join("meta.json"),
        serde_json::to_string(&meta).unwrap(),
    )
    .unwrap();
    store.insert_entry_row_for_test("degraded-key");

    let error = restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .expect_err("a degraded entry must not restore");
    assert!(format!("{error:#}").contains("degraded"), "{error:#}");
    assert!(
        !entry_dir.join("meta.json").exists(),
        "the degraded entry must be evicted"
    );
    assert!(!out_dir.join("foo").exists(), "nothing may be restored");
}

#[test]
fn cc_store_freezes_private_artifacts_without_mutating_compiler_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let object = dir.path().join("foo.o");
    let depinfo = dir.path().join("foo.d");
    let original = format!(
        "{}/foo.o: {}/src/foo.c\n",
        dir.path().display(),
        dir.path().display()
    );
    std::fs::write(&object, b"object").unwrap();
    std::fs::write(&depinfo, &original).unwrap();
    let artifacts = ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: object.clone(),
            store_name: "foo.o".to_string(),
            kind: ArtifactKind::Object,
            required: true,
        },
        crate::compiler::Artifact {
            path: depinfo.clone(),
            store_name: "foo.d".to_string(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
    ]);

    let prepared = prepare_cc_store_files(&artifacts, Some(dir.path())).unwrap();

    assert_eq!(std::fs::read_to_string(&depinfo).unwrap(), original);
    assert_ne!(prepared.files[0].0, object);
    assert_ne!(prepared.files[1].0, depinfo);
    assert_eq!(std::fs::read(&prepared.files[0].0).unwrap(), b"object");
    assert!(
        std::fs::read_to_string(&prepared.files[1].0)
            .unwrap()
            .contains("__kache_root__/")
    );

    std::fs::write(&object, b"concurrent replacement").unwrap();
    std::fs::write(&depinfo, b"concurrent replacement").unwrap();
    assert_eq!(
        std::fs::read(&prepared.files[0].0).unwrap(),
        b"object",
        "Store::put must read the frozen object snapshot"
    );
    assert!(
        std::fs::read_to_string(&prepared.files[1].0)
            .unwrap()
            .contains("__kache_root__/"),
        "Store::put must read the frozen normalized dep-info snapshot"
    );
}

/// Anchor plus the stored suffix. Restore writes that suffix with the local
/// separator; `Path::join` would keep `/` inside the suffix on Windows.
fn restored_anchor_path(anchor: &std::path::Path, relative_slash: &str) -> String {
    format!(
        "{}{}{}",
        anchor.display(),
        std::path::MAIN_SEPARATOR,
        relative_slash.replace('/', std::path::MAIN_SEPARATOR_STR)
    )
}

/// Rust store staging leaves compiler outputs untouched while the cached
/// dep-info round trip re-roots target, package, and workspace paths.
#[test]
fn rustc_store_staging_round_trips_depinfo_without_mutating_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let producing_workspace = dir.path().join("worktree-a");
    let producing_working_dir = producing_workspace.join("member");
    let producing_target = producing_workspace.join("target");
    let depfile = producing_target.join("release/deps/foo-abc.d");
    let rlib = producing_target.join("release/deps/libfoo-abc.rlib");
    std::fs::create_dir_all(depfile.parent().unwrap()).unwrap();
    std::fs::create_dir_all(&producing_working_dir).unwrap();
    let original = format!(
        "{}: {} {}\n",
        rlib.display(),
        producing_working_dir.join("src/lib.rs").display(),
        producing_workspace.join("shared/asset.txt").display(),
    );
    std::fs::write(&depfile, &original).unwrap();
    std::fs::write(&rlib, b"rlib bytes").unwrap();
    let outputs = ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: depfile.clone(),
            store_name: "foo-abc.d".to_string(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
        crate::compiler::Artifact {
            path: rlib.clone(),
            store_name: "libfoo-abc.rlib".to_string(),
            kind: ArtifactKind::Library,
            required: true,
        },
    ]);

    let client_temp = producing_working_dir.join("client-temp");
    std::fs::create_dir_all(&client_temp).unwrap();
    let prepared = prepare_rustc_store_files_for(
        &outputs,
        Some(&producing_target),
        &producing_working_dir,
        Some(&producing_workspace),
        &[],
        &crate::invocation::InvocationEnv::capture(),
        &client_temp,
        false,
    )
    .unwrap();
    assert_eq!(std::fs::read_to_string(&depfile).unwrap(), original);
    assert_eq!(std::fs::read(&rlib).unwrap(), b"rlib bytes");
    assert_ne!(prepared.files[0].0, depfile);
    assert_eq!(prepared.files[0].0.parent(), Some(client_temp.as_path()));
    assert_eq!(prepared.files[1].0, rlib);
    assert_eq!(std::fs::read(&prepared.files[1].0).unwrap(), b"rlib bytes");

    let stored = std::fs::read_to_string(&prepared.files[0].0).unwrap();
    assert!(stored.contains("__kache_root__/release/deps/libfoo-abc.rlib"));
    assert!(stored.contains("__kache_cwd__/src/lib.rs"));
    assert!(stored.contains("__kache_workspace__/shared/asset.txt"));
    assert!(!stored.contains(producing_workspace.to_str().unwrap()));

    let restoring_workspace = dir.path().join("worktree-b");
    let restoring_working_dir = restoring_workspace.join("member");
    let restoring_target = restoring_workspace.join("target");
    let restored = link::rewrite_rustc_depinfo_content(
        &stored,
        &restoring_target,
        &restoring_working_dir,
        Some(&restoring_workspace),
        link::DepInfoMode::Expand,
    );
    assert!(restored.contains(&restored_anchor_path(
        &restoring_target,
        "release/deps/libfoo-abc.rlib"
    )));
    assert!(restored.contains(&restored_anchor_path(&restoring_working_dir, "src/lib.rs")));
    assert!(restored.contains(&restored_anchor_path(
        &restoring_workspace,
        "shared/asset.txt"
    )));
}

/// A `0600` dep-info snapshot is published as `0400`, which another user of a
/// shared store cannot read. Staging at `0644` is what makes the blob `0444`.
#[cfg(unix)]
#[test]
fn stored_dep_info_blobs_are_world_readable() {
    use std::os::unix::fs::PermissionsExt;

    fn blob_mode(store: &Store, key: &str, name: &str) -> u32 {
        let meta = store.get(key).unwrap().expect("entry stored");
        let file = meta
            .files
            .iter()
            .find(|file| file.name == name)
            .unwrap_or_else(|| panic!("missing stored {name}"));
        std::fs::metadata(store.blob_path(&file.hash))
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    }

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();

    let workspace = dir.path().join("workspace");
    let target = workspace.join("target");
    let depfile = target.join("debug/deps/foo.d");
    std::fs::create_dir_all(depfile.parent().unwrap()).unwrap();
    std::fs::write(
        &depfile,
        format!(
            "{}/libfoo.rlib: {}/src/lib.rs\n",
            target.display(),
            workspace.display()
        ),
    )
    .unwrap();
    let outputs = ArtifactSet::new(vec![crate::compiler::Artifact {
        path: depfile,
        store_name: "foo.d".to_string(),
        kind: ArtifactKind::DepInfo,
        required: true,
    }]);
    let temp = dir.path().join("tmp");
    std::fs::create_dir_all(&temp).unwrap();
    let prepared = prepare_rustc_store_files_for(
        &outputs,
        Some(&target),
        &workspace,
        Some(&workspace),
        &[],
        &crate::invocation::InvocationEnv::capture(),
        &temp,
        false,
    )
    .unwrap();
    store
        .put(
            "rustc-depinfo-mode",
            "foo",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &prepared.files,
            "",
            "",
        )
        .unwrap();
    assert_eq!(
        blob_mode(&store, "rustc-depinfo-mode", "foo.d"),
        0o444,
        "rustc dep-info"
    );

    let object = dir.path().join("foo.o");
    let depinfo = dir.path().join("foo.d");
    std::fs::write(&object, b"object").unwrap();
    std::fs::write(
        &depinfo,
        format!(
            "{}/foo.o: {}/foo.c\n",
            dir.path().display(),
            dir.path().display()
        ),
    )
    .unwrap();
    let artifacts = ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: object,
            store_name: "foo.o".to_string(),
            kind: ArtifactKind::Object,
            required: true,
        },
        crate::compiler::Artifact {
            path: depinfo,
            store_name: "foo.d".to_string(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
    ]);
    let prepared = prepare_cc_store_files(&artifacts, Some(dir.path())).unwrap();
    store
        .put(
            "cc-depinfo-mode",
            "foo.c",
            &[],
            &[],
            "host",
            "dev",
            &prepared.files,
            "",
            "",
        )
        .unwrap();
    assert_eq!(
        blob_mode(&store, "cc-depinfo-mode", "foo.d"),
        0o444,
        "cc dep-info"
    );
}

/// Any staging failure skips cache publication without changing an output
/// that was already read successfully.
#[test]
fn rustc_store_staging_refuses_missing_depinfo_without_mutating_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let valid = dir.path().join("valid.d");
    let original = format!(
        "{}/valid: {}/input.rs\n",
        dir.path().display(),
        dir.path().display()
    );
    std::fs::write(&valid, &original).unwrap();
    let outputs = ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: valid.clone(),
            store_name: "valid.d".to_string(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
        crate::compiler::Artifact {
            path: dir.path().join("missing.d"),
            store_name: "missing.d".to_string(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
    ]);
    let error = prepare_rustc_store_files(
        &outputs,
        Some(dir.path()),
        dir.path(),
        Some(dir.path()),
        &[],
    )
    .expect_err("a missing dep-info must prevent cache publication");
    assert!(format!("{error:#}").contains("opening dep-info"));
    assert_eq!(std::fs::read_to_string(valid).unwrap(), original);
}

#[test]
fn cc_cache_entry_requires_depinfo_when_invocation_requests_it() {
    fn meta(names: &[&str]) -> crate::store::EntryMeta {
        crate::store::EntryMeta {
            cache_key: "key".to_string(),
            key_schema: crate::cache_key::CACHE_KEY_VERSION,
            rustc_version: None,
            crate_name: "foo.c".to_string(),
            crate_types: vec![],
            files: names
                .iter()
                .map(|name| crate::store::CachedFile {
                    name: (*name).to_string(),
                    size: 1,
                    hash: "0123456789abcdef".to_string(),
                    executable: false,
                })
                .collect(),
            stdout: String::new(),
            stderr: String::new(),
            features: vec![],
            target: String::new(),
            profile: String::new(),
            compile_time_ms: 0,
            emit_kinds: Vec::new(),
        }
    }

    let with_depinfo_args: Vec<String> = ["cc", "-c", "foo.c", "-o", "foo.o", "-MMD"]
        .into_iter()
        .map(String::from)
        .collect();
    let with_depinfo = CcCompiler::new().parse(&with_depinfo_args).unwrap();
    assert!(!cc_cache_entry_satisfies_invocation(
        &with_depinfo,
        &meta(&["foo.o"])
    ));
    assert!(cc_cache_entry_satisfies_invocation(
        &with_depinfo,
        &meta(&["foo.o", "foo.d"])
    ));
    assert!(cc_cache_entry_satisfies_invocation(
        &with_depinfo,
        &meta(&["foo.o", "foo.o.pp"])
    ));
    assert!(
        !cc_cache_entry_satisfies_invocation(&with_depinfo, &meta(&["foo.o", "foo.d.tmp"])),
        "a pre-fix raw compound dep-info entry must self-heal, not become trusted"
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&with_depinfo, &meta(&["foo.o", "foo.d.tmp"])),
        Some("matching entry lacks dep-info required by this invocation")
    );
    assert!(cc_cache_entry_satisfies_invocation(
        &with_depinfo,
        &meta(&["foo.o", crate::compiler::cc::CC_DEPINFO_STORE_NAME])
    ));

    let object_only_args: Vec<String> = ["cc", "-c", "foo.c", "-o", "foo.o"]
        .into_iter()
        .map(String::from)
        .collect();
    let object_only = CcCompiler::new().parse(&object_only_args).unwrap();
    assert!(cc_cache_entry_satisfies_invocation(
        &object_only,
        &meta(&["foo.o", "foo.d"])
    ));
}

/// No dep-info output means there is no safe anchor for `.d` rewriting, so
/// the cc helper must leave the compile output untouched.
#[test]
fn cc_depinfo_rewrite_root_none_without_depinfo_request() {
    let args = s(&["cc", "-c", "foo.c", "-o", "foo.o"]);
    let parsed = CcCompiler::new().parse(&args).unwrap();

    assert_eq!(
        cc_depinfo_rewrite_root_from_cwd(&parsed, Path::new("/work/repo")),
        None
    );
}

#[test]
fn cc_depinfo_rewrite_root_uses_common_source_and_object_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("repo");
    let cwd = root.join("obj-kache-bench").join("config");
    let source = root.join("config").join("pathsub.c");
    let args: Vec<String> = vec![
        "cc".to_string(),
        "-c".to_string(),
        source.to_string_lossy().into_owned(),
        "-o".to_string(),
        "host_pathsub.o".to_string(),
        "-MMD".to_string(),
        "-MF".to_string(),
        ".deps/host_pathsub.o.pp".to_string(),
    ];
    let parsed = CcCompiler::new().parse(&args).unwrap();

    assert_eq!(cc_depinfo_rewrite_root_from_cwd(&parsed, &cwd), Some(root));
}

/// When source and object paths only share the filesystem root, the helper
/// falls back to the object anchor rather than relativizing against `/`.
#[cfg(unix)]
#[test]
fn cc_depinfo_rewrite_root_falls_back_to_object_anchor_for_unrelated_paths() {
    let cwd = Path::new("/work/build");
    let source = Path::new("/src-only/foo.c");
    let object_dir = Path::new("/obj-only");
    let object = object_dir.join("foo.o");
    let args = vec![
        "cc".to_string(),
        "-c".to_string(),
        source.to_string_lossy().into_owned(),
        "-o".to_string(),
        object.to_string_lossy().into_owned(),
        "-MMD".to_string(),
    ];
    let parsed = CcCompiler::new().parse(&args).unwrap();

    assert_eq!(
        cc_depinfo_rewrite_root_from_cwd(&parsed, cwd),
        Some(object_dir.to_path_buf())
    );
}

/// Refusal reasons are serialized as `category|detail` for reporting; an
/// empty list keeps the defensive default category with an empty detail.
#[test]
fn refuse_reason_string_formats_category_and_joined_details() {
    use crate::compiler::RefuseReason;

    assert_eq!(refuse_reason_string(&[]), "unsupported|");
    assert_eq!(
        refuse_reason_string(&[
            RefuseReason::Unsupported("first unsupported — not yet"),
            RefuseReason::Unsupported("second unsupported — not yet"),
        ]),
        "unsupported|first unsupported — not yet; second unsupported — not yet"
    );
    assert_eq!(
        refuse_reason_string(&[RefuseReason::NotPrimary]),
        "not-a-compile|query / probe (--print, -vV)"
    );
}

/// A cc restore should skip cached dep-info when this invocation did not
/// request it, and skip unsupported sidecars without needing their blobs.
#[test]
fn restore_cc_from_cache_skips_unrequested_depinfo_and_unknown_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let args = s(&["cc", "-c", "foo.c", "-o", "foo.o"]);
    let parsed = CcCompiler::new().parse(&args).unwrap();
    let meta = entry_meta(
        "cc-skip-key",
        vec![
            cached_file("foo.d", "0123456789abcdef"),
            cached_file("readme.txt", "fedcba9876543210"),
        ],
        &[],
    );

    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap();
}

/// Degenerate cc invocations with no object path fail before blob access,
/// giving callers a clean miss instead of materializing to an unknown path.
/// A preprocess hit has to land the expansion where `-o` asked for it.
/// Nothing else in the restore path knows how to place a `.i`, so if this
/// arm stops firing the caller reports a hit and leaves no output at all.
#[test]
fn restore_cc_from_cache_writes_the_preprocessed_output() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
    create_blob(&store, hash, b"# 1 \"unit.c\"\nint expanded;\n");

    let output = dir.path().join("unit.i");
    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "-E", "unit.c", "-o", &output_str]))
        .unwrap();
    let meta = entry_meta("cc-preprocess-key", vec![cached_file("unit.i", hash)], &[]);

    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap();
    assert_eq!(
        std::fs::read(&output).unwrap(),
        b"# 1 \"unit.c\"\nint expanded;\n",
        "the cached expansion must reach the path -o named"
    );

    let pp = dir.path().join("self-hosting-preprocessed.pp");
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "-E", "unit.c", "-o", pp.to_str().unwrap()]))
        .unwrap();
    let name = crate::compiler::cc::preprocess_store_name("self-hosting-preprocessed.pp");
    let pp_meta = entry_meta("cc-pp", vec![cached_file(&name, hash)], &[]);
    assert_eq!(cc_cache_entry_rejection_reason(&parsed, &pp_meta), None);
    assert_eq!(
        cc_preprocess_restore_target(&parsed, "self-hosting-preprocessed.pp"),
        None
    );
    assert_eq!(
        cc_preprocess_restore_target(
            &parsed,
            &crate::compiler::cc::preprocess_store_name("other.pp")
        ),
        None
    );
    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &pp_meta,
    )
    .unwrap();
    assert_eq!(
        std::fs::read(pp).unwrap(),
        b"# 1 \"unit.c\"\nint expanded;\n"
    );

    let stdout_parsed = CcCompiler::new()
        .parse(&s(&["cc", "-E", "unit.c"]))
        .unwrap();
    let stdout_meta = entry_meta(
        "cc-stdout-key",
        vec![cached_file(crate::compiler::cc::CC_STDOUT_STORE_NAME, hash)],
        &[],
    );
    let mut restored = Vec::new();
    restore_cc_stdout_from_cache(&store, &stdout_meta, &mut restored).unwrap();
    assert_eq!(
        restored, b"# 1 \"unit.c\"\nint expanded;\n",
        "a stdout -E hit must replay the blob on stdout"
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&stdout_parsed, &stdout_meta),
        None
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&stdout_parsed, &meta),
        Some("matching entry lacks the preprocessor stdout artifact required by this invocation")
    );

    // An entry naming some other file is not this invocation's output, and
    // skipping it must not invent one.
    let other = dir.path().join("other.i");
    let other_str = other.to_string_lossy().into_owned();
    let mismatched = CcCompiler::new()
        .parse(&s(&["cc", "-E", "unit.c", "-o", &other_str]))
        .unwrap();
    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &mismatched,
        &meta,
    )
    .unwrap();
    assert!(
        !other.exists(),
        "an entry for a different name must leave nothing behind"
    );
}

/// The rule that decides where a cached preprocess artifact goes, and
/// whether it belongs to this invocation at all. Restore and hit
/// qualification both use it, so they cannot disagree.
#[test]
fn cc_preprocess_restore_target_matches_only_the_named_output() {
    use crate::compiler::cc::CcArgs;
    let parse = |args: &[&str]| {
        CcArgs::parse(&args.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };

    let preprocess = parse(&["cc", "-E", "unit.c", "-o", "build/unit.i"]);
    assert_eq!(
        cc_preprocess_restore_target(&preprocess, "unit.i"),
        Some(std::path::PathBuf::from("build/unit.i")),
        "the cached name is the file this invocation asked for"
    );
    assert_eq!(
        cc_preprocess_restore_target(&preprocess, "other.i"),
        None,
        "an entry naming a different file must not be written here"
    );
    assert_eq!(
        cc_preprocess_restore_target(&preprocess, "unit.o"),
        None,
        "an object is not this invocation's output"
    );

    // Every other mode is somebody else's business, whatever the name.
    for args in [
        ["cc", "-c", "unit.c", "-o", "unit.i"].as_slice(),
        ["cc", "unit.c", "-o", "unit.i"].as_slice(),
    ] {
        let other = parse(args);
        assert_eq!(
            cc_preprocess_restore_target(&other, "unit.i"),
            None,
            "{args:?} is not a preprocess and must not take this path"
        );
    }
}

/// A preprocess entry qualifies on the file the invocation asked for,
/// not on an object it was never going to produce. Getting this wrong
/// reports a hit and leaves the build without its output.
#[test]
fn cc_entry_qualification_accepts_a_preprocess_output() {
    use crate::compiler::cc::CcArgs;
    let args: Vec<String> = ["cc", "-E", "unit.c", "-o", "unit.i"]
        .iter()
        .map(|a| (*a).to_string())
        .collect();
    let parsed = CcArgs::parse(&args).unwrap();

    let entry = |name: &str| entry_meta_with_files(&[name]);

    assert_eq!(
        cc_cache_entry_rejection_reason(&parsed, &entry("unit.i")),
        None,
        "the named expansion is what this invocation needs"
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&parsed, &entry("other.i")),
        Some("matching entry lacks the preprocessed output required by this invocation"),
        "an entry naming a different output cannot serve this one"
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&parsed, &entry("unit.o")),
        Some("matching entry lacks the preprocessed output required by this invocation"),
        "an object is not a preprocess output"
    );

    // And an ordinary compile still requires its object.
    let compile_args: Vec<String> = ["cc", "-c", "unit.c", "-o", "unit.o"]
        .iter()
        .map(|a| (*a).to_string())
        .collect();
    let compile = CcArgs::parse(&compile_args).unwrap();
    assert_eq!(
        cc_cache_entry_rejection_reason(&compile, &entry("unit.o")),
        None
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&compile, &entry("unit.i")),
        Some("matching entry lacks the object artifact required by this invocation")
    );

    let link_args: Vec<String> = ["cc", "a.o", "b.o", "-o", "prog"]
        .iter()
        .map(|a| (*a).to_string())
        .collect();
    let link = CcArgs::parse(&link_args).unwrap();
    assert_eq!(
        cc_cache_entry_rejection_reason(&link, &entry_meta_with_files(&[])),
        Some("matching entry lacks the link artifact required by this invocation"),
        "an empty link entry cannot serve the binary"
    );
    assert_eq!(
        cc_cache_entry_rejection_reason(&link, &entry("prog")),
        None,
        "any stored file is enough for a link hit"
    );
    assert!(
        cc_store_revalidates_include_dirs(crate::compiler::cc::CompileMode::Compile),
        "object compiles re-check include-dir names before store"
    );
    assert!(
        !cc_store_revalidates_include_dirs(crate::compiler::cc::CompileMode::Link),
        "links have no include-dir snapshot and must still store"
    );
}

#[test]
fn restore_cc_from_cache_writes_the_link_binary_and_sidecar() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let bin_hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let map_hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    create_blob(&store, bin_hash, b"ELF");
    create_blob(&store, map_hash, b"MAP");

    let output = dir.path().join("out");
    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "a.o", "b.o", "-o", &output_str]))
        .unwrap();
    let meta = entry_meta(
        "cc-link-key",
        vec![
            cached_file("app", bin_hash),
            cached_file("app.map", map_hash),
        ],
        &[],
    );

    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap();
    assert_eq!(
        std::fs::read(&output).unwrap(),
        b"ELF",
        "the primary link artifact must land at -o even when the stored name differs"
    );
    assert!(
        !dir.path().join("app").exists(),
        "the stored extensionless name is not the restore destination"
    );
    assert_eq!(
        std::fs::read(dir.path().join("app.map")).unwrap(),
        b"MAP",
        "link sidecars must land next to the binary under their stored name"
    );

    let object = dir.path().join("unit.o");
    let object_str = object.to_string_lossy().into_owned();
    let compile = CcCompiler::new()
        .parse(&s(&["cc", "-c", "unit.c", "-o", &object_str]))
        .unwrap();
    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &compile,
        &meta,
    )
    .unwrap();
    assert!(
        !object.exists(),
        "an executable blob must not restore onto a compile -o path"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_ne!(
            std::fs::metadata(&output).unwrap().permissions().mode() & 0o100,
            0,
            "restored link outputs must be owner-executable"
        );
    }
}

#[test]
fn restore_cc_from_cache_signs_an_exe_and_a_dylib() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let exe_hash = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    let so_hash = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    create_blob(&store, exe_hash, b"MZ exe");
    create_blob(&store, so_hash, b"\x7fELF so");

    let exe = dir.path().join("out.exe");
    let exe_str = exe.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "a.o", "-o", &exe_str]))
        .unwrap();
    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &entry_meta("cc-exe-key", vec![cached_file("app.exe", exe_hash)], &[]),
    )
    .unwrap();
    assert_eq!(std::fs::read(&exe).unwrap(), b"MZ exe");

    let dylib = dir.path().join("libfoo.so");
    let dylib_str = dylib.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "a.o", "-o", &dylib_str]))
        .unwrap();
    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &entry_meta("cc-so-key", vec![cached_file("libfoo.so", so_hash)], &[]),
    )
    .unwrap();
    assert_eq!(std::fs::read(&dylib).unwrap(), b"\x7fELF so");
}

#[test]
fn prepare_cc_store_files_tars_a_dsym_directory_and_restore_unpacks_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();

    let dsym = dir.path().join("prog.dSYM");
    std::fs::create_dir_all(dsym.join("Contents/Resources/DWARF")).unwrap();
    std::fs::write(dsym.join("Contents/Resources/DWARF/prog"), b"dwarf-bytes").unwrap();

    let artifacts = ArtifactSet::new(vec![crate::compiler::Artifact {
        path: dsym,
        kind: ArtifactKind::DebugBundle,
        store_name: "prog.dsym.tar".to_string(),
        required: false,
    }]);
    let prepared = prepare_cc_store_files(&artifacts, None).unwrap();
    assert_eq!(prepared.files.len(), 1);
    assert_eq!(prepared.files[0].1, "prog.dsym.tar");
    let tar_bytes = std::fs::read(&prepared.files[0].0).unwrap();
    assert!(
        !tar_bytes.is_empty(),
        "a .dSYM directory must be stored as a tar, not copied as a file"
    );

    let tar_hash = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let bin_hash = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
    create_blob(&store, tar_hash, &tar_bytes);
    create_blob(&store, bin_hash, b"ELF");
    let output = dir.path().join("build").join("prog");
    std::fs::create_dir_all(output.parent().unwrap()).unwrap();
    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "a.o", "-o", &output_str]))
        .unwrap();
    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &entry_meta(
            "cc-dsym-key",
            vec![
                cached_file("prog", bin_hash),
                cached_file("prog.dsym.tar", tar_hash),
            ],
            &[],
        ),
    )
    .unwrap();
    assert_eq!(std::fs::read(&output).unwrap(), b"ELF");

    let tar_path = dir.path().join("build").join("prog.dsym.tar");
    assert!(tar_path.is_file(), "the bundle tar itself must be restored");
    let dwarf = dir
        .path()
        .join("build")
        .join("prog.dSYM/Contents/Resources/DWARF/prog");
    assert_eq!(std::fs::read(&dwarf).unwrap(), b"dwarf-bytes");
}

#[test]
fn prepare_cc_store_files_copies_an_already_packed_dsym_tar() {
    let dir = tempfile::tempdir().unwrap();
    let tar_path = dir.path().join("prog.dsym.tar");
    std::fs::write(&tar_path, b"already-packed-tar").unwrap();
    let artifacts = ArtifactSet::new(vec![crate::compiler::Artifact {
        path: tar_path,
        kind: ArtifactKind::DebugBundle,
        store_name: "prog.dsym.tar".to_string(),
        required: false,
    }]);
    let prepared = prepare_cc_store_files(&artifacts, None).unwrap();
    assert_eq!(
        std::fs::read(&prepared.files[0].0).unwrap(),
        b"already-packed-tar",
        "a DebugBundle that is already a tar file must be copied, not re-tarred as a directory"
    );
}

#[test]
fn restore_cc_from_cache_requires_object_output_for_object_blob() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let args = s(&["cc", "-c"]);
    let parsed = CcCompiler::new().parse(&args).unwrap();
    let meta = entry_meta(
        "cc-object-key",
        vec![cached_file("foo.o", "0123456789abcdef")],
        &[],
    );

    let err = restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap_err()
    .to_string();

    assert!(
        err.contains("cannot determine object output path"),
        "unexpected error: {err}"
    );
}

#[cfg(unix)]
#[test]
fn restore_cc_object_is_writable_private_and_keeps_blob_immutable() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    create_blob(&store, hash, b"cached object");
    std::fs::set_permissions(
        store.blob_path(hash),
        std::fs::Permissions::from_mode(0o400),
    )
    .unwrap();

    let output = dir.path().join("output.o");
    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "-c", "foo.c", "-o", &output_str]))
        .unwrap();
    let meta = entry_meta("cc-private-key", vec![cached_file("foo.o", hash)], &[]);

    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap();

    let output_meta = std::fs::metadata(&output).unwrap();
    let blob_meta = std::fs::metadata(store.blob_path(hash)).unwrap();
    assert_ne!(output_meta.permissions().mode() & 0o200, 0);
    assert_eq!(output_meta.permissions().mode() & 0o111, 0);
    assert_ne!(output_meta.ino(), blob_meta.ino());
    std::fs::write(&output, b"changed").unwrap();
    assert_eq!(
        std::fs::read(store.blob_path(hash)).unwrap(),
        b"cached object"
    );
    assert!(blob_meta.permissions().readonly());
}

#[test]
fn cc_post_publish_stamps_old_outputs_as_fresh_writes() {
    let dir = tempfile::tempdir().unwrap();
    let old = filetime::FileTime::from_unix_time(1, 0);
    let object = dir.path().join("unit.o");
    let depinfo = dir.path().join("unit.d");
    std::fs::write(&object, b"object").unwrap();
    std::fs::write(&depinfo, b"unit.o: unit.c\n").unwrap();
    filetime::set_file_mtime(&object, old).unwrap();
    filetime::set_file_mtime(&depinfo, old).unwrap();
    let source = dir.path().join("unit.c");
    std::fs::write(&source, b"int x;\n").unwrap();
    let source_mtime = std::fs::metadata(&source).unwrap().modified().unwrap();

    apply_cc_post_publish_actions(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &[
            (object.clone(), ArtifactKind::Object),
            (depinfo.clone(), ArtifactKind::DepInfo),
        ],
        &crate::invocation::InvocationEnv::capture(),
    )
    .unwrap();
    for path in [&object, &depinfo] {
        assert!(std::fs::metadata(path).unwrap().modified().unwrap() >= source_mtime);
    }
    assert_eq!(std::fs::read(&object).unwrap(), b"object");
    assert_eq!(std::fs::read(&depinfo).unwrap(), b"unit.o: unit.c\n");
    assert!(
        apply_cc_post_publish_actions(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &[(dir.path().join("missing.o"), ArtifactKind::Object)],
            &crate::invocation::InvocationEnv::capture()
        )
        .is_err()
    );
}

#[cfg(unix)]
#[test]
fn cc_link_finalization_errors_prevent_compiler_fallback() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("linked");
    let parsed = crate::compiler::cc::CcArgs::parse(&s(&[
        "clang",
        "unit.o",
        "-o",
        output.to_str().unwrap(),
    ]))
    .unwrap();
    // A publication race may remove the linker output before final chmod.
    let error =
        finalize_cc_restore(crate::config::DEFAULT_RESTORE_MAX_SIZE, &[], &parsed).unwrap_err();
    assert!(error.downcast_ref::<PartialCcRestore>().is_some());
    assert!(format!("{error:#}").contains("cc restore: stat"));

    std::fs::write(&output, b"executable").unwrap();
    std::fs::set_permissions(&output, std::fs::Permissions::from_mode(0o600)).unwrap();
    finalize_cc_restore(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &[(output.clone(), ArtifactKind::Executable)],
        &parsed,
    )
    .unwrap();
    assert_eq!(
        std::fs::metadata(&output).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert_eq!(std::fs::read(&output).unwrap(), b"executable");

    let compile = crate::compiler::cc::CcArgs::parse(&s(&[
        "clang",
        "-c",
        "unit.c",
        "-o",
        output.to_str().unwrap(),
    ]))
    .unwrap();
    std::fs::set_permissions(&output, std::fs::Permissions::from_mode(0o600)).unwrap();
    finalize_cc_restore(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &[(output.clone(), ArtifactKind::Object)],
        &compile,
    )
    .unwrap();
    assert_eq!(
        std::fs::metadata(&output).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let error = finalize_cc_restore(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &[(dir.path().join("missing.o"), ArtifactKind::Object)],
        &compile,
    )
    .unwrap_err();
    assert!(error.downcast_ref::<PartialCcRestore>().is_some());
}

#[test]
fn cc_restore_stamps_new_and_replaced_outputs_without_redating_blobs() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();
    let hash = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    create_blob(&store, hash, b"cached object");
    let blob = store.blob_path(hash);
    let old = filetime::FileTime::from_unix_time(1, 0);
    filetime::set_file_mtime(&blob, old).unwrap();
    let source = dir.path().join("unit.c");
    std::fs::write(&source, b"int x;\n").unwrap();
    let source_mtime = std::fs::metadata(&source).unwrap().modified().unwrap();
    let meta = entry_meta("cc-clock", vec![cached_file("unit.o", hash)], &[]);
    for (index, existing) in [false, true].into_iter().enumerate() {
        let output = dir.path().join(format!("unit-{index}.wasm"));
        if existing {
            std::fs::write(&output, b"old object").unwrap();
            filetime::set_file_mtime(&output, old).unwrap();
        }
        let parsed = CcCompiler::new()
            .parse(&s(&[
                "clang",
                "-c",
                source.to_str().unwrap(),
                "-o",
                output.to_str().unwrap(),
            ]))
            .unwrap();
        assert_eq!(cc_cache_entry_rejection_reason(&parsed, &meta), None);
        restore_cc_from_cache(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &store,
            &parsed,
            &meta,
        )
        .unwrap();
        assert_eq!(std::fs::read(&output).unwrap(), b"cached object");
        assert!(std::fs::metadata(&output).unwrap().modified().unwrap() >= source_mtime);
        assert_eq!(
            filetime::FileTime::from_last_modification_time(&std::fs::metadata(&blob).unwrap()),
            old
        );
    }
}

#[test]
fn cc_generated_source_depinfo_rebases_headers_outside_the_build_directory() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();
    let producer = dir.path().join("producer");
    let consumer = dir.path().join("consumer");
    let producer_build = producer.join("obj/sub");
    let consumer_build = consumer.join("obj/sub");
    std::fs::create_dir_all(&producer_build).unwrap();
    std::fs::create_dir_all(&consumer_build).unwrap();
    let depfile = producer_build.join("gen.o.pp");
    let object = producer_build.join("gen.wasm");
    let header = producer.join("src/inc/header with space.h");
    let external = dir.path().join("sdk/header.h");
    let original = format!(
        "gen.wasm: gen.c {} {}\n{}:\n",
        header.display().to_string().replace(' ', "\\ "),
        external.display(),
        header.display().to_string().replace(' ', "\\ ")
    );
    std::fs::write(&object, b"wasm object").unwrap();
    std::fs::write(&depfile, &original).unwrap();
    let artifacts = ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: object,
            store_name: "__kache_cc_object.o".into(),
            kind: ArtifactKind::Object,
            required: true,
        },
        crate::compiler::Artifact {
            path: depfile.clone(),
            store_name: "__kache_cc_depinfo.d".into(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
    ]);

    // Both the legacy KACHE_BASE_DIR and configured [paths].base_dirs use
    // distinct ownership sentinels. No live process environment is needed.
    for sentinel in ["__kache_base_dir__/", "__kache_base_dir_0__/"] {
        let roots = vec![(producer.clone(), sentinel.to_string(), 5)];
        let prepared = prepare_cc_store_files_in(
            &artifacts,
            Some(&producer_build),
            None,
            &roots,
            producer.as_path(),
        )
        .unwrap();
        let stored = std::fs::read_to_string(&prepared.files[1].0).unwrap();
        assert!(stored.contains(sentinel));
        assert!(!stored.contains(producer.to_str().unwrap()));
        assert!(stored.contains(external.to_str().unwrap()));
        assert_eq!(std::fs::read_to_string(&depfile).unwrap(), original);
        let files = prepared
            .files
            .iter()
            .map(|(path, name)| {
                let bytes = std::fs::read(path).unwrap();
                let hash = blake3::hash(&bytes).to_hex().to_string();
                create_blob(&store, &hash, &bytes);
                cached_file(name, &hash)
            })
            .collect();
        let meta = entry_meta("cc-generated", files, &[]);
        let restored_object = consumer_build.join("gen.wasm");
        let restored_depfile = consumer_build.join("gen.o.pp");
        let mut parsed = crate::compiler::cc::CcArgs::parse(&s(&[
            "clang",
            "-c",
            consumer_build.join("gen.c").to_str().unwrap(),
            "-o",
            restored_object.to_str().unwrap(),
            "-MD",
            "-MP",
            "-MF",
            restored_depfile.to_str().unwrap(),
        ]))
        .unwrap();
        parsed.depinfo_roots = vec![(consumer.clone(), sentinel.to_string(), 5)];
        assert_eq!(cc_cache_entry_rejection_reason(&parsed, &meta), None);
        restore_cc_from_cache(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &store,
            &parsed,
            &meta,
        )
        .unwrap();
        assert_eq!(std::fs::read(&restored_object).unwrap(), b"wasm object");
        let restored = std::fs::read_to_string(&restored_depfile).unwrap();
        let expected_header =
            restored_anchor_path(&consumer, "src/inc/header with space.h").replace(' ', "\\ ");
        assert_eq!(
            restored,
            format!(
                "gen.wasm: gen.c {expected_header} {}\n{expected_header}:\n",
                external.display()
            )
        );
        assert!(!restored.contains("__kache_"));
    }
}

/// clang-cl has no `-MD` of its own, so builds forward one. Ninja and make
/// drop the headers of an object whose dependency file did not come back.
#[test]
fn a_clang_cl_hit_restores_the_forwarded_dependency_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();
    let (object_hash, dep_hash) = ("ab".repeat(32), "cd".repeat(32));
    create_blob(&store, &object_hash, b"object");
    create_blob(&store, &dep_hash, b"a.obj: a.c h.h\n");
    let object = cached_file("__kache_cc_object.o", &object_hash);
    let depinfo = cached_file("__kache_cc_depinfo.d", &dep_hash);
    let object_only = entry_meta("cc-object", vec![object.clone()], &[]);
    let both = entry_meta("cc-both", vec![object, depinfo], &[]);

    for form in ["driver", "cc1"] {
        let out = dir.path().join(form);
        std::fs::create_dir(&out).unwrap();
        let depfile = out.join("a.obj.d");
        let path = depfile.to_str().unwrap();
        let joined = format!("-clang:-MF{path}");
        let request: &[&str] = match form {
            "driver" => &["/clang:-MD", &joined],
            _ => &[
                "-Xclang",
                "-dependency-file",
                "-Xclang",
                path,
                "-Xclang",
                "-MT",
                "-Xclang",
                "a.obj",
            ],
        };
        let output = format!("/Fo{}", out.join("a.obj").display());
        let mut args = vec!["clang-cl", "-c", "a.c", &output];
        args.extend(request);
        let parsed = parse_cc(&args);
        assert!(
            cc_cache_entry_rejection_reason(&parsed, &object_only).is_some(),
            "{form}"
        );
        assert_eq!(cc_cache_entry_rejection_reason(&parsed, &both), None);
        restore_cc_from_cache(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &store,
            &parsed,
            &both,
        )
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(&depfile).unwrap(),
            "a.obj: a.c h.h\n",
            "{form}"
        );
    }
}

#[test]
fn restore_cc_from_cache_replaces_existing_plain_object() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "abababababababababababababababababababababababababababababababab";
    create_blob(&store, hash, b"cached object");

    let output = dir.path().join("output.o");
    std::fs::write(&output, b"stale object").unwrap();
    let output_str = output.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&["cc", "-c", "foo.c", "-o", &output_str]))
        .unwrap();
    let meta = entry_meta("cc-replace-key", vec![cached_file("foo.o", hash)], &[]);

    restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap();

    assert_eq!(std::fs::read(&output).unwrap(), b"cached object");
    assert_eq!(
        std::fs::read(store.blob_path(hash)).unwrap(),
        b"cached object"
    );
}

#[test]
fn concurrent_cc_restores_root_objects_and_link_outputs_in_each_client_directory() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let bytes = b"cached bytes";
    let hash = blake3::hash(bytes).to_hex().to_string();
    create_blob(&Store::open(&config).unwrap(), &hash, bytes);
    std::thread::scope(|threads| {
        for (name, args, cached) in [
            (
                "compile",
                s(&["cc", "-c", "unit.c", "-o", "out/unit.o"]),
                "unit.o",
            ),
            ("link", s(&["cc", "unit.o", "-o", "out/app"]), "app"),
        ] {
            let root = dir.path().join(name);
            std::fs::create_dir_all(root.join("out")).unwrap();
            let config = config.clone();
            let hash = hash.clone();
            threads.spawn(move || {
                let env = crate::invocation::InvocationEnv::from_parts(
                    std::iter::empty::<(String, String)>(),
                    Some(root.clone()),
                    None,
                    root.clone(),
                );
                let parsed = crate::compiler::cc::CcArgs::parse_for(&args, &env).unwrap();
                let meta = entry_meta("cc-client-path", vec![cached_file(cached, &hash)], &[]);
                restore_cc_from_cache(
                    crate::config::DEFAULT_RESTORE_MAX_SIZE,
                    &Store::open(&config).unwrap(),
                    &parsed,
                    &meta,
                )
                .unwrap();
                let output = root.join("out").join(cached);
                assert_eq!(std::fs::read(&output).unwrap(), bytes);
                #[cfg(unix)]
                if name == "link" {
                    use std::os::unix::fs::PermissionsExt;
                    assert_ne!(
                        std::fs::metadata(output).unwrap().permissions().mode() & 0o100,
                        0
                    );
                }
            });
        }
    });
}

#[test]
fn cc_restore_revalidates_existing_target_before_replacing_it() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("output.o");
    std::fs::write(&output, b"race winner").unwrap();
    let prepared =
        vec![link::prepare_writable_target_from_bytes(&output, b"cached object").unwrap()];

    let error = publish_prepared_cc_artifacts_with(prepared, |_, target| {
        let mut permissions = std::fs::metadata(target)?.permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(target, permissions)?;
        Ok(())
    })
    .unwrap_err();

    assert!(error.to_string().contains("requires compiler passthrough"));
    assert_eq!(std::fs::read(&output).unwrap(), b"race winner");

    // TempDir cleanup cannot remove a read-only Windows file.
    #[cfg(windows)]
    {
        let mut permissions = std::fs::metadata(&output).unwrap().permissions();
        #[allow(clippy::permissions_set_readonly_false)]
        permissions.set_readonly(false);
        std::fs::set_permissions(&output, permissions).unwrap();
    }
}

#[test]
fn cc_restore_marks_partial_publication_and_preserves_race_winner() {
    let dir = tempfile::tempdir().unwrap();
    let object = dir.path().join("foo.o");
    let depinfo = dir.path().join("foo.d");
    let prepared = vec![
        link::prepare_writable_target_from_bytes(&object, b"cached object").unwrap(),
        link::prepare_writable_target_from_bytes(&depinfo, b"cached depinfo").unwrap(),
    ];

    let error = publish_prepared_cc_artifacts_with(prepared, |index, target| {
        if index == 1 {
            std::fs::write(target, b"race winner")?;
        }
        Ok(())
    })
    .unwrap_err();

    assert!(
        error.downcast_ref::<PartialCcRestore>().is_some(),
        "{error:#}"
    );
    assert_eq!(
        error.to_string(),
        "cc cache restore published only part of the output set"
    );
    assert_eq!(std::fs::read(&object).unwrap(), b"cached object");
    assert_eq!(std::fs::read(&depinfo).unwrap(), b"race winner");
}

#[test]
fn cc_restore_classifies_hook_failures_by_publication_progress() {
    let dir = tempfile::tempdir().unwrap();
    let first_target = dir.path().join("first.o");
    let first = vec![link::prepare_writable_target_from_bytes(&first_target, b"first").unwrap()];
    let first_error = publish_prepared_cc_artifacts_with(first, |_, _| {
        anyhow::bail!("fail before first publication")
    })
    .unwrap_err();

    assert!(first_error.downcast_ref::<PartialCcRestore>().is_none());
    assert!(!first_target.exists());

    let object = dir.path().join("object.o");
    let depinfo = dir.path().join("object.d");
    let prepared = vec![
        link::prepare_writable_target_from_bytes(&object, b"cached object").unwrap(),
        link::prepare_writable_target_from_bytes(&depinfo, b"cached depinfo").unwrap(),
    ];
    let later_error = publish_prepared_cc_artifacts_with(prepared, |index, _| {
        if index == 1 {
            anyhow::bail!("fail after first publication");
        }
        Ok(())
    })
    .unwrap_err();

    assert!(
        later_error.downcast_ref::<PartialCcRestore>().is_some(),
        "{later_error:#}"
    );
    assert_eq!(std::fs::read(&object).unwrap(), b"cached object");
    assert!(!depinfo.exists());
}

/// Regression for #645: cache restore must not choose symlink semantics on
/// the compiler's behalf. GCC writes through this path while some clang
/// versions replace it, so the wrapper must refuse the hit and passthrough.
#[cfg(unix)]
#[test]
fn restore_cc_from_cache_refuses_symlinked_object_output() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    create_blob(&store, hash, b"cached object");

    let target = dir.path().join("real.o");
    let output = dir.path().join("link.o");
    std::fs::write(&target, b"original").unwrap();
    symlink(&target, &output).unwrap();

    let output_str = output.to_string_lossy().into_owned();
    let args = s(&["cc", "-c", "foo.c", "-o", &output_str]);
    let parsed = CcCompiler::new().parse(&args).unwrap();
    let meta = entry_meta("cc-symlink-key", vec![cached_file("foo.o", hash)], &[]);

    let err = restore_cc_from_cache(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &parsed,
        &meta,
    )
    .unwrap_err()
    .to_string();

    assert!(err.contains("requires compiler passthrough"), "{err}");
    assert!(
        std::fs::symlink_metadata(&output)
            .unwrap()
            .file_type()
            .is_symlink(),
        "refused cache restore must leave the -o symlink in place"
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"original");
    assert_eq!(
        std::fs::read(store.blob_path(hash)).unwrap(),
        b"cached object",
        "refusing the hit must not mutate the cache blob"
    );
}

/// Missing store blobs are surfaced as restore misses, which lets callers
/// recompile instead of serving a partial cache hit.
#[test]
fn materialize_cached_artifact_reports_missing_blob_as_cache_miss() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let cached = cached_file("libfoo.rlib", "0123456789abcdef");
    let target = dir.path().join("target").join("libfoo.rlib");
    let platform = platform::current();

    let err = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::Library,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap_err()
    .to_string();

    assert!(
        err.contains("was evicted before restore"),
        "unexpected error: {err}"
    );
}

/// Dep-info blobs are transformed before materialization so the store blob
/// stays rooted at the producing build while the target is restored here.
#[test]
fn materialize_cached_artifact_expands_depinfo_blob_without_rewriting_store_blob() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let stored = "__kache_root__/debug/deps/libfoo.rlib: __kache_cwd__/src/lib.rs\n";
    create_blob(&store, hash, stored.as_bytes());
    let cached = cached_file("foo.d", hash);
    let target = dir
        .path()
        .join("target")
        .join("debug")
        .join("deps")
        .join("foo.d");
    let anchor = dir.path().join("target");
    let platform = platform::current();

    materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::DepInfo,
        None,
        &anchor,
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    let restored = std::fs::read_to_string(&target).unwrap();
    assert!(
        restored.starts_with(&format!(
            "{}:",
            restored_anchor_path(&anchor, "debug/deps/libfoo.rlib")
        )),
        "dep-info should be expanded at restore anchor, got: {restored}"
    );
    assert!(
        restored.contains(&restored_anchor_path(dir.path(), "src/lib.rs")),
        "dep-info source should be expanded at the consumer cwd: {restored}"
    );
    assert_eq!(
        std::fs::read_to_string(store.blob_path(hash)).unwrap(),
        stored,
        "content transforms must not mutate the store blob"
    );
}

#[test]
fn materialize_refuses_dep_info_that_lacks_environment_values() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let mut env = crate::invocation::InvocationEnv::capture();
    env.set("KACHE_T_TOKEN", "abc");
    let dep_info = "foo: foo.rs\n\n# env-dep:KACHE_T_TOKEN=abc\n";
    let stored = crate::env_values::withhold_from_dep_info(dep_info, &env).unwrap();
    let hash = blake3::hash(stored.as_bytes()).to_hex().to_string();
    create_blob(&store, &hash, stored.as_bytes());
    let target = dir.path().join("foo.d");
    let result = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached_file("foo.d", &hash),
        &target,
        ArtifactKind::DepInfo,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform::current(),
        "test restore",
        RustDepInfo::Unvalidated(None),
    );
    let Err(error) = result else {
        panic!("the file is incomplete");
    };
    assert!(format!("{error:#}").contains("lacks environment values"));
    assert!(!target.exists());
}

#[test]
fn materialize_non_utf8_dep_info_requires_extra_inputs_to_be_inactive() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let stored = b"foo: old\xff.rs\n";
    let hash = blake3::hash(stored).to_hex().to_string();
    create_blob(&store, &hash, stored);
    let target = dir.path().join("foo.d");
    let host = platform::current();
    let restore = |extra_inputs| {
        materialize_cached_artifact(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &store,
            &cached_file("foo.d", &hash),
            &target,
            ArtifactKind::DepInfo,
            None,
            dir.path(),
            dir.path(),
            None,
            &[],
            &*host,
            "test restore",
            RustDepInfo::Unvalidated(extra_inputs),
        )
    };

    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(project.join("kache.toml"), "extra_inputs = []\n").unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    let snapshot = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        Some(&source),
        "foo",
        true,
        &FileHasher::new(),
    )
    .unwrap()
    .unwrap();

    let error = restore(Some(&snapshot)).expect_err("extra inputs need readable dep-info");
    assert!(format!("{error:#}").contains("dep-info is not valid UTF-8"));
    assert!(!target.exists());
    let restored = restore(None).unwrap();
    assert!(matches!(restored, RestoredBytes::ExactBlobCopy(_)));
    assert_eq!(std::fs::read(&target).unwrap(), stored);
}

#[test]
fn materialize_cached_artifact_writes_the_validated_dep_info_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = blake3::hash(b"foo: donor.rs\n").to_hex().to_string();
    create_blob(&store, &hash, b"foo: donor.rs\n");
    let target = dir.path().join("foo.d");

    let restored = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached_file("foo.d", &hash),
        &target,
        ArtifactKind::DepInfo,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform::current(),
        "test restore",
        RustDepInfo::Validated(Some(b"foo: consumer.rs\n".to_vec())),
    )
    .unwrap();

    assert_eq!(restored, RestoredBytes::Rewritten);
    assert_eq!(std::fs::read(&target).unwrap(), b"foo: consumer.rs\n");
    assert_eq!(
        std::fs::read(store.blob_path(&hash)).unwrap(),
        b"foo: donor.rs\n"
    );
}

/// A `[[test]] harness = false` target is compiled without `--test` and
/// without `--crate-type`, so its extensionless output classifies as
/// `Other("rustc:unknown")` — the compile context simply never says
/// "executable". The mode bit recorded at insert time does, and restore
/// must honour it: otherwise the restored test binary comes back 0o644 and
/// cargo fails the run with "Permission denied (os error 13)".
#[cfg(unix)]
#[test]
fn materialize_cached_artifact_restores_executable_bit_recorded_at_insert() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    create_blob(&store, hash, b"\x7fELF harness=false test binary");
    // Store blobs are read-only and carry no executable bit, so a restore
    // that never chmods cannot produce a runnable file.
    std::fs::set_permissions(
        store.blob_path(hash),
        std::fs::Permissions::from_mode(0o444),
    )
    .unwrap();

    let mut cached = cached_file("harness-a1b2c3d4e5f60718", hash);
    cached.executable = true;
    let target = dir.path().join("target").join("harness-a1b2c3d4e5f60718");
    let platform = platform::current();

    materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::Other("rustc:unknown"),
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    let mode = std::fs::metadata(&target).unwrap().permissions().mode();
    assert_ne!(
        mode & 0o111,
        0,
        "restored test binary must stay executable, got {mode:o}"
    );
}

/// The converse: an artifact that was not executable at insert time must
/// not acquire the bit on restore.
#[cfg(unix)]
#[test]
fn materialize_cached_artifact_leaves_non_executable_artifacts_unexecutable() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    create_blob(&store, hash, b"rlib bytes");

    let cached = cached_file("libfoo.rlib", hash);
    let target = dir.path().join("target").join("libfoo.rlib");
    let platform = platform::current();

    materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::Library,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    let mode = std::fs::metadata(&target).unwrap().permissions().mode();
    assert_eq!(
        mode & 0o111,
        0,
        "library must not become executable, got {mode:o}"
    );
}

// ── shared-inode restores of proc-macros and build scripts ─────────

#[test]
fn restore_link_strategy_shares_only_the_named_loadable_kind() {
    use link::LinkStrategy::{Copy, ExecutableHardlink, Hardlink, WritableCopy};
    assert_eq!(
        restore_link_strategy(ArtifactKind::Metadata, false, None),
        WritableCopy
    );
    assert_eq!(
        restore_link_strategy(ArtifactKind::Metadata, true, None),
        Copy
    );
    let proc_macro = Some(ArtifactKind::DynamicLibrary);
    let build_script = Some(ArtifactKind::Executable);
    assert_eq!(
        restore_link_strategy(ArtifactKind::DynamicLibrary, true, proc_macro),
        ExecutableHardlink
    );
    assert_eq!(
        restore_link_strategy(ArtifactKind::Executable, true, build_script),
        ExecutableHardlink
    );
    // The rest of the same compile keeps its ordinary strategy.
    assert_eq!(
        restore_link_strategy(ArtifactKind::DepInfo, false, proc_macro),
        Hardlink
    );
    assert_eq!(
        restore_link_strategy(ArtifactKind::Executable, true, proc_macro),
        Copy
    );
    // Without the gate every executable is a private copy.
    assert_eq!(
        restore_link_strategy(ArtifactKind::DynamicLibrary, true, None),
        Copy
    );
    assert_eq!(
        restore_link_strategy(ArtifactKind::Other("rustc:unknown"), true, None),
        Copy
    );
    assert_eq!(
        restore_link_strategy(ArtifactKind::Library, false, None),
        Hardlink
    );
}

#[test]
fn only_proc_macros_and_build_scripts_may_share_a_restored_inode() {
    let compile = |crate_name: &str, crate_type: &str, out_dir: &str| {
        rustc_args(&[
            "rustc",
            "--crate-name",
            crate_name,
            "--crate-type",
            crate_type,
            "src/lib.rs",
            "--out-dir",
            out_dir,
            "-C",
            "extra-filename=-1",
        ])
    };
    let proc_macro = compile("serde_derive", "proc-macro", "/t/debug/deps");
    let build_script = compile("build_script_build", "bin", "/t/debug/build/pkg-1");
    assert_eq!(
        shared_inode_loadable(&proc_macro, true),
        Some(ArtifactKind::DynamicLibrary)
    );
    assert_eq!(
        shared_inode_loadable(&build_script, true),
        Some(ArtifactKind::Executable)
    );
    // `strip` may rewrite these in place after the build.
    for (label, other) in [
        ("user bin", compile("hk", "bin", "/t/debug/deps")),
        ("cdylib", compile("plugin", "cdylib", "/t/debug/deps")),
        ("dylib", compile("shared", "dylib", "/t/debug/deps")),
        ("lib", compile("serde", "lib", "/t/debug/deps")),
        (
            "bin named like a build script",
            compile("build_script_x", "bin", "/t/debug/deps"),
        ),
        (
            "test harness",
            rustc_args(&["rustc", "--crate-name", "hk", "--test", "src/main.rs"]),
        ),
    ] {
        assert_eq!(shared_inode_loadable(&other, true), None, "{label}");
    }
    // Platforms that may rewrite a restored loadable share nothing.
    assert_eq!(shared_inode_loadable(&proc_macro, false), None);
    assert_eq!(shared_inode_loadable(&build_script, false), None);
}

/// The Linux restore path for a proc-macro: the file comes back loadable,
/// the mtime stamp works on a read-only shared inode, and the blob keeps
/// its bytes and mode. Without reflink the file shares the blob's inode.
#[cfg(unix)]
#[test]
fn materialize_shared_loadable_restores_a_loadable_file_and_leaves_the_blob() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "5555555555555555555555555555555555555555555555555555555555555555";
    create_blob(&store, hash, b"proc-macro dylib");
    let blob = store.blob_path(hash);
    std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o555)).unwrap();
    let reflinks = crate::link::try_reflink(&blob, &dir.path().join("probe")).is_ok();

    let mut cached = cached_file("libfoo_macros-1.so", hash);
    cached.executable = true;
    let target = dir.path().join("target/debug/deps/libfoo_macros-1.so");
    let restored = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::DynamicLibrary,
        Some(ArtifactKind::DynamicLibrary),
        dir.path(),
        dir.path(),
        None,
        &[],
        &crate::compiler::platform::LinuxPlatform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    assert!(matches!(restored, RestoredBytes::ExactBlobCopy(_)));
    let restored_meta = std::fs::metadata(&target).unwrap();
    assert_eq!(restored_meta.permissions().mode() & 0o111, 0o111);
    assert_eq!(std::fs::read(&target).unwrap(), b"proc-macro dylib");
    let blob_meta = std::fs::metadata(&blob).unwrap();
    assert_eq!(blob_meta.permissions().mode() & 0o777, 0o555);
    assert_eq!(std::fs::read(&blob).unwrap(), b"proc-macro dylib");
    assert_eq!(restored_meta.ino() == blob_meta.ino(), !reflinks);
}

/// End to end on Linux without reflink: a proc-macro hit shares the
/// blob's inode, while a user binary restored the same way stays a
/// private, writable copy that `strip` cannot turn into a blob write.
#[cfg(target_os = "linux")]
#[test]
fn restore_from_cache_shares_a_proc_macro_inode_but_copies_a_user_binary() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let out_dir = dir.path().join("target/debug/deps");
    let out_dir_str = out_dir.to_str().unwrap();
    let restore = |crate_name: &str, crate_type: &str, file: &str, hash: &str| {
        create_blob(&store, hash, b"linked output");
        let blob = store.blob_path(hash);
        std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o555)).unwrap();
        let args = rustc_args(&[
            "rustc",
            "--crate-name",
            crate_name,
            "--crate-type",
            crate_type,
            "src/lib.rs",
            "--emit",
            "link",
            "--out-dir",
            out_dir_str,
            "-C",
            "extra-filename=-1",
        ]);
        let mut cached = cached_file(file, hash);
        cached.executable = true;
        let meta = entry_meta(crate_name, vec![cached], &["link"]);
        restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None).unwrap();
        (blob, out_dir.join(file))
    };

    let (macro_blob, macro_target) = restore(
        "foo_macros",
        "proc-macro",
        "libfoo_macros-1.so",
        "6666666666666666666666666666666666666666666666666666666666666666",
    );
    if crate::link::try_reflink(&macro_blob, &dir.path().join("probe")).is_ok() {
        eprintln!("reflink available; the no-CoW restore path is not reachable here");
        return;
    }
    let ino = |path: &Path| std::fs::metadata(path).unwrap().ino();
    assert_eq!(ino(&macro_target), ino(&macro_blob));

    let (bin_blob, bin_target) = restore(
        "hk",
        "bin",
        "hk-1",
        "7777777777777777777777777777777777777777777777777777777777777777",
    );
    assert_ne!(ino(&bin_target), ino(&bin_blob));
    let mode = std::fs::metadata(&bin_target).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o755);
}

// ── restored-blob digest reuse (kunobi-ninja/kache#540) ──────────

/// A plain library restore is a verbatim blob copy, so the entry's recorded
/// digest still describes the file on disk and may be reused as its hash.
#[test]
fn materialize_reports_a_plain_library_restore_as_an_exact_blob_copy() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "1111111111111111111111111111111111111111111111111111111111111111";
    create_blob(&store, hash, b"rlib bytes");
    let cached = cached_file("libfoo.rlib", hash);
    let target = dir.path().join("target").join("libfoo.rlib");
    let platform = platform::current();

    let restored = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::Library,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    assert!(matches!(restored, RestoredBytes::ExactBlobCopy(_)));
    assert_eq!(std::fs::read(&target).unwrap(), b"rlib bytes");
}

/// Dep-info is re-rooted for this consumer on the way out of the store, so
/// what lands on disk is not what the blob's digest describes.
#[test]
fn materialize_reports_a_rewritten_depinfo_restore_as_not_exact() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "2222222222222222222222222222222222222222222222222222222222222222";
    create_blob(
        &store,
        hash,
        b"__kache_root__/debug/deps/libfoo.rlib: __kache_cwd__/src/lib.rs\n",
    );
    let cached = cached_file("foo.d", hash);
    let target = dir.path().join("target").join("foo.d");
    let platform = platform::current();

    let restored = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::DepInfo,
        None,
        &dir.path().join("target"),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    assert_eq!(restored, RestoredBytes::Rewritten);
}

/// An external post-restore action that leaves the file alone — every
/// platform but macOS-arm64 signing, plus macOS when the existing signature
/// is still valid — keeps the restore exact.
#[test]
fn materialize_reports_an_untouched_external_action_as_an_exact_blob_copy() {
    use crate::compiler::platform::tests::CountingPlatform;

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "3333333333333333333333333333333333333333333333333333333333333333";
    create_blob(&store, hash, b"\x7fELF proc-macro");
    let cached = cached_file("libmac.so", hash);
    let target = dir.path().join("target").join("libmac.so");
    let platform = CountingPlatform::new();

    let restored = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::DynamicLibrary,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    assert_eq!(platform.ensure_calls(), 1, "signing hook should have run");
    assert!(matches!(restored, RestoredBytes::ExactBlobCopy(_)));
}

/// A restored artifact that is overwritten before the seed lands must not
/// hand the new bytes the old blob's digest. Seeding records the
/// fingerprint observed at restore, so the overwritten file misses the memo
/// and is hashed for real; re-stating the path at seed time instead would
/// pair the new file's fingerprint with the old file's hash.
#[test]
fn seeding_does_not_attach_the_blobs_digest_to_a_file_overwritten_since_restore() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();

    let content = vec![b'r'; 128 * 1024];
    let source = dir.path().join("source.rlib");
    std::fs::write(&source, &content).unwrap();
    let hash = crate::cache_key::hash_file(&source).unwrap();
    create_blob(&store, &hash, &content);

    let cached = cached_file("libfoo.rlib", &hash);
    let target = dir.path().join("target").join("libfoo.rlib");
    let platform = platform::current();

    let RestoredBytes::ExactBlobCopy(fingerprint) = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::Library,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap() else {
        panic!("a plain library restore should be exact");
    };

    // Someone else lands on the same output path before we get to record.
    let replacement = vec![b'z'; 256 * 1024];
    std::fs::remove_file(&target).unwrap();
    std::fs::write(&target, &replacement).unwrap();

    record_known_file_hashes(&store, &[(fingerprint, hash.as_str())]);

    assert!(
        matches!(
            store.file_hash_lookup(&target),
            crate::cache_key::FileHashLookup::NeedsHash(_)
        ),
        "the overwritten file must not inherit the restored blob's digest"
    );
    assert_ne!(
        store.file_hasher().hash(&target).unwrap(),
        hash,
        "hashing the overwritten file must return its own digest"
    );
}

/// The guard that matters: an external tool that DOES rewrite the artifact
/// (macOS re-signing an invalidated binary) leaves bytes the entry's digest
/// no longer describes, so the restore must not be reported as exact.
#[test]
fn materialize_reports_a_mutating_external_action_as_not_exact() {
    /// Stands in for `codesign` re-signing a restored binary.
    struct RewritingPlatform(PathBuf);
    impl crate::compiler::Platform for RewritingPlatform {
        fn name(&self) -> &'static str {
            "rewriting"
        }
        fn ensure_binary_loadable(&self, path: &Path) -> Result<crate::compiler::Loadability> {
            let mut content = std::fs::read(path)?;
            content.extend_from_slice(b"signature");
            std::fs::write(path, content)?;
            // Claims a pass, so only the rewrite keeps it from the memo.
            Ok(crate::compiler::Loadability::Verified)
        }
        fn verified_loadable_dir(&self) -> Option<PathBuf> {
            Some(self.0.clone())
        }
        fn package_debug_bundle(
            &self,
            _binary: &Path,
            _staging_dir: &Path,
            _split_debuginfo: Option<&str>,
        ) -> Result<Option<crate::compiler::debug_bundle::StagedDebugBundle>> {
            Ok(None)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "4444444444444444444444444444444444444444444444444444444444444444";
    create_blob(&store, hash, b"\x7fELF unsigned");
    let cached = cached_file("libmac.so", hash);
    let target = dir.path().join("target").join("libmac.so");

    let restored = materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::DynamicLibrary,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &RewritingPlatform(dir.path().join("verified")),
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    assert_eq!(restored, RestoredBytes::Rewritten);
    assert_eq!(
        std::fs::read(&target).unwrap(),
        b"\x7fELF unsignedsignature",
        "the double should have rewritten the restored artifact"
    );
    assert!(
        !dir.path().join("verified").join(hash).exists(),
        "a check that changed the file proves nothing about the blob"
    );
}

/// Restore `hash` as a dynamic library at `target` through `platform`.
fn restore_loadable(
    store: &Store,
    hash: &str,
    target: &Path,
    platform: &dyn crate::compiler::Platform,
) -> RestoredBytes {
    let anchor = target.parent().unwrap();
    materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        store,
        &cached_file("libmac.so", hash),
        target,
        ArtifactKind::DynamicLibrary,
        None,
        anchor,
        anchor,
        None,
        &[],
        platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap()
}

/// A blob restored unchanged that passed the check once is not checked
/// again on this host, and both restores stay exact.
#[test]
fn a_blob_that_passed_the_loadability_check_is_not_checked_again() {
    use crate::compiler::platform::tests::CountingPlatform;

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();
    let hash = "5555555555555555555555555555555555555555555555555555555555555555";
    create_blob(&store, hash, b"\x7fELF signed");
    let memo = dir.path().join("verified");
    let platform = CountingPlatform::verifying_into(memo.clone());

    let first = restore_loadable(&store, hash, &dir.path().join("a/libmac.so"), &platform);
    assert_eq!(platform.ensure_calls(), 1);
    assert!(
        memo.join(hash).is_file(),
        "the pass is remembered by blob hash"
    );

    let second = restore_loadable(&store, hash, &dir.path().join("b/libmac.so"), &platform);
    assert_eq!(
        platform.ensure_calls(),
        1,
        "the second restore skips the check"
    );
    assert!(matches!(first, RestoredBytes::ExactBlobCopy(_)));
    assert!(matches!(second, RestoredBytes::ExactBlobCopy(_)));
}

/// Only a pass is remembered: a host that proved nothing checks every time.
#[test]
fn an_unproven_loadability_check_runs_on_every_restore() {
    struct Unproven(PathBuf, std::sync::atomic::AtomicUsize);
    impl crate::compiler::Platform for Unproven {
        fn name(&self) -> &'static str {
            "unproven"
        }
        fn ensure_binary_loadable(&self, _path: &Path) -> Result<crate::compiler::Loadability> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(crate::compiler::Loadability::Unverified)
        }
        fn verified_loadable_dir(&self) -> Option<PathBuf> {
            Some(self.0.clone())
        }
        fn package_debug_bundle(
            &self,
            _binary: &Path,
            _staging_dir: &Path,
            _split_debuginfo: Option<&str>,
        ) -> Result<Option<crate::compiler::debug_bundle::StagedDebugBundle>> {
            Ok(None)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&test_config(dir.path().join("cache"))).unwrap();
    let hash = "6666666666666666666666666666666666666666666666666666666666666666";
    create_blob(&store, hash, b"\x7fELF unchecked");
    let platform = Unproven(dir.path().join("verified"), Default::default());

    restore_loadable(&store, hash, &dir.path().join("a/libmac.so"), &platform);
    restore_loadable(&store, hash, &dir.path().join("b/libmac.so"), &platform);
    assert_eq!(platform.1.load(std::sync::atomic::Ordering::Relaxed), 2);
    assert!(!dir.path().join("verified").join(hash).exists());
}

// ── debug bundles (kunobi-ninja/kache#319) ───────────────────────

/// The bundle is baked from the EXECUTABLE output, never a sibling
/// artifact — an inverted classification match would hand dsymutil the
/// dep-info file.
#[test]
fn find_executable_output_picks_the_binary_not_siblings() {
    let compiler = RustcCompiler::new();
    let args = rustc_args(&[
        "rustc",
        "src/main.rs",
        "--crate-name",
        "tool",
        "--crate-type",
        "bin",
        "--emit",
        "dep-info,link",
        "--out-dir",
        "target/debug/deps",
    ]);
    let artifacts = crate::compiler::ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: std::path::PathBuf::from("target/debug/deps/tool.d"),
            store_name: "tool.d".to_string(),
            kind: crate::compiler::ArtifactKind::DepInfo,
            required: false,
        },
        crate::compiler::Artifact {
            path: std::path::PathBuf::from("target/debug/deps/tool"),
            store_name: "tool".to_string(),
            kind: crate::compiler::ArtifactKind::Executable,
            required: true,
        },
    ]);
    let (path, name) = find_executable_output(&compiler, &args, &artifacts)
        .expect("the bin invocation has an executable output");
    assert_eq!(name, "tool");
    assert_eq!(path, std::path::PathBuf::from("target/debug/deps/tool"));
}

#[test]
fn rustc_debuginfo_enabled_treats_absent_zero_and_none_as_off() {
    let base = ["rustc", "src/main.rs", "--crate-name", "foo"];
    // rustc's default is no debug info.
    assert!(!rustc_debuginfo_enabled(&rustc_args(&base)));
    // The two explicit "off" spellings.
    let mut with = base.to_vec();
    with.extend(["-C", "debuginfo=0"]);
    assert!(!rustc_debuginfo_enabled(&rustc_args(&with)));
    let mut with = base.to_vec();
    with.extend(["-C", "debuginfo=none"]);
    assert!(!rustc_debuginfo_enabled(&rustc_args(&with)));
}

#[test]
fn rustc_debuginfo_enabled_recognizes_debug_levels() {
    let base = ["rustc", "src/main.rs", "--crate-name", "foo"];
    for level in ["1", "2", "line-tables-only"] {
        let mut with = base.to_vec();
        let opt = format!("debuginfo={level}");
        with.extend(["-C", &opt]);
        assert!(
            rustc_debuginfo_enabled(&rustc_args(&with)),
            "debuginfo={level} must count as debug info on"
        );
    }
    // `-g` desugars to `-Cdebuginfo=2` at parse time.
    let mut with = base.to_vec();
    with.push("-g");
    assert!(rustc_debuginfo_enabled(&rustc_args(&with)));
    // A later value wins over an earlier one (rustc's last-wins rule).
    let mut with = base.to_vec();
    with.extend(["-g", "-C", "debuginfo=0"]);
    assert!(!rustc_debuginfo_enabled(&rustc_args(&with)));
}

#[test]
fn wants_debug_bundle_requires_user_facing_and_debuginfo() {
    // Both legs of the conjunction must hold — a lib with `-g` never
    // stores an executable, and a bin without `-g` has no DWARF for a
    // `.dSYM` to carry (#319).
    let bin_g = rustc_args(&[
        "rustc",
        "src/main.rs",
        "--crate-name",
        "foo",
        "--crate-type",
        "bin",
        "-g",
    ]);
    assert!(wants_debug_bundle(&bin_g));

    let test_g = rustc_args(&["rustc", "src/lib.rs", "--crate-name", "foo", "--test", "-g"]);
    assert!(wants_debug_bundle(&test_g));

    let bin_nodebug = rustc_args(&[
        "rustc",
        "src/main.rs",
        "--crate-name",
        "foo",
        "--crate-type",
        "bin",
    ]);
    assert!(!wants_debug_bundle(&bin_nodebug));

    let lib_g = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type",
        "lib",
        "-g",
    ]);
    assert!(!wants_debug_bundle(&lib_g));
}

#[test]
fn debug_bundle_policy_honors_split_debuginfo_and_override_order() {
    let base = ["rustc", "src/main.rs", "--crate-type", "bin", "-g"];
    for (flags, expected) in [
        (vec!["-C", "split-debuginfo=off"], false),
        (vec!["-Csplit-debuginfo=off"], false),
        (vec!["--codegen", "split-debuginfo=off"], false),
        (vec!["--codegen=split-debuginfo=off"], false),
        (vec!["-Csplit-debuginfo=unpacked"], true),
        (vec!["-Csplit-debuginfo=packed"], true),
        (
            vec!["-Csplit-debuginfo=off", "-Csplit-debuginfo=packed"],
            true,
        ),
        (
            vec!["-Csplit-debuginfo=packed", "-Csplit-debuginfo=off"],
            false,
        ),
        (vec!["-Cdebuginfo=0"], false),
        (vec!["-Cdebuginfo=none"], false),
    ] {
        let mut argv = base.to_vec();
        argv.extend(&flags);
        assert_eq!(
            wants_debug_bundle(&rustc_args(&argv)),
            expected,
            "{flags:?}"
        );
    }
}

#[test]
fn debug_bundle_restore_honors_the_current_policy_for_legacy_entries() {
    for (flags, expected) in [
        (vec!["-g"], true),
        (vec!["-g", "-Csplit-debuginfo=off"], false),
        (vec!["-Cdebuginfo=0"], false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path().join("cache"));
        let store = Store::open(&config).unwrap();
        let out_dir = dir.path().join("target/debug/deps");
        let bundle = debug_bundle_tar("foo", b"dwarf");
        let hash = blake3::hash(&bundle).to_hex().to_string();
        create_blob(&store, &hash, &bundle);
        // A legacy executable entry still needs its primary output; the
        // sidecar policy is independent of PE/PDB pairing.
        let executable = b"\x7fELFcached executable";
        let executable_hash = blake3::hash(executable).to_hex().to_string();
        create_blob(&store, &executable_hash, executable);
        let mut primary = cached_file("foo", &executable_hash);
        primary.size = executable.len() as u64;
        primary.executable = true;
        let output = out_dir.to_str().unwrap();
        let mut argv = vec![
            "rustc",
            "src/main.rs",
            "--crate-name",
            "foo",
            "--crate-type",
            "bin",
            "--out-dir",
            output,
        ];
        argv.extend(&flags);
        let args = rustc_args(&argv);
        let mut meta = entry_meta(
            "legacy-debug-bundle",
            vec![primary, cached_file("foo.dsym.tar", &hash)],
            &[],
        );
        meta.crate_types = vec!["bin".into()];
        restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None).unwrap();
        assert!(out_dir.join("foo").is_file(), "{flags:?}");
        assert_eq!(out_dir.join("foo.dsym.tar").exists(), expected, "{flags:?}");
        assert_eq!(
            out_dir
                .join("foo.dSYM/Contents/Resources/DWARF/foo")
                .exists(),
            expected,
            "{flags:?}"
        );
    }
}

/// An entry with a bundle stored file by file (#1905) restores the bundle
/// through its manifest and never places the manifest or its files beside
/// the binary. The current opt-outs skip it like a legacy tar.
#[test]
fn split_debug_bundle_restore_honors_the_current_policy() {
    for (flags, expected) in [
        (vec!["-g"], true),
        (vec!["-g", "-Csplit-debuginfo=off"], false),
        (vec!["-Cdebuginfo=0"], false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path().join("cache"));
        let store = Store::open(&config).unwrap();
        let out_dir = dir.path().join("target/debug/deps");
        let blob = |content: &[u8]| {
            let hash = blake3::hash(content).to_hex().to_string();
            create_blob(&store, &hash, content);
            hash
        };
        let executable = b"\x7fELFcached executable";
        let mut primary = cached_file("foo", &blob(executable));
        primary.size = executable.len() as u64;
        primary.executable = true;
        let manifest = br#"{"version":1,"files":[{"path":"Contents/Resources/DWARF/foo","name":"foo.dsym.0"}],"empty_files":["Contents/empty"]}"#;
        let mut argv = vec![
            "rustc",
            "src/main.rs",
            "--crate-name",
            "foo",
            "--crate-type",
            "bin",
            "--out-dir",
            out_dir.to_str().unwrap(),
        ];
        argv.extend(&flags);
        let args = rustc_args(&argv);
        let mut meta = entry_meta(
            "split-debug-bundle",
            vec![
                primary,
                cached_file("foo.dsym.json", &blob(manifest)),
                cached_file("foo.dsym.0", &blob(b"d")),
            ],
            &[],
        );
        meta.crate_types = vec!["bin".into()];
        restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None).unwrap();
        assert!(out_dir.join("foo").is_file(), "{flags:?}");
        assert!(!out_dir.join("foo.dsym.json").exists(), "{flags:?}");
        assert!(!out_dir.join("foo.dsym.0").exists(), "{flags:?}");
        let dwarf = out_dir.join("foo.dSYM/Contents/Resources/DWARF/foo");
        assert_eq!(dwarf.is_file(), expected, "{flags:?}");
        assert_eq!(
            out_dir.join("foo.dSYM/Contents/empty").is_file(),
            expected,
            "{flags:?}"
        );
        if expected {
            assert_eq!(std::fs::read(dwarf).unwrap(), b"d");
        }
    }
}

/// Tar bytes shaped like a store-time debug bundle: entries relative to
/// the bundle root, the layout `unpack_debug_bundle` re-creates.
fn debug_bundle_tar(dwarf_name: &str, dwarf: &[u8]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (path, content) in [
        ("Contents/Info.plist".to_string(), b"plist".as_slice()),
        (format!("Contents/Resources/DWARF/{dwarf_name}"), dwarf),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_mtime(0);
        header.set_entry_type(tar::EntryType::Regular);
        builder.append_data(&mut header, path, content).unwrap();
    }
    builder.into_inner().unwrap()
}

/// End-to-end restore of a cached DebugBundle artifact through the same
/// `materialize_cached_artifact` path the wrapper's restore loop uses:
/// the tar is hardlinked from the blob, then the external unpack action
/// publishes the sibling `.dSYM` bundle (#319).
#[test]
fn materialize_cached_artifact_unpacks_debug_bundle_beside_binary() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let hash = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    create_blob(&store, hash, &debug_bundle_tar("foo-abc123", b"dwarf!"));

    let cached = cached_file("foo-abc123.dsym.tar", hash);
    let deps = dir.path().join("target").join("debug").join("deps");
    std::fs::create_dir_all(&deps).unwrap();
    let target = deps.join("foo-abc123.dsym.tar");
    let platform = platform::current();

    materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &store,
        &cached,
        &target,
        ArtifactKind::DebugBundle,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();

    // The tar is materialized (it is the cached artifact)...
    assert!(target.is_file(), "the bundle tar itself must be restored");
    // ...and the unpack action published the sibling bundle dir.
    let dwarf = deps.join("foo-abc123.dSYM/Contents/Resources/DWARF/foo-abc123");
    assert_eq!(std::fs::read(&dwarf).unwrap(), b"dwarf!");
}

/// macOS-only integration leg (no-op elsewhere): package a REAL `-g`
/// binary's debug map into a bundle tar, restore that tar into a
/// different directory via `materialize_cached_artifact`, and assert
/// the restored `.dSYM`'s UUID equals the binary's. UUID identity is
/// the exact criterion lldb uses to adopt an adjacent bundle, so this
/// pins the property that makes the stale `N_OSO` records inert (#319).
#[test]
fn debug_bundle_round_trip_preserves_dwarf_uuid_on_macos() {
    if !cfg!(target_os = "macos") {
        return;
    }
    let dwarfdump_uuid = |path: &Path| -> String {
        let out = std::process::Command::new("dwarfdump")
            .arg("--uuid")
            .arg(path)
            .output()
            .expect("dwarfdump must be runnable on the macOS test host");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        // "UUID: <uuid> (<arch>) <path>" — take the UUID token.
        stdout
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string()
    };

    // A real `-g` binary whose DWARF still lives in a per-build `.o` —
    // compile and link separately so that `.o` persists (the N_OSO debug
    // map shape this whole feature exists for).
    let build_dir = tempfile::tempdir().unwrap();
    let source = build_dir.path().join("hello.c");
    std::fs::write(&source, "int main(void) { return 0; }\n").unwrap();
    let object = build_dir.path().join("hello.o");
    let binary = build_dir.path().join("hello-bin");
    let compile = std::process::Command::new("cc")
        .args(["-g", "-c"])
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .status()
        .expect("cc must be runnable on the macOS test host");
    assert!(compile.success(), "cc -g -c failed");
    let link = std::process::Command::new("cc")
        .arg(&object)
        .arg("-o")
        .arg(&binary)
        .status()
        .expect("cc link must be runnable on the macOS test host");
    assert!(link.success(), "cc link failed");

    // Store side: bake + stage the bundle while the `.o` exists.
    use crate::compiler::platform::Platform as _;
    let staging = tempfile::tempdir().unwrap();
    let artifacts = crate::compiler::platform::MacOsPlatform::default()
        .package_debug_bundle(&binary, staging.path(), Some("unpacked"))
        .unwrap()
        .expect("macOS host must package a bundle for a -g binary")
        .into_artifacts();

    // Cache + restore side, in a directory the `.o` never existed in.
    let restore_dir = tempfile::tempdir().unwrap();
    let config = test_config(restore_dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let files: Vec<_> = artifacts
        .iter()
        .map(|artifact| (artifact.path.clone(), artifact.store_name.clone()))
        .collect();
    let key = "3193193193193193193193193193193193193193193193193193193193193193";
    store
        .put_with_compile_time(
            key,
            "hello",
            &["bin".into()],
            &[],
            "",
            "",
            &files,
            "",
            "",
            0,
            crate::store::PutSource::Snapshot,
        )
        .unwrap();
    let meta = store.get(key).unwrap().unwrap();
    let deps = restore_dir.path().join("deps");
    std::fs::create_dir_all(&deps).unwrap();
    crate::compiler::debug_bundle::restore(
        &store,
        &meta.files,
        &meta.files[0],
        &deps.join("hello-bin.dsym.json"),
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
    )
    .unwrap();

    let bundle = deps.join("hello-bin.dSYM");
    let bundle_uuid = dwarfdump_uuid(&bundle);
    let binary_uuid = dwarfdump_uuid(&binary);
    assert!(
        !binary_uuid.is_empty(),
        "dwarfdump produced no UUID for the binary"
    );
    assert_eq!(
        bundle_uuid, binary_uuid,
        "restored .dSYM UUID must match the binary's — that match is \
             what makes lldb adopt the bundle over the stale debug map"
    );
}

// ── fallback wrapper ─────────────────────────────────────────────

#[cfg(unix)]
#[test]
fn stripped_fallback_receives_incremental_disabled_env() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let fallback = dir.path().join("fallback");
    let env_dump = dir.path().join("incremental-env.txt");
    kache_fs::testutil::write_executable(
        &fallback,
        format!(
            "#!/bin/sh\nprintf '%s' \"${{CARGO_INCREMENTAL-unset}}\" > '{}'\nexit 0\n",
            env_dump.display()
        ),
    );

    let source = dir.path().join("lib.rs");
    std::fs::write(&source, "pub fn answer() -> u8 { 42 }\n").unwrap();
    let args = RustcArgs::parse(&[
        dir.path().join("missing-rustc").display().to_string(),
        source.display().to_string(),
        format!("-Cincremental={}", dir.path().join("incremental").display()),
    ])
    .unwrap();
    let compiler_args: Vec<String> = compile::strip_incremental_flags(&args.all_args)
        .into_iter()
        .cloned()
        .collect();
    let _incremental = TestEnvGuard::set("CARGO_INCREMENTAL", "1");

    let output = passthrough_args(&args, fallback.to_str(), &compiler_args, false).unwrap();
    assert!(output.fallback);
    assert_eq!(std::fs::read_to_string(env_dump).unwrap(), "0");
}

#[cfg(unix)]
#[test]
fn immediate_adaptive_compile_keeps_passthrough_remap_policy() {
    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("target/debug");
    let deps = profile.join("deps");
    let incremental = profile.join("incremental");
    std::fs::create_dir_all(&deps).unwrap();
    std::fs::create_dir(&incremental).unwrap();

    let source = dir.path().join("lib.rs");
    let rustc = dir.path().join("rustc");
    let argv_dump = dir.path().join("argv.txt");
    std::fs::write(&source, "pub fn answer() -> u8 { 42 }\n").unwrap();
    kache_fs::testutil::write_executable(
        &rustc,
        format!(
            r#"#!/bin/sh
printf '%s\n' "$@" > '{}'
incremental=
for arg in "$@"; do
    case "$arg" in
        -Cincremental=*) incremental=${{arg#-Cincremental=}} ;;
        --codegen=incremental=*) incremental=${{arg#--codegen=incremental=}} ;;
    esac
done
if [ -n "$incremental" ]; then
    mkdir -p "$incremental"
    printf 'state' > "$incremental/state.bin"
fi
printf 'metadata' > '{}'
exit 0
"#,
            argv_dump.display(),
            deps.join("libadaptive_fixture-1234abcd.rmeta").display()
        ),
    );

    let mut args = RustcArgs::parse(&[
        rustc.display().to_string(),
        "--crate-name".to_string(),
        "adaptive_fixture".to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        source.display().to_string(),
        "--out-dir".to_string(),
        deps.display().to_string(),
        "--emit=metadata".to_string(),
        "-Cextra-filename=-1234abcd".to_string(),
        format!("-Cincremental={}", incremental.display()),
    ])
    .unwrap();
    args.is_primary = true;
    args.path_normalize_disabled = false;

    let mut config = test_config(dir.path().join("cache"));
    config.base_dirs = vec![dir.path().display().to_string()];
    let guard = adaptive_policy_guard(&config);
    let unit = AdaptiveUnit::eligible(&args, &guard).unwrap();
    let lease = unit.try_immediate().unwrap();

    let mut key_record = KeyEventRecord::default();
    key_record.absorb(&crate::cache_key::KeyOutputs {
        fields: Some(std::collections::BTreeMap::from([(
            "args".to_string(),
            "aaaa".to_string(),
        )])),
        ..Default::default()
    });
    let exit = adaptive_incremental_with_event(
        &config,
        &args,
        "adaptive_fixture",
        &dir.path().display().to_string(),
        std::time::Instant::now(),
        lease,
        "adaptive passthrough",
        Some(("adaptive-key", 3, FileHashStats::default(), 4)),
        key_record,
    )
    .unwrap();
    assert_eq!(exit, 0);
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.result, EventResult::Passthrough);
    assert_eq!(event.passthrough_reason, "adaptive passthrough");
    assert_eq!(event.exit_code, Some(0));
    assert_eq!(event.cache_key, "adaptive-key");
    let rebuilt = deps
        .join("libadaptive_fixture-1234abcd.rmeta")
        .to_string_lossy()
        .into_owned();
    assert_eq!(event.rebuilt_path.as_deref(), Some(rebuilt.as_str()));
    assert_eq!(event.rebuilt_paths, vec![rebuilt]);
    assert_eq!(event.rebuilt_fingerprint.as_deref(), Some("adaptive-key"));

    assert_eq!((event.key_ms, event.lookup_ms), (3, 4));
    assert_eq!(
        event.key_fields.get("args").map(String::as_str),
        Some("aaaa")
    );

    let argv = std::fs::read_to_string(argv_dump).unwrap();
    let rustc_incremental = argv
        .lines()
        .find_map(|arg| {
            arg.strip_prefix("-Cincremental=")
                .or_else(|| arg.strip_prefix("--codegen=incremental="))
        })
        .expect("adaptive compilation did not receive an incremental directory");
    assert!(
        std::path::Path::new(rustc_incremental)
            .join("state.bin")
            .is_file(),
        "successful adaptive compilation discarded reusable rustc state"
    );

    assert!(
        !argv
            .lines()
            .any(|arg| arg.starts_with("--remap-path-prefix")),
        "an immediate passthrough unexpectedly injected remap arguments: {argv:?}"
    );
}

/// The lease sees how rustc really ended on both execute paths: a compile
/// error keeps the private state, and anything abnormal resets it.
#[cfg(unix)]
#[test]
fn adaptive_compile_resets_rustc_state_only_after_an_abnormal_exit() {
    use std::os::unix::fs::PermissionsExt;
    const TYPE_ERROR: &str = r"printf 'error[E0308]: mismatched types\n' >&2; exit 1";

    let dir = tempfile::tempdir().unwrap();
    let profile = dir.path().join("target/debug");
    let deps = profile.join("deps");
    let incremental = profile.join("incremental");
    std::fs::create_dir_all(&deps).unwrap();
    std::fs::create_dir(&incremental).unwrap();
    let source = dir.path().join("lib.rs");
    let rustc = dir.path().join("rustc");
    let ending = dir.path().join("rustc.ending");
    std::fs::write(&source, "pub fn answer() -> u8 { 42 }\n").unwrap();
    // The unit key includes the compiler's size and mtime, so the script stays
    // fixed: it writes into its private directory, then runs a case's ending.
    kache_fs::testutil::write_executable(
        &rustc,
        r#"#!/bin/sh
for arg in "$@"; do
    case "$arg" in
        -Cincremental=*) incremental=${arg#-Cincremental=} ;;
    esac
done
printf 'state' > "$incremental/state.bin"
. "$0.ending"
"#,
    );
    let mut args = RustcArgs::parse(&[
        rustc.display().to_string(),
        "--crate-name".to_string(),
        "adaptive_fixture".to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        source.display().to_string(),
        "--out-dir".to_string(),
        deps.display().to_string(),
        "--emit=metadata".to_string(),
        "-Cextra-filename=-1234abcd".to_string(),
        format!("-Cincremental={}", incremental.display()),
    ])
    .unwrap();
    args.is_primary = true;
    let config = test_config(dir.path().join("cache"));
    let unit = AdaptiveUnit::eligible(&args, &adaptive_policy_guard(&config)).unwrap();
    let root = dir.path().display().to_string();

    let end_with = |script: &str| std::fs::write(&ending, script).unwrap();
    let compile = |lease: Lease| {
        adaptive_incremental_with_event(
            &config,
            &args,
            "adaptive_fixture",
            &root,
            std::time::Instant::now(),
            lease,
            "adaptive passthrough",
            None,
            KeyEventRecord::default(),
        )
    };
    let last_exit_code = || {
        crate::events::read_events(&config.event_log_path())
            .unwrap()
            .last()
            .and_then(|event| event.exit_code)
    };
    // A reset removes rustc/ and state.json but leaves the unit directory.
    let state_kept = || {
        let units = profile.join("incremental.kache-auto/v2");
        let unit_dir = std::fs::read_dir(units).unwrap().next().unwrap().unwrap();
        unit_dir.path().join("rustc/state.bin").is_file()
    };

    for (script, exit, kept) in [
        ("exit 0", 0, true),
        (TYPE_ERROR, 1, true),
        (
            r"printf 'warning: hard linking files in the incremental compilation cache failed\n' >&2; printf 'error[E0308]: mismatched types\n' >&2; exit 1",
            1,
            true,
        ),
        ("exit 101", 101, false),
        // Cargo still sees 1 for a signal.
        ("kill -KILL $$", 1, false),
        (
            r"printf 'error: incremental compilation: could not create session directory lock file\n' >&2; exit 1",
            1,
            false,
        ),
    ] {
        end_with(script);
        assert_eq!(
            compile(unit.try_immediate().unwrap()).unwrap(),
            exit,
            "{script}"
        );
        assert_eq!(last_exit_code(), Some(exit), "{script}");
        assert_eq!(state_kept(), kept, "{script}");
    }

    end_with("exit 0");
    assert_eq!(compile(unit.try_immediate().unwrap()).unwrap(), 0);
    assert!(state_kept());
    // A mode change leaves the size and mtime, and so the unit, alone.
    std::fs::set_permissions(&rustc, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        compile(unit.try_immediate().unwrap()).is_err(),
        "the passthrough retry cannot spawn the compiler either"
    );
    assert!(!state_kept(), "a spawn failure must reset the unit");
    std::fs::set_permissions(&rustc, std::fs::Permissions::from_mode(0o755)).unwrap();

    // The seed and active lanes run rustc through the other execute path.
    let key = |label: &str| blake3::hash(label.as_bytes()).to_hex().to_string();
    let fields = |sources: &str| {
        std::collections::BTreeMap::from(
            [
                ("args", "stable"),
                ("compiler", "compiler"),
                ("externs", "extern-a"),
                ("sources", sources),
            ]
            .map(|(name, value)| (name.to_string(), value.to_string())),
        )
    };
    assert!(unit.observe_build(&key("first"), &fields("source-a")));
    end_with("exit 0");
    let seed = unit.try_seed(&key("second"), &fields("source-b")).unwrap();
    assert_eq!(compile(seed).unwrap(), 0);
    end_with(TYPE_ERROR);
    assert_eq!(compile(unit.try_active().unwrap()).unwrap(), 1);
    assert!(state_kept());
    end_with("kill -KILL $$");
    let active = unit
        .try_active()
        .expect("a compile error keeps the unit active");
    assert_eq!(compile(active).unwrap(), 1);
    assert!(!state_kept());
    assert!(unit.try_active().is_none());
}

#[cfg(unix)]
#[test]
fn adaptive_compiles_take_slots_and_edits_never_lower_a_weight() {
    let dir = tempfile::tempdir().unwrap();
    let deps = dir.path().join("target/debug/deps");
    let incremental = dir.path().join("target/debug/incremental");
    std::fs::create_dir_all(&deps).unwrap();
    std::fs::create_dir(&incremental).unwrap();
    let source = dir.path().join("lib.rs");
    let rustc = dir.path().join("rustc");
    std::fs::write(&source, "pub fn answer() -> u8 { 42 }\n").unwrap();
    kache_fs::testutil::write_executable(
        &rustc,
        r#"#!/bin/sh
for arg in "$@"; do
    case "$arg" in
        -Cincremental=*) printf 'state' > "${arg#-Cincremental=}/state.bin" ;;
    esac
done
"#,
    );
    let mut args = RustcArgs::parse(&[
        rustc.display().to_string(),
        "--crate-name".to_string(),
        "adaptive_fixture".to_string(),
        "--crate-type".to_string(),
        "lib".to_string(),
        source.display().to_string(),
        "--out-dir".to_string(),
        deps.display().to_string(),
        "--emit=metadata".to_string(),
        "-Cextra-filename=-1234abcd".to_string(),
        format!("-Cincremental={}", incremental.display()),
    ])
    .unwrap();
    args.is_primary = true;
    let config = test_config(dir.path().join("cache"));
    assert!(config.scheduler);
    let unit = AdaptiveUnit::eligible(&args, &adaptive_policy_guard(&config)).unwrap();
    let root = dir.path().display().to_string();
    let compile = |lease: Lease| {
        adaptive_incremental_with_event(
            &config,
            &args,
            "adaptive_fixture",
            &root,
            std::time::Instant::now(),
            lease,
            "adaptive",
            None,
            KeyEventRecord::default(),
        )
        .unwrap()
    };
    let weights = crate::scheduler::scheduler_root(&config.cache_dir).join("weights");
    let recorded_weights = || {
        std::fs::read_dir(&weights)
            .map(|entries| entries.count())
            .unwrap_or(0)
    };
    let key = |label: &str| blake3::hash(label.as_bytes()).to_hex().to_string();
    let fields = |sources: &str| {
        std::collections::BTreeMap::from(
            [
                ("args", "stable"),
                ("compiler", "compiler"),
                ("externs", "extern-a"),
                ("sources", sources),
            ]
            .map(|(name, value)| (name.to_string(), value.to_string())),
        )
    };

    let permits = crate::scheduler::scheduler_root(&config.cache_dir).join("permits");
    assert_eq!(compile(unit.try_immediate().unwrap()), 0);
    assert!(std::fs::read_dir(&permits).unwrap().next().is_some());
    assert_eq!(recorded_weights(), 2, "nothing else measures this unit");
    std::fs::remove_dir_all(&weights).unwrap();

    assert!(unit.observe_build(&key("first"), &fields("source-a")));
    let seed = unit.try_seed(&key("second"), &fields("source-b")).unwrap();
    assert_eq!(compile(seed), 0);
    assert_eq!(recorded_weights(), 2, "the seed records its unit and crate");

    let samples = || {
        std::fs::read_dir(&weights)
            .unwrap()
            .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
            .collect::<Vec<_>>()
    };
    for entry in std::fs::read_dir(&weights).unwrap() {
        std::fs::write(entry.unwrap().path(), "1073741824").unwrap();
    }
    assert_eq!(compile(unit.try_active().unwrap()), 0);
    assert_eq!(compile(unit.try_immediate().unwrap()), 0);
    assert_eq!(samples(), ["1073741824", "1073741824"]);

    std::fs::remove_dir_all(&permits).unwrap();
    std::fs::remove_dir_all(&weights).unwrap();
    assert_eq!(compile(unit.try_active().unwrap()), 0);
    assert!(std::fs::read_dir(&permits).unwrap().next().is_some());
    assert_eq!(recorded_weights(), 0, "the active lane recorded a weight");
}

#[cfg(unix)]
#[test]
fn a_compile_the_settings_keep_uncached_takes_a_slot() {
    let dir = tempfile::tempdir().unwrap();
    let rustc = dir.path().join("rustc");
    kache_fs::testutil::write_executable(&rustc, "#!/bin/sh\nexit 0\n");
    let argv = [rustc.to_str().unwrap(), "--crate-name", "app", "main.rs"];
    let args = RustcArgs::parse(&argv.map(String::from)).unwrap();
    let config = test_config(dir.path().join("cache"));
    let scheduler = crate::scheduler::scheduler_root(&config.cache_dir);
    let start = std::time::Instant::now();
    let record = KeyEventRecord::default;

    passthrough_with_event(&config, &args, "app", "", start, "query", record()).unwrap();
    assert!(!scheduler.exists(), "a plain passthrough took a slot");

    uncached_compile_with_event(&config, &args, "app", "", start, "bypass", record()).unwrap();
    let entries = |name: &str| std::fs::read_dir(scheduler.join(name)).unwrap().count();
    assert_ne!(entries("permits"), 0);
    assert_eq!(entries("weights"), 2, "the unit and its crate");
}

#[test]
fn clean_path_collapses_dot_and_dotdot() {
    assert_eq!(clean_path(Path::new("a/./b")), PathBuf::from("a/b"));
    assert_eq!(clean_path(Path::new("a/b/../c")), PathBuf::from("a/c"));
    assert_eq!(clean_path(Path::new("./a/b")), PathBuf::from("a/b"));
    // A leading `..` with nothing to pop is preserved.
    assert_eq!(clean_path(Path::new("../a")), PathBuf::from("../a"));
    // Cleaning down to nothing yields ".".
    assert_eq!(clean_path(Path::new("a/..")), PathBuf::from("."));
    assert_eq!(clean_path(Path::new(".")), PathBuf::from("."));
}

#[cfg(unix)]
#[test]
fn clean_path_preserves_absolute_root() {
    assert_eq!(clean_path(Path::new("/a/./b/../c")), PathBuf::from("/a/c"));
}

#[test]
fn absolute_clean_path_joins_relative_to_cwd() {
    let cwd = Path::new("/work/project");
    assert_eq!(
        absolute_clean_path(Path::new("src/../lib.rs"), cwd),
        PathBuf::from("/work/project/lib.rs")
    );
    // An already-absolute path ignores cwd but is still cleaned.
    assert_eq!(
        absolute_clean_path(Path::new("/etc/./hosts"), cwd),
        PathBuf::from("/etc/hosts")
    );
}

#[test]
fn common_path_prefix_returns_shared_ancestor() {
    assert_eq!(
        common_path_prefix(Path::new("/a/b/c"), Path::new("/a/b/d")),
        Some(PathBuf::from("/a/b"))
    );
    assert_eq!(
        common_path_prefix(Path::new("/a/b"), Path::new("/a/b")),
        Some(PathBuf::from("/a/b"))
    );
}

#[test]
fn common_path_prefix_none_when_nothing_shared() {
    // Different roots / first components share nothing.
    assert_eq!(common_path_prefix(Path::new("a/b"), Path::new("x/y")), None);
}

#[test]
fn progress_label_gates_by_result_and_verbosity() {
    // Hits always show at level 1+.
    assert_eq!(progress_label(EventResult::LocalHit, 1), Some("local hit"));
    assert_eq!(
        progress_label(EventResult::PrefetchHit, 1),
        Some("prefetch hit")
    );
    assert_eq!(
        progress_label(EventResult::RemoteHit, 1),
        Some("remote hit")
    );
    assert_eq!(progress_label(EventResult::Error, 1), Some("error"));

    // Dup / Miss are suppressed at level 1 but shown at verbose level 2.
    assert_eq!(progress_label(EventResult::Dup, 1), None);
    assert_eq!(progress_label(EventResult::Miss, 1), None);
    assert_eq!(progress_label(EventResult::Dup, 2), Some("dup"));
    assert_eq!(progress_label(EventResult::Miss, 2), Some("miss"));

    // Passthrough / Skipped never produce a line, even when verbose.
    assert_eq!(progress_label(EventResult::Passthrough, 2), None);
    assert_eq!(progress_label(EventResult::Skipped, 2), None);
}

#[test]
fn heartbeat_lines_require_verbose_progress() {
    assert!(!heartbeat_lines_enabled(0));
    assert!(!heartbeat_lines_enabled(1));
    assert!(heartbeat_lines_enabled(2));
}

/// `KACHE_PROGRESS` parsing is the only env-dependent part of progress
/// output; the scoped guard keeps the process-global var restored.
#[test]
fn progress_level_parses_supported_env_values() {
    let _lock = crate::test_support::process_state_test_lock();
    let _guard = TestEnvGuard::remove("KACHE_PROGRESS");
    assert_eq!(progress_level(), 0);

    unsafe {
        std::env::set_var("KACHE_PROGRESS", "1");
    }
    assert_eq!(progress_level(), 1);
    unsafe {
        std::env::set_var("KACHE_PROGRESS", "hits");
    }
    assert_eq!(progress_level(), 1);
    unsafe {
        std::env::set_var("KACHE_PROGRESS", "verbose");
    }
    assert_eq!(progress_level(), 2);
    unsafe {
        std::env::set_var("KACHE_PROGRESS", "all");
    }
    assert_eq!(progress_level(), 2);
    unsafe {
        std::env::set_var("KACHE_PROGRESS", "nope");
    }
    assert_eq!(progress_level(), 0);
}

/// The probe-forwarder resolves a kache-wrapped `CC` without spawning it;
/// `run_cc_probe` itself is left untested here because it runs a compiler.
#[test]
fn probe_forward_compiler_recovers_real_compiler_from_cc_env() {
    // The probe cache key fingerprints the WHOLE process environment
    // (`probe::cache::env_fingerprint`), so mutating `CC`/`TARGET` here
    // mid-flight flips a concurrently-running probe test's key and makes
    // its memoization assertion flake. Serialize behind the same lock the
    // env-mutating probe tests hold.
    let _lock = crate::config::config_path_lock();
    let self_stem = std::env::current_exe()
        .ok()
        .as_deref()
        .and_then(Path::file_stem)
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "kache".to_string());
    let wrapped = format!("{self_stem} clang");
    let _target = TestEnvGuard::remove("TARGET");
    let _cc = TestEnvGuard::set("CC", &wrapped);

    assert_eq!(probe_forward_compiler(), "clang");
}

#[test]
fn event_result_for_store_put_maps_dup_vs_miss() {
    use crate::store::StorePutResult;
    // Every output blob was a duplicate -> Dup.
    let dup = StorePutResult {
        output_blobs: 2,
        duplicate_blobs: 2,
        new_blobs: 0,
        ..Default::default()
    };
    assert!(matches!(event_result_for_store_put(dup), EventResult::Dup));
    // At least one new blob -> Miss.
    let partial = StorePutResult {
        output_blobs: 2,
        duplicate_blobs: 1,
        new_blobs: 1,
        ..Default::default()
    };
    assert!(matches!(
        event_result_for_store_put(partial),
        EventResult::Miss
    ));
    // No output blobs -> not a full dup -> Miss.
    let empty = StorePutResult {
        output_blobs: 0,
        duplicate_blobs: 0,
        new_blobs: 0,
        ..Default::default()
    };
    assert!(matches!(
        event_result_for_store_put(empty),
        EventResult::Miss
    ));
}

#[test]
fn store_admission_preserves_writable_remote_publication() {
    let mut config = test_config(PathBuf::from("cache"));
    config.min_store_compile_ms = 1_000;

    assert!(!store_admits_compile(&config, 999, 0, true));
    assert!(store_admits_compile(&config, 1_000, 0, true));

    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    assert!(store_admits_compile(&config, 1, 0, true));
    assert!(
        !store_admits_compile(&config, 1, 0, false),
        "a path without remote publication must still apply local admission"
    );

    config.remote_readonly = true;
    assert!(!store_admits_compile(&config, 1, 0, true));
}

#[test]
fn store_admission_applies_max_store_mb_per_compile_second() {
    let mut config = test_config(PathBuf::from("cache"));
    let forty_mb = 40_000_000;

    // Default/unset (0) stores both fast and slow large outputs.
    assert!(store_admits_compile(&config, 1_000, forty_mb, true));
    assert!(store_admits_compile(&config, 10_000, forty_mb, true));

    // At 10 MB/s: 40 MB from a 1 s compile is skipped; 40 MB from a 10 s compile is stored.
    config.max_store_mb_per_compile_second = 10;
    assert!(!store_admits_compile(&config, 1_000, forty_mb, true));
    assert!(store_admits_compile(&config, 10_000, forty_mb, true));

    // Exact decimal MB boundary: 40 MB in 4 s equals 10 * 4 MB and is stored; +1 byte is skipped.
    assert!(store_admits_compile(&config, 4_000, 40_000_000, true));
    assert!(!store_admits_compile(&config, 4_000, 40_000_001, true));

    // Outputs of 10 MB or less are always stored, even when above the MB/s ratio
    // (at 500 ms and 10 MB/s, the rate budget is 5 MB, below the 10 MB floor).
    assert!(store_admits_compile(&config, 500, 9_999_999, true));
    assert!(store_admits_compile(&config, 500, 10_000_000, true));
    assert!(!store_admits_compile(&config, 500, 10_000_001, true));

    // Compile time 0 stores as before.
    assert!(store_admits_compile(&config, 0, forty_mb, true));

    // A writable remote overrides local admission only on publish-capable paths.
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    assert!(store_admits_compile(&config, 1_000, forty_mb, true));
    assert!(!store_admits_compile(&config, 1_000, forty_mb, false));
    config.remote_readonly = true;
    assert!(!store_admits_compile(&config, 1_000, forty_mb, true));
    config.remote = None;
    config.remote_readonly = false;

    // Both admission rules apply together when both are configured.
    config.min_store_compile_ms = 500;
    assert!(!store_admits_compile(&config, 0, forty_mb, true));
    assert!(!store_admits_compile(&config, 1_000, forty_mb, true));
    assert!(store_admits_compile(&config, 10_000, forty_mb, true));

    // Extreme values do not overflow.
    config.min_store_compile_ms = 0;
    config.max_store_mb_per_compile_second = u64::MAX;
    assert!(store_admits_compile(&config, u64::MAX, u64::MAX, true));
}

#[test]
fn disabled_store_admission_accepts_every_compile() {
    let config = test_config(PathBuf::from("cache"));
    assert!(store_admits_compile(&config, 0, 0, false));
    assert!(store_admits_compile(&config, 5, 40_000_000, true));
}

#[test]
fn cc_admission_skip_is_reported_only_for_cacheable_outputs() {
    let put = StorePutResult::default();
    assert!(matches!(
        event_result_for_store_admission(true, false, put),
        EventResult::Skipped
    ));
    assert!(matches!(
        event_result_for_store_admission(false, false, put),
        EventResult::Miss
    ));
}

#[test]
fn cc_store_decision_distinguishes_every_candidate_and_admission_state() {
    let cases = [
        (false, false, false, false),
        (false, true, false, false),
        (true, false, true, false),
        (true, true, false, true),
    ];

    for (candidate, admitted, admission_skipped, should_store) in cases {
        assert_eq!(
            cc_store_decision(candidate, admitted),
            CcStoreDecision {
                admission_skipped,
                should_store,
            },
            "candidate={candidate}, admitted={admitted}"
        );
    }
}

#[test]
fn cc_store_gate_requires_success_and_artifacts() {
    let cases = [
        (0, true, true),
        (1, true, false),
        (0, false, false),
        (1, false, false),
    ];

    for (exit_code, has_artifacts, expected) in cases {
        assert_eq!(
            should_store_cc_result(exit_code, has_artifacts),
            expected,
            "exit={exit_code}, artifacts={has_artifacts}"
        );
    }
}

fn parse_cc(args: &[&str]) -> crate::compiler::cc::CcArgs {
    crate::compiler::cc::CcArgs::parse(&s(args)).unwrap()
}

fn cc_args_named(source: &str, package: Option<&str>) -> crate::compiler::cc::CcArgs {
    let vars: Vec<(String, String)> = package
        .map(|name| ("CARGO_PKG_NAME".to_string(), name.to_string()))
        .into_iter()
        .collect();
    let env = crate::invocation::InvocationEnv::from_parts(vars, None, None, std::env::temp_dir());
    crate::compiler::cc::CcArgs::parse_for(
        &[
            "cc".to_string(),
            "-c".to_string(),
            source.to_string(),
            "-o".to_string(),
            "out.o".to_string(),
        ],
        &env,
    )
    .unwrap()
}

#[test]
fn lock_scope_for_package_foo_includes_its_cc_entry_not_a_source_file() {
    let lock = std::collections::HashSet::from(["foo".to_string()]);
    let published = cc_entry_crate_name(&cc_args_named("src/bar.c", Some("foo")));
    assert_eq!(published, "foo");
    assert!(
        lock.contains(&published),
        "a lock scope for foo includes the cc entry named foo"
    );
    assert!(
        !lock.contains("bar.c"),
        "a lock scope for foo does not include an entry named only bar.c"
    );

    let bare = cc_entry_crate_name(&cc_args_named("src/bar.c", None));
    assert_eq!(bare, "bar.c");
    assert!(!lock.contains(&bare));

    let hyphen = cc_entry_crate_name(&cc_args_named("curve25519.c", Some(" aws-lc-sys ")));
    let hyphen_lock = std::collections::HashSet::from(["aws_lc_sys".to_string()]);
    assert_eq!(hyphen, "aws_lc_sys");
    assert!(hyphen_lock.contains(&hyphen));
    assert!(!hyphen_lock.contains("curve25519.c"));

    assert_eq!(
        cc_entry_crate_name(&cc_args_named("bar.c", Some("  "))),
        "bar.c"
    );
    assert_eq!(
        cc_entry_crate_name(&cc_args_named("bar.c", Some(""))),
        "bar.c"
    );
    assert_eq!(
        cc_entry_crate_name(&cc_args_named("bar.c", Some("foo_bar"))),
        "foo_bar"
    );
    assert_eq!(
        cc_entry_crate_name(&cc_args_named("bar.c", Some("foo-bar"))),
        "foo_bar"
    );

    let no_source = crate::compiler::cc::CcArgs::parse_for(
        &["cc".to_string()],
        &crate::invocation::InvocationEnv::from_parts(
            Vec::<(String, String)>::new(),
            None,
            None,
            std::env::temp_dir(),
        ),
    )
    .unwrap();
    assert_eq!(cc_entry_crate_name(&no_source), "unknown");
}

/// `cc_event_root` honors the override exactly (pins whole-body
/// mutants on a helper the diff would otherwise leave uncovered).
#[test]
fn cc_event_root_honors_override() {
    let _lock = crate::test_support::process_state_test_lock();
    let sentinel = if cfg!(windows) {
        r"C:\cc-root-sentinel"
    } else {
        "/cc-root-sentinel"
    };
    let _guard = TestEnvGuard::set("KACHE_EVENT_ROOT", sentinel);
    let parsed = parse_cc(&["gcc", "-c", "foo.c", "-o", "foo.o"]);
    assert_eq!(
        cc_event_root(&parsed),
        std::path::PathBuf::from(sentinel)
            .to_string_lossy()
            .as_ref()
    );
}

fn spool_intent_count(config: &Config) -> usize {
    let dir = config.upload_spool_dir();
    match std::fs::read_dir(&dir) {
        Ok(entries) => entries.filter_map(Result::ok).count(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("reading upload spool {}: {error}", dir.display()),
    }
}

fn seed_cc_object_entry(store: &Store, cache_key: &str, dir: &Path) {
    let object = dir.join("foo.o");
    std::fs::write(&object, b"object bytes").unwrap();
    store
        .put_with_compile_time_independent(
            cache_key,
            "foo.c",
            &[],
            &[],
            "x86_64-unknown-linux-gnu",
            "",
            &[(object, "foo.o".to_string())],
            "",
            "",
            12,
            crate::store::PutSource::Snapshot,
        )
        .unwrap();
}

/// Keep auto-start from `send_upload_job` and `send_build_started` off the
/// developer's daemon. Persist uses the test `Config`; daemon spawn reloads
/// `KACHE_CONFIG` (`start_daemon_background` loads the process's config, not
/// the one passed in), so without this a test whose hint finds no daemon at
/// its own socket health-checks, and may replace, the user's.
/// `KACHE_SOCKET_PATH` is read even under `ignore_env`, so it goes too.
fn isolate_daemon_autostart(dir: &Path) -> (TestEnvGuard, TestEnvGuard, TestEnvGuard) {
    let config_path = dir.join("isolated-kache.toml");
    let cache_dir = dir.join("isolated-cache");
    std::fs::create_dir_all(&cache_dir).unwrap();
    let store = toml::Value::String(cache_dir.to_string_lossy().into_owned());
    std::fs::write(
        &config_path,
        format!(
            "[cache]\n\
                 local_only = true\n\
                 ignore_env = true\n\
                 local_store = {store}\n\
                 runtime_dir = {store}\n\
                 daemon_idle_timeout_secs = 1\n"
        ),
    )
    .unwrap();
    (
        TestEnvGuard::set(
            "KACHE_CONFIG",
            config_path.to_str().expect("utf-8 isolated config path"),
        ),
        TestEnvGuard::set(
            "KACHE_CACHE_DIR",
            cache_dir.to_str().expect("utf-8 isolated cache path"),
        ),
        TestEnvGuard::remove("KACHE_SOCKET_PATH"),
    )
}

/// Answers `RemoteCheck` with a fixed `found` flag. `send_remote_check`
/// probes reachability before the real request, so the accept loop must
/// survive empty connections. Local-only tests also use this listener to
/// intercept accidental uploads without starting a real daemon.
struct RemoteCheckReplyDaemon {
    stop: Arc<AtomicBool>,
    requests: Arc<AtomicUsize>,
    #[cfg(unix)]
    recorded: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    handle: Option<std::thread::JoinHandle<()>>,
    #[cfg(unix)]
    socket_path: PathBuf,
}

impl RemoteCheckReplyDaemon {
    fn spawn(socket_path: PathBuf, found: bool) -> Self {
        Self::with_reply(
            socket_path,
            serde_json::json!({ "ok": true, "found": found }),
        )
    }

    fn with_reply(socket_path: PathBuf, reply: serde_json::Value) -> Self {
        Self::with_delayed_reply(socket_path, reply, std::time::Duration::ZERO)
    }

    fn with_delayed_reply(
        socket_path: PathBuf,
        reply: serde_json::Value,
        delay: std::time::Duration,
    ) -> Self {
        let body = format!("{reply}\n");
        if let Some(parent) = socket_path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let name = socket_name(&socket_path).expect("fake remote-check socket name");
        let listener = ListenerOptions::new().name(name);
        // On Windows, shutdown must not depend on connecting to a busy pipe.
        #[cfg(windows)]
        let listener =
            listener.nonblocking(interprocess::local_socket::ListenerNonblockingMode::Accept);
        let listener = listener
            .create_sync()
            .expect("bind fake remote-check daemon");
        let stop = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(AtomicUsize::new(0));
        #[cfg(unix)]
        let recorded = Arc::new(std::sync::Mutex::new(Vec::new()));
        #[cfg(unix)]
        let recorded_thread = Arc::clone(&recorded);
        let stop_thread = Arc::clone(&stop);
        let requests_thread = Arc::clone(&requests);
        let handle = std::thread::spawn(move || {
            use crate::transport::prelude::*;
            while !stop_thread.load(Ordering::SeqCst) {
                let mut stream = match listener.accept() {
                    Ok(stream) => stream,
                    #[cfg(windows)]
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                        continue;
                    }
                    Err(_) => break,
                };
                if stop_thread.load(Ordering::SeqCst) {
                    break;
                }
                let mut buf = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    match stream.read(&mut chunk) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.contains(&b'\n') {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
                if buf.is_empty() {
                    continue;
                }
                requests_thread.fetch_add(1, Ordering::SeqCst);
                #[cfg(unix)]
                if let Ok(request) = serde_json::from_slice(&buf) {
                    recorded_thread.lock().unwrap().push(request);
                }
                std::thread::sleep(delay);
                let _ = stream.write_all(body.as_bytes());
            }
        });
        Self {
            stop,
            requests,
            #[cfg(unix)]
            recorded,
            handle: Some(handle),
            #[cfg(unix)]
            socket_path,
        }
    }

    fn request_count(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

impl Drop for RemoteCheckReplyDaemon {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        #[cfg(unix)]
        let _ = crate::transport::is_reachable(&self.socket_path);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn wait_until_reachable(path: &Path) {
    let start = std::time::Instant::now();
    while !crate::transport::is_reachable(path) {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(2),
            "fake remote-check daemon did not become reachable at {}",
            path.display()
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

fn try_cc_remote_hit(
    config: &Config,
    store: &Store,
    parsed: &crate::compiler::cc::CcArgs,
    cache_key: &str,
) -> Option<i32> {
    cc_try_remote_hit(
        config,
        store,
        &CcCompiler::new(),
        parsed,
        &FileHasher::new(),
        cache_key,
        "foo.c",
        "foo.c",
        std::time::Instant::now(),
        0,
        0,
    )
    .unwrap()
}

#[test]
fn remote_demand_wait_includes_success_and_failed_reply() {
    for ok in [true, false] {
        let _ = crate::demand::take();
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().join("cache"));
        config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
        let store = Store::open(&config).unwrap();
        let key = blake3::hash(b"remote-demand-wait").to_hex().to_string();
        seed_cc_object_entry(&store, &key, dir.path());
        let daemon = RemoteCheckReplyDaemon::with_delayed_reply(
            config.socket_path(),
            serde_json::json!({ "ok": ok, "found": true }),
            std::time::Duration::from_millis(25),
        );
        wait_until_reachable(&config.socket_path());
        let result = acquire_entry(
            &config,
            &store,
            &key,
            "foo.c",
            NegativeReply::ContinueCompile,
            |_| None,
        );
        assert_eq!(result.is_some(), ok);
        let demands = crate::demand::take();
        assert_eq!(demands.len(), 1);
        assert_eq!(demands[0].cache_key, key);
        assert!(demands[0].first_demand_at_ms > 0);
        assert!(demands[0].remote_wait_ms >= 25);
        assert_eq!(daemon.request_count(), 1);
    }
}

#[test]
fn remote_disabled_does_not_create_a_demand_or_wait() {
    let _ = crate::demand::take();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    assert!(
        acquire_entry(
            &config,
            &store,
            "key",
            "foo.c",
            NegativeReply::ContinueCompile,
            |_| None,
        )
        .is_none()
    );
    assert!(crate::demand::take().is_empty());
}

#[test]
fn remote_acquisition_preserves_negative_reply_policy_and_provenance() {
    for (found, prefetched, policy, expected) in [
        (false, false, NegativeReply::ContinueCompile, None),
        (false, true, NegativeReply::ContinueCompile, None),
        (
            false,
            false,
            NegativeReply::CheckConcurrentEntry,
            Some(EventResult::LocalHit),
        ),
        (
            false,
            true,
            NegativeReply::CheckConcurrentEntry,
            Some(EventResult::LocalHit),
        ),
        (
            true,
            false,
            NegativeReply::ContinueCompile,
            Some(EventResult::RemoteHit),
        ),
        (
            true,
            true,
            NegativeReply::ContinueCompile,
            Some(EventResult::PrefetchHit),
        ),
        (
            true,
            false,
            NegativeReply::CheckConcurrentEntry,
            Some(EventResult::RemoteHit),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().join("cache"));
        config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
        let store = Store::open(&config).unwrap();
        let key = blake3::hash(b"remote-entry-provenance")
            .to_hex()
            .to_string();
        seed_cc_object_entry(&store, &key, dir.path());
        let daemon = RemoteCheckReplyDaemon::with_reply(
            config.socket_path(),
            serde_json::json!({ "ok": true, "found": found, "prefetched": prefetched }),
        );
        wait_until_reachable(&config.socket_path());
        let result = acquire_entry(&config, &store, &key, "foo.c", policy, |_| None);
        assert_eq!(result.as_ref().map(|(_, origin)| *origin), expected);
        if let Some((meta, _)) = result {
            assert_eq!(meta.cache_key, key);
            assert_eq!(meta.crate_name, "foo.c");
        }
        assert!(daemon.request_count() >= 1);
    }
}

#[test]
fn remote_acquisition_requires_a_reply_and_readable_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"remote-entry-validation")
        .to_hex()
        .to_string();
    seed_cc_object_entry(&store, &key, dir.path());
    assert!(
        acquire_entry(
            &config,
            &store,
            &key,
            "foo.c",
            NegativeReply::CheckConcurrentEntry,
            |_| None,
        )
        .is_none()
    );
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), true);
    wait_until_reachable(&config.socket_path());
    let missing = blake3::hash(b"missing-entry").to_hex().to_string();
    assert!(
        acquire_entry(
            &config,
            &store,
            &missing,
            "foo.c",
            NegativeReply::ContinueCompile,
            |_| None,
        )
        .is_none()
    );
    std::fs::write(store.entry_dir(&key).join("meta.json"), b"invalid json").unwrap();
    assert!(
        acquire_entry(
            &config,
            &store,
            &key,
            "foo.c",
            NegativeReply::ContinueCompile,
            |_| None,
        )
        .is_none()
    );
    assert!(daemon.request_count() >= 2);
}

#[test]
fn clang_cl_debug_does_not_bypass_local_admission() {
    let mut config = test_config(PathBuf::from("cache"));
    config.min_store_compile_ms = 1_000;
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));

    let cl_debug = parse_cc(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "/Z7"]);
    assert!(
        !store_admits_compile(&config, 1, 0, cc_publishes_to_remote(&cl_debug)),
        "clang-cl debug must keep the local cheap-compile threshold"
    );

    let gnu = parse_cc(&["gcc", "-c", "foo.c", "-o", "foo.o"]);
    assert!(
        store_admits_compile(&config, 1, 0, cc_publishes_to_remote(&gnu)),
        "publishable cc compiles must store so they can upload"
    );
}

#[test]
fn cc_remote_publication_skips_clang_cl_debug_and_native_msvc() {
    let gnu = parse_cc(&["gcc", "-c", "foo.c", "-o", "foo.o"]);
    let gnu_debug = parse_cc(&["gcc", "-c", "foo.c", "-o", "foo.o", "-g2"]);
    let cl = parse_cc(&["clang-cl", "-c", "foo.c", "-Fofoo.obj"]);
    let cl_debug = parse_cc(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "/Z7"]);
    let cl_g = parse_cc(&["clang-cl", "-c", "foo.c", "-Fofoo.obj", "-g"]);
    let msvc = parse_cc(&["cl.exe", "/c", "foo.c", "/Fofoo.obj", "/Brepro"]);

    assert!(cc_publishes_to_remote(&gnu));
    assert!(cc_publishes_to_remote(&gnu_debug));
    assert!(cc_publishes_to_remote(&cl));
    assert!(!cc_publishes_to_remote(&cl_debug));
    assert!(!cc_publishes_to_remote(&cl_g));
    assert!(!cc_publishes_to_remote(&msvc));
}

#[test]
fn cc_upload_enqueue_requires_a_configured_remote_and_publication() {
    let mut config = test_config(PathBuf::from("cache"));
    assert!(!compiler_remote_enabled(&config, true));
    assert!(!compiler_remote_enabled(&config, false));

    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    assert!(compiler_remote_enabled(&config, true));
    assert!(!compiler_remote_enabled(&config, false));

    config.remote_readonly = true;
    assert!(
        compiler_remote_enabled(&config, true),
        "readonly is enforced inside send_upload_job, matching rustc"
    );
}

#[test]
fn daemon_handoff_preserves_the_wrappers_upload_policy() {
    let mut config = test_config(PathBuf::from("cache"));
    assert!(!compiler_upload_enabled(&config, true));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    assert!(compiler_upload_enabled(&config, true));
    assert!(!compiler_upload_enabled(&config, false));
    config.remote_readonly = true;
    assert!(!compiler_upload_enabled(&config, true));
}

#[test]
fn cc_try_remote_hit_skips_the_daemon_when_enqueue_is_false() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-remote-skip-enqueue").to_hex().to_string();
    seed_cc_object_entry(&store, &key, dir.path());

    let output = dir.path().join("restored.o");
    let output_arg = output.to_string_lossy().into_owned();
    let parsed = parse_cc(&["gcc", "-c", "foo.c", "-o", &output_arg]);

    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), true);
    wait_until_reachable(&config.socket_path());
    let requests_before = daemon.request_count();

    assert!(try_cc_remote_hit(&config, &store, &parsed, &key).is_none());
    assert_eq!(
        daemon.request_count(),
        requests_before,
        "enqueue=false must not send RemoteCheck"
    );
    assert!(
        !output.exists(),
        "skipping the daemon must not restore a local store entry"
    );
}

#[test]
fn cc_try_remote_hit_does_not_restore_on_a_remote_miss() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-remote-miss-no-restore")
        .to_hex()
        .to_string();
    seed_cc_object_entry(&store, &key, dir.path());

    let output = dir.path().join("restored.o");
    let output_arg = output.to_string_lossy().into_owned();
    let parsed = parse_cc(&["gcc", "-c", "foo.c", "-o", &output_arg]);

    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);
    wait_until_reachable(&config.socket_path());

    assert!(try_cc_remote_hit(&config, &store, &parsed, &key).is_none());
    assert!(
        daemon.request_count() >= 1,
        "a configured remote must still ask the daemon"
    );
    assert!(
        !output.exists(),
        "found=false must not restore even when the local store already has the entry"
    );
}

/// #1946: an `-E` call stores only preprocessor stdout. A `-c` call that
/// reaches the same entry through the remote must compile, not exit 0
/// without writing its object.
#[test]
fn cc_remote_entry_without_the_object_is_evicted_not_restored() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-remote-preprocess-only")
        .to_hex()
        .to_string();
    let stdout = dir.path().join("stdout.i");
    std::fs::write(&stdout, b"# 1 \"t.S\"\n").unwrap();
    store
        .put_with_compile_time_independent(
            &key,
            "foo.c",
            &[],
            &[],
            "x86_64-unknown-linux-gnu",
            "",
            &[(
                stdout,
                crate::compiler::cc::CC_STDOUT_STORE_NAME.to_string(),
            )],
            "",
            "",
            12,
            crate::store::PutSource::Snapshot,
        )
        .unwrap();

    let output = dir.path().join("out.o");
    let output_arg = output.to_string_lossy().into_owned();
    let parsed = parse_cc(&["gcc", "-c", "foo.c", "-o", &output_arg]);
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), true);
    wait_until_reachable(&config.socket_path());

    assert_eq!(try_cc_remote_hit(&config, &store, &parsed, &key), None);
    assert!(daemon.request_count() >= 1);
    assert!(!output.exists());
    assert!(
        store.get(&key).unwrap().is_none(),
        "the rejected entry is evicted, as a rejected local entry is"
    );
}

/// The nvcc remote path applies the local rule too: an entry without the
/// requested dep-info compiles instead of restoring the object alone.
#[test]
fn nvcc_remote_entry_without_requested_depinfo_is_not_restored() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"nvcc-remote-missing-depinfo")
        .to_hex()
        .to_string();
    seed_cc_object_entry(&store, &key, dir.path());

    let output = dir.path().join("out.o");
    let depinfo = dir.path().join("out.d");
    let argv: Vec<String> = [
        "nvcc",
        "-c",
        "k.cu",
        "-o",
        output.to_str().unwrap(),
        "-MF",
        depinfo.to_str().unwrap(),
    ]
    .iter()
    .map(|arg| arg.to_string())
    .collect();
    let parsed = NvccCompiler::with_extra_allowlist_flags(Vec::new())
        .parse(&argv)
        .unwrap();
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), true);
    wait_until_reachable(&config.socket_path());

    let exit = nvcc_try_remote_hit(
        &config,
        &store,
        &parsed,
        &key,
        "k.cu",
        "/nvcc-root",
        std::time::Instant::now(),
        0,
        0,
    )
    .unwrap();
    assert_eq!(exit, None);
    assert!(daemon.request_count() >= 1);
    assert!(!output.exists());
    assert!(store.get(&key).unwrap().is_none());
}

fn cc_handoff<'a>(
    key: &'a str,
    files: &'a [(std::path::PathBuf, String)],
    now: std::time::Instant,
) -> CcHandoff<'a> {
    CcHandoff {
        cache_key: key,
        crate_name: "foo.c",
        target: "x86_64",
        files,
        stdout: "",
        stderr: "",
        compile_time_ms: 5,
        publishes_to_remote: false,
        event_root: "",
        start: now,
        size: 12,
        key_ms: 0,
        lookup_ms: 0,
        lookup_rejection: "",
        store_start: now,
        rebuilt: RebuiltArtifacts::default(),
        memo: None,
    }
}

/// Hold `key` from another thread until `hold` has passed, storing an entry
/// first when `commit` is set, as a peer that compiled the key would.
fn hold_key_then_release(
    store_dir: std::path::PathBuf,
    key: String,
    hold: std::time::Duration,
    commit: bool,
) -> std::thread::JoinHandle<()> {
    let config = test_config(store_dir.join("cache"));
    let store = Store::open(&config).unwrap();
    let BuildClaim::Acquired(lock) = store.claim_build(&key).unwrap() else {
        panic!("fresh key");
    };
    std::thread::spawn(move || {
        std::thread::sleep(hold);
        if commit {
            seed_cc_object_entry(&store, &key, &store_dir.join("peer"));
        }
        drop(lock);
    })
}

/// When the daemon declines the offer, the wrapper takes its key back. A peer
/// that took it in the gap and stored it publishes, and the wrapper only logs
/// its event.
#[test]
fn a_declined_hand_off_yields_to_a_peer_that_took_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-handoff-peer").to_hex().to_string();
    std::fs::create_dir_all(dir.path().join("peer")).unwrap();
    let peer = hold_key_then_release(
        dir.path().to_path_buf(),
        key.clone(),
        std::time::Duration::from_millis(100),
        true,
    );
    let object = dir.path().join("foo.o");
    std::fs::write(&object, b"object bytes").unwrap();
    let files = vec![(object, "foo.o".to_string())];

    // No daemon: the offer is declined and the key is the peer's.
    let mut lock = None;
    let mut handoff = cc_handoff(&key, &files, std::time::Instant::now());
    handoff.rebuilt = RebuiltArtifacts::observed(
        true,
        &rebuilt_test_artifacts(),
        Some("native-package".into()),
    );
    let outcome = hand_off_cc_store(&config, &store, &mut lock, handoff);
    peer.join().unwrap();

    assert!(matches!(outcome, CcHandoffOutcome::Done));
    assert!(lock.is_none());
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].result, EventResult::Miss);
    assert!(!events[0].store_handed_off);
    assert_eq!(
        events[0].rebuilt_path.as_deref(),
        Some("/actual/deps/libexample.rlib")
    );
    assert_eq!(events[0].rebuilt_package.as_deref(), Some("native-package"));
    assert_eq!(events[0].rebuilt_fingerprint.as_deref(), Some(key.as_str()));
    assert_eq!(
        events[0].rebuilt_paths,
        vec![
            "/actual/deps/example.d",
            "/actual/deps/libexample.rlib",
            "/actual/deps/libexample.rmeta"
        ]
    );
}

/// The daemon claims the key before it accepts the receipt. When the wrapper
/// cancels in between, the daemon refuses and releases the key without
/// storing. The wrapper must then publish itself, or the compile is neither
/// stored nor uploaded.
#[test]
fn a_declined_hand_off_publishes_when_the_holder_releases_without_storing() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-handoff-refused").to_hex().to_string();
    let daemon = hold_key_then_release(
        dir.path().to_path_buf(),
        key.clone(),
        std::time::Duration::from_millis(100),
        false,
    );
    let object = dir.path().join("foo.o");
    std::fs::write(&object, b"object bytes").unwrap();
    let files = vec![(object, "foo.o".to_string())];

    let mut lock = None;
    let outcome = hand_off_cc_store(
        &config,
        &store,
        &mut lock,
        cc_handoff(&key, &files, std::time::Instant::now()),
    );
    daemon.join().unwrap();

    assert!(matches!(outcome, CcHandoffOutcome::Publish));
    assert!(lock.is_some(), "the wrapper stores under its own lock");
    assert!(
        crate::events::read_events(&config.event_log_path())
            .unwrap()
            .is_empty(),
        "the publish path writes the event"
    );
}

/// A 1.0.x daemon drains only for a newer executable mtime in `client_epoch`;
/// later daemons read `client_version`. The offer carries both.
#[cfg(unix)]
#[test]
fn cc_hand_off_carries_the_executable_mtime_and_release() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let daemon = RemoteCheckReplyDaemon::with_reply(
        config.socket_path(),
        serde_json::json!({"ok": false, "error": "test daemon declines publication"}),
    );
    let key = blake3::hash(b"cc-handoff-epoch").to_hex().to_string();
    let object = dir.path().join("foo.o");
    std::fs::write(&object, b"object bytes").unwrap();
    let files = vec![(object, "foo.o".to_string())];

    let mut lock = None;
    let outcome = hand_off_cc_store(
        &config,
        &store,
        &mut lock,
        cc_handoff(&key, &files, std::time::Instant::now()),
    );

    assert!(matches!(outcome, CcHandoffOutcome::Publish));
    let requests = daemon.recorded.lock().unwrap();
    let request = requests
        .iter()
        .find_map(|value| value.get("publish_cc_v2"))
        .expect("the hand-off must reach the daemon");
    assert_ne!(crate::daemon::build_epoch(), 0);
    assert_eq!(request["client_epoch"], crate::daemon::build_epoch());
    assert_eq!(request["client_version"], crate::VERSION);
}

/// A holder that outlasts the wait is a peer compiling the same key; the
/// wrapper leaves the key to it instead of blocking on the whole compile.
#[test]
fn reclaim_after_a_declined_hand_off_gives_up_on_a_long_holder() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-handoff-long-holder").to_hex().to_string();
    let peer = hold_key_then_release(
        dir.path().to_path_buf(),
        key.clone(),
        std::time::Duration::from_millis(500),
        false,
    );

    let claim =
        reclaim_after_declined_handoff(&store, &key, std::time::Duration::from_millis(20)).unwrap();
    peer.join().unwrap();

    assert!(matches!(claim, BuildClaim::Contended));
}

#[test]
fn reclaim_after_a_declined_hand_off_takes_a_free_key_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-handoff-free").to_hex().to_string();

    let claim =
        reclaim_after_declined_handoff(&store, &key, std::time::Duration::from_secs(60)).unwrap();

    assert!(matches!(claim, BuildClaim::Acquired(_)));
}

#[test]
fn cc_store_enqueues_an_upload_intent_when_a_writable_remote_is_configured() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-upload-intent").to_hex().to_string();
    seed_cc_object_entry(&store, &key, dir.path());

    let _lock = crate::config::config_path_lock();
    let _isolated = isolate_daemon_autostart(dir.path());
    maybe_enqueue_upload(&config, &store, &key, "foo.c", true);

    assert_eq!(spool_intent_count(&config), 1);
    assert!(
        config
            .upload_spool_dir()
            .join(format!("{key}.json"))
            .is_file()
    );
}

#[test]
fn clang_cl_debug_store_does_not_enqueue_an_upload_intent() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    let store = Store::open(&config).unwrap();
    let key = blake3::hash(b"cc-cl-debug-no-upload").to_hex().to_string();
    seed_cc_object_entry(&store, &key, dir.path());

    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);
    let _lock = crate::config::config_path_lock();
    let _isolated = isolate_daemon_autostart(dir.path());
    maybe_enqueue_upload(&config, &store, &key, "foo.c", false);

    assert_eq!(spool_intent_count(&config), 0);
}

#[test]
fn cc_store_does_not_enqueue_when_remote_is_readonly_or_absent() {
    let dir = tempfile::tempdir().unwrap();
    let key = blake3::hash(b"cc-no-upload-gates").to_hex().to_string();

    let mut readonly = test_config(dir.path().join("readonly"));
    readonly.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    readonly.remote_readonly = true;
    let readonly_store = Store::open(&readonly).unwrap();
    seed_cc_object_entry(&readonly_store, &key, dir.path());

    let local = test_config(dir.path().join("local"));
    let local_store = Store::open(&local).unwrap();
    seed_cc_object_entry(&local_store, &key, dir.path());

    let _readonly_daemon = RemoteCheckReplyDaemon::spawn(readonly.socket_path(), false);
    let _local_daemon = RemoteCheckReplyDaemon::spawn(local.socket_path(), false);
    let _lock = crate::config::config_path_lock();
    let _isolated = isolate_daemon_autostart(dir.path());
    maybe_enqueue_upload(&readonly, &readonly_store, &key, "foo.c", true);
    maybe_enqueue_upload(&local, &local_store, &key, "foo.c", true);

    assert_eq!(spool_intent_count(&readonly), 0);
    assert_eq!(spool_intent_count(&local), 0);
}

#[test]
fn cc_output_path_passthrough_allows_plain_files_but_refuses_symlinks() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("output.o");

    assert!(!cc_output_path_requires_passthrough(&output));
    std::fs::write(&output, b"existing").unwrap();
    assert!(!cc_output_path_requires_passthrough(&output));

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let dangling = dir.path().join("dangling.o");
        symlink(dir.path().join("missing-target"), &dangling).unwrap();
        assert!(cc_output_path_requires_passthrough(&dangling));
    }
}

#[cfg(unix)]
#[test]
fn cc_passthrough_forwards_the_original_arguments_only() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let fake_cc = dir.path().join("cc");
    let capture = dir.path().join("capture.c");
    let output = dir.path().join("output.o");
    let fallback = dir.path().join("fallback");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    kache_fs::testutil::write_executable(
        &fake_cc,
        format!(
            "#!{}\ncapture=\"$1\"\nshift\nprintf '%s\\n' \"$@\" > \"$capture\"\n",
            shell.display()
        ),
    );
    kache_fs::testutil::write_executable(
        &fallback,
        format!("#!{}\nprintf 'fallback\\n' > \"$2\"\n", shell.display()),
    );
    std::fs::write(&output, b"existing output").unwrap();
    std::fs::set_permissions(&output, std::fs::Permissions::from_mode(0o444)).unwrap();

    let capture_arg = capture.to_string_lossy().into_owned();
    let output_arg = output.to_string_lossy().into_owned();
    let parsed = CcCompiler::new()
        .parse(&s(&[
            &fake_cc.to_string_lossy(),
            &capture_arg,
            "-c",
            "-o",
            &output_arg,
        ]))
        .unwrap();

    let mut config = test_config(dir.path().join("cache"));
    config.fallback = fallback.to_str().map(ToOwned::to_owned);
    let result = cc_passthrough(&config, &parsed).unwrap();

    assert_eq!(result.exit_code, 0);
    assert_eq!(
        std::fs::read_to_string(&capture).unwrap(),
        format!("-c\n-o\n{output_arg}\n"),
        "unsafe output passthrough must bypass fallback and cache-only flags"
    );
}

/// Phase 1 nvcc (#1024): a refused invocation runs the real compiler
/// with the original argv and propagates its exit code — and records
/// the passthrough reason. The nonzero exit kills the `Ok(0)` /
/// `Ok(1)` / `Ok(-1)` body mutants in both `run_nvcc` and
/// `nvcc_passthrough_with_event`; the sentinel root kills the
/// `nvcc_event_root` value mutants.
#[cfg(unix)]
#[test]
fn nvcc_passthrough_propagates_exit_code_and_reasons() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let fake_nvcc = dir.path().join("nvcc");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    kache_fs::testutil::write_executable(&fake_nvcc, format!("#!{}\nexit 3\n", shell.display()));

    let _root_guard = TestEnvGuard::set("KACHE_EVENT_ROOT", "/nvcc-phase1-root");
    let config = test_config(dir.path().join("cache"));
    let exit = run_nvcc(
        &config,
        &s(&[
            &fake_nvcc.to_string_lossy(),
            "-dlink",
            "a.o",
            "-o",
            "dlink.o",
        ]),
    )
    .unwrap();
    assert_eq!(exit, 3);

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].root, "/nvcc-phase1-root");
    assert_eq!(events[0].result, EventResult::Passthrough);
    assert!(
        events[0].passthrough_reason.contains("device-link"),
        "unexpected reason: {}",
        events[0].passthrough_reason
    );
}

#[test]
fn nvcc_event_root_uses_each_clients_out_dir_before_its_working_directory() {
    let root = tempfile::tempdir().unwrap();
    let caller = root.path().join("caller");
    std::fs::create_dir(&caller).unwrap();
    for name in ["one", "two"] {
        tagged_target(&root.path().join(name));
    }
    let mut first = crate::invocation::InvocationEnv::from_parts(
        [("OUT_DIR", "../one/target/debug/build/pkg/out")],
        Some(caller.clone()),
        None,
        root.path().to_owned(),
    );
    let mut second = first.clone();
    second.set("OUT_DIR", "../two/target/debug/build/pkg/out");
    let expected = |name| {
        root.path()
            .join(name)
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned()
    };
    assert_eq!(nvcc_event_root_for(&first), expected("one"));
    assert_eq!(nvcc_event_root_for(&second), expected("two"));
    first.set("OUT_DIR", "");
    assert_eq!(
        nvcc_event_root_for(&first),
        caller.canonicalize().unwrap().to_string_lossy()
    );
    second.set("KACHE_EVENT_ROOT", "../one");
    assert_eq!(nvcc_event_root_for(&second), expected("one"));
}

/// Write the fake nvcc toolchain with baked-in paths (no
/// environment needed, so tests stay parallel): `nvcc` answers
/// `--version`, `--dryrun` (naming `host`), `-M` (the source plus
/// `headers`), and compiles by writing `-o`/`-MF` outputs while
/// recording invocations, argv, and `SOURCE_DATE_EPOCH`. Only the
/// exit codes (`exit_code`, `m_exit_code`) baked in as literals.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn write_fake_nvcc_toolchain(
    dir: &Path,
    source: &Path,
    headers: &str,
    version: &str,
    host_version: &str,
    count: &Path,
    argv_record: Option<&Path>,
    epoch_record: Option<&Path>,
    exit_code: i32,
    m_exit_code: i32,
) -> (PathBuf, PathBuf) {
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    let host = dir.join("host-gcc");
    kache_fs::testutil::write_executable(
        &host,
        format!(
            "#!{}\nprintf '%s\\n' '{hv}'\n",
            shell.display(),
            hv = host_version
        ),
    );
    let nvcc = dir.join("nvcc");
    let argv_line = argv_record
        .map(|p| {
            format!(
                "if [ -n \"{p}\" ]; then printf '%s\\n' \"$@\" >> \"{p}\"; fi\n",
                p = p.display()
            )
        })
        .unwrap_or_default();
    let epoch_line = epoch_record
            .map(|p| {
                format!(
                    "if [ -n \"{p}\" ]; then printf '%s\\n' \"${{SOURCE_DATE_EPOCH:-<unset>}}\" >> \"{p}\"; fi\n",
                    p = p.display()
                )
            })
            .unwrap_or_default();
    kache_fs::testutil::write_executable(
        &nvcc,
        format!(
            "#!{sh}\n\
                 if [ \"$1\" = \"--version\" ]; then\n\
                 printf '%s\\n' '{ver}'\n\
                 exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"--dryrun\" ]; then\n\
                 printf '%s\\n' '#$ _HERE_=/usr/local/cuda/bin' '{host} -c -x c++'\n\
                 exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"-M\" ]; then\n\
                 shift\n\
                 printf '%s:' \"fake.o\"\n\
                 printf ' %s' \"$1\"\n\
                 for f in {headers}; do printf ' %s' \"$f\"; done\n\
                 printf '\\n'\n\
                 exit {m_exit_code}\n\
                 fi\n\
                 printf 'run\\n' >> \"{count}\"\n\
                 {argv_line}                 {epoch_line}                 out=\"\"; dep=\"\"\n\
                 while [ $# -gt 0 ]; do\n\
                 case \"$1\" in\n\
                 -o) out=\"$2\"; shift 2;;\n\
                 -o*) out=\"${{1#-o}}\"; shift;;\n\
                 -MF) dep=\"$2\"; shift 2;;\n\
                 -MF*) dep=\"${{1#-MF}}\"; shift;;\n\
                 *) shift;;\n\
                 esac\n\
                 done\n\
                 printf 'object-bytes\\n' > \"$out\"\n\
                 if [ -n \"$dep\" ]; then printf '%s: %s %s\\n' \"$out\" \"{source}\" \"{headers}\" > \"$dep\"; fi\n\
                 exit {exit_code}\n",
            sh = shell.display(),
            host = host.display(),
            source = source.display(),
            count = count.display(),
            ver = version,
            headers = headers,
        ),
    );
    (nvcc, host)
}

/// One standard fake-toolchain project: `work/kernel.cu` including
/// `work/inc/h.h`, the toolchain scripts, and the standard compile
/// argv. All paths are baked into the scripts, so tests need no
/// environment and run parallel. `argv_record` / `epoch_record` name
/// optional record files under `dir` (argv capture, epoch capture).
/// Returns `(work, nvcc, count, argv)`.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn setup_nvcc_case(
    dir: &tempfile::TempDir,
    argv_record: Option<&str>,
    epoch_record: Option<&str>,
    exit_code: i32,
    m_exit_code: i32,
) -> (PathBuf, PathBuf, PathBuf, Vec<String>) {
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(
        work.join("kernel.cu"),
        "#include \"inc/h.h\"\n__global__ void k() {}\n",
    )
    .unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();
    let count = dir.path().join("count");
    let argv_path = argv_record.map(|name| dir.path().join(name));
    let epoch_path = epoch_record.map(|name| dir.path().join(name));
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        work.join("inc/h.h").to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        argv_path.as_deref(),
        epoch_path.as_deref(),
        exit_code,
        m_exit_code,
    );
    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    // A key-first nvcc store is refused for an input stamped within a stamp
    // window of the start, a coarse clock tick on Linux.
    crate::test_support::settle_writes(&[&work]);
    (work, nvcc, count, argv)
}

/// A fake-toolchain nvcc invocation over absolute tempdir paths (the
/// wrapper never chdirs in tests). Returns the argv vector.
#[cfg(unix)]
fn nvcc_compile_argv(nvcc: &Path, work: &Path, extra: &[&str]) -> Vec<String> {
    let mut argv = vec![
        nvcc.to_string_lossy().into_owned(),
        "-c".to_string(),
        work.join("kernel.cu").to_string_lossy().into_owned(),
        "-o".to_string(),
        work.join("kernel.o").to_string_lossy().into_owned(),
        "-MF".to_string(),
        work.join("kernel.d").to_string_lossy().into_owned(),
        format!("-I{}", work.join("inc").display()),
        "-DUSE_CUDA".to_string(),
        "-gencode".to_string(),
        "arch=compute_80,code=sm_80".to_string(),
    ];
    argv.extend(extra.iter().map(|e| e.to_string()));
    argv
}

/// Miss, then hit: the second identical invocation restores the
/// object and the dep-info without reforking the compiler, and the
/// dep-info round-trips byte-identically (store relativize +
/// restore expand are inverses under one anchor).
#[cfg(unix)]
#[test]
fn nvcc_miss_then_hit_round_trips_object_and_depinfo() {
    // Pinned epoch: Nix builders (and reproducibility-minded
    // developers) export SOURCE_DATE_EPOCH, which the wrapper
    // honors verbatim — fix both epoch inputs for determinism.
    let _lock = crate::test_support::process_state_test_lock();
    let _epoch_env = TestEnvGuard::remove("SOURCE_DATE_EPOCH");
    let _epoch_knob = TestEnvGuard::remove("KACHE_NVCC_SOURCE_DATE_EPOCH");
    let dir = tempfile::tempdir().unwrap();
    let (work, _nvcc, count, argv) = setup_nvcc_case(&dir, Some("argv"), Some("epoch"), 0, 0);
    let argv_file = dir.path().join("argv");
    let epoch_file = dir.path().join("epoch");
    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        spool_intent_count(&config),
        0,
        "local-only compile queued an upload"
    );
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\n");
    assert_eq!(
        std::fs::read_to_string(work.join("kernel.o")).unwrap(),
        "object-bytes\n"
    );
    // The execute path injected the prefix maps and pinned the epoch.
    let recorded_argv = std::fs::read_to_string(&argv_file).unwrap();
    assert!(
        recorded_argv.contains("-ffile-prefix-map="),
        "missing prefix-map injection in: {recorded_argv}"
    );
    assert_eq!(std::fs::read_to_string(&epoch_file).unwrap(), "0\n");
    let stored_depinfo = std::fs::read(work.join("kernel.d")).unwrap();

    std::fs::remove_file(work.join("kernel.o")).unwrap();
    std::fs::remove_file(work.join("kernel.d")).unwrap();
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\n",
        "hit must not refork the compiler"
    );
    assert_eq!(
        std::fs::read(work.join("kernel.o")).unwrap(),
        b"object-bytes\n"
    );
    assert_eq!(
        std::fs::read(work.join("kernel.d")).unwrap(),
        stored_depinfo
    );

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].result, EventResult::Miss);
    assert_eq!(events[1].result, EventResult::LocalHit);
    let object = work.join("kernel.o").to_string_lossy().into_owned();
    let depinfo = work.join("kernel.d").to_string_lossy().into_owned();
    assert_eq!(events[0].rebuilt_path.as_deref(), Some(object.as_str()));
    assert_eq!(events[0].rebuilt_paths, vec![object, depinfo]);
    assert_eq!(
        events[0].rebuilt_fingerprint.as_deref(),
        Some(events[0].cache_key.as_str())
    );
    assert!(events[1].rebuilt_path.is_none());
    assert!(events[1].rebuilt_paths.is_empty());
    assert!(events[1].rebuilt_package.is_none());
    assert!(events[1].rebuilt_fingerprint.is_none());
    // No remote configured: nothing is queued for upload.
    assert_eq!(spool_intent_count(&config), 0);
}

/// The key hashes every input before nvcc runs. A header saved in between
/// may not be what the object was built from, so the compile is not
/// stored: with the old header back, the next run compiles again.
#[cfg(unix)]
#[test]
fn nvcc_does_not_store_a_compile_whose_input_changed_after_keying() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (work, nvcc, count, _) = setup_nvcc_case(&dir, None, None, 0, 0);
    let header = work.join("inc").join("h.h");
    let original = std::fs::read(&header).unwrap();
    // A driver that saves the header on its way into the compile.
    let driver = dir.path().join("driver");
    std::fs::create_dir_all(&driver).unwrap();
    let saving = driver.join("nvcc");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    kache_fs::testutil::write_executable(
        &saving,
        format!(
            "#!{sh}\n\
             case \"$1\" in --version|--dryrun|-M) ;; *) printf '#define LATE 1\\n' > \"{header}\" ;; esac\n\
             exec \"{nvcc}\" \"$@\"\n",
            sh = shell.display(),
            header = header.display(),
            nvcc = nvcc.display(),
        ),
    );
    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);
    let argv = nvcc_compile_argv(&saving, &work, &[]);

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    std::fs::write(&header, &original).unwrap();
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "the first compile was stored under the old header's key"
    );
}

/// A header saved between `nvcc -M` and the key's read of it matches the
/// key's fingerprint through the compile; only its stamp, from after the
/// build started, shows the save. Neither run is stored, though both save
/// the same bytes.
#[cfg(unix)]
#[test]
fn nvcc_does_not_store_a_compile_whose_header_was_saved_while_keyed() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (work, nvcc, count, _) = setup_nvcc_case(&dir, None, None, 0, 0);
    let header = work.join("inc").join("h.h");
    let driver = dir.path().join("driver");
    std::fs::create_dir_all(&driver).unwrap();
    let saving = driver.join("nvcc");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    kache_fs::testutil::write_executable(
        &saving,
        format!(
            "#!{sh}\n\
             if [ \"$1\" = -M ]; then\n\
             \"{nvcc}\" \"$@\"; status=$?\n\
             printf '#define LATE 1\\n' > \"{header}\"\n\
             exit \"$status\"\n\
             fi\n\
             exec \"{nvcc}\" \"$@\"\n",
            sh = shell.display(),
            header = header.display(),
            nvcc = nvcc.display(),
        ),
    );
    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);
    let argv = nvcc_compile_argv(&saving, &work, &[]);

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\n");
}

/// A header stamped an hour ahead, as a skewed file server leaves it, was
/// not written during the build: the compile is stored and the next run
/// hits.
#[cfg(unix)]
#[test]
fn nvcc_stores_a_compile_whose_header_is_stamped_ahead_of_the_clock() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (work, _nvcc, count, argv) = setup_nvcc_case(&dir, None, None, 0, 0);
    let ahead = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
    filetime::set_file_mtime(
        work.join("inc").join("h.h"),
        filetime::FileTime::from_system_time(ahead),
    )
    .unwrap();
    // Only the future mtime may stand out: the writes and the ctime the
    // mtime change left are from before the build.
    crate::test_support::settle_writes(&[&work]);
    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\n");
}

/// A dep-info the entry lacks evicts and recompiles: an object-only
/// entry cannot satisfy `-MF`, and the recompiled entry (object +
/// dep-info) hits afterwards.
#[cfg(unix)]
#[test]
fn nvcc_depinfo_demand_evicts_and_recompiles() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (work, nvcc, count, _) = setup_nvcc_case(&dir, None, None, 0, 0);
    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);

    // Without -MF: object-only entry.
    let bare = vec![
        nvcc.to_string_lossy().into_owned(),
        "-c".to_string(),
        work.join("kernel.cu").to_string_lossy().into_owned(),
        "-o".to_string(),
        work.join("kernel.o").to_string_lossy().into_owned(),
    ];
    assert_eq!(run_nvcc(&config, &bare).unwrap(), 0);
    assert_eq!(
        spool_intent_count(&config),
        0,
        "local-only compile queued an upload"
    );
    // With -MF: the object-only entry cannot satisfy it — evict,
    // recompile, store both artifacts…
    let with_dep = nvcc_compile_argv(&nvcc, &work, &[]);
    assert_eq!(run_nvcc(&config, &with_dep).unwrap(), 0);
    // …and the combined entry hits.
    std::fs::remove_file(work.join("kernel.o")).unwrap();
    std::fs::remove_file(work.join("kernel.d")).unwrap();
    assert_eq!(run_nvcc(&config, &with_dep).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "exactly two compiles: miss, then evict-and-recompile"
    );
    assert!(work.join("kernel.o").is_file());
    assert!(work.join("kernel.d").is_file());
}

/// A configured remote without a reachable daemon falls through to
/// the local path: check (absent) → compile → queued upload intent.
#[cfg(unix)]
#[test]
fn nvcc_remote_absent_daemon_falls_through_to_compile() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "__global__ void k() {}\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();
    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );
    crate::test_support::settle_writes(&[&work]);

    let _isolated = isolate_daemon_autostart(dir.path());
    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));

    // A reachable fake daemon answers the upload send instantly, so
    // no real daemon is auto-started (that path costs ~15s and would
    // leak a daemon onto the machine).
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);
    wait_until_reachable(&config.socket_path());

    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\n");
    assert_eq!(spool_intent_count(&config), 1);
    assert!(
        daemon.request_count() >= 1,
        "the upload send must reach the daemon"
    );
}

/// Remote-hit plumbing without a real download: seed the entry
/// with a live miss, then drive `nvcc_try_remote_hit` against the
/// fake daemon directly (mirrors the cc remote-hit tests — the
/// seeded local entry stands in for the download).
#[cfg(unix)]
fn seed_nvcc_entry(
    config: &Config,
    argv: &[String],
) -> (Store, crate::compiler::nvcc::NvccArgs, String) {
    let store = Store::open(config).unwrap();
    let compiler =
        NvccCompiler::with_extra_allowlist_flags(config.cc_extra_allowlist_flags.clone());
    let parsed = compiler.parse(argv).unwrap();
    assert_eq!(run_nvcc(config, argv).unwrap(), 0);
    let file_hasher = FileHasher::new();
    let path_normalizer = crate::path_normalizer::PathNormalizer::empty();
    let ctx = KeyCtx {
        invocation_env: &crate::invocation::InvocationEnv::capture(),
        file_hasher: &file_hasher,
        path_normalizer: &path_normalizer,
        cache_dir: &config.cache_dir,
        key_salt: config.key_salt.as_deref(),
        key_env_vars: &config.key_env_vars,
        extra_inputs_digest: None,
        build_script_inputs_digest: None,
    };
    let key = compiler.cache_key(&parsed, &ctx).unwrap();
    (store, parsed, key)
}

/// No configured remote: the daemon is never contacted and the
/// local entry is left alone.
#[cfg(unix)]
#[test]
fn nvcc_try_remote_hit_skips_daemon_without_remote() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "__global__ void k() {}\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();

    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );

    let config = test_config(dir.path().join("cache"));
    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), true);
    wait_until_reachable(&config.socket_path());
    let (store, parsed, key) = seed_nvcc_entry(&config, &argv);
    assert_eq!(
        spool_intent_count(&config),
        0,
        "seeding must remain local-only"
    );
    std::fs::remove_file(work.join("kernel.o")).unwrap();
    std::fs::remove_file(work.join("kernel.d")).unwrap();

    let requests_before = daemon.request_count();
    let start = std::time::Instant::now();

    assert!(
        nvcc_try_remote_hit(
            &config,
            &store,
            &parsed,
            &key,
            "kernel.cu",
            "/nvcc-root",
            start,
            0,
            0,
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(
        daemon.request_count(),
        requests_before,
        "no remote must mean no RemoteCheck"
    );
    assert!(
        !work.join("kernel.o").exists(),
        "skipping the daemon must not restore"
    );
}

/// A remote miss restores nothing, even with a seeded local entry —
/// but the daemon is asked.
#[cfg(unix)]
#[test]
fn nvcc_try_remote_hit_does_not_restore_on_remote_miss() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "__global__ void k() {}\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();

    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );

    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    // Up before the seed: the seeding miss uploads, and the send
    // must reach a daemon instantly instead of auto-starting a real
    // one (~15s, plus a stray daemon on the machine).
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);
    wait_until_reachable(&config.socket_path());
    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    let (store, parsed, key) = seed_nvcc_entry(&config, &argv);
    std::fs::remove_file(work.join("kernel.o")).unwrap();
    std::fs::remove_file(work.join("kernel.d")).unwrap();

    let start = std::time::Instant::now();

    assert!(
        nvcc_try_remote_hit(
            &config,
            &store,
            &parsed,
            &key,
            "kernel.cu",
            "/nvcc-root",
            start,
            0,
            0,
        )
        .unwrap()
        .is_none()
    );
    assert!(
        daemon.request_count() >= 1,
        "a configured remote must ask the daemon"
    );
    assert!(
        !work.join("kernel.o").exists(),
        "found=false must not restore even with a seeded entry"
    );
}

/// A found remote entry restores without compiling and reports
/// RemoteHit.
#[cfg(unix)]
#[test]
fn nvcc_try_remote_hit_restores_on_found() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "__global__ void k() {}\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();

    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );
    crate::test_support::settle_writes(&[&work]);

    let mut config = test_config(dir.path().join("cache"));
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
    // Up before the seed (see the miss test): the empty store keeps
    // the seeding compile a miss even with found=true.
    let daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), true);
    wait_until_reachable(&config.socket_path());
    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    let (store, parsed, key) = seed_nvcc_entry(&config, &argv);
    std::fs::remove_file(work.join("kernel.o")).unwrap();
    std::fs::remove_file(work.join("kernel.d")).unwrap();

    let start = std::time::Instant::now();

    assert_eq!(
        nvcc_try_remote_hit(
            &config,
            &store,
            &parsed,
            &key,
            "kernel.cu",
            "/nvcc-root",
            start,
            0,
            0,
        )
        .unwrap(),
        Some(0)
    );
    assert!(work.join("kernel.o").is_file());
    assert!(work.join("kernel.d").is_file());
    assert!(
        daemon.request_count() >= 1,
        "a configured remote must ask the daemon"
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.last().unwrap().result, EventResult::RemoteHit);
}

/// A failing compile stores nothing and propagates the exit code:
/// the rerun compiles again.
#[cfg(unix)]
#[test]
fn nvcc_failed_compile_stores_nothing() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (_work, _nvcc, count, argv) = setup_nvcc_case(&dir, None, None, 1, 0);
    let config = test_config(dir.path().join("cache"));

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 1);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 1);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "failures must never store"
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 2);
    for event in events {
        assert!(event.rebuilt_package.is_none());
        assert!(event.rebuilt_fingerprint.is_none());
        assert!(event.rebuilt_path.is_none());
        assert!(event.rebuilt_paths.is_empty());
    }
}

/// A failing key (here: `-M` exits) passes through to a live
/// compile and stores nothing.
#[cfg(unix)]
#[test]
fn nvcc_key_failure_passes_through_uncached() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (_work, _nvcc, count, argv) = setup_nvcc_case(&dir, None, None, 0, 1);
    let config = test_config(dir.path().join("cache"));
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "key failures must never store"
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert!(
        events.iter().all(|e| e.result == EventResult::Passthrough
            && e.passthrough_reason.contains("uncacheable")),
        "key failures pass through with reason"
    );
}

/// Key sensitivity: a header edit and a flag change each bust the
/// key (closure contents and verbatim flags are folded).
#[cfg(unix)]
#[test]
fn nvcc_header_and_flag_edits_bust_the_key() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "#include \"inc/h.h\"\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();
    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );
    crate::test_support::settle_writes(&[&work]);

    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);

    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        spool_intent_count(&config),
        0,
        "local-only compile queued an upload"
    );
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\n");

    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n// edit\n").unwrap();
    crate::test_support::settle_writes(&[&work]);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "header edit must bust the key"
    );

    let changed = nvcc_compile_argv(&nvcc, &work, &["-DOTHER"]);
    assert_eq!(run_nvcc(&config, &changed).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\nrun\n",
        "flag change must bust the key"
    );
}

/// Invisible driver inputs join the key: setting
/// `NVCC_PREPEND_FLAGS` busts it (miss, then hit under the new
/// environment), while smuggled preprocessor inputs pass through
/// uncached instead of miscaching.
#[cfg(unix)]
#[test]
fn nvcc_driver_env_joins_the_key() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let (_work, _nvcc, count, argv) = setup_nvcc_case(&dir, None, None, 0, 0);
    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        spool_intent_count(&config),
        0,
        "local-only compile queued an upload"
    );
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\n");

    let _prepend = TestEnvGuard::set("NVCC_PREPEND_FLAGS", "-O2");
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "driver env change must bust the key"
    );
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "same environment must hit"
    );
    drop(_prepend);

    let _smuggled = TestEnvGuard::set("NVCC_PREPEND_FLAGS", "-I/secret");
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\nrun\n",
        "smuggled preprocessor inputs must recompile, never store"
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert!(
        events
            .last()
            .unwrap()
            .passthrough_reason
            .contains("uncacheable"),
        "smuggled inputs pass through with reason"
    );
}

/// A too-cheap compile is skipped (never stored): the rerun
/// compiles again.
#[cfg(unix)]
#[test]
fn nvcc_admission_skipped_when_too_cheap() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "__global__ void k() {}\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();
    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );
    crate::test_support::settle_writes(&[&work]);

    let mut config = test_config(dir.path().join("cache"));
    config.min_store_compile_ms = u64::MAX;

    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(
        std::fs::read_to_string(&count).unwrap(),
        "run\nrun\n",
        "skipped compiles must never store"
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert!(
        events.iter().all(|e| e.result == EventResult::Skipped),
        "cheap compiles report Skipped"
    );
    assert!(
        events
            .iter()
            .all(|e| e.skip_reason == "admission-threshold")
    );
    let object = work.join("kernel.o").to_string_lossy().into_owned();
    let depinfo = work.join("kernel.d").to_string_lossy().into_owned();
    for event in events {
        assert_eq!(event.rebuilt_path.as_deref(), Some(object.as_str()));
        assert_eq!(event.rebuilt_paths, vec![object.clone(), depinfo.clone()]);
        assert_eq!(
            event.rebuilt_fingerprint.as_deref(),
            Some(event.cache_key.as_str())
        );
    }
}

#[cfg(unix)]
#[test]
fn nvcc_admission_skipped_when_output_exceeds_mb_per_compile_second() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    let source = work.join("kernel.cu");
    let header = work.join("inc").join("h.h");
    std::fs::write(&source, "__global__ void k() {}\n").unwrap();
    std::fs::write(&header, "#pragma once\n").unwrap();
    let count = dir.path().join("count");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    let host = dir.path().join("host-gcc");
    kache_fs::testutil::write_executable(
        &host,
        format!("#!{}\nprintf 'gcc (GCC) 13.2.0\\n'\n", shell.display()),
    );
    let nvcc = dir.path().join("nvcc");
    kache_fs::testutil::write_executable(
        &nvcc,
        format!(
            "#!{sh}\n\
             if [ \"$1\" = \"--version\" ]; then printf 'nvcc: NVIDIA (R) Cuda compiler driver\\n'; exit 0; fi\n\
             if [ \"$1\" = \"--dryrun\" ]; then printf '%s\\n' '#$ _HERE_=/usr/local/cuda/bin' '{host} -c -x c++'; exit 0; fi\n\
             if [ \"$1\" = \"-M\" ]; then shift; printf 'fake.o: %s {header}\\n' \"$1\"; exit 0; fi\n\
             printf 'run\\n' >> \"{count}\"\n\
             out=\"\"; dep=\"\"\n\
             while [ $# -gt 0 ]; do\n\
               case \"$1\" in\n\
                 -o) out=\"$2\"; shift 2;;\n\
                 -o*) out=\"${{1#-o}}\"; shift;;\n\
                 -MF) dep=\"$2\"; shift 2;;\n\
                 -MF*) dep=\"${{1#-MF}}\"; shift;;\n\
                 *) shift;;\n\
               esac\n\
             done\n\
             sleep 0.05\n\
             dd if=/dev/zero of=\"$out\" bs=1 count=1 seek=11999999 2>/dev/null\n\
             if [ -n \"$dep\" ]; then printf '%s: {source} {header}\\n' \"$out\" > \"$dep\"; fi\n\
             exit 0\n",
            sh = shell.display(),
            host = host.display(),
            source = source.display(),
            header = header.display(),
            count = count.display(),
        ),
    );
    crate::test_support::settle_writes(&[&work]);

    let mut config = test_config(dir.path().join("cache"));
    config.auto_gc = false;
    config.max_size = 64 * 1024 * 1024;
    config.max_store_mb_per_compile_second = 1;
    let argv = nvcc_compile_argv(&nvcc, &work, &[]);

    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(work.join("kernel.o").metadata().unwrap().len(), 12_000_000);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\n");
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| e.result == EventResult::Skipped));
    assert!(
        events
            .iter()
            .all(|e| e.skip_reason == "admission-threshold")
    );
    assert_eq!(
        Store::open(&config).unwrap().entry_count().unwrap(),
        0,
        "skipped outputs must not be written into the store"
    );

    // With the option disabled (0), the same output is stored and then hits.
    config.max_store_mb_per_compile_second = 0;
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(run_nvcc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\nrun\n");
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events[2].result, EventResult::Miss);
    assert_eq!(events[3].result, EventResult::LocalHit);
}

#[cfg(unix)]
#[test]
fn cc_admission_skipped_when_output_exceeds_mb_per_compile_second() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let source = root.join("unit.c");
    let object = root.join("unit.o");
    let count = root.join("count");
    std::fs::write(&source, "int unit(void) { return 7; }\n").unwrap();

    let real_cc = crate::compiler::resolve_program_on_path("cc")
        .expect("the test runner requires a C compiler");
    let fake_cc = root.join("cc");
    kache_fs::testutil::write_executable(
        &fake_cc,
        format!(
            "#!/bin/sh\n\
             for arg in \"$@\"; do\n\
               case \"$arg\" in -###|--version|-E) exec '{real_cc}' \"$@\" ;; esac\n\
             done\n\
             printf 'run\\n' >> '{count}'\n\
             '{real_cc}' \"$@\"\n\
             status=$?\n\
             if [ \"$status\" -eq 0 ]; then\n\
               sleep 0.05\n\
               dd if=/dev/zero of='{object}' bs=1 count=1 seek=11999999 conv=notrunc 2>/dev/null\n\
             fi\n\
             exit \"$status\"\n",
            real_cc = real_cc.display(),
            count = count.display(),
            object = object.display(),
        ),
    );
    crate::test_support::settle_writes(&[&source, &fake_cc]);

    let mut config = test_config(root.join("cache"));
    config.deferred_discovery = false;
    config.daemon_publish = false;
    config.auto_gc = false;
    config.max_size = 64 * 1024 * 1024;
    config.max_store_mb_per_compile_second = 1;
    let argv = vec![
        fake_cc.display().to_string(),
        "-c".into(),
        source.display().to_string(),
        "-o".into(),
        object.display().to_string(),
    ];

    assert_eq!(run_cc(&config, &argv).unwrap(), 0);
    assert_eq!(object.metadata().unwrap().len(), 12_000_000);
    std::fs::remove_file(&object).unwrap();
    assert_eq!(run_cc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\n");
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| e.result == EventResult::Skipped));
    assert!(
        events
            .iter()
            .all(|e| e.skip_reason == "admission-threshold")
    );
    assert_eq!(
        Store::open(&config).unwrap().entry_count().unwrap(),
        0,
        "skipped cc outputs must not be written into the store"
    );

    // A generous limit admits the output and caches the next compile.
    config.max_store_mb_per_compile_second = 10_000;
    std::fs::remove_file(&object).unwrap();
    assert_eq!(run_cc(&config, &argv).unwrap(), 0);
    std::fs::remove_file(&object).unwrap();
    assert_eq!(run_cc(&config, &argv).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\nrun\n");
    assert_eq!(object.metadata().unwrap().len(), 12_000_000);
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events[2].result, EventResult::Miss);
    assert_eq!(events[3].result, EventResult::LocalHit);
}

#[cfg(unix)]
#[test]
fn rustc_admission_skipped_when_output_exceeds_mb_per_compile_second() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let out_dir = root.join("target/debug/deps");
    std::fs::create_dir_all(&out_dir).unwrap();
    let source = root.join("main.rs");
    std::fs::write(&source, "fn main() {}\n").unwrap();
    crate::test_support::settle_writes(&[&root]);

    let real_rustc =
        crate::compiler::resolve_program_on_path("rustc").expect("the test runner requires rustc");
    let count = root.join("count");
    let output = out_dir.join("admit_probe");
    let fake_rustc = root.join("rustc");
    kache_fs::testutil::write_executable(
        &fake_rustc,
        format!(
            "#!/bin/sh\n\
             case \" $* \" in\n\
               *\" --emit=link,dep-info \"*)\n\
                 printf 'run\\n' >> '{count}'\n\
                 '{real_rustc}' \"$@\"\n\
                 status=$?\n\
                 if [ \"$status\" -eq 0 ]; then\n\
                   sleep 0.05\n\
                   dd if=/dev/zero of='{output}' bs=1 count=1 seek=11999999 conv=notrunc 2>/dev/null\n\
                 fi\n\
                 exit \"$status\"\n\
                 ;;\n\
               *)\n\
                 exec '{real_rustc}' \"$@\"\n\
                 ;;\n\
             esac\n",
            real_rustc = real_rustc.display(),
            count = count.display(),
            output = output.display(),
        ),
    );

    let path_env = std::env::var_os("PATH").unwrap_or_default();
    let env = crate::invocation::InvocationEnv::from_parts(
        [
            ("PATH", path_env),
            ("CARGO_PRIMARY_PACKAGE", "1".into()),
            ("CARGO_PKG_NAME", "admit_probe".into()),
            ("CARGO_MANIFEST_DIR", root.as_os_str().to_owned()),
        ],
        Some(root.clone()),
        None,
        root.clone(),
    );
    let mut config = test_config(root.join("cache"));
    config.cache_executables = true;
    config.deferred_discovery = false;
    config.auto_gc = false;
    config.max_size = 64 * 1024 * 1024;
    config.max_store_mb_per_compile_second = 1;
    let argv = vec![
        fake_rustc.display().to_string(),
        "--crate-name".into(),
        "admit_probe".into(),
        "--crate-type".into(),
        "bin".into(),
        "--edition=2021".into(),
        "--emit=link,dep-info".into(),
        "--out-dir".into(),
        out_dir.display().to_string(),
        source.display().to_string(),
    ];

    assert_eq!(run_for(&config, &argv, &env).unwrap(), 0);
    assert_eq!(output.metadata().unwrap().len(), 12_000_000);
    std::fs::remove_file(&output).unwrap();
    assert_eq!(run_for(&config, &argv, &env).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\n");
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| e.result == EventResult::Skipped));
    assert!(
        events
            .iter()
            .all(|e| e.skip_reason == "admission-threshold")
    );
    assert_eq!(
        Store::open(&config).unwrap().entry_count().unwrap(),
        0,
        "skipped rustc outputs must not be written into the store"
    );

    // With the option disabled (0), the output is stored and the next build hits.
    config.max_store_mb_per_compile_second = 0;
    std::fs::remove_file(&output).unwrap();
    assert_eq!(run_for(&config, &argv, &env).unwrap(), 0);
    std::fs::remove_file(&output).unwrap();
    assert_eq!(run_for(&config, &argv, &env).unwrap(), 0);
    assert_eq!(std::fs::read_to_string(&count).unwrap(), "run\nrun\nrun\n");
    assert_eq!(output.metadata().unwrap().len(), 12_000_000);
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events[2].result, EventResult::Miss);
    assert_eq!(events[3].result, EventResult::LocalHit);
}

/// Compiling over an output that still shares a read-only cache
/// blob refuses loudly instead of failing with EACCES (or worse).
#[cfg(unix)]
#[test]
fn nvcc_legacy_blob_check_refuses_shared_inode() {
    let _lock = crate::test_support::process_state_test_lock();
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let content = b"cached object";
    let hash = blake3::hash(content).to_hex().to_string();
    create_blob(&store, &hash, content);
    let blob = store.blob_path(&hash);
    std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o444)).unwrap();

    let output = dir.path().join("kernel.o");
    std::fs::hard_link(&blob, &output).unwrap();
    drop(store);

    let nvcc = dir.path().join("nvcc");
    let argv = vec![
        nvcc.to_string_lossy().into_owned(),
        "-c".to_string(),
        "kernel.cu".to_string(),
        "-o".to_string(),
        output.to_string_lossy().into_owned(),
    ];
    let err = run_nvcc(&config, &argv).unwrap_err();
    assert!(
        format!("{err:#}").contains("read-only cache blob"),
        "unexpected error: {err:#}"
    );
    assert_eq!(
        output.metadata().unwrap().ino(),
        blob.metadata().unwrap().ino()
    );
}

/// Entry/invocation compatibility, all four combinations: the
/// object is always required; the dep-info only when requested.
#[test]
fn nvcc_cache_entry_rejection_covers_all_combinations() {
    let with_dep = |extra: &[&str]| {
        let mut argv = vec!["nvcc", "-c", "k.cu", "-o", "k.o"];
        argv.extend(extra);
        NvccCompiler::with_extra_allowlist_flags(Vec::new())
            .parse(&argv.iter().map(|a| a.to_string()).collect::<Vec<_>>())
            .unwrap()
    };
    let requested = with_dep(&["-MF", "k.d"]);
    let unrequested = with_dep(&[]);
    let object_only = entry_meta_with_files(&["k.o"]);
    let both = entry_meta_with_files(&["k.o", "k.d"]);
    let dep_only = entry_meta_with_files(&["k.d"]);
    let empty = entry_meta_with_files(&[]);

    assert!(nvcc_cache_entry_rejection_reason(&requested, &both).is_none());
    assert!(nvcc_cache_entry_rejection_reason(&unrequested, &object_only).is_none());
    assert!(nvcc_cache_entry_rejection_reason(&unrequested, &both).is_none());
    assert!(nvcc_cache_entry_rejection_reason(&requested, &object_only).is_some());
    assert!(nvcc_cache_entry_rejection_reason(&requested, &dep_only).is_some());
    assert!(nvcc_cache_entry_rejection_reason(&requested, &empty).is_some());
    assert!(nvcc_cache_entry_rejection_reason(&unrequested, &empty).is_some());
}

/// A cached entry whose blob is gone fails the restore loudly
/// (fail-closed) instead of restoring thin air.
#[cfg(unix)]
#[test]
fn nvcc_restore_fails_closed_on_missing_blob() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(work.join("inc")).unwrap();
    std::fs::write(work.join("kernel.cu"), "__global__ void k() {}\n").unwrap();
    std::fs::write(work.join("inc").join("h.h"), "#pragma once\n").unwrap();

    let count = dir.path().join("count");
    let headers = work.join("inc").join("h.h");
    let (nvcc, _host) = write_fake_nvcc_toolchain(
        dir.path(),
        &work.join("kernel.cu"),
        headers.to_str().unwrap(),
        "nvcc: NVIDIA (R) Cuda compiler driver",
        "gcc (GCC) 13.2.0",
        &count,
        None,
        None,
        0,
        0,
    );
    crate::test_support::settle_writes(&[&work]);

    let config = test_config(dir.path().join("cache"));
    let _daemon = RemoteCheckReplyDaemon::spawn(config.socket_path(), false);

    let argv = nvcc_compile_argv(&nvcc, &work, &[]);
    let (store, parsed, key) = seed_nvcc_entry(&config, &argv);
    assert_eq!(
        spool_intent_count(&config),
        0,
        "local-only compile queued an upload"
    );

    let meta = store.get(&key).unwrap().unwrap();
    for file in &meta.files {
        std::fs::remove_file(store.blob_path(&file.hash)).unwrap();
    }
    let err = restore_nvcc_from_cache(&store, &parsed, &meta).unwrap_err();
    assert!(
        format!("{err:#}").contains("evicted"),
        "unexpected error: {err:#}"
    );
}

/// The env-reading wrapper honors the same anchor rule against the
/// real working directory (kills whole-body mutants on the wrapper
/// that the `_from_cwd` tests cannot see).
#[test]
fn nvcc_depinfo_rewrite_root_uses_current_dir() {
    let _lock = crate::test_support::process_state_test_lock();
    let parsed = crate::compiler::nvcc::NvccCompiler::with_extra_allowlist_flags(Vec::new())
        .parse(&[
            "nvcc".to_string(),
            "-c".to_string(),
            "src/k.cu".to_string(),
            "-o".to_string(),
            "build/k.o".to_string(),
            "-MF".to_string(),
            "build/k.d".to_string(),
        ])
        .unwrap();
    let cwd = std::env::current_dir().unwrap();
    let anchor = nvcc_depinfo_rewrite_root(&parsed).unwrap();
    assert!(
        anchor.starts_with(&cwd),
        "anchor {anchor:?} must live under the current dir {cwd:?}"
    );
    assert_eq!(
        Some(anchor),
        nvcc_depinfo_rewrite_root_from_cwd(&parsed, &cwd)
    );
}

/// Dep-info anchors: same-tree outputs anchor on the common prefix,
/// disjoint trees fall back to the object dir, and no dep-info
/// request needs no anchor at all.
#[test]
fn nvcc_depinfo_rewrite_root_anchors() {
    let _lock = crate::test_support::process_state_test_lock();
    let parsed = crate::compiler::nvcc::NvccCompiler::with_extra_allowlist_flags(Vec::new())
        .parse(&[
            "nvcc".to_string(),
            "-c".to_string(),
            "src/k.cu".to_string(),
            "-o".to_string(),
            "build/k.o".to_string(),
            "-MF".to_string(),
            "build/k.d".to_string(),
        ])
        .unwrap();
    let cwd = Path::new("/work");
    assert_eq!(
        nvcc_depinfo_rewrite_root_from_cwd(&parsed, cwd),
        Some(PathBuf::from("/work"))
    );

    let parsed = crate::compiler::nvcc::NvccCompiler::with_extra_allowlist_flags(Vec::new())
        .parse(&[
            "nvcc".to_string(),
            "-c".to_string(),
            "src/k.cu".to_string(),
            "-o".to_string(),
            "/elsewhere/k.o".to_string(),
            "-MF".to_string(),
            "/elsewhere/k.d".to_string(),
        ])
        .unwrap();
    assert_eq!(
        nvcc_depinfo_rewrite_root_from_cwd(&parsed, cwd),
        Some(PathBuf::from("/elsewhere"))
    );

    let parsed = crate::compiler::nvcc::NvccCompiler::with_extra_allowlist_flags(Vec::new())
        .parse(&["nvcc".to_string(), "-c".to_string(), "k.cu".to_string()])
        .unwrap();
    assert_eq!(nvcc_depinfo_rewrite_root_from_cwd(&parsed, cwd), None);
}

#[test]
fn only_hidden_input_key_failures_skip_the_fallback() {
    use crate::compiler::cc::CcHiddenInput;
    for input in [
        CcHiddenInput::AssemblerFile(".incbin"),
        CcHiddenInput::WallClock,
    ] {
        assert!(cc_key_error_skips_fallback(&anyhow::Error::new(input)));
    }
    assert!(!cc_key_error_skips_fallback(&anyhow::anyhow!(
        "cc -E key probe exited 1"
    )));
}

#[test]
fn untrusted_codegen_backend_bypasses_unless_trusted_and_keyable() {
    assert_eq!(untrusted_codegen_backend(None, false), None);
    assert_eq!(untrusted_codegen_backend(None, true), None);
    assert_eq!(
        untrusted_codegen_backend(Some("/b/backend.so"), false),
        Some("/b/backend.so"),
        "an untrusted backend always bypasses"
    );
    assert_eq!(
        untrusted_codegen_backend(Some("/b/backend.so"), true),
        None,
        "a trusted backend passed as a path is cached"
    );
    assert_eq!(
        untrusted_codegen_backend(Some("backend.so"), true),
        Some("backend.so"),
        "a trusted bare file name cannot be keyed"
    );
}

#[cfg(unix)]
#[test]
fn cc_direct_passthrough_bypasses_configured_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let fake_cc = dir.path().join("cc");
    let fallback = dir.path().join("fallback");
    let compiler_marker = dir.path().join("compiler-ran");
    let fallback_marker = dir.path().join("fallback-ran");
    let output = dir.path().join("output.o");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");

    kache_fs::testutil::write_executable(
        &fake_cc,
        format!(
            "#!{}\nprintf direct > '{}'\n",
            shell.display(),
            compiler_marker.display()
        ),
    );
    kache_fs::testutil::write_executable(
        &fallback,
        format!(
            "#!{}\nprintf fallback > '{}'\n",
            shell.display(),
            fallback_marker.display()
        ),
    );

    let parsed = CcCompiler::new()
        .parse(&s(&[
            &fake_cc.to_string_lossy(),
            "-c",
            "foo.c",
            "-o",
            &output.to_string_lossy(),
        ]))
        .unwrap();
    assert!(
        !parsed.requires_compiler_output_semantics(),
        "the fallback branch must be eligible except for force_direct"
    );

    let mut config = test_config(dir.path().join("cache"));
    config.fallback = fallback.to_str().map(ToOwned::to_owned);
    let result = cc_direct_passthrough(&config, &parsed).unwrap();

    assert_eq!(result.exit_code, 0);
    assert!(!result.fallback);
    assert!(compiler_marker.exists());
    assert!(!fallback_marker.exists());
}

#[cfg(unix)]
#[test]
fn cc_direct_passthrough_refuses_legacy_cache_blob_hardlink() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let content = b"cached object";
    let hash = blake3::hash(content).to_hex().to_string();
    create_blob(&store, &hash, content);
    let blob = store.blob_path(&hash);
    std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o444)).unwrap();

    let output = dir.path().join("output.o");
    std::fs::hard_link(&blob, &output).unwrap();
    drop(store);
    let index_path = config.index_db_path();
    std::fs::remove_file(&index_path).unwrap();
    std::fs::create_dir(&index_path).unwrap();

    let marker = dir.path().join("compiler-ran");
    let fake_cc = dir.path().join("cc");
    let shell =
        crate::compiler::resolve_program_on_path("sh").expect("sh must be available on PATH");
    kache_fs::testutil::write_executable(
        &fake_cc,
        format!(
            "#!{}\nprintf ran > '{}'\n",
            shell.display(),
            marker.display()
        ),
    );

    let parsed = CcCompiler::new()
        .parse(&s(&[
            &fake_cc.to_string_lossy(),
            "-c",
            "foo.c",
            "-o",
            &output.to_string_lossy(),
        ]))
        .unwrap();
    let error = cc_direct_passthrough(&config, &parsed).unwrap_err();

    assert!(
        error
            .to_string()
            .contains("shares the read-only cache blob")
    );
    assert!(
        !marker.exists(),
        "compiler must not run over a shared blob inode"
    );
    assert!(
        index_path.is_dir(),
        "the direct-mode safety check must not open or repair the cache index"
    );
    assert_eq!(std::fs::read(&blob).unwrap(), content);
    assert_eq!(
        std::fs::metadata(&blob).unwrap().ino(),
        std::fs::metadata(&output).unwrap().ino()
    );
}

#[test]
fn local_hit_demand_reaches_event_without_remote_wait() {
    let _ = crate::demand::take();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    put_test_entry(&store, dir.path(), "local-demand-key");
    let before = jiff::Timestamp::now().as_millisecond() as u64;
    assert!(
        lookup_local_entry(&store, &[], "local-demand-key")
            .unwrap()
            .is_some()
    );
    let after = jiff::Timestamp::now().as_millisecond() as u64;
    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::LocalHit, 10)
            .compile_time_ms(20)
            .size(30)
            .keyed("local-demand-key", 0, FileHashStats::default()),
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].schema, 32);
    let demands = &events[0].demands;
    assert_eq!(demands.len(), 1);
    assert_eq!(demands[0].cache_key, "local-demand-key");
    assert!((before..=after).contains(&demands[0].first_demand_at_ms));
    assert_eq!(demands[0].remote_wait_ms, 0);
    assert!(crate::demand::take().is_empty());
}

/// Store stats and hash stats should be carried into the event JSONL entry
/// because reports rely on these schema-9 fields.
#[test]
fn log_event_with_store_stats_persists_timing_hash_and_store_fields() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store_put = StorePutResult {
        output_blobs: 3,
        duplicate_blobs: 1,
        new_blobs: 2,
        ..Default::default()
    };
    let hash_stats = FileHashStats {
        cache_hits: 4,
        cache_misses: 5,
        bytes_hashed: 6,
    };

    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::Miss, 10)
            .compile_time_ms(20)
            .size(30)
            .keyed("cache-key", 40, hash_stats)
            .lookup_ms(50)
            .restore_ms(60)
            .store_ms(70)
            .store_put(store_put),
    );

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.root, "/repo");
    assert_eq!(event.crate_name, "foo");
    assert_eq!(event.result, EventResult::Miss);
    assert_eq!(event.elapsed_ms, 10);
    assert_eq!(event.compile_time_ms, 20);
    assert_eq!(event.size, 30);
    assert_eq!(event.cache_key, "cache-key");
    assert_eq!(event.schema, 32);
    assert_eq!(event.key_ms, 40);
    assert_eq!(event.key_hash_hits, 4);
    assert_eq!(event.key_hash_misses, 5);
    assert_eq!(event.key_hash_bytes, 6);
    assert_eq!(event.lookup_ms, 50);
    assert_eq!(event.restore_ms, 60);
    assert_eq!(event.store_ms, 70);
    assert_eq!(event.store_output_blobs, 3);
    assert_eq!(event.store_duplicate_blobs, 1);
    assert_eq!(event.store_new_blobs, 2);
    assert!(
        event.store_error.is_empty(),
        "a successful store records no failure reason"
    );
    assert!(
        event.verify_compare.is_empty(),
        "verify off must not invent a verify_compare class"
    );
}

/// Schema 17: the phases measured outside the wrapper's own timers reach
/// the event through the process-global accumulators. The counters only
/// grow and other tests in this binary add real milliseconds to them, so
/// each field is fed a magnitude ten times the last: a lower bound and a
/// band catch a zeroed field and a swapped one, whatever ran before.
/// An event carries the record its invocation's keys left. The extern maps
/// and unit id need `explain_miss`; the group digests do not.
#[test]
fn an_event_carries_its_invocations_key_record() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.explain_miss = true;
    let map = |name: &str, value: &str| {
        std::collections::BTreeMap::from([(name.to_string(), value.to_string())])
    };
    let log = |config: &Config, key_record: KeyEventRecord| {
        log_event(
            config,
            EventInputs::new("/repo", "foo", EventResult::Passthrough, 1).key_record(key_record),
        )
    };
    let tainted = std::collections::BTreeMap::from([("args".to_string(), vec!["cwd".to_string()])]);
    let key = crate::cache_key::KeyOutputs {
        fields: Some(map("args", "aaaa")),
        path_tainted_fields: tainted.clone(),
        env_deps: Some(map("MODE", "eeee")),
        externs: Some(map("dep", "dddd")),
        extern_units: Some(map("dep", "uuuu")),
        unit_id: Some("self".to_string()),
        unit_metadata: Some("meta".to_string()),
        ..Default::default()
    };
    let mut record = KeyEventRecord::default();
    record.absorb(&key);
    log(&config, record.clone());
    log(&config, KeyEventRecord::default());
    // A key that stopped before its digests replaces the extern record
    // but keeps the earlier digests.
    record.absorb(&crate::cache_key::KeyOutputs::default());
    log(&config, record);
    config.explain_miss = false;
    let mut record = KeyEventRecord::default();
    record.absorb(&key);
    log(&config, record);

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(events[0].key_env_deps, Some(map("MODE", "eeee")));
    assert_eq!(events[1].key_env_deps, None);
    assert_eq!(events[2].key_env_deps, Some(map("MODE", "eeee")));
    assert_eq!(events[3].key_env_deps, None);
    // Recorded with the group digests, `explain_miss` or not.
    assert_eq!(events[0].path_tainted_fields, tainted);
    assert!(events[1].path_tainted_fields.is_empty());
    assert_eq!(events[2].path_tainted_fields, tainted);
    assert_eq!(events[3].path_tainted_fields, tainted);
    assert_eq!(events[0].key_fields, map("args", "aaaa"));
    assert!(events[0].key_externs_recorded);
    assert_eq!(events[0].key_externs, map("dep", "dddd"));
    assert_eq!(events[0].extern_units, map("dep", "uuuu"));
    assert_eq!(events[0].unit_id, "self");
    assert_eq!(events[0].unit_metadata, "meta");
    assert!(events[1].key_fields.is_empty(), "no key, no record");
    assert!(!events[1].key_externs_recorded);
    assert_eq!(events[2].key_fields, map("args", "aaaa"));
    assert!(!events[2].key_externs_recorded);
    assert_eq!(events[3].key_fields, map("args", "aaaa"));
    assert!(!events[3].key_externs_recorded);
    assert!(events[3].unit_id.is_empty());
    assert!(events[3].unit_metadata.is_empty());
}

#[test]
fn log_event_records_the_wrapper_phase_accumulators() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));

    const STARTUP_MS: u64 = 5_000;
    const DEP_INFO_MS: u64 = 50_000;
    const FLIGHT_MS: u64 = 500_000;
    const PERMIT_MS: u64 = 5_000_000;
    let before = [
        crate::opcounts::startup_ms(),
        crate::opcounts::dep_info_ms(),
        crate::opcounts::flight_wait_ms(),
        crate::opcounts::permit_wait_ms(),
    ];
    let runs_before = crate::opcounts::dep_info_runs();
    crate::opcounts::record_startup(std::time::Duration::from_millis(STARTUP_MS));
    crate::opcounts::record_dep_info_run(std::time::Duration::from_millis(DEP_INFO_MS));
    crate::opcounts::record_flight_wait(std::time::Duration::from_millis(FLIGHT_MS));
    crate::opcounts::record_permit_wait(std::time::Duration::from_millis(PERMIT_MS));

    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::Miss, 100)
            .compile_time_ms(20)
            .size(30)
            .keyed("cache-key", 40, FileHashStats::default())
            .lookup_ms(50)
            .store_ms(60),
    );

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    let event = &events[0];
    assert_eq!(event.schema, 32);
    // Whatever other tests add is real time, far under the next band.
    for (name, value, floor, fed) in [
        ("startup_ms", event.startup_ms, before[0], STARTUP_MS),
        ("dep_info_ms", event.dep_info_ms, before[1], DEP_INFO_MS),
        ("flight_wait_ms", event.flight_wait_ms, before[2], FLIGHT_MS),
        ("permit_wait_ms", event.permit_wait_ms, before[3], PERMIT_MS),
    ] {
        assert!(value >= floor + fed, "{name} = {value}, fed {fed}");
        assert!(
            value < floor + fed * 10,
            "{name} = {value} carries another field's magnitude"
        );
    }
    assert!(event.dep_info_runs > runs_before);
    assert_eq!(event.wait_ms(), event.flight_wait_ms + event.permit_wait_ms);
}

/// With a pinned process start the wrapper clock is anchored there and
/// the time already spent is recorded as startup.
#[test]
fn wrapper_entry_anchors_at_the_pinned_process_start() {
    crate::opcounts::mark_process_start();
    let pinned = crate::opcounts::process_start().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let before = crate::opcounts::startup_ms();
    let start = wrapper_entry();
    assert_eq!(start, pinned, "elapsed_ms must span from process start");
    assert!(
        crate::opcounts::startup_ms() >= before + 5,
        "the time before wrapper entry must be recorded as startup"
    );
}

#[test]
fn store_error_for_event_keeps_the_chain_but_bounds_the_shape() {
    // The whole anyhow chain, not just the outermost context — that is the
    // half that names the cause.
    let err =
        anyhow::anyhow!("Permission denied (os error 13)").context("creating blob shard directory");
    assert_eq!(
        store_error_for_event(&err),
        "creating blob shard directory: Permission denied (os error 13)"
    );

    // A newline would break the report row this string is printed inside.
    let multiline = anyhow::anyhow!("line one\nline two\r\tline three\x1b[31m\x07\u{0085}");
    let flattened = store_error_for_event(&multiline);
    assert!(!flattened.contains('\n') && !flattened.contains('\r'));
    assert_eq!(flattened, "line one line two  line three [31m  ");

    // And it cannot grow without bound: this reason is persisted on every
    // failing compile.
    let huge = anyhow::anyhow!("x".repeat(5000));
    let capped = store_error_for_event(&huge);
    assert!(capped.ends_with("… [truncated]"));
    assert_eq!(
        capped.chars().count(),
        2048 + "… [truncated]".chars().count()
    );

    // The boundary is measured in Unicode characters, without splitting UTF-8.
    let boundary = "🦀".repeat(2048);
    assert_eq!(
        store_error_for_event(&anyhow::anyhow!(boundary.clone())),
        boundary
    );
    assert_eq!(
        store_error_for_event(&anyhow::anyhow!(format!("{boundary}x"))),
        format!("{boundary}… [truncated]")
    );
}

/// A failed `Store::put` stays a `Miss` (the compiler ran) but carries the
/// reason, so the report can tell a cold miss from one that repeats forever
/// (kunobi-ninja/kache#629).
#[test]
fn log_event_with_store_outcome_persists_the_store_failure_reason() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));

    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::Miss, 10)
            .compile_time_ms(20)
            .size(30)
            .keyed("cache-key", 0, FileHashStats::default())
            .store_error("refusing to cache zero-byte artifact: libfoo.rlib".to_string()),
    );

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    let event = &events[0];
    assert_eq!(
        event.result,
        EventResult::Miss,
        "the compiler ran, so it stays a miss and stays in the hit-rate denominator"
    );
    assert_eq!(
        event.store_error,
        "refusing to cache zero-byte artifact: libfoo.rlib"
    );
    assert!(
        event.verify_compare.is_empty(),
        "a store-failure miss must not invent a verify_compare class"
    );
}

#[test]
fn log_event_persists_same_key_lookup_rejection() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));

    log_event(
        &config,
        EventInputs::new("/repo", "foo.c", EventResult::Miss, 10)
            .compile_time_ms(20)
            .size(30)
            .keyed("same-key", 0, FileHashStats::default())
            .lookup_ms(1)
            .store_ms(2)
            .store_put(StorePutResult {
                output_blobs: 2,
                duplicate_blobs: 0,
                new_blobs: 2,
                ..Default::default()
            })
            .lookup_rejection(
                "matching entry lacks dep-info required by this invocation".to_string(),
            ),
    );

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    let event = &events[0];
    assert_eq!(event.result, EventResult::Miss);
    assert_eq!(event.cache_key, "same-key");
    assert_eq!(event.schema, 32);
    assert_eq!(
        event.lookup_rejection,
        "matching entry lacks dep-info required by this invocation"
    );
    assert!(event.store_error.is_empty());
    assert!(
        event.verify_compare.is_empty(),
        "lookup rejection must not invent a verify_compare class"
    );
}

#[test]
fn daemon_publications_are_counted_only_for_the_request_that_stored_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let daemon = std::sync::Arc::new(crate::daemon::Daemon::new(config.clone()));
    let env = crate::invocation::InvocationEnv::from_parts(
        Vec::<(OsString, OsString)>::new(),
        Some(dir.path().to_owned()),
        None,
        dir.path().to_owned(),
    );
    let stored = StorePutResult {
        output_blobs: 1,
        duplicate_blobs: 0,
        new_blobs: 1,
        ..Default::default()
    };
    let write = |result, put| {
        log_event(
            &config,
            EventInputs::new("/repo", "foo.c", result, 1).store_put(put),
        );
    };
    let _standalone = InvocationWrapperScope::enter_for(&env, None);
    write(EventResult::Miss, stored);
    {
        let _delegated = InvocationWrapperScope::enter_for(&env, Some(daemon));
        write(EventResult::Miss, stored);
        write(EventResult::LocalHit, StorePutResult::default());
        write(EventResult::Miss, StorePutResult::default());
    }
    write(EventResult::Miss, stored);
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(
        events
            .iter()
            .map(|event| event.store_handed_off)
            .collect::<Vec<_>>(),
        [false, true, false, false, false]
    );
    assert!(events.iter().all(|event| event.daemon_store_ms == 0));
}

#[test]
fn store_events_carry_the_store_parts_and_the_time_around_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let ms = std::time::Duration::from_millis;
    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::Miss, 200)
            .store_ms(90)
            .store_put(StorePutResult {
                output_blobs: 1,
                new_blobs: 1,
                stage: ms(11),
                hash: ms(12),
                publish: ms(13),
                index: ms(14),
                lock_wait: ms(15),
                durability: ms(16),
                ..Default::default()
            })
            .store_prepare_ms(7)
            .debug_bundle_ms(8)
            .post_store_ms(9),
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    let event = &events[0];
    assert_eq!(event.schema, 32);
    assert_eq!(
        [
            event.store_prepare_ms,
            event.debug_bundle_ms,
            event.store_stage_ms,
            event.store_hash_ms,
            event.store_publish_ms,
            event.store_index_ms,
            event.store_lock_wait_ms,
            event.store_durability_ms,
            event.post_store_ms,
        ],
        [7, 8, 11, 12, 13, 14, 15, 16, 9]
    );
}

/// `verify_compare` (schema 16) is read from the hit-qualification stash.
/// Empty when verify did not run; the class string when it did.
#[test]
fn log_event_persists_verify_compare_class_on_hit() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));

    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::LocalHit, 1)
            .compile_time_ms(20)
            .size(30)
            .keyed("hit-key", 0, FileHashStats::default()),
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events[0].schema, 32);
    assert_eq!(events[0].result, EventResult::LocalHit);
    assert!(
        events[0].verify_compare.is_empty(),
        "no qualification run must leave verify_compare empty"
    );

    crate::verify_compare::record_report("content: libfoo.rlib (byte mismatch)".to_string());
    log_event(
        &config,
        EventInputs::new("/repo", "foo", EventResult::LocalHit, 2)
            .compile_time_ms(20)
            .size(30)
            .keyed("hit-key", 0, FileHashStats::default())
            .restore_ms(1),
    );
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].schema, 32);
    assert_eq!(
        events[1].verify_compare,
        "content: libfoo.rlib (byte mismatch)"
    );
}

/// Passthrough events intentionally omit cache timings but preserve the
/// structured reason, fallback marker, and compiler exit code.
#[test]
fn log_passthrough_event_persists_reason_fallback_and_exit_code() {
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let attempt = crate::fallback::Attempt {
        wrapper: "fallback-wrapper".to_string(),
        outcome: crate::fallback::Outcome::Failed,
        exit_code: Some(42),
        detail: "fallback detail".to_string(),
    };
    let output = PassthroughOutput {
        exit_code: 42,
        fallback: true,
        fallback_attempt: Some(attempt.clone()),
    };

    log_event(
        &config,
        EventInputs::passthrough(
            "/repo",
            "foo",
            17,
            "unsupported|cc link mode — not yet".to_string(),
            &output,
        ),
    );

    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    let event = &events[0];
    assert_eq!(event.result, EventResult::Passthrough);
    assert_eq!(event.elapsed_ms, 17);
    assert_eq!(
        event.passthrough_reason,
        "unsupported|cc link mode — not yet"
    );
    assert!(event.fallback);
    assert_eq!(event.fallback_attempt, Some(attempt));
    assert_eq!(event.exit_code, Some(42));
    assert_eq!(event.cache_key, "");
    assert!(
        event.verify_compare.is_empty(),
        "passthrough must not invent a verify_compare class"
    );
}

/// The emit gate must reject a missing requested output kind, while
/// accepting supersets and ignoring kinds kache cannot classify.
#[test]
fn missing_requested_emit_detects_only_gated_absent_outputs() {
    let mut args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--emit",
        "metadata,link,llvm-ir,llvm-bc",
    ]);
    let artifacts = ArtifactSet::from_output_files(
        vec![
            (PathBuf::from("libfoo.rlib"), "libfoo.rlib".to_string()),
            (PathBuf::from("libfoo.rmeta"), "libfoo.rmeta".to_string()),
            (PathBuf::from("foo.ll"), "foo.ll".to_string()),
        ],
        classify_by_filename,
    );

    assert_eq!(
        missing_requested_emit(&args, &artifacts),
        Some("llvm-bc".to_string())
    );

    args.emit = vec![
        "metadata".to_string(),
        "link".to_string(),
        "debug-info".to_string(),
    ];
    assert_eq!(missing_requested_emit(&args, &artifacts), None);
}

fn names(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| item.to_string()).collect()
}

#[test]
fn unaudited_bundled_member_finds_only_uncovered_archive_members() {
    const OWN: Option<&str> = Some("mylib-0123");
    let rustc_own = [
        "/",
        "//",
        "/SYM64/",
        "__.SYMDEF SORTED",
        "lib.rmeta",
        "lib.rmeta-link",
        "mylib-0123.mylib.a1b2-cgu.0.rcgu.o",
        "mylib-0123.mylib.a1b2-cgu.0.rcgu.dwo",
        "mylib-0123.mylib.a1b2-cgu.0.rcgu.asm.o",
    ];
    let mut candidates = names(&rustc_own);
    candidates.extend(names(&["util.o", "libfoo.a"]));
    assert_eq!(
        unaudited_bundled_member(&names(&rustc_own), &[], &candidates, OWN),
        None,
        "rustc's own members are never foreign"
    );

    let with = |extra: &[&str]| {
        let mut members = names(&rustc_own);
        members.extend(names(extra));
        members
    };
    assert_eq!(
        unaudited_bundled_member(&with(&["util.o"]), &names(&["util.o"]), &candidates, OWN),
        None,
        "a keyed archive covers its member"
    );
    assert_eq!(
        unaudited_bundled_member(&with(&["libfoo.a"]), &[], &candidates, OWN),
        Some("libfoo.a".to_string()),
        "a packed +whole-archive library matches its file name"
    );
    assert_eq!(
        unaudited_bundled_member(
            &with(&["util.o", "util.o"]),
            &names(&["util.o"]),
            &candidates,
            OWN
        ),
        Some("util.o".to_string()),
        "one keyed name covers one member"
    );
    assert_eq!(
        unaudited_bundled_member(&with(&["other.o"]), &[], &candidates, OWN),
        None,
        "a member no candidate holds came from elsewhere"
    );
}

/// A Rust staticlib's objects are named like rustc's own codegen units. Only
/// the unit's output stem tells them apart.
#[test]
fn a_bundled_rust_staticlibs_codegen_units_are_not_the_units_own() {
    let own = "mylib-0123.mylib.a1b2-cgu.0.rcgu.o";
    assert!(is_rustc_rlib_member(own, Some("mylib-0123")));
    assert!(is_rustc_rlib_member(own, None));
    for foreign in [
        "native-4567.native.c3d4-cgu.0.rcgu.o",
        "native-4567.native.c3d4-cgu.0.rcgu.dwo",
        "native-4567.native.c3d4-cgu.0.rcgu.asm.o",
        "mylib-01234.native.c3d4-cgu.0.rcgu.o",
    ] {
        assert!(
            !is_rustc_rlib_member(foreign, Some("mylib-0123")),
            "{foreign}"
        );
    }
    assert!(is_rustc_rlib_member("lib.rmeta", Some("mylib-0123")));
}

/// A GNU `ar` archive of short-named members, each holding `data` (of
/// even length, so no member needs padding).
fn ar_archive_of(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut bytes = b"!<arch>\n".to_vec();
    for (member, data) in members {
        assert_eq!(data.len() % 2, 0);
        let name = format!("{member}/");
        bytes.extend_from_slice(
            format!(
                "{name:<16}{:<12}{:<6}{:<6}{:<8}{:<10}`\n",
                0,
                0,
                0,
                644,
                data.len()
            )
            .as_bytes(),
        );
        bytes.extend_from_slice(data);
    }
    bytes
}

/// [`ar_archive_of`] with two bytes in each member.
fn ar_archive(members: &[&str]) -> Vec<u8> {
    let members: Vec<(&str, &[u8])> = members.iter().map(|name| (*name, &b"xx"[..])).collect();
    ar_archive_of(&members)
}

fn keyed_native(
    archives: Vec<PathBuf>,
    bundled: Vec<(PathBuf, bool)>,
    dirs: Vec<PathBuf>,
) -> crate::cache_key::KeyedNativeArchives {
    crate::cache_key::KeyedNativeArchives {
        archives,
        bundled: bundled
            .into_iter()
            .map(|(path, packed)| crate::cache_key::BundledArchive { path, packed })
            .collect(),
        dirs,
    }
}

/// An `ArtifactSet` holding one rlib with these members.
fn rlib_artifacts(dir: &Path, members: &[(&str, &[u8])]) -> ArtifactSet {
    let rlib = dir.join("libmylib.rlib");
    std::fs::write(&rlib, ar_archive_of(members)).unwrap();
    ArtifactSet::from_output_files(
        vec![(rlib, "libmylib.rlib".to_string())],
        classify_by_filename,
    )
}

/// An rlib that carries a member of an unkeyed archive in its `-L` dir is
/// refused; the same rlib with that archive keyed, a unit that is no rlib,
/// and an rlib with no native dir are not audited.
#[test]
fn unaudited_native_bundle_reads_the_rlib_and_its_native_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let archive = out.join("libbundled.a");
    std::fs::write(&archive, ar_archive(&["value.o"])).unwrap();
    std::fs::write(out.join("libother.a"), ar_archive(&["other.o"])).unwrap();
    let artifacts = rlib_artifacts(dir.path(), &[("lib.rmeta", b"xx"), ("value.o", b"xx")]);
    let lib = rustc_args(&["rustc", "src/lib.rs", "--crate-type", "lib"]);

    let unkeyed = keyed_native(vec![], vec![], vec![out.clone()]);
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &unkeyed).unwrap(),
        Some("value.o".to_string())
    );
    let keyed = keyed_native(
        vec![archive.clone()],
        vec![(archive.clone(), false)],
        vec![out.clone()],
    );
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &keyed).unwrap(),
        None
    );
    let bin = rustc_args(&["rustc", "src/main.rs", "--crate-type", "bin"]);
    assert_eq!(
        unaudited_native_bundle(&bin, &artifacts, &unkeyed).unwrap(),
        None
    );
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &keyed_native(vec![], vec![], vec![])).unwrap(),
        None
    );
    assert_eq!(
        unaudited_native_bundle(&lib, &ArtifactSet::default(), &unkeyed).unwrap(),
        None,
        "no rlib output, nothing to audit"
    );

    // glibc ships `libm.a` as a linker script; rustc cannot bundle it.
    std::fs::write(out.join("libm.a"), b"/* GNU ld script */\nGROUP ( x )\n").unwrap();
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &unkeyed).unwrap(),
        Some("value.o".to_string()),
        "a file that is no archive is no candidate"
    );

    std::fs::write(out.join("libthin.a"), b"!<thin>\n").unwrap();
    assert!(
        unaudited_native_bundle(&lib, &artifacts, &unkeyed).is_err(),
        "a candidate that cannot be read refuses the store"
    );
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &keyed).unwrap(),
        None,
        "candidates are read only for an uncovered member"
    );
}

/// Two archives the audit once missed: a `+verbatim` library with a name of
/// its own, and a Rust staticlib, whose objects look like rustc's.
#[test]
fn bundle_audit_sees_verbatim_names_and_rust_staticlibs() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let args = rustc_args(&[
        "rustc",
        "--crate-name=m",
        "src/lib.rs",
        "--crate-type=lib",
        "-Cextra-filename=-1",
    ]);
    // `ar_archive` writes member names of at most 15 bytes.
    for (file, member) in [("value.blob", "value.o"), ("libr.a", "r-9.0.rcgu.o")] {
        let archive = out.join(file);
        std::fs::write(&archive, ar_archive(&[member])).unwrap();
        let artifacts = rlib_artifacts(
            dir.path(),
            &[
                ("lib.rmeta", b"xx"),
                ("m-1.0.rcgu.o", b"xx"),
                (member, b"xx"),
            ],
        );
        let unkeyed = keyed_native(vec![], vec![], vec![out.clone()]);
        assert_eq!(
            unaudited_native_bundle(&args, &artifacts, &unkeyed).unwrap(),
            Some(member.to_string()),
            "{file}"
        );
        let keyed = keyed_native(
            vec![archive.clone()],
            vec![(archive.clone(), false)],
            vec![out.clone()],
        );
        assert_eq!(
            unaudited_native_bundle(&args, &artifacts, &keyed).unwrap(),
            None,
            "{file}"
        );
        // The scan hashed it with no `-l` naming it.
        let scanned = keyed_native(vec![archive.clone()], vec![], vec![out.clone()]);
        assert_eq!(
            unaudited_native_bundle(&args, &artifacts, &scanned).unwrap(),
            None,
            "{file}"
        );
        std::fs::remove_file(&archive).unwrap();
    }
}

/// A keyed archive accounts only for the members the rlib takes from it.
/// A packed `+whole-archive` library is one member under its file name,
/// so its own members must not cover an unkeyed archive's same-named one.
#[test]
fn bundle_audit_credits_only_what_the_rlib_carries() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let foo = out.join("libfoo.a");
    std::fs::write(&foo, ar_archive(&["util.o"])).unwrap();
    std::fs::write(out.join("libbar.a"), ar_archive(&["util.o"])).unwrap();
    let lib = rustc_args(&["rustc", "src/lib.rs", "--crate-type", "lib"]);
    let audit = |members: &[(&str, &[u8])], bundled: Vec<(PathBuf, bool)>| {
        let artifacts = rlib_artifacts(dir.path(), members);
        let native = keyed_native(vec![foo.clone()], bundled, vec![out.clone()]);
        unaudited_native_bundle(&lib, &artifacts, &native).unwrap()
    };

    let packed = [
        ("lib.rmeta", &b"xx"[..]),
        ("libfoo.a", b"xx"),
        ("util.o", b"xx"),
    ];
    assert_eq!(
        audit(&packed, vec![(foo.clone(), true)]),
        Some("util.o".to_string()),
        "bar's util.o beside a packed foo"
    );
    assert_eq!(
        audit(&packed, vec![]),
        Some("util.o".to_string()),
        "a keyed archive the rlib does not bundle covers nothing"
    );
    let unpacked = [("lib.rmeta", &b"xx"[..]), ("util.o", b"xx")];
    assert_eq!(audit(&unpacked, vec![(foo.clone(), false)]), None);

    assert_eq!(
        bundle_credits(&keyed_native(vec![], vec![(foo.clone(), true)], vec![]).bundled).unwrap(),
        ["libfoo.a"]
    );
    assert_eq!(
        bundle_credits(&keyed_native(vec![], vec![(foo.clone(), false)], vec![]).bundled).unwrap(),
        ["util.o"]
    );
}

#[test]
fn bundle_audit_deduplicates_resolved_archives() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let foo = out.join("libfoo.a");
    let bar = out.join("libbar.a");
    std::fs::write(&foo, ar_archive(&["util.o"])).unwrap();
    std::fs::write(&bar, ar_archive(&["util.o"])).unwrap();
    let alias = out.join("../out/libfoo.a");
    let lib = rustc_args(&["rustc", "src/lib.rs", "--crate-type", "lib"]);
    let artifacts = rlib_artifacts(
        dir.path(),
        &[("lib.rmeta", b"xx"), ("util.o", b"xx"), ("util.o", b"xx")],
    );
    for duplicate in [foo.clone(), alias] {
        let native = keyed_native(
            vec![foo.clone()],
            vec![(foo.clone(), false), (duplicate, false)],
            vec![out.clone()],
        );
        assert_eq!(bundle_credits(&native.bundled).unwrap(), ["util.o"]);
        assert_eq!(
            unaudited_native_bundle(&lib, &artifacts, &native).unwrap(),
            Some("util.o".to_string()),
            "one archive cannot cover another archive's same-named member"
        );
    }
    let distinct = keyed_native(
        vec![foo.clone(), bar.clone()],
        vec![(foo.clone(), false), (bar, false)],
        vec![out],
    );
    assert_eq!(
        bundle_credits(&distinct.bundled).unwrap(),
        ["util.o", "util.o"]
    );
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &distinct).unwrap(),
        None
    );
    let packed = keyed_native(vec![], vec![(foo.clone(), true), (foo, true)], vec![]);
    assert_eq!(bundle_credits(&packed.bundled).unwrap(), ["libfoo.a"]);
}

/// rustc writes `raw-dylib` imports into the rlib as import-library
/// members named after the DLL; an import library in the `-L` dirs holds
/// members of the same names, and neither is a bundled archive.
#[test]
fn bundle_audit_leaves_raw_dylib_import_members_alone() {
    const STUB: &[u8] = b"\0\0\xff\xff\x64\x86stub";
    let member = |name: &str, short_import| crate::native_archive::ArchiveMember {
        name: name.to_string(),
        short_import,
    };
    assert_eq!(
        without_import_members(&[
            member("lib.rmeta", false),
            member("kernel32.dll", true),
            member("kernel32.dll", false),
            member("util.o", false),
        ]),
        ["lib.rmeta", "util.o"]
    );

    let dir = tempfile::tempdir().unwrap();
    let lib_dir = dir.path().join("lib");
    std::fs::create_dir_all(&lib_dir).unwrap();
    std::fs::write(
        lib_dir.join("windows.0.53.0.lib"),
        ar_archive_of(&[("kernel32.dll", STUB), ("kernel32.dll", b"desc")]),
    )
    .unwrap();
    let artifacts = rlib_artifacts(
        dir.path(),
        &[
            ("lib.rmeta", b"xx"),
            ("kernel32.dll", STUB),
            ("kernel32.dll", b"desc"),
        ],
    );
    let lib = rustc_args(&["rustc", "src/lib.rs", "--crate-type", "lib"]);
    let native = keyed_native(vec![], vec![], vec![lib_dir]);
    assert_eq!(
        unaudited_native_bundle(&lib, &artifacts, &native).unwrap(),
        None
    );
}

/// An entry whose recorded emit set is narrower than the invocation is
/// evicted and reported as a restore miss instead of serving a partial hit.
/// kunobi-ninja/kache#330: a cached `.d` whose expanded paths do not
/// resolve for THIS consumer poisons cargo's freshness check into a
/// permanent recompile loop (the recompile restores the same broken
/// `.d`). The restore gate must evict the entry and miss so the
/// recompile stores a portable one.
#[test]
fn restore_evicts_entry_whose_depinfo_references_missing_paths() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let out_dir = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(&out_dir).unwrap();
    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type=lib",
        "--emit",
        "dep-info,link",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);

    // A real source the .d also lists, so only the donor-absolute path
    // is missing — the exact field-report shape.
    let real_src = dir.path().join("lib.rs");
    std::fs::write(&real_src, "pub fn f() {}\n").unwrap();
    let dep_content = format!(
        "{}/foo.rlib: {} /donor/project/target/debug/build/gen-8a22/out/generated.rs\n",
        out_dir.display(),
        real_src.display(),
    );
    let dep_hash = blake3::hash(dep_content.as_bytes()).to_hex().to_string();
    let rlib_hash = blake3::hash(b"rlib bytes").to_hex().to_string();
    create_blob(&store, &dep_hash, dep_content.as_bytes());
    create_blob(&store, &rlib_hash, b"rlib bytes");

    let mut dep_file = cached_file("foo.d", &dep_hash);
    dep_file.size = dep_content.len() as u64;
    let mut rlib_file = cached_file("libfoo.rlib", &rlib_hash);
    rlib_file.size = "rlib bytes".len() as u64;
    let meta = entry_meta(
        "poisoned-key",
        vec![dep_file, rlib_file],
        &["dep-info", "link"],
    );
    let entry_dir = store.entry_dir(&meta.cache_key);
    std::fs::create_dir_all(&entry_dir).unwrap();
    std::fs::write(
        entry_dir.join("meta.json"),
        serde_json::to_string(&meta).unwrap(),
    )
    .unwrap();
    store.insert_entry_row_for_test("poisoned-key");

    let err = restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("does not resolve here"),
        "unexpected error: {err}"
    );
    assert!(
        !store.entry_dir(&meta.cache_key).join("meta.json").exists(),
        "the poisoned entry must be evicted so the recompile stores a portable one"
    );
    assert!(
        !out_dir.join("foo.d").exists(),
        "nothing may be materialized before the gate"
    );
}

#[test]
fn concurrent_rustc_restores_validate_relative_depinfo_in_each_client_directory() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let dep = b"out/libfoo.rlib: src/lib.rs\n";
    let library = b"rlib bytes";
    let dep_hash = blake3::hash(dep).to_hex().to_string();
    let lib_hash = blake3::hash(library).to_hex().to_string();
    let store = Store::open(&config).unwrap();
    create_blob(&store, &dep_hash, dep);
    create_blob(&store, &lib_hash, library);
    std::thread::scope(|threads| {
        for name in ["left", "right"] {
            let root = dir.path().join(name);
            std::fs::create_dir_all(root.join("src")).unwrap();
            std::fs::write(root.join("src/lib.rs"), "pub fn foo() {}\n").unwrap();
            let config = config.clone();
            let dep_hash = dep_hash.clone();
            let lib_hash = lib_hash.clone();
            threads.spawn(move || {
                let env = crate::invocation::InvocationEnv::from_parts(
                    std::iter::empty::<(String, String)>(),
                    Some(root.clone()),
                    None,
                    root.clone(),
                );
                let args = RustcArgs::parse_for(
                    &s(&[
                        "rustc",
                        "src/lib.rs",
                        "--crate-name",
                        "foo",
                        "--crate-type",
                        "lib",
                        "--emit",
                        "dep-info,link",
                        "--out-dir",
                        "out",
                    ]),
                    &env,
                )
                .unwrap();
                let meta = entry_meta(
                    "rustc-client-path",
                    vec![
                        cached_file("foo.d", &dep_hash),
                        cached_file("libfoo.rlib", &lib_hash),
                    ],
                    &["dep-info", "link"],
                );
                restore_from_cache(
                    &config,
                    &RustcCompiler::new(),
                    &Store::open(&config).unwrap(),
                    &args,
                    &meta,
                    None,
                )
                .unwrap();
                assert!(root.join("out/foo.d").is_file());
                assert_eq!(
                    std::fs::read(root.join("out/libfoo.rlib")).unwrap(),
                    library
                );
            });
        }
    });
}

#[test]
fn restore_evicts_incomplete_extra_inputs_depinfo_entries() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::create_dir_all(project.join("data")).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    std::fs::write(
        project.join("kache.toml"),
        "extra_inputs = [\"data/**/*.txt\"]\n",
    )
    .unwrap();
    std::fs::write(project.join("data/value.txt"), "v1").unwrap();

    let out_dir = dir.path().join("target/debug/deps");
    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);
    let snapshot = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        args.source_file.as_deref(),
        "foo",
        args.is_primary,
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap()
    .unwrap();

    let malformed = "not rustc dep-info\n";
    let dep_hash = blake3::hash(malformed.as_bytes()).to_hex().to_string();
    create_blob(&store, &dep_hash, malformed.as_bytes());
    let mut dep_file = cached_file("foo.d", &dep_hash);
    dep_file.size = malformed.len() as u64;
    let meta = entry_meta("malformed-extra-key", vec![dep_file], &["dep-info"]);
    let entry_dir = store.entry_dir(&meta.cache_key);
    std::fs::create_dir_all(&entry_dir).unwrap();
    std::fs::write(
        entry_dir.join("meta.json"),
        serde_json::to_string(&meta).unwrap(),
    )
    .unwrap();
    store.insert_entry_row_for_test(&meta.cache_key);

    let error = restore_from_cache(
        &config,
        &RustcCompiler::new(),
        &store,
        &args,
        &meta,
        Some(&snapshot),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("cannot be completed safely"),
        "{error:#}"
    );
    assert!(
        !entry_dir.join("meta.json").exists(),
        "malformed cached dep-info must be evicted before hit publication"
    );
    assert!(!out_dir.join("foo.d").exists());

    // A pre-emit-gate entry has no `emit_kinds`, so the generic coverage
    // check intentionally accepts it. Active extra inputs must still
    // require a concrete dep-info artifact before publishing a hit.
    let rlib_bytes = b"legacy rlib";
    let rlib_hash = blake3::hash(rlib_bytes).to_hex().to_string();
    create_blob(&store, &rlib_hash, rlib_bytes);
    let mut rlib_file = cached_file("libfoo.rlib", &rlib_hash);
    rlib_file.size = rlib_bytes.len() as u64;
    let legacy_meta = entry_meta("legacy-no-depinfo-key", vec![rlib_file], &[]);
    let legacy_entry_dir = store.entry_dir(&legacy_meta.cache_key);
    std::fs::create_dir_all(&legacy_entry_dir).unwrap();
    std::fs::write(
        legacy_entry_dir.join("meta.json"),
        serde_json::to_string(&legacy_meta).unwrap(),
    )
    .unwrap();
    store.insert_entry_row_for_test(&legacy_meta.cache_key);

    let error = restore_from_cache(
        &config,
        &RustcCompiler::new(),
        &store,
        &args,
        &legacy_meta,
        Some(&snapshot),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("has no dep-info artifact"),
        "{error:#}"
    );
    assert!(
        !legacy_entry_dir.join("meta.json").exists(),
        "legacy entry without dep-info must be evicted before hit publication"
    );

    // A differently named `.d` is not the output Cargo expects for this
    // unit. Treat it exactly like a missing legacy dep-info artifact.
    let wrong_dep = "other: src/lib.rs\n";
    let wrong_hash = blake3::hash(wrong_dep.as_bytes()).to_hex().to_string();
    create_blob(&store, &wrong_hash, wrong_dep.as_bytes());
    let mut wrong_file = cached_file("other.d", &wrong_hash);
    wrong_file.size = wrong_dep.len() as u64;
    let wrong_meta = entry_meta("legacy-wrong-depinfo-key", vec![wrong_file], &[]);
    let wrong_entry_dir = store.entry_dir(&wrong_meta.cache_key);
    std::fs::create_dir_all(&wrong_entry_dir).unwrap();
    std::fs::write(
        wrong_entry_dir.join("meta.json"),
        serde_json::to_string(&wrong_meta).unwrap(),
    )
    .unwrap();
    store.insert_entry_row_for_test(&wrong_meta.cache_key);

    let error = restore_from_cache(
        &config,
        &RustcCompiler::new(),
        &store,
        &args,
        &wrong_meta,
        Some(&snapshot),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("has no dep-info artifact named foo.d"),
        "{error:#}"
    );
    assert!(!wrong_entry_dir.join("meta.json").exists());

    // Cargo skips env-dep records even when their values contain `: `.
    // Restore validation must inspect the following Make rule and evict a
    // consumer-invalid path instead of accepting an empty dependency set.
    let missing_dependency = project.join("does-not-exist.rs");
    let env_prefixed = format!(
        "# env-dep:CFG=foo: bar\nfoo: {}\n",
        missing_dependency.display()
    );
    let env_hash = blake3::hash(env_prefixed.as_bytes()).to_hex().to_string();
    create_blob(&store, &env_hash, env_prefixed.as_bytes());
    let mut env_file = cached_file("foo.d", &env_hash);
    env_file.size = env_prefixed.len() as u64;
    let env_meta = entry_meta("env-prefixed-depinfo-key", vec![env_file], &["dep-info"]);
    let env_entry_dir = store.entry_dir(&env_meta.cache_key);
    std::fs::create_dir_all(&env_entry_dir).unwrap();
    std::fs::write(
        env_entry_dir.join("meta.json"),
        serde_json::to_string(&env_meta).unwrap(),
    )
    .unwrap();
    store.insert_entry_row_for_test(&env_meta.cache_key);

    let error = restore_from_cache(
        &config,
        &RustcCompiler::new(),
        &store,
        &args,
        &env_meta,
        Some(&snapshot),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("does not resolve here"),
        "{error:#}"
    );
    assert!(!env_entry_dir.join("meta.json").exists());
}

#[test]
fn compile_revalidation_rejects_nested_directory_aba() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    let nested = project.join("data/deep");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    std::fs::write(
        project.join("kache.toml"),
        "extra_inputs = [\"data/**/*.txt\"]\n",
    )
    .unwrap();
    std::fs::write(project.join("data/stable.txt"), "v1").unwrap();

    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        dir.path().join("out").to_str().unwrap(),
    ]);
    let before = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        args.source_file.as_deref(),
        "foo",
        args.is_primary,
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap()
    .unwrap();

    let transient = nested.join("transient.txt");
    std::fs::write(&transient, "transient").unwrap();
    std::fs::remove_file(&transient).unwrap();
    filetime::set_file_mtime(
        &nested,
        filetime::FileTime::from_unix_time(2_000_000_000, 123),
    )
    .unwrap();
    let after = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        args.source_file.as_deref(),
        "foo",
        args.is_primary,
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(before.digest(), after.digest());
    assert_ne!(before, after);
    assert!(extra_inputs_changed_during_compile(
        &config,
        &args,
        Some(&before),
        i64::MAX,
    ));
}

#[test]
fn activation_from_none_is_rejected_on_miss_hit_and_success_paths() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let project = dir.path().join("project");
    let source = project.join("src/lib.rs");
    let out_dir = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::create_dir_all(project.join("data")).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='foo'\nversion='0.1.0'\n",
    )
    .unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();
    std::fs::write(project.join("data/value.txt"), "v1").unwrap();

    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);
    let initial = crate::extra_inputs::ExtraInputsSnapshot::resolve(
        args.source_file.as_deref(),
        "foo",
        args.is_primary,
        &crate::cache_key::FileHasher::new(),
    )
    .unwrap();
    assert!(initial.is_none());

    std::fs::write(
        project.join("kache.toml"),
        "extra_inputs = [\"data/**/*.txt\"]\n",
    )
    .unwrap();

    // Miss/store and uncached passthrough lanes both use these two guards:
    // publication is suppressed, then a successful compiler exit is turned
    // into a retry instead of accepting dep-info that omitted the new config.
    assert!(extra_inputs_changed_during_compile(
        &config,
        &args,
        initial.as_ref(),
        i64::MAX,
    ));
    let error =
        complete_current_extra_inputs_after_success(&config, &args, initial.as_ref()).unwrap_err();
    assert!(
        format!("{error:#}").contains("extra_inputs declaration changed"),
        "{error:#}"
    );

    // A cache hit must reject the same None -> Some transition before any
    // artifact is materialized.
    let dep_info = format!("foo: {}\n", source.display());
    let dep_hash = blake3::hash(dep_info.as_bytes()).to_hex().to_string();
    create_blob(&store, &dep_hash, dep_info.as_bytes());
    let mut dep_file = cached_file("foo.d", &dep_hash);
    dep_file.size = dep_info.len() as u64;
    let meta = entry_meta("pre-activation-key", vec![dep_file], &["dep-info"]);
    let error = restore_from_cache(
        &config,
        &RustcCompiler::new(),
        &store,
        &args,
        &meta,
        initial.as_ref(),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("changed during cache lookup"),
        "{error:#}"
    );
    assert!(!out_dir.join("foo.d").exists());
}

#[test]
fn active_extra_inputs_reject_checksum_freshness_with_actionable_fallback() {
    let checksum_args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--emit",
        "dep-info,link",
        "-Z",
        "checksum-hash-algorithm=blake3",
    ]);
    let error = validate_extra_inputs_freshness_mode(&checksum_args, true).unwrap_err();
    let rendered = format!("{error:#}");
    for expected in [
        "extra_inputs cannot safely complete Cargo checksum-freshness dep-info yet",
        "disable -Z checksum-freshness",
        "KACHE_DISABLED=1",
        "cargo:rerun-if-changed",
    ] {
        assert!(rendered.contains(expected), "{rendered}");
    }
    assert!(validate_extra_inputs_freshness_mode(&checksum_args, false).is_ok());

    let normal_args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--emit",
        "dep-info,link",
    ]);
    assert!(validate_extra_inputs_freshness_mode(&normal_args, true).is_ok());
}

#[test]
fn restore_from_cache_rejects_entry_missing_requested_emit_kind() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--emit",
        "metadata,link",
        "--out-dir",
        "target/debug/deps",
    ]);
    let meta = entry_meta(
        "partial-key",
        vec![cached_file("libfoo.rmeta", "0123456789abcdef")],
        &["metadata"],
    );
    // Production reaches this path through `get()`, so the entry always
    // has a DB row — and removal only cleans a directory whose row it
    // owns (#670). Register a real entry, then overwrite its meta.json
    // with the partial one under test.
    let seed = dir.path().join("seed.rmeta");
    std::fs::write(&seed, b"seed").unwrap();
    store
        .put(
            &meta.cache_key,
            "foo",
            &["lib".into()],
            &[],
            "",
            "dev",
            &[(seed, "libfoo.rmeta".into())],
            "",
            "",
        )
        .unwrap();
    let entry_dir = store.entry_dir(&meta.cache_key);
    std::fs::write(
        entry_dir.join("meta.json"),
        serde_json::to_string(&meta).unwrap(),
    )
    .unwrap();

    let err = restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("evicting partial entry"),
        "unexpected error: {err}"
    );
    assert!(
        !store.entry_dir(&meta.cache_key).exists(),
        "partial entry directory should be evicted"
    );
}

/// kunobi-ninja/kache#540: the restored `.rlib` is a compiler input for
/// every downstream crate in this build, and the entry already carries its
/// verified digest — so the restore must leave that digest in the file-hash
/// memo instead of letting the next cache key re-read the whole file.
#[test]
fn restore_seeds_the_file_hash_memo_with_the_restored_blobs_digest() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let out_dir = dir.path().join("target/debug/deps");

    // Above the memo's persistence floor, or no row would be kept at all.
    let content = vec![b'r'; 128 * 1024];
    let source = dir.path().join("source.rlib");
    std::fs::write(&source, &content).unwrap();
    let hash = crate::cache_key::hash_file(&source).unwrap();
    create_blob(&store, &hash, &content);

    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type=lib",
        "--emit",
        "link",
        "--out-dir",
        &out_dir.to_string_lossy(),
    ]);
    let meta = entry_meta("seed-key", vec![cached_file("libfoo.rlib", &hash)], &[]);

    restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None).unwrap();

    let restored = out_dir.join("libfoo.rlib");
    assert_eq!(std::fs::read(&restored).unwrap(), content);

    match store.file_hash_lookup(&restored) {
        crate::cache_key::FileHashLookup::Hit(memoized) => assert_eq!(
            memoized, hash,
            "the memo must serve the digest the entry recorded"
        ),
        _ => panic!("restored artifact was not memoized"),
    }

    // And the payoff: hashing it as an input reads no bytes.
    let hasher = store.file_hasher();
    assert_eq!(hasher.hash(&restored).unwrap(), hash);
    let stats = hasher.stats();
    assert_eq!(stats.cache_hits, 1);
    assert_eq!(
        stats.bytes_hashed, 0,
        "a memoized restore must not re-read the artifact"
    );
}

/// The converse, and the reason the memo stays sound: a dep-info file is
/// re-rooted on restore, so its bytes are not the blob's and its recorded
/// digest must never be memoized for the restored path.
#[test]
fn restore_does_not_memoize_rewritten_dep_info() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    // `--out-dir` is what the dep-info anchor is derived from: the restored
    // `.d` is re-rooted at `<tmp>/target`.
    let out_dir = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(&out_dir).unwrap();

    let source = dir.path().join("src/lib.rs");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::write(&source, "pub fn f() {}\n").unwrap();

    // Padded past the memo's size floor so the assertion below can only
    // fail because seeding was skipped, not because the file was too small.
    let stored = format!(
        "__kache_root__/debug/deps/libfoo.rlib: {}\n#{}\n",
        source.display(),
        "p".repeat(128 * 1024)
    );
    let hash = {
        let blob = dir.path().join("blob.d");
        std::fs::write(&blob, &stored).unwrap();
        crate::cache_key::hash_file(&blob).unwrap()
    };
    create_blob(&store, &hash, stored.as_bytes());

    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--emit",
        "dep-info",
        "--out-dir",
        &out_dir.to_string_lossy(),
    ]);
    let meta = entry_meta("depinfo-key", vec![cached_file("foo.d", &hash)], &[]);

    restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None).unwrap();

    let restored = out_dir.join("foo.d");
    assert_ne!(
        std::fs::read(&restored).unwrap(),
        stored.as_bytes(),
        "dep-info should have been re-rooted for this consumer"
    );
    assert!(
        matches!(
            store.file_hash_lookup(&restored),
            crate::cache_key::FileHashLookup::NeedsHash(_)
        ),
        "a rewritten artifact must not inherit the blob's digest"
    );
}

/// Restore refuses artifact names that would escape `--out-dir`; this is a
/// local trust-boundary check independent of remote import validation.
#[test]
fn restore_from_cache_rejects_unsafe_artifact_name() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type=lib",
        "--emit",
        "link",
        "--out-dir",
        "target/debug/deps",
    ]);
    let meta = entry_meta(
        "unsafe-key",
        vec![cached_file("../escape.rlib", "0123456789abcdef")],
        &[],
    );

    let err = restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .unwrap_err()
        .to_string();

    assert!(
        err.contains("unsafe artifact name"),
        "unexpected error: {err}"
    );
}

/// A rustc cache entry cannot be restored unless the invocation gives an
/// exact `-o` path or an `--out-dir` for artifact placement.
#[test]
fn restore_from_cache_requires_output_location() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type=lib",
    ]);
    let meta = entry_meta("no-output-key", Vec::new(), &[]);

    let err = restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .unwrap_err()
        .to_string();

    assert!(err.contains("no output path"), "unexpected error: {err}");
}

#[test]
fn retarget_rustc_args_rewrites_out_dir_output_and_emit_paths() {
    let staging = PathBuf::from("/tmp/kache-verify-stage");
    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--out-dir",
        "/orig/target/debug/deps",
        "-o",
        "/orig/target/debug/deps/libfoo.rlib",
        "--emit",
        "dep-info=/orig/target/debug/deps/foo.d,link",
    ]);
    let original_root = args.path_normalization_root().map(Path::to_path_buf);
    let staged = retarget_rustc_args_for_staging(&args, &staging);
    assert_eq!(staged.out_dir.as_deref(), Some(staging.as_path()));
    assert_eq!(
        staged.output.as_deref(),
        Some(staging.join("libfoo.rlib").as_path())
    );
    assert_eq!(
        staged.dep_info_output.as_deref(),
        Some(staging.join("foo.d").as_path())
    );
    assert_eq!(
        staged.path_normalization_root(),
        original_root.as_deref(),
        "qualification compile must keep the frozen remap root"
    );
    assert!(
        staged
            .all_args
            .iter()
            .any(|arg| arg == staging.to_str().unwrap()),
        "argv --out-dir value must move to staging: {:?}",
        staged.all_args
    );
    assert!(
        staged
            .all_args
            .iter()
            .any(|arg| arg.contains("dep-info=") && arg.contains("foo.d")),
        "explicit dep-info emit path must move to staging: {:?}",
        staged.all_args
    );
    assert!(
        !staged
            .all_args
            .iter()
            .any(|arg| arg.contains("/orig/target")),
        "original output paths must not remain in argv: {:?}",
        staged.all_args
    );
}

#[test]
fn verify_recompile_exit_status_reports_the_first_plain_stderr_line() {
    assert!(verify_recompile_exit_status(0, "error: ignored on success").is_ok());

    let error = verify_recompile_exit_status(
        2,
        "\n{\"message\":\"json diagnostic\"}\n  error: compile failed  \n",
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "rustc exited 2 (error: compile failed)");
    assert_eq!(verify_recompile_stderr_hint(""), "");
    assert_eq!(
        verify_recompile_stderr_hint("\n{\"message\":\"json only\"}\n"),
        ""
    );
    assert_eq!(
        verify_recompile_stderr_hint("\n warning: plain diagnostic \n"),
        " (warning: plain diagnostic)"
    );
}

#[test]
fn rewrite_output_argv_rewrites_separate_values_without_shifting_other_args() {
    let staging = Path::new("/tmp/stage");
    let rewritten = rewrite_output_argv(
        &[
            "rustc".into(),
            "--out-dir".into(),
            "/old/deps".into(),
            "-o".into(),
            "/old/deps/libfoo.rlib".into(),
            "--emit".into(),
            "metadata,dep-info=/old/deps/foo.d".into(),
            "--cfg".into(),
            "feature=\"x\"".into(),
        ],
        staging,
    );
    assert_eq!(
        rewritten,
        vec![
            "rustc".to_string(),
            "--out-dir".to_string(),
            staging.display().to_string(),
            "-o".to_string(),
            staging.join("libfoo.rlib").display().to_string(),
            "--emit".to_string(),
            format!("metadata,dep-info={}", staging.join("foo.d").display()),
            "--cfg".to_string(),
            "feature=\"x\"".to_string(),
        ]
    );
}

#[test]
fn rewrite_output_argv_preserves_dangling_flags_and_empty_emit_paths() {
    let staging = Path::new("/tmp/stage");
    for flag in ["--out-dir", "-o", "--emit"] {
        let argv = vec!["rustc".to_string(), flag.to_string()];
        assert_eq!(rewrite_output_argv(&argv, staging), argv);
    }
    assert_eq!(
        rewrite_emit_value("metadata,dep-info=", staging),
        "metadata,dep-info="
    );
    assert_eq!(
        rewrite_emit_value("dep-info=/old/foo.d", staging),
        format!("dep-info={}", staging.join("foo.d").display())
    );
}

#[test]
fn rewrite_output_argv_handles_attached_out_dir_and_emit() {
    let staging = Path::new("/tmp/stage");
    let rewritten = rewrite_output_argv(
        &[
            "rustc".into(),
            "--out-dir=/old/deps".into(),
            "--emit=metadata,dep-info=/old/foo.d".into(),
            "-C".into(),
            "extra-filename=-abc".into(),
        ],
        staging,
    );
    assert_eq!(
        rewritten,
        vec![
            "rustc".to_string(),
            format!("--out-dir={}", staging.display()),
            format!(
                "--emit=metadata,dep-info={}",
                staging.join("foo.d").display()
            ),
            "-C".to_string(),
            "extra-filename=-abc".to_string(),
        ]
    );
}

#[test]
fn restore_from_cache_with_verify_on_is_fail_open_when_recompile_fails() {
    let _lock = crate::test_support::process_state_test_lock();
    let _verify = TestEnvGuard::set("KACHE_VERIFY", "1");
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let out_dir = dir.path().join("target/debug/deps");
    let content = b"restored-bytes";
    let source = dir.path().join("source.rlib");
    std::fs::write(&source, content).unwrap();
    let hash = crate::cache_key::hash_file(&source).unwrap();
    create_blob(&store, &hash, content);

    let args = rustc_args(&[
        "/no-such-rustc-kache-verify",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type=lib",
        "--emit",
        "link",
        "--out-dir",
        &out_dir.to_string_lossy(),
    ]);
    let mut file = cached_file("libfoo.rlib", &hash);
    file.size = content.len() as u64;
    let meta = entry_meta("verify-fail-open", vec![file], &["link"]);

    restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None)
        .expect("qualification recompile failure must not fail the restore");

    assert_eq!(std::fs::read(out_dir.join("libfoo.rlib")).unwrap(), content);
    let summary = crate::verify_compare::take_last_report();
    assert!(
        summary.starts_with("recompile-failed:"),
        "expected a recompile-failed note, got {summary:?}"
    );
}

#[test]
fn restore_from_cache_skips_verify_when_flag_off() {
    let _lock = crate::test_support::process_state_test_lock();
    let _verify = TestEnvGuard::remove("KACHE_VERIFY");
    let _ = crate::verify_compare::take_last_report();
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let out_dir = dir.path().join("target/debug/deps");
    let content = b"off-path-bytes";
    let source = dir.path().join("source.rlib");
    std::fs::write(&source, content).unwrap();
    let hash = crate::cache_key::hash_file(&source).unwrap();
    create_blob(&store, &hash, content);

    let args = rustc_args(&[
        "rustc",
        "src/lib.rs",
        "--crate-name",
        "foo",
        "--crate-type=lib",
        "--emit",
        "link",
        "--out-dir",
        &out_dir.to_string_lossy(),
    ]);
    let mut file = cached_file("libfoo.rlib", &hash);
    file.size = content.len() as u64;
    let meta = entry_meta("verify-off", vec![file], &["link"]);

    restore_from_cache(&config, &RustcCompiler::new(), &store, &args, &meta, None).unwrap();

    assert_eq!(std::fs::read(out_dir.join("libfoo.rlib")).unwrap(), content);
    assert!(
        crate::verify_compare::take_last_report().is_empty(),
        "flag off must not stash a verify_compare note"
    );
}

#[test]
fn session_marker_paths_differ_per_root() {
    // Root-scoped markers: parallel repos sharing one cache dir must not
    // suppress each other's sessions (#583 P0.5).
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let a = session_marker_path(&config, "/repo/a");
    let b = session_marker_path(&config, "/repo/b");
    assert_ne!(a, b);
    assert!(a.parent().unwrap().ends_with(".build-sessions"));
}

#[test]
fn session_markers_are_job_scoped_when_store_is_shared() {
    let dir = tempfile::tempdir().unwrap();
    let shared_cache = dir.path().join("shared-cache");
    let mut a = test_config(shared_cache.clone());
    let mut b = test_config(shared_cache);
    a.runtime_dir = dir.path().join("job-a");
    b.runtime_dir = dir.path().join("job-b");

    assert_eq!(a.store_dir(), b.store_dir());
    assert_ne!(
        session_marker_path(&a, "/repo"),
        session_marker_path(&b, "/repo")
    );
    assert!(session_marker_path(&a, "/repo").starts_with(&a.runtime_dir));
    assert!(session_marker_path(&b, "/repo").starts_with(&b.runtime_dir));
}

#[test]
fn remote_prefetch_creates_a_fresh_marker_in_the_job_runtime() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let _isolated = isolate_daemon_autostart(dir.path());
    let workspace = dir.path().join("workspace");
    let source = workspace.join("src/lib.rs");
    let out_dir = workspace.join("target/debug/deps");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    std::fs::create_dir_all(&out_dir).unwrap();
    std::fs::write(
        workspace.join("Cargo.toml"),
        "[package]\nname = 'runtime-prefetch-test'\nversion = '0.1.0'\n",
    )
    .unwrap();
    std::fs::write(&source, "pub fn value() -> u8 { 1 }\n").unwrap();

    let mut config = test_config(dir.path().join("shared-cache"));
    config.runtime_dir = dir.path().join("job-runtime");
    config.remote = Some(crate::config::RemoteConfig::test_s3(
        "test-bucket",
        "artifacts",
    ));
    let args = rustc_args(&[
        "rustc",
        source.to_str().unwrap(),
        "--crate-name",
        "runtime_prefetch_test",
        "--out-dir",
        out_dir.to_str().unwrap(),
    ]);

    maybe_trigger_prefetch(&config, &args);

    let root = std::fs::canonicalize(&workspace).unwrap();
    let marker = session_marker_path(&config, root.to_str().unwrap());
    assert!(marker.starts_with(&config.runtime_dir));
    let content = std::fs::read_to_string(&marker).expect("session marker created");
    let (_, session_id) = parse_session_marker(&content).expect("valid v1 marker");
    assert!(!session_id.is_empty());
    assert!(timestamp_is_fresh(&content, BUILD_SESSION_SECS));
    assert!(!config.cache_dir.join(".build-sessions").exists());
    // The hint is recorded against the session it was sent for.
    let sent = prefetch_marker_path(&config, root.to_str().unwrap());
    assert_eq!(std::fs::read_to_string(sent).unwrap(), session_id);
}

#[test]
fn only_a_cargo_compile_outside_every_layout_is_unrecognized() {
    let args = |out_dir: &str| {
        let mut args = RustcArgs::default();
        args.crate_name = Some("demo".into());
        args.out_dir = Some(PathBuf::from(out_dir));
        args
    };
    let cargo = Some(std::ffi::OsStr::new("demo"));
    let unknown = args("/w/target/debug/units/demo/out");
    assert_eq!(
        unrecognized_cargo_layout(&unknown, cargo),
        Some(Path::new("/w/target/debug/units/demo/out"))
    );
    for known in [
        "/w/target/debug/deps",
        "/w/target/debug/build/demo/0123456789abcdef/out",
    ] {
        assert_eq!(
            unrecognized_cargo_layout(&args(known), cargo),
            None,
            "{known}"
        );
    }
    assert_eq!(
        unrecognized_cargo_layout(&unknown, Some(std::ffi::OsStr::new("probe"))),
        None,
        "a build script's probe compiles another crate"
    );
    assert_eq!(unrecognized_cargo_layout(&unknown, None), None, "no Cargo");
    let mut no_crate = unknown.clone();
    no_crate.crate_name = None;
    assert_eq!(unrecognized_cargo_layout(&no_crate, cargo), None);
}

#[test]
fn the_unknown_layout_notice_shows_once_per_session() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let root = "/some/workspace";
    let target = tagged_target(&dir.path().join("w"));
    let env = crate::invocation::InvocationEnv::from_parts(
        [("CARGO_CRATE_NAME", "demo")],
        Some(dir.path().to_owned()),
        None,
        dir.path().to_owned(),
    );
    let mut unknown = RustcArgs::parse_for(
        &["rustc".into(), "--crate-name".into(), "demo".into()],
        &env,
    )
    .unwrap();
    unknown.out_dir = Some(target.join("debug/units/demo/out"));
    let mut known = unknown.clone();
    known.out_dir = Some(target.join("debug/deps"));
    let mut untagged = unknown.clone();
    untagged.out_dir = Some(dir.path().join("bazel-out/units/demo/out"));
    // A minted session records the real clock, so the test runs on it.
    let now = now_epoch_secs();
    let shown = [
        maybe_notice_unknown_layout(&config, &untagged, root, now),
        maybe_notice_unknown_layout(&config, &known, root, now),
        maybe_notice_unknown_layout(&config, &unknown, root, now),
        maybe_notice_unknown_layout(&config, &unknown, root, now + 1),
        maybe_notice_unknown_layout(&config, &unknown, root, now + BUILD_SESSION_SECS + 2),
    ];
    // Another wrapper holding the marker is showing the line itself.
    let later = now + 3 * BUILD_SESSION_SECS;
    let marker = session_marker_path(&config, root).with_extension("layout");
    let held = open_marker_for_lock(&marker).unwrap();
    held.lock().unwrap();
    let while_held = maybe_notice_unknown_layout(&config, &unknown, root, later);
    drop(held);
    assert_eq!(shown, [false, false, true, false, true]);
    assert!(!while_held);
}

#[test]
fn session_id_for_event_joins_the_open_session_and_opens_one_after_idle() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let root = "/some/workspace";
    let marker = session_marker_path(&config, root);
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();

    // Touched within the window before the invocation started: join it.
    std::fs::write(&marker, "v1 10000 sess42").unwrap();
    assert_eq!(session_id_for_event(&config, root, 10000), "sess42");
    assert_eq!(
        session_id_for_event(&config, root, 10000 + BUILD_SESSION_SECS - 1),
        "sess42"
    );

    // A long compile that started while the session was open stays in
    // it, however late it logs (#583).
    assert_eq!(session_id_for_event(&config, root, 10100), "sess42");

    // Idle for the whole window: a new build, recorded in the marker.
    let started = 10000 + BUILD_SESSION_SECS;
    let minted = session_id_for_event(&config, root, started);
    assert!(!minted.is_empty());
    assert_ne!(minted, "sess42");
    let (_, recorded) = parse_session_marker(&std::fs::read_to_string(&marker).unwrap()).unwrap();
    assert_eq!(recorded, minted);
    // Every later compile of that build joins it.
    assert_eq!(
        session_id_for_event(&config, root, now_epoch_secs()),
        minted
    );
}

#[test]
fn session_id_for_event_opens_a_session_without_a_usable_marker() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());

    // No marker yet: the first event opens the session (#1081).
    let first = session_id_for_event(&config, "/fresh", now_epoch_secs());
    assert_eq!(first.len(), 16);

    // A corrupt or id-less marker is not a session to join.
    let marker = session_marker_path(&config, "/broken");
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    for content in ["garbage", &format!("v1 {} ", now_epoch_secs())] {
        std::fs::write(&marker, content).unwrap();
        assert_eq!(
            session_id_for_event(&config, "/broken", now_epoch_secs()).len(),
            16
        );
    }

    // Empty root: never a session, never a marker.
    assert_eq!(session_id_for_event(&config, "", now_epoch_secs()), "");
}

#[cfg(unix)]
#[test]
fn session_id_for_event_refuses_a_symlinked_marker() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let marker = session_marker_path(&config, "/linked");
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    let target = dir.path().join("target_file");
    std::fs::write(&target, "untouched").unwrap();
    std::os::unix::fs::symlink(&target, &marker).unwrap();

    assert_eq!(
        session_id_for_event(&config, "/linked", now_epoch_secs()),
        ""
    );
    assert_eq!(std::fs::read_to_string(target).unwrap(), "untouched");
}

#[test]
fn prune_session_markers_removes_only_markers_idle_past_retention() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let sessions = config.runtime_dir.join(".build-sessions");
    std::fs::create_dir_all(sessions.join("not-a-marker")).unwrap();
    let now = std::time::SystemTime::now();
    let retention = std::time::Duration::from_secs(3600);
    let marker = |name: &str, age: std::time::Duration| {
        let path = sessions.join(name);
        let file = std::fs::File::create(&path).unwrap();
        file.set_modified(now - age).unwrap();
        path
    };
    let idle = marker("idle", retention);
    let idle_prefetch = marker("idle.prefetch", retention * 2);
    let recent = marker("recent", retention - std::time::Duration::from_secs(1));

    assert_eq!(prune_session_markers(&config, retention, now), 2);
    assert!(!idle.exists());
    assert!(!idle_prefetch.exists());
    assert!(recent.exists());
    assert!(sessions.join("not-a-marker").is_dir());

    // GC keeps a marker for a day after its last touch.
    assert_eq!(SESSION_MARKER_RETENTION.as_secs(), 24 * 3600);

    // Nothing to prune, or no directory at all, is not an error.
    assert_eq!(prune_session_markers(&config, retention, now), 0);
    let empty = test_config(dir.path().join("elsewhere"));
    assert_eq!(prune_session_markers(&empty, retention, now), 0);
}

#[test]
fn invocation_started_secs_counts_back_whole_seconds() {
    assert_eq!(invocation_started_secs(1000, 0), 1000);
    assert_eq!(invocation_started_secs(1000, 1999), 999);
    assert_eq!(invocation_started_secs(1000, 400_000), 600);
    assert_eq!(invocation_started_secs(10, 400_000), 0);
}

#[test]
fn locked_marker_helpers_replace_and_read_the_whole_content() {
    let dir = tempfile::TempDir::new().unwrap();
    let marker = dir.path().join("marker");
    std::fs::write(&marker, "a much longer previous record").unwrap();
    let file = open_marker_for_lock(&marker).unwrap();
    assert_eq!(read_locked_marker(&file), "a much longer previous record");
    write_locked_marker(&file, "short");
    assert_eq!(read_locked_marker(&file), "short");
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "short");
}

#[test]
fn prefetch_markers_parse_and_reject_malformed_failure_records() {
    assert_eq!(parse_prefetch_marker("  \n"), PrefetchMarker::Unset);
    assert_eq!(
        parse_prefetch_marker("abcd\n"),
        PrefetchMarker::Sent("abcd")
    );
    assert_eq!(
        parse_prefetch_marker("fail:abcd:100:2\n"),
        PrefetchMarker::Failed {
            until: 100,
            attempts: 2
        }
    );
    for malformed in [
        "fail:",
        "fail:abcd:100",
        "fail:abcd:soon:2",
        "fail:abcd:100:x",
    ] {
        assert_eq!(
            parse_prefetch_marker(malformed),
            PrefetchMarker::Unset,
            "{malformed}"
        );
    }
}

#[test]
fn a_failed_discovery_is_retried_only_once_its_wait_is_over() {
    let failed = PrefetchMarker::Failed {
        until: 100,
        attempts: 1,
    };
    assert!(!prefetch_due(&failed, "abcd", 99));
    assert!(prefetch_due(&failed, "abcd", 100));
    assert!(!prefetch_due(&PrefetchMarker::Sent("abcd"), "abcd", 100));
    assert!(prefetch_due(&PrefetchMarker::Sent("abcd"), "efgh", 100));
    assert!(prefetch_due(&PrefetchMarker::Unset, "abcd", 0));
}

#[test]
fn the_retry_wait_doubles_from_thirty_seconds_to_ten_minutes() {
    let waits: Vec<u64> = (0..=7).map(prefetch_retry_secs).collect();
    assert_eq!(waits, [30, 30, 60, 120, 240, 480, 600, 600]);
    assert_eq!(prefetch_retry_secs(u32::MAX), 600);
}

#[test]
fn a_failure_run_carries_across_sessions() {
    assert_eq!(
        failed_prefetch_marker("abcd", 1000, &PrefetchMarker::Unset),
        "fail:abcd:1030:1"
    );
    assert_eq!(
        failed_prefetch_marker("abcd", 1000, &PrefetchMarker::Sent("abcd")),
        "fail:abcd:1030:1"
    );
    assert_eq!(
        failed_prefetch_marker(
            "efgh",
            1000,
            &PrefetchMarker::Failed {
                until: 900,
                attempts: 3
            }
        ),
        "fail:efgh:1240:4"
    );
}

#[test]
fn a_failed_discovery_backs_off_and_a_success_clears_it() {
    // `KACHE_EVENT_ROOT` would move the event root, and with it the
    // marker, between calls.
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::TempDir::new().unwrap();
    let _isolated = isolate_daemon_autostart(dir.path());
    let mut config = test_config(dir.path().to_path_buf());
    let mut args = rustc_args(&["rustc", "foo.rs"]);
    args.out_dir = Some(dir.path().join("target/debug/deps"));
    assert_eq!(
        maybe_trigger_prefetch_with(&config, &args, 0, || unreachable!()),
        PrefetchTrigger::NoRemote
    );
    config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "kache/"));
    let root = rustc_event_root(&args);
    let marker = prefetch_marker_path(&config, &root);
    let intent = || kache_core::BuildIntent {
        crate_names: vec!["serde".to_string()],
        namespace: None,
        cargo_lock_deps: Vec::new(),
        identity_key: None,
        manifest_key: None,
        lock_path: None,
    };
    // The marker's lock is shared with every process that inherited its
    // descriptor, and a test elsewhere in this binary can spawn a child
    // while one of these calls holds it. That is another wrapper sending
    // the hint as far as the code can tell, so wait it out.
    let trigger = |now: u64, discover: &dyn Fn() -> Option<kache_core::BuildIntent>| {
        for _ in 0..200 {
            let outcome = maybe_trigger_prefetch_with(&config, &args, now, discover);
            if outcome != PrefetchTrigger::Busy {
                return outcome;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        PrefetchTrigger::Busy
    };

    let attempts = std::cell::Cell::new(0);
    let failing = || {
        attempts.set(attempts.get() + 1);
        None
    };
    let start = now_epoch_secs();
    assert_eq!(trigger(start, &failing), PrefetchTrigger::DiscoveryFailed);
    assert_eq!(attempts.get(), 1);
    assert!(std::fs::read_to_string(&marker).unwrap().ends_with(":1"));

    // Inside the 30 s wait: no second attempt.
    assert_eq!(trigger(start + 29, &failing), PrefetchTrigger::NotDue);
    assert_eq!(attempts.get(), 1);

    // After it: a second failure doubles the wait.
    assert_eq!(
        trigger(start + 30, &failing),
        PrefetchTrigger::DiscoveryFailed
    );
    assert_eq!(attempts.get(), 2);
    assert!(prefetch_due(
        &parse_prefetch_marker(&std::fs::read_to_string(&marker).unwrap()),
        "any",
        start + 90
    ));
    assert_eq!(trigger(start + 89, &failing), PrefetchTrigger::NotDue);
    assert_eq!(attempts.get(), 2);

    // While another process holds the marker's lock, nothing is sent.
    // Taking it here can itself find it busy, for the same reason as
    // `trigger`: a child spawned meanwhile shares the descriptor.
    let held = open_marker_for_lock(&marker).unwrap();
    let mut waited = 0;
    while held.try_lock().is_err() {
        assert!(waited < 200, "the marker lock stayed busy for 2 s");
        waited += 1;
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(
        maybe_trigger_prefetch_with(&config, &args, start + 90, || unreachable!()),
        PrefetchTrigger::Busy
    );
    drop(held);

    // A success replaces the failure record with the session it sent for,
    // and later compiles of that session do not discover again.
    let sent = std::cell::Cell::new(0);
    let working = || {
        sent.set(sent.get() + 1);
        Some(intent())
    };
    assert_eq!(trigger(start + 90, &working), PrefetchTrigger::Sent);
    assert_eq!(sent.get(), 1);
    let recorded = std::fs::read_to_string(&marker).unwrap();
    assert!(matches!(
        parse_prefetch_marker(&recorded),
        PrefetchMarker::Sent(_)
    ));
    assert_eq!(trigger(start + 91, &working), PrefetchTrigger::NotDue);
    assert_eq!(sent.get(), 1);
}

#[test]
fn prefetch_marker_is_per_root_and_names_one_session() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let path = prefetch_marker_path(&config, "/repo");
    assert_eq!(
        path.parent(),
        session_marker_path(&config, "/repo").parent()
    );
    assert_ne!(path, session_marker_path(&config, "/repo"));
    assert_ne!(path, prefetch_marker_path(&config, "/other"));

    assert!(!prefetch_due(&parse_prefetch_marker("abc\n"), "abc", 0));
    assert!(prefetch_due(&parse_prefetch_marker("abd"), "abc", 0));
    assert!(prefetch_due(&parse_prefetch_marker(""), "abc", 0));
}

/// Cargo's target directory, tagged the way Cargo tags it.
fn tagged_target(workspace: &Path) -> PathBuf {
    let target = workspace.join("target");
    std::fs::create_dir_all(target.join("debug/build/anyhow-1234/out")).unwrap();
    std::fs::create_dir_all(target.join("debug/deps")).unwrap();
    std::fs::write(
        target.join("CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n\
             # This file is a cache directory tag created by cargo.\n",
    )
    .unwrap();
    target
}

#[test]
fn cargo_workspace_of_finds_the_tagged_target_from_any_unit_dir() {
    let dir = tempfile::TempDir::new().unwrap();
    let workspace = dir.path().join("app");
    let target = tagged_target(&workspace);
    for unit_dir in [
        "debug/deps",
        "debug/build/anyhow-1234",
        "debug/build/anyhow-1234/out",
    ] {
        assert_eq!(
            cargo_workspace_of(&target.join(unit_dir)).as_deref(),
            Some(workspace.as_path()),
            "{unit_dir}"
        );
    }

    // Without a tag, or with another tool's tag, there is no answer.
    let untagged = dir.path().join("plain/target/debug/deps");
    std::fs::create_dir_all(&untagged).unwrap();
    assert_eq!(cargo_workspace_of(&untagged), None);
    let other = dir.path().join("other/cache");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(
        other.join("CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n",
    )
    .unwrap();
    assert_eq!(cargo_workspace_of(&other.join("x")), None);
}

#[test]
fn build_script_units_share_the_workspace_event_root() {
    let dir = tempfile::TempDir::new().unwrap();
    let workspace = dir.path().join("app");
    let target = tagged_target(&workspace);
    let expected = std::fs::canonicalize(&workspace)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let out = |dir: &str| target.join(dir).to_string_lossy().into_owned();

    // A crate, a build script, and a probe the build script runs: one
    // build, one root (#1081).
    for out_dir in [
        out("debug/deps"),
        out("debug/build/anyhow-1234"),
        out("debug/build/anyhow-1234/out"),
    ] {
        let args = rustc_args(&[
            "rustc",
            "src/lib.rs",
            "--crate-name",
            "x",
            "--out-dir",
            &out_dir,
        ]);
        assert_eq!(rustc_event_root(&args), expected, "{out_dir}");
    }
    let output = target.join("debug/build/anyhow-1234/out/probe.rlib");
    let args = rustc_args(&["rustc", "probe.rs", "-o", output.to_str().unwrap()]);
    assert_eq!(rustc_event_root(&args), expected);

    // A build-script run joins it through its OUT_DIR; outside a tagged
    // target it keeps its package directory.
    assert_eq!(
        build_script_event_root(
            &target.join("debug/build/anyhow-1234/out"),
            &dir.path().join("pkg")
        ),
        expected
    );
    let untagged = dir.path().join("pkg");
    std::fs::create_dir_all(&untagged).unwrap();
    assert_eq!(
        build_script_event_root(&untagged.join("out"), &untagged),
        std::fs::canonicalize(&untagged).unwrap().to_string_lossy()
    );

    // cc and nvcc under a build script find it through OUT_DIR.
    let out_dir = Some(std::ffi::OsString::from(out("debug/build/anyhow-1234/out")));
    let parsed = parse_cc(&["gcc", "-c", "foo.c", "-o", "foo.o"]);
    assert_eq!(cc_event_root_in(&parsed, out_dir.clone()), expected);
    assert_eq!(nvcc_event_root_in(out_dir), expected);
    assert_eq!(out_dir_workspace(Some(std::ffi::OsString::new())), None);
    assert_eq!(out_dir_workspace(None), None);
}

#[test]
fn refresh_session_marker_extends_own_session_but_never_clobbers_newer() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let root = "/ws";
    let marker = session_marker_path(&config, root);
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();

    // Refreshing our own (stale) session bumps the timestamp.
    std::fs::write(&marker, "v1 1000 mine").unwrap();
    refresh_session_marker(&config, root, "mine");
    let (ts, id) = parse_session_marker(&std::fs::read_to_string(&marker).unwrap()).unwrap();
    assert_eq!(id, "mine");
    assert!(ts > 1000, "timestamp must be refreshed");

    // A newer session re-minted the marker: our refresh must not
    // resurrect the old id over it.
    std::fs::write(&marker, format!("v1 {} newer", now_epoch_secs())).unwrap();
    refresh_session_marker(&config, root, "mine");
    let (_, id) = parse_session_marker(&std::fs::read_to_string(&marker).unwrap()).unwrap();
    assert_eq!(id, "newer");
}

#[test]
fn refresh_session_marker_leaves_a_recently_touched_marker_alone() {
    let dir = tempfile::TempDir::new().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let root = "/ws";
    let marker = session_marker_path(&config, root);
    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
    let recent = now_epoch_secs() - (SESSION_REFRESH_SECS - 5);
    std::fs::write(&marker, format!("v1 {recent} mine")).unwrap();
    refresh_session_marker(&config, root, "mine");
    let (ts, _) = parse_session_marker(&std::fs::read_to_string(&marker).unwrap()).unwrap();
    assert_eq!(ts, recent);
    let stale = now_epoch_secs() - SESSION_REFRESH_SECS;
    std::fs::write(&marker, format!("v1 {stale} mine")).unwrap();
    refresh_session_marker(&config, root, "mine");
    let (ts, _) = parse_session_marker(&std::fs::read_to_string(&marker).unwrap()).unwrap();
    assert!(ts > stale);
}

#[test]
fn mint_session_id_is_opaque_and_distinct() {
    // A tight loop is the point: it drives the interval between calls below
    // the clock's resolution, which is exactly the case where the old
    // nanos-only digest repeated itself.
    let ids: Vec<String> = (0..256).map(|_| mint_session_id("/repo")).collect();

    assert!(ids.iter().all(|id| id.len() == 16));
    let unique: std::collections::HashSet<&String> = ids.iter().collect();
    assert_eq!(
        unique.len(),
        ids.len(),
        "the seq counter makes ids distinct even when the clock does not move"
    );
}

/// With no remote configured there is no hint to send, so prefetch
/// detection touches nothing; sessions come from event logging instead.
#[test]
fn maybe_trigger_prefetch_returns_immediately_without_remote() {
    let dir = tempfile::tempdir().unwrap();
    let cache_dir = dir.path().join("cache");
    let config = test_config(cache_dir.clone());
    let args = rustc_args(&["rustc", "src/lib.rs", "--crate-name", "foo"]);

    maybe_trigger_prefetch(&config, &args);

    assert!(!cache_dir.join(".build-session").exists());
    assert!(!config.runtime_dir.join(".build-sessions").exists());
}

/// Incremental cleanup only removes a real directory when the config flag
/// is enabled; absent paths and disabled cleanup are silent no-ops.
#[test]
fn clean_incremental_dir_respects_config_and_existing_directory() {
    let dir = tempfile::tempdir().unwrap();
    let incremental = dir.path().join("incremental");
    std::fs::create_dir_all(&incremental).unwrap();
    std::fs::write(incremental.join("state.bin"), b"state").unwrap();
    let mut config = test_config(dir.path().join("cache"));
    let mut args = rustc_args(&["rustc", "src/lib.rs", "--crate-name", "foo"]);
    args.incremental = Some(incremental.clone());

    config.clean_incremental = false;
    clean_incremental_dir(&config, &args);
    assert!(incremental.exists());

    config.clean_incremental = true;
    clean_incremental_dir(&config, &args);
    assert!(!incremental.exists());

    clean_incremental_dir(&config, &args);
}

#[test]
fn event_root_string_none_is_empty() {
    assert_eq!(event_root_string(None), "");
}

#[test]
fn event_root_string_absolute_path_is_canonicalized() {
    // An existing absolute path canonicalizes to its real path.
    let dir = tempfile::tempdir().unwrap();
    let real = std::fs::canonicalize(dir.path()).unwrap();
    let got = event_root_string(Some(dir.path().to_path_buf()));
    assert_eq!(got, real.to_string_lossy());
}

#[test]
fn event_root_string_relative_path_is_joined_to_cwd_and_absolute() {
    // A relative root is resolved against the current dir, yielding an
    // absolute path (canonicalize falls back to the joined path when the
    // target doesn't exist). Covers the relative-branch join.
    let got = event_root_string(Some(PathBuf::from("kache-nonexistent-rel-xyz")));
    assert!(
        Path::new(&got).is_absolute(),
        "relative root must resolve to an absolute path: {got}"
    );
    assert!(
        got.ends_with("kache-nonexistent-rel-xyz"),
        "resolved path should retain the relative segment: {got}"
    );
}

#[test]
fn event_root_override_reads_kache_event_root_env() {
    // KACHE_EVENT_ROOT, when set and non-empty, overrides the event root.
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("forest/root");
    let _guard = TestEnvGuard::set("KACHE_EVENT_ROOT", root.to_str().unwrap());
    assert_eq!(event_root_override(), Some(root));
    // Empty value is treated as unset.
    unsafe {
        std::env::set_var("KACHE_EVENT_ROOT", "");
    }
    assert_eq!(event_root_override(), None);
}

#[test]
fn cache_entry_has_files_rejects_empty_entries() {
    assert!(!cache_entry_has_files(&entry_meta_with_files(&[])));
    assert!(cache_entry_has_files(&entry_meta_with_files(&[
        "libfoo.rlib"
    ])));
}

#[test]
fn cc_scheduled_hit_ok_rejects_empty_files_and_incomplete_entries() {
    let with_depinfo = CcCompiler::new()
        .parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o", "-MMD"]))
        .unwrap();
    let object_only = CcCompiler::new()
        .parse(&s(&["cc", "-c", "foo.c", "-o", "foo.o"]))
        .unwrap();

    assert!(
        !cc_scheduled_hit_ok(&object_only, &entry_meta_with_files(&[])),
        "an empty file list must not restore"
    );
    assert!(
        !cc_scheduled_hit_ok(&with_depinfo, &entry_meta_with_files(&["foo.o"])),
        "a rejection reason must not restore"
    );
    assert!(cc_scheduled_hit_ok(
        &object_only,
        &entry_meta_with_files(&["foo.o"])
    ));
    assert!(cc_scheduled_hit_ok(
        &with_depinfo,
        &entry_meta_with_files(&["foo.o", "foo.d"])
    ));
}

fn seed_store_entry(dir: &std::path::Path, key: &str) -> (Config, Store, EntryMeta) {
    let config = test_config(dir.to_path_buf());
    let store = Store::open(&config).unwrap();
    let artifact = dir.join("seed.rlib");
    std::fs::write(&artifact, b"cached-bytes").unwrap();
    store
        .put(
            key,
            "seed",
            &["lib".to_string()],
            &[],
            "x86_64-unknown-linux-gnu",
            "dev",
            &[(artifact, "libseed.rlib".to_string())],
            "stdout-diag",
            "stderr-diag",
        )
        .unwrap();
    let meta = store.get(key).unwrap().expect("seeded entry");
    (config, store, meta)
}

#[test]
fn take_recheck_hit_returns_only_entries_the_predicate_accepts() {
    let dir = tempfile::tempdir().unwrap();
    let key = "recheck-key";
    let (_config, store, meta) = seed_store_entry(dir.path(), key);

    let hit = take_recheck_hit(&store, key, &|_| true).expect("accepted meta");
    assert_eq!(hit.cache_key, meta.cache_key);
    assert!(
        take_recheck_hit(&store, key, &|_| false).is_none(),
        "a rejecting predicate must not return the stored meta"
    );
    assert!(take_recheck_hit(&store, "missing", &|_| true).is_none());
}

/// With deferred durability the entry is left for the daemon when one is
/// listening, and flushed here when none is: either way nothing outlives
/// the build, and a store never sees a daemon does not accumulate
/// unflushed entries. With the feature off, a put is already durable.
#[test]
fn a_pending_entry_waits_for_the_daemon_or_is_flushed_here() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.deferred_durability = true;
    config.socket_path_override = Some(dir.path().join("absent.sock"));
    let store = Store::open(&config).unwrap();
    let output = dir.path().join("out.rlib");
    let put = |key: &str, bytes: &[u8]| {
        let output = dir.path().join(format!("{key}.rlib"));
        std::fs::write(&output, bytes).unwrap();
        store
            .put(
                key,
                "pending_crate",
                &["lib".to_string()],
                &[],
                "x86_64-unknown-linux-gnu",
                "dev",
                &[(output, "libout.rlib".to_string())],
                "",
                "",
            )
            .unwrap();
    };
    let _ = &output;

    put("no_daemon", b"artifact-one");
    assert_eq!(store.pending_durability().unwrap(), 1);
    let mut flushed = StorePutResult::default();
    flush_or_hand_off_durability(&config, &store, "no_daemon", &mut flushed);
    assert_eq!(
        store.pending_durability().unwrap(),
        0,
        "without a daemon the entry is flushed here"
    );
    assert!(
        flushed.durability > std::time::Duration::ZERO,
        "{flushed:?}"
    );

    // A listening socket: the daemon owns the flush, so this leaves the
    // entry pending and starts nothing. Bound through the same transport
    // the wrapper probes, which on Windows is a named pipe.
    let socket = dir.path().join("live.sock");
    let listener = crate::transport::ListenerOptions::new()
        .name(crate::transport::socket_name(&socket).expect("socket name"))
        .create_sync()
        .expect("bind listener");
    config.socket_path_override = Some(socket);
    put("with_daemon", b"artifact-two");
    assert_eq!(store.pending_durability().unwrap(), 1);
    let mut handed_off = StorePutResult::default();
    flush_or_hand_off_durability(&config, &store, "with_daemon", &mut handed_off);
    assert_eq!(
        store.pending_durability().unwrap(),
        1,
        "a reachable daemon is left to flush it"
    );
    assert_eq!(handed_off, StorePutResult::default());
    drop(listener);

    config.deferred_durability = false;
    flush_or_hand_off_durability(
        &config,
        &store,
        "with_daemon",
        &mut StorePutResult::default(),
    );
    assert_eq!(
        store.pending_durability().unwrap(),
        1,
        "the switch being off says nothing about an entry already pending"
    );
}

#[test]
fn a_key_outlives_its_compile_only_when_inputs_and_toolchain_held() {
    assert!(!cc_key_outlived_compile(false, || false));
    assert!(
        cc_key_outlived_compile(false, || true),
        "a toolchain root that resolves differently"
    );
    assert!(cc_key_outlived_compile(true, || false));
    // The driver is not asked once an input has moved.
    assert!(cc_key_outlived_compile(true, || unreachable!()));
}

#[test]
fn a_deferred_cc_compile_is_stored_unless_a_peer_beat_it_or_an_input_moved() {
    assert!(
        !cc_peer_committed_precompile(false, true),
        "an ordinary miss restores instead"
    );
    assert!(!cc_peer_committed_precompile(true, false));
    assert!(cc_peer_committed_precompile(true, true));
    assert!(cc_store_candidate(true, false, false));
    assert!(
        !cc_store_candidate(false, false, false),
        "a failed or output-less compile"
    );
    assert!(
        !cc_store_candidate(true, true, false),
        "an input written during the build"
    );
    assert!(
        !cc_store_candidate(true, false, true),
        "the peer's entry stands"
    );
    let hold = || true;
    assert!(
        cc_memo_publishable(true, false, hold),
        "a peer's entry does not stop the memo (#1390)"
    );
    assert!(!cc_memo_publishable(false, false, hold), "a failed compile");
    assert!(
        !cc_memo_publishable(true, true, hold),
        "an input written during the build"
    );
    assert!(
        !cc_memo_publishable(true, false, || false),
        "a header that now shadows one the read set names"
    );
    assert!(
        !cc_memo_publishable(false, false, || panic!(
            "checked a failed compile's include dirs"
        )),
        "the include-dir check runs only for a memo that could be recorded"
    );
    use crate::compiler::cc::CompileMode;
    assert!(cc_include_dirs_hold(CompileMode::Compile, || true));
    assert!(
        !cc_include_dirs_hold(CompileMode::Compile, || false),
        "a compile re-checks its include dirs"
    );
    assert!(
        cc_include_dirs_hold(CompileMode::Preprocess, || panic!(
            "re-checked a preprocess"
        )),
        "only a compile re-checks"
    );
    assert!(cc_restore_committed(false, true));
    assert!(
        !cc_restore_committed(false, false),
        "an entry that does not fit is not restored"
    );
    assert!(
        !cc_restore_committed(true, true),
        "never over a compile's own outputs"
    );
    assert!(!cc_restore_committed(true, false));
}

#[cfg(unix)]
#[test]
fn native_msvc_read_set_restores_an_object_and_detects_a_shadowing_header() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let compiler = root.join("cl.exe");
    let object = root.join("unit.obj");
    let calls = root.join("compiles");
    let earlier = root.join("earlier");
    let later = root.join("later");
    for include in [&earlier, &later] {
        std::fs::create_dir(include).unwrap();
    }
    std::fs::write(later.join("value.h"), "#define VALUE 1\n").unwrap();
    std::fs::write(
        root.join("unit.c"),
        "#include <value.h>\nint value = VALUE;\n",
    )
    .unwrap();
    for name in ["c1.dll", "c1xx.dll", "c2.dll"] {
        std::fs::write(root.join(name), name).unwrap();
    }
    kache_fs::testutil::write_executable(
        &compiler,
        r#"#!/bin/sh
# Shell builtins only: the Nix build sandbox has no cat.
deps= output= source= includes=
while [ "$#" -gt 0 ]; do
    case "$1" in
        /EP)
            pass=; read -r pass < "${0%/*}/c2.dll" || :
            if [ "$pass" = unsupported ]; then
                printf 'const char *stamp[] = {"Nov 19", "20:30", "2026"};\n'
            else
                printf 'const char *stamp[] = {"1", "1", "1"};\n'
            fi
            exit 0
            ;;
        /sourceDependencies) shift; deps=$1 ;;
        /Fo*) output=${1#/Fo} ;;
        *.c) source=$1 ;;
    esac
    shift
done
case "$source" in
    probe.c) printf 'probe' > "$output" ;;
    unit.c)
        if [ -n "$deps" ] && [ -f reject-capture ]; then exit 9; fi
        if [ -f reject-plain ]; then printf 'run\n' >> errors; exit 11; fi
        header="$PWD/later/value.h"
        if [ -f "$PWD/earlier/value.h" ]; then header="$PWD/earlier/value.h"; fi
        includes="\"$header\""
        printf 'run\n' >> compiles
        IFS= read -r line < "$header"
        printf '%s\n' "$line" > "$output"
        ;;
    *) exit 1 ;;
esac
if [ -n "$deps" ]; then
    printf '{"Version":"1.2","Data":{"Source":"%s/%s","Includes":[%s]}}' "$PWD" "$source" "$includes" > "$deps"
fi
"#,
    );

    let mut config = test_config(root.join("cache"));
    config.deferred_discovery = true;
    config.min_store_compile_ms = 0;
    config.remote = Some(crate::config::RemoteConfig {
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".to_owned(),
        backend: crate::config::RemoteBackendConfig::Filesystem(
            crate::config::FilesystemRemoteConfig {
                root: root.join("remote"),
                atomic_write_dir: root.join("staging"),
            },
        ),
    });
    let env = crate::invocation::InvocationEnv::from_parts(
        [
            ("PATH", std::ffi::OsString::from("/usr/bin:/bin")),
            ("INCLUDE", std::env::join_paths([&earlier, &later]).unwrap()),
            ("KACHE_CACHE_DIR", config.cache_dir.as_os_str().to_owned()),
        ],
        Some(root.clone()),
        None,
        root.clone(),
    );
    let args = [
        compiler.to_str().unwrap(),
        "/c",
        "/Brepro",
        "/Z7",
        "/Founit.obj",
        "unit.c",
    ]
    .map(str::to_owned);
    let compile = || assert_eq!(run_cc_for(&config, &args, &env).unwrap(), 0);
    std::thread::sleep(std::time::Duration::from_millis(20));
    compile();
    assert_eq!(
        std::fs::read_to_string(&object).unwrap(),
        "#define VALUE 1\n"
    );
    std::fs::remove_file(&object).unwrap();
    compile();
    assert_eq!(
        std::fs::read_to_string(&object).unwrap(),
        "#define VALUE 1\n"
    );
    assert_eq!(std::fs::read_to_string(&calls).unwrap(), "run\n");

    // /Brepro fixes time independently of the environment. Both lookups must
    // restore the existing object without another compiler or read-set capture.
    for (name, value) in [
        ("SOURCE_DATE_EPOCH", "1700000000"),
        ("KACHE_CC_SOURCE_DATE_EPOCH", "passthrough"),
    ] {
        let mut changed = env.clone();
        changed.set(name, value);
        std::fs::remove_file(&object).unwrap();
        assert_eq!(run_cc_for(&config, &args, &changed).unwrap(), 0);
        assert_eq!(
            std::fs::read_to_string(&object).unwrap(),
            "#define VALUE 1\n"
        );
        assert_eq!(std::fs::read_to_string(&calls).unwrap(), "run\n", "{name}");
    }

    std::fs::write(earlier.join("value.h"), "#define VALUE 2\n").unwrap();
    std::fs::remove_file(&object).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    compile();
    assert_eq!(
        std::fs::read_to_string(&object).unwrap(),
        "#define VALUE 2\n"
    );
    assert_eq!(std::fs::read_to_string(&calls).unwrap(), "run\nrun\n");
    std::fs::remove_file(&object).unwrap();
    compile();
    assert_eq!(
        std::fs::read_to_string(&calls).unwrap(),
        "run\nrun\n",
        "the cached capture capability allows recording the new read set"
    );

    std::fs::write(root.join("c2.dll"), "updated compiler pass").unwrap();
    std::fs::remove_file(&object).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    compile();
    assert_eq!(std::fs::read_to_string(&calls).unwrap(), "run\nrun\nrun\n");

    std::fs::write(root.join("reject-capture"), "").unwrap();
    std::fs::write(earlier.join("value.h"), "#define VALUE 3\n").unwrap();
    std::fs::remove_file(&object).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    compile();
    assert_eq!(
        std::fs::read_to_string(&object).unwrap(),
        "#define VALUE 3\n",
        "an injection failure retries the original compile"
    );
    std::fs::remove_file(&object).unwrap();
    compile();
    assert_eq!(
        std::fs::read_to_string(&calls).unwrap(),
        "run\nrun\nrun\nrun\nrun\n",
        "a compile without a captured read set must not be cached"
    );

    std::fs::remove_file(root.join("reject-capture")).unwrap();
    std::fs::write(root.join("c2.dll"), "unsupported").unwrap();
    std::fs::remove_file(&object).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    compile();
    std::fs::remove_file(&object).unwrap();
    compile();
    assert_eq!(
        std::fs::read_to_string(&calls).unwrap(),
        "run\n".repeat(7),
        "an unsupported toolset must not cache objects"
    );
    std::fs::write(root.join("reject-plain"), "").unwrap();
    std::fs::remove_file(&object).unwrap();
    assert_eq!(run_cc_for(&config, &args, &env).unwrap(), 11);
    assert_eq!(
        std::fs::read_to_string(root.join("errors")).unwrap(),
        "run\n",
        "an uninstrumented failure must not run the compiler twice"
    );

    let fallback = root.join("fallback");
    kache_fs::testutil::write_executable(&fallback, "#!/bin/sh\nprintf attempted > fallback-ran\n");
    config.fallback = Some(fallback.to_str().unwrap().to_owned());
    let mut unsupported = args.to_vec();
    unsupported.push("/Zi".to_owned());
    assert_eq!(run_cc_for(&config, &unsupported, &env).unwrap(), 11);
    assert!(!root.join("fallback-ran").exists());
}

#[test]
fn admit_scheduler_miss_off_returns_empty_without_leases() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().to_path_buf());
    config.scheduler = false;
    let store = Store::open(&config).unwrap();
    let (guard, hit) = admit_scheduler_miss(
        &config,
        &store,
        "key",
        FlightIdentity::cc("a.c"),
        "a.c",
        false,
        |_| true,
    );
    assert!(guard.is_empty());
    assert!(hit.is_none());
    assert!(
        !dir.path().join("scheduler").exists(),
        "off switch must not create lease files"
    );
}

#[test]
fn admit_scheduler_miss_on_owns_the_flight() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().to_path_buf());
    let store = Store::open(&config).unwrap();
    let (guard, hit) = admit_scheduler_miss(
        &config,
        &store,
        "key",
        FlightIdentity::rustc("owned", &["lib".into()], false),
        "owned",
        false,
        |_| true,
    );
    assert!(hit.is_none());
    assert!(
        !guard.is_empty(),
        "an enabled miss must take a flight and permit"
    );
}

fn spawn_flight_holder(dir: &std::path::Path, crate_name: &str, key: &str) -> std::process::Child {
    std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "wrapper::tests::hold_scheduler_flight_fixture",
            "--ignored",
            "--nocapture",
        ])
        .env("KACHE_TEST_SCHEDULER_ROOT", dir)
        .env("KACHE_TEST_FLIGHT_CRATE", crate_name)
        .env("KACHE_TEST_FLIGHT_KEY", key)
        .spawn()
        .unwrap()
}

fn wait_flight_ready(dir: &std::path::Path, child: &mut std::process::Child) {
    let ready = dir.join("lock-ready");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !ready.exists() && std::time::Instant::now() < deadline {
        assert!(
            child.try_wait().unwrap().is_none(),
            "scheduler fixture exited before becoming ready"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(ready.exists(), "scheduler fixture did not become ready");
}

/// The owner dies before publishing. All four peers must have actually found
/// the flight held before we kill it. The winner publishes a fixture rlib.
#[test]
fn admit_scheduler_miss_recovers_once_after_owner_is_killed() {
    let dir = tempfile::tempdir().unwrap();
    let crate_name = "seed";
    let key = "recovery-key";
    let mut child = spawn_flight_holder(dir.path(), crate_name, key);
    wait_flight_ready(dir.path(), &mut child);

    let (waiting, blocked) = std::sync::mpsc::channel();
    let (done, results) = std::sync::mpsc::channel();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let cache = dir.path().to_path_buf();
        let waiting = waiting.clone();
        let done = done.clone();
        workers.push(std::thread::spawn(move || {
            let config = test_config(cache.clone());
            let store = Store::open(&config).unwrap();
            let args = rustc_args(&["rustc", "--crate-name", crate_name, "lib.rs"]);
            scheduler::COMPILE_WAIT_OBSERVER.set(Some(waiting));
            let (guard, hit) = admit_scheduler_miss_with(
                &config,
                key,
                FlightIdentity::rustc(crate_name, &["lib".into()], false),
                crate_name,
                false,
                || rustc_diagnostics::usable_entry(&store, &args, key, &[]).unwrap(),
            );
            // A peer can publish between a failed recheck and admission.
            // The key claim then finds its entry, just as in the wrapper.
            let (compiled, meta) = if let Some((_, meta)) = hit {
                assert!(guard.is_empty());
                (false, meta)
            } else {
                assert!(!guard.is_empty());
                match claim_rustc_build(&store, &args, key, &[]).unwrap() {
                    RustcClaim::Acquired(_lock) => (true, seed_store_entry(&cache, key).2),
                    RustcClaim::Committed(_, meta) => (false, *meta),
                    RustcClaim::Contended => panic!("two peers admitted at once"),
                }
            };
            assert_eq!(meta.cache_key, key);
            assert_eq!(meta.stdout, "stdout-diag");
            done.send(compiled).unwrap();
        }));
    }
    drop(waiting);
    drop(done);
    let timeout = std::time::Duration::from_secs(8);
    let all_blocked = (0..4).all(|_| blocked.recv_timeout(timeout).is_ok());
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    assert!(all_blocked, "four peers must wait on the original owner");

    let mut compiles = 0;
    for _ in 0..4 {
        compiles += usize::from(results.recv_timeout(timeout).expect("peer did not recover"));
    }
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(compiles, 1, "one peer must replace the killed owner");
}

#[test]
fn admit_scheduler_miss_recheck_returns_accepted_meta() {
    let dir = tempfile::tempdir().unwrap();
    let crate_name = "recheck_accept";
    let key = "recheck-accept-key";
    let (_config, store, seeded) = seed_store_entry(dir.path(), key);
    let expected_key = seeded.cache_key.clone();
    drop(store);
    let mut child = spawn_flight_holder(dir.path(), crate_name, key);
    wait_flight_ready(dir.path(), &mut child);

    let cache = dir.path().to_path_buf();
    let waiter = std::thread::spawn(move || {
        let config = test_config(cache);
        let store = Store::open(&config).unwrap();
        admit_scheduler_miss(
            &config,
            &store,
            key,
            FlightIdentity::rustc(crate_name, &["lib".into()], false),
            crate_name,
            false,
            |_| true,
        )
    });
    std::thread::sleep(std::time::Duration::from_millis(200));
    std::fs::write(dir.path().join("go"), b"go").unwrap();
    let (guard, hit) = waiter.join().unwrap();
    assert!(
        guard.is_empty(),
        "a Recheck hit must not keep the flight or permit"
    );
    let hit = hit.expect("accepted Recheck meta");
    assert_eq!(hit.cache_key, expected_key);
    let _ = child.wait();
}

#[test]
fn admit_scheduler_miss_recheck_skips_rejected_meta() {
    let dir = tempfile::tempdir().unwrap();
    let crate_name = "recheck_reject";
    let key = "recheck-reject-key";
    let (_config, store, _seeded) = seed_store_entry(dir.path(), key);
    drop(store);
    let mut child = spawn_flight_holder(dir.path(), crate_name, key);
    wait_flight_ready(dir.path(), &mut child);

    let cache = dir.path().to_path_buf();
    let waiter = std::thread::spawn(move || {
        let config = test_config(cache);
        let store = Store::open(&config).unwrap();
        admit_scheduler_miss(
            &config,
            &store,
            key,
            FlightIdentity::rustc(crate_name, &["lib".into()], false),
            crate_name,
            false,
            |_| false,
        )
    });
    std::thread::sleep(std::time::Duration::from_millis(200));
    std::fs::write(dir.path().join("go"), b"go").unwrap();
    let (guard, hit) = waiter.join().unwrap();
    assert!(
        hit.is_none(),
        "a rejecting predicate must not restore the stored meta"
    );
    assert!(
        !guard.is_empty(),
        "rejected Recheck must loop and compile as the next owner"
    );
    let _ = child.wait();
}

#[test]
#[ignore = "subprocess fixture for admit_scheduler_miss recheck tests"]
fn hold_scheduler_flight_fixture() {
    let root = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").expect("fixture root"));
    let crate_name = std::env::var("KACHE_TEST_FLIGHT_CRATE").expect("fixture crate name");
    let key = std::env::var("KACHE_TEST_FLIGHT_KEY").expect("fixture cache key");
    let identity = FlightIdentity::rustc(&crate_name, &["lib".into()], false).with_key(&key);
    let guard = match scheduler::begin_miss(&root, true, &identity, &crate_name, false, None) {
        scheduler::BeginMiss::Compile(guard) => guard,
        scheduler::BeginMiss::Recheck => panic!("fixture must own the flight"),
    };
    std::fs::write(root.join("lock-ready"), b"ready").unwrap();
    let go = root.join("go");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !go.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(guard);
}

/// A key derived from the emitted dep-info arms the too-new guard even
/// with the modified-input guard off: the compile already ran, so an input
/// written since it started may not match what rustc read. The fingerprints
/// it takes are no evidence from before the compile.
#[test]
fn a_key_from_emitted_dep_info_always_arms_the_too_new_guard() {
    if std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipped: no rustc");
        return;
    }
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.modified_input_guard = false;
    config.input_predictions = true;
    let src = dir.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    let lib = src.join("lib.rs");
    let out = dir.path().join("debug").join("deps");
    std::fs::create_dir_all(&out).unwrap();
    let args = RustcCompiler::new()
        .parse(&s(&[
            "rustc",
            "--crate-name",
            "kt",
            lib.to_str().unwrap(),
            "--emit=dep-info,metadata",
            "--out-dir",
            out.to_str().unwrap(),
        ]))
        .unwrap();
    let invocation_start_ns = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(&lib, "pub fn v() {}\n").unwrap();
    let closure = crate::cache_key::DepInfo {
        source_files: vec![lib.clone()],
        env_deps: Vec::new(),
    };
    let compiler = RustcCompiler::new();
    let keyed = compute_rustc_cache_key(
        &config,
        &compiler,
        &args,
        None,
        invocation_start_ns,
        None,
        &KeyEnv::default(),
        ExtraInputsKey::default(),
        KeyDiscovery::Emitted(closure, None),
        &mut KeyEventRecord::default(),
    )
    .unwrap();
    assert!(!keyed.cache_key.is_empty());
    assert!(!keyed.deferred);
    assert!(
        keyed.key_too_new,
        "a source written after the invocation started is too new"
    );
    assert!(keyed.guard_inputs.is_empty(), "{:?}", keyed.guard_inputs);
    let hashed = keyed.hashed_after_compile.expect("a key after the compile");
    assert!(
        hashed
            .iter()
            .any(|input| Path::new(&input.fingerprint.path) == lib),
        "{hashed:?}"
    );
    assert!(
        keyed
            .written_sources
            .iter()
            .any(|input| Path::new(&input.path) == lib),
        "the written source is found by its dep-info path: {:?}",
        keyed.written_sources
    );
}

/// Only a compile that reports its dep-info may start before its key. One
/// that links is suspended while it is keyed, which needs Linux to show it
/// stopped and childless: a stopped rustc must not leave a linker behind.
#[test]
fn a_compile_that_reports_its_dep_info_is_stopped_on_a_hit() {
    let parse = |crate_type: &str, json: bool| {
        let mut argv = vec![
            "rustc",
            "--crate-name",
            "x",
            "src/lib.rs",
            "--crate-type",
            crate_type,
            "--emit=dep-info,metadata,link",
        ];
        if json {
            argv.extend(["--error-format=json", "--json=artifacts"]);
        }
        RustcArgs::parse(&argv.iter().map(|a| a.to_string()).collect::<Vec<_>>()).unwrap()
    };
    assert!(stop_on_hit_allowed(&parse("lib", true)));
    assert!(stop_on_hit_allowed(&parse("rlib", true)));
    assert!(!stop_on_hit_allowed(&parse("lib", false)));
    for linked in ["bin", "proc-macro", "cdylib", "dylib"] {
        assert_eq!(
            stop_on_hit_allowed(&parse(linked, true)),
            cfg!(target_os = "linux"),
            "{linked}"
        );
        assert!(!stop_on_hit_allowed(&parse(linked, false)), "{linked}");
    }
}

#[test]
fn a_rederivation_never_waits_on_a_discovery_flight() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.scheduler = true;
    let flights = |discovery: KeyDiscovery| discovery_flight_dir(&config, &discovery);
    assert_eq!(
        flights(KeyDiscovery::Immediate),
        Some(config.cache_dir.clone())
    );
    assert_eq!(
        flights(KeyDiscovery::Deferrable { stop_on_hit: true }),
        Some(config.cache_dir.clone())
    );
    assert_eq!(
        flights(KeyDiscovery::Rederived),
        None,
        "the caller may already hold the flight"
    );
    config.scheduler = false;
    assert_eq!(
        discovery_flight_dir(&config, &KeyDiscovery::Immediate),
        None
    );
}

/// A predicted key that missed is re-derived while the invocation may
/// still hold the unit's discovery flight. A flight lock is not
/// re-entrant, so joining it again would wait on itself for the whole
/// flight timeout. The re-derivation must not join one at all.
#[test]
fn a_rederived_key_holds_no_discovery_flight() {
    if std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipped: no rustc");
        return;
    }
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.scheduler = true;
    config.input_predictions = true;
    let store = Store::open(&config).unwrap();
    let lib = dir.path().join("src/lib.rs");
    std::fs::create_dir_all(lib.parent().unwrap()).unwrap();
    std::fs::write(&lib, "pub fn v() {}\n").unwrap();
    let out = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(&out).unwrap();
    let args = RustcCompiler::new()
        .parse(&s(&[
            "rustc",
            "--crate-name",
            "kt",
            lib.to_str().unwrap(),
            "--crate-type",
            "lib",
            "--emit=dep-info,metadata",
            "--out-dir",
            out.to_str().unwrap(),
        ]))
        .unwrap();
    let mut key_record = KeyEventRecord::default();
    let keyed = recompute_key_without_prediction(
        &config,
        &RustcCompiler::new(),
        &args,
        None,
        0,
        Some(&store),
        &KeyEnv::default(),
        None,
        None,
        &mut key_record,
    )
    .unwrap();
    assert!(!keyed.cache_key.is_empty());
    assert_eq!(
        key_record.fields, keyed.outputs.fields,
        "the event records the re-derived key"
    );
    assert!(
        keyed.discovery_flight.is_none(),
        "a re-derivation joined a discovery flight"
    );
    let with_extra_inputs = recompute_key_without_prediction(
        &config,
        &RustcCompiler::new(),
        &args,
        None,
        0,
        Some(&store),
        &KeyEnv::default(),
        Some("extra-inputs-digest"),
        None,
        &mut KeyEventRecord::default(),
    )
    .unwrap();
    assert_ne!(
        with_extra_inputs.cache_key, keyed.cache_key,
        "the re-derived key keeps the extra inputs"
    );
}

/// A predicted key that missed is re-derived, or keyed from the closure a
/// running compile emits and stopped on a hit. Both keys fold the build
/// script's declared inputs, and fold them the same way, so the probe can
/// never match an entry stored without them.
#[test]
fn the_stop_on_hit_probe_and_the_rederived_key_fold_the_declared_inputs() {
    if std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .is_err()
    {
        eprintln!("skipped: no rustc");
        return;
    }
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().join("cache"));
    config.input_predictions = true;
    let store = Store::open(&config).unwrap();
    let lib = dir.path().join("src/lib.rs");
    std::fs::create_dir_all(lib.parent().unwrap()).unwrap();
    std::fs::write(&lib, "pub fn v() {}\n").unwrap();
    let out = dir.path().join("target/debug/deps");
    std::fs::create_dir_all(&out).unwrap();
    let args = RustcCompiler::new()
        .parse(&s(&[
            "rustc",
            "--crate-name",
            "kt",
            lib.to_str().unwrap(),
            "--crate-type",
            "lib",
            "--emit=dep-info,metadata",
            "--out-dir",
            out.to_str().unwrap(),
        ]))
        .unwrap();
    let compiler = RustcCompiler::new();
    let key_env = KeyEnv::default();
    let declared = BuildScriptInputs {
        snapshot: Some(crate::build_script_inputs::Snapshot::with_digest(
            "declared",
        )),
        ..BuildScriptInputs::default()
    };
    let undeclared = BuildScriptInputs::default();
    let probe = |inputs: &BuildScriptInputs| {
        let ctx = CompileFirst {
            config: &config,
            compiler: &compiler,
            args: &args,
            start: std::time::Instant::now(),
            invocation_start_ns: 0,
            extra_inputs: None,
            extra_inputs_hash_stats: FileHashStats::default(),
            extra_inputs_too_new: false,
            extra_inputs_key_ms: 0,
            build_script_inputs: inputs,
            workspace_root: None,
            store: &store,
            key_env: &key_env,
            crate_name: "kt",
            event_root: "root",
        };
        let closure = crate::cache_key::DepInfo {
            source_files: vec![lib.clone()],
            env_deps: Vec::new(),
        };
        stop_on_hit_key(&ctx, closure, None).unwrap().cache_key
    };
    let rederive = |digest: Option<&str>| {
        recompute_key_without_prediction(
            &config,
            &compiler,
            &args,
            None,
            0,
            Some(&store),
            &key_env,
            None,
            digest,
            &mut KeyEventRecord::default(),
        )
        .unwrap()
        .cache_key
    };
    let probed = probe(&declared);
    assert_ne!(probed, probe(&undeclared));
    assert_eq!(probe(&undeclared), rederive(None));
    assert_eq!(probed, rederive(Some("declared")));
}

/// The key folded a build script's declared inputs before the compile. When
/// they read differently afterwards, the result is not stored.
#[test]
fn declared_inputs_that_moved_during_the_compile_are_caught() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let config = test_config(root.join("cache"));
    let store = Store::open(&config).unwrap();
    let package = root.join("app");
    std::fs::create_dir_all(package.join("data")).unwrap();
    std::fs::write(package.join("data/value.txt"), "v1").unwrap();
    let out_dir = root.join("target/debug/build/app-0123456789abcdef/out");
    std::fs::create_dir_all(&out_dir).unwrap();
    let stdout = out_dir.with_file_name("output");
    std::fs::write(&stdout, "cargo:rerun-if-changed=data/value.txt\n").unwrap();
    let deps = root.join("target/debug/deps");
    let args = RustcCompiler::new()
        .parse(&s(&[
            "rustc",
            "--crate-name",
            "app",
            "src/lib.rs",
            "--out-dir",
            deps.to_str().unwrap(),
        ]))
        .unwrap();
    let vars: std::collections::HashMap<&str, OsString> = [
        ("OUT_DIR", out_dir.clone().into_os_string()),
        ("CARGO_MANIFEST_DIR", package.clone().into_os_string()),
        ("CARGO_PKG_NAME", OsString::from("app")),
    ]
    .into_iter()
    .collect();
    let located =
        crate::build_script_inputs::locate(&args, &|name| vars.get(name).cloned(), None, false)
            .expect("the unit's own build script");
    let before = |located: crate::build_script_inputs::Located| {
        let mut hasher = store.file_hasher();
        hasher.arm_too_new_guard(1, 0);
        let crate::build_script_inputs::Resolved::Folded(snapshot) =
            resolve_located_build_script_inputs(&config, &args, &store, &located, &hasher, None)
                .unwrap()
        else {
            panic!("the declared inputs fold");
        };
        BuildScriptInputs {
            located: Some(located),
            snapshot: Some(snapshot),
            ..BuildScriptInputs::default()
        }
    };
    let moved = |inputs: &BuildScriptInputs| {
        build_script_inputs_moved(&config, &args, &store, inputs, None)
    };
    assert!(
        !moved(&BuildScriptInputs::default()),
        "nothing folded, nothing to check"
    );
    let snapshot = before(located.clone());
    assert!(!moved(&snapshot), "nothing changed");
    std::fs::write(package.join("data/value.txt"), "v2").unwrap();
    assert!(moved(&snapshot), "a declared file changed");

    let snapshot = before(located.clone());
    std::fs::remove_file(&stdout).unwrap();
    assert!(moved(&snapshot), "Cargo's record of the run went away");
    std::fs::write(&stdout, "cargo:rerun-if-changed=data/value.txt\n").unwrap();

    let snapshot = before(located);
    std::fs::File::create(&stdout)
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    assert!(moved(&snapshot), "the record can no longer be read");
}

/// A hit restores a unit without its incremental state, so it counts as the
/// unit's first build: the next edit seeds at once instead of only teaching
/// the policy.
#[test]
fn a_hit_counts_as_the_build_an_edit_seeds_from() {
    let dir = tempfile::tempdir().unwrap();
    let deps = dir.path().join("target/debug/deps");
    let incremental = dir.path().join("target/debug/incremental");
    std::fs::create_dir_all(&deps).unwrap();
    std::fs::create_dir_all(&incremental).unwrap();
    let args = RustcArgs::parse(&[
        "/toolchain/bin/rustc".to_string(),
        "--crate-name".to_string(),
        "sample".to_string(),
        "src/lib.rs".to_string(),
        "--out-dir".to_string(),
        deps.display().to_string(),
        format!("-Cincremental={}", incremental.display()),
        "-Cextra-filename=-1234abcd".to_string(),
    ])
    .unwrap();
    let unit = AdaptiveUnit::eligible(&args, b"").unwrap();
    let fields = |sources: &str| {
        std::collections::BTreeMap::from(
            [
                ("args", "stable"),
                ("compiler", "compiler"),
                ("externs", "extern-a"),
                ("sources", sources),
            ]
            .map(|(name, value)| (name.to_string(), value.to_string())),
        )
    };
    let key = |label: &str| blake3::hash(label.as_bytes()).to_hex().to_string();

    observe_adaptive_hit(Some(&unit), Some(&fields("source-a")), &key("hit"));

    let lease = unit
        .try_seed(&key("edit"), &fields("source-b"))
        .expect("the first edit after a hit seeds");
    assert_eq!(lease.kind(), crate::incremental_policy::LeaseKind::Seed);
}

#[test]
fn recorded_object_output_keeps_a_path_and_drops_an_empty_one() {
    assert_eq!(super::recorded_object_output(None), "");
    assert_eq!(super::recorded_object_output(Some(PathBuf::new())), "");
    assert_eq!(
        super::recorded_object_output(Some(PathBuf::from("a.o"))),
        "a.o"
    );
}

#[test]
fn a_passthrough_reason_is_classified_on_the_event() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let event = super::build_event_details(
        &config,
        EventInputs::new("/repo", "foo.c", EventResult::Passthrough, 10)
            .passthrough_reason("unsupported|cc link mode".to_string()),
    );
    assert_eq!(event.schema, 32);
    assert_eq!(event.miss_reason, crate::events::MissReason::Unsupported);
    let hit = super::build_event_details(
        &config,
        EventInputs::new("/repo", "foo.c", EventResult::LocalHit, 10),
    );
    assert_eq!(hit.miss_reason, crate::events::MissReason::None);
    assert!(
        serde_json::to_value(&hit)
            .unwrap()
            .get("miss_reason")
            .is_none()
    );
}

// ---- read-only store ------------------------------------------------------

/// `readonly_store` adds the other store, opened read-only, after this
/// process's own; never this process's own store, and nothing when unset or
/// when it cannot be opened.
#[test]
fn readonly_store_is_opened_read_only_after_the_own_store() {
    let host = tempfile::tempdir().unwrap();
    let host_store = Store::open(&test_config(host.path().to_path_buf())).unwrap();
    let job = tempfile::tempdir().unwrap();
    let mut cfg = test_config(job.path().to_path_buf());
    let route = Path::new("/unmapped/out.rlib");

    cfg.readonly_store = Some(host.path().to_path_buf());
    let (primary, fallbacks) = super::open_primary_and_fallback(&cfg, route).unwrap();
    assert!(
        !primary.is_read_only(),
        "the job's own store stays the one it writes"
    );
    assert_eq!(fallbacks.len(), 1);
    assert!(fallbacks[0].is_read_only());

    cfg.readonly_store = Some(job.path().to_path_buf());
    let (_, fallbacks) = super::open_primary_and_fallback(&cfg, route).unwrap();
    assert!(
        fallbacks.is_empty(),
        "a store is never its own read-only fallback"
    );

    cfg.readonly_store = Some(host.path().join("missing"));
    let (_, fallbacks) = super::open_primary_and_fallback(&cfg, route).unwrap();
    assert!(
        fallbacks.is_empty(),
        "a store that cannot be opened is no tier"
    );
    assert!(!host.path().join("missing").exists());

    cfg.readonly_store = None;
    let (_, fallbacks) = super::open_primary_and_fallback(&cfg, route).unwrap();
    assert!(fallbacks.is_empty());
    drop(host_store);
}

/// The own store answers first; the read-only store serves what it lacks.
#[test]
fn lookup_local_entry_reads_the_readonly_store_last() {
    let dir = tempfile::tempdir().unwrap();
    let own = Store::open(&test_config(dir.path().join("own"))).unwrap();
    let host_cfg = test_config(dir.path().join("host"));
    let host = Store::open(&host_cfg).unwrap();
    put_test_entry(&host, dir.path(), "host-key");
    put_test_entry(&host, dir.path(), "both-key");
    put_test_entry(&own, dir.path(), "both-key");
    let readonly = [Store::open_read_only(&host_cfg).unwrap()];

    let (store, _) = super::lookup_local_entry(&own, &readonly, "host-key")
        .unwrap()
        .expect("served from the read-only store");
    assert!(store.is_read_only());
    let (store, _) = super::lookup_local_entry(&own, &readonly, "both-key")
        .unwrap()
        .expect("served from the own store");
    assert!(!store.is_read_only());
    assert!(
        super::lookup_local_entry(&own, &readonly, "no-key")
            .unwrap()
            .is_none()
    );
}

/// A hit from a read-only store is restored as a private copy: the target
/// never shares the other store's blob inode, even for an rlib, which a hit
/// from the own store hardlinks.
#[cfg(unix)]
#[test]
fn a_read_only_store_restores_by_copy() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let owner = Store::open(&config).unwrap();
    let hash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    create_blob(&owner, hash, b"rlib bytes");
    let readonly = Store::open_read_only(&config).unwrap();
    let cached = cached_file("libfoo.rlib", hash);
    let platform = platform::current();
    let restore = |store: &Store, target: &Path| {
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        materialize_cached_artifact(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            store,
            &cached,
            target,
            ArtifactKind::Library,
            None,
            dir.path(),
            dir.path(),
            None,
            &[],
            &*platform,
            "test restore",
            RustDepInfo::Unvalidated(None),
        )
        .unwrap();
    };
    let blob = owner.blob_path(hash);

    let from_readonly = dir.path().join("t1").join("libfoo.rlib");
    restore(&readonly, &from_readonly);
    assert_eq!(std::fs::read(&from_readonly).unwrap(), b"rlib bytes");
    assert_ne!(
        std::fs::metadata(&from_readonly).unwrap().ino(),
        std::fs::metadata(&blob).unwrap().ino(),
        "a read-only store's blob is never hardlinked into a target"
    );
    assert_eq!(std::fs::metadata(&blob).unwrap().nlink(), 1);
    let mode = std::fs::metadata(&from_readonly)
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o111, 0, "an rlib must not become executable");
    assert_ne!(mode & 0o200, 0, "a private copy must be writable");
    std::fs::write(&from_readonly, b"changed target").unwrap();
    assert_eq!(std::fs::read(&blob).unwrap(), b"rlib bytes");
}

#[cfg(unix)]
#[test]
fn readonly_metadata_restores_honor_private_creation_permissions() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    const CHILD: &str = "KACHE_TEST_PRIVATE_READONLY_METADATA_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "wrapper::tests::readonly_metadata_restores_honor_private_creation_permissions",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "private read-only metadata child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    // The child runs only this test, keeping umask changes out of the suite.
    unsafe { libc::umask(0o077) };
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let owner = Store::open(&config).unwrap();
    let bytes = b"private metadata";
    let hash = blake3::hash(bytes).to_hex().to_string();
    create_blob(&owner, &hash, bytes);
    let blob = owner.blob_path(&hash);
    std::fs::set_permissions(&blob, std::fs::Permissions::from_mode(0o444)).unwrap();
    let readonly = Store::open_read_only(&config).unwrap();
    let target_dir = dir.path().join("target");
    std::fs::create_dir(&target_dir).unwrap();
    std::fs::set_permissions(&target_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let target = target_dir.join("libfoo.rmeta");
    let cached = cached_file("libfoo.rmeta", &hash);
    let platform = platform::current();
    materialize_cached_artifact(
        crate::config::DEFAULT_RESTORE_MAX_SIZE,
        &readonly,
        &cached,
        &target,
        ArtifactKind::Metadata,
        None,
        dir.path(),
        dir.path(),
        None,
        &[],
        &*platform,
        "test private metadata restore",
        RustDepInfo::Unvalidated(None),
    )
    .unwrap();
    let metadata = std::fs::metadata(&target).unwrap();
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    assert_ne!(metadata.ino(), std::fs::metadata(&blob).unwrap().ino());
    std::fs::write(&target, b"changed").unwrap();
    assert_eq!(std::fs::read(&blob).unwrap(), bytes);
    assert_eq!(
        std::fs::metadata(&blob).unwrap().permissions().mode() & 0o777,
        0o444
    );
}

#[cfg(unix)]
#[test]
fn readonly_restore_keeps_executable_and_transformed_file_modes() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let owner = Store::open(&config).unwrap();
    let readonly = Store::open_read_only(&config).unwrap();
    let platform = platform::current();
    for (name, content, kind, shared_loadable, executable) in [
        (
            "build-script",
            b"binary bytes".as_slice(),
            ArtifactKind::Executable,
            None,
            true,
        ),
        (
            "shared-build-script",
            b"shared binary".as_slice(),
            ArtifactKind::Executable,
            Some(ArtifactKind::Executable),
            true,
        ),
        (
            "foo.d",
            b"foo: __kache_cwd__/src/lib.rs\n".as_slice(),
            ArtifactKind::DepInfo,
            None,
            false,
        ),
    ] {
        let hash = blake3::hash(content).to_hex().to_string();
        create_blob(&owner, &hash, content);
        let blob = owner.blob_path(&hash);
        std::fs::set_permissions(
            &blob,
            std::fs::Permissions::from_mode(if executable { 0o555 } else { 0o444 }),
        )
        .unwrap();
        let mut cached = cached_file(name, &hash);
        cached.size = content.len() as u64;
        cached.executable = executable;
        let target = dir.path().join(name);
        let result = materialize_cached_artifact(
            crate::config::DEFAULT_RESTORE_MAX_SIZE,
            &readonly,
            &cached,
            &target,
            kind,
            shared_loadable,
            dir.path(),
            dir.path(),
            None,
            &[],
            &*platform,
            "test restore",
            RustDepInfo::Unvalidated(None),
        )
        .unwrap();
        let target_meta = std::fs::metadata(&target).unwrap();
        assert_ne!(target_meta.ino(), std::fs::metadata(&blob).unwrap().ino());
        assert_eq!(target_meta.permissions().mode() & 0o111 != 0, executable);
        assert_ne!(target_meta.permissions().mode() & 0o200, 0);
        if kind == ArtifactKind::DepInfo {
            assert_eq!(result, RestoredBytes::Rewritten);
            assert!(
                !std::fs::read_to_string(&target)
                    .unwrap()
                    .contains("__kache_cwd__")
            );
        } else {
            assert_eq!(std::fs::read(&target).unwrap(), content);
        }
        assert_eq!(std::fs::read(&blob).unwrap(), content);
    }
}

fn rebuilt_test_artifacts() -> ArtifactSet {
    ArtifactSet::new(vec![
        crate::compiler::Artifact {
            path: PathBuf::from("/actual/deps/example.d"),
            store_name: "staged-dep-info.d".into(),
            kind: ArtifactKind::DepInfo,
            required: true,
        },
        crate::compiler::Artifact {
            path: PathBuf::from("/actual/deps/libexample.rlib"),
            store_name: "staged-library.rlib".into(),
            kind: ArtifactKind::Library,
            required: true,
        },
        crate::compiler::Artifact {
            path: PathBuf::from("/actual/deps/libexample.rmeta"),
            store_name: "staged-metadata.rmeta".into(),
            kind: ArtifactKind::Metadata,
            required: true,
        },
    ])
}

#[test]
fn rebuilt_event_uses_actual_outputs_for_success_even_without_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let artifacts = rebuilt_test_artifacts();
    for result in [
        EventResult::Miss,
        EventResult::Dup,
        EventResult::Skipped,
        EventResult::Passthrough,
    ] {
        let event = build_event_details(
            &config,
            EventInputs::new("/repo", "example", result, 10)
                .keyed("observed-input-key", 0, FileHashStats::default())
                .store_error("cannot store".into())
                .rebuilt(true, &artifacts, Some("cargo-package-name".into())),
        );
        assert_eq!(event.schema, 32);
        assert_eq!(event.rebuilt_package.as_deref(), Some("cargo-package-name"));
        assert_eq!(
            event.rebuilt_fingerprint.as_deref(),
            Some("observed-input-key")
        );
        assert_eq!(
            event.rebuilt_path.as_deref(),
            Some("/actual/deps/libexample.rlib")
        );
        assert_eq!(
            event.rebuilt_paths,
            vec![
                "/actual/deps/example.d",
                "/actual/deps/libexample.rlib",
                "/actual/deps/libexample.rmeta"
            ]
        );
        assert_eq!(event.store_error, "cannot store");
        let serialized = serde_json::to_value(&event).unwrap();
        assert_eq!(serialized["rebuilt_path"], "/actual/deps/libexample.rlib");
        assert_eq!(serialized["rebuilt_fingerprint"], "observed-input-key");
    }
}

#[test]
fn rebuilt_event_omits_claims_for_hits_failures_and_unobserved_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let artifacts = rebuilt_test_artifacts();
    for (result, success, outputs) in [
        (EventResult::LocalHit, true, &artifacts),
        (EventResult::RemoteHit, true, &artifacts),
        (EventResult::PrefetchHit, true, &artifacts),
        (EventResult::Error, true, &artifacts),
        (EventResult::Miss, false, &artifacts),
        (EventResult::Miss, true, &ArtifactSet::default()),
    ] {
        let event = build_event_details(
            &config,
            EventInputs::new("/repo", "example", result, 1)
                .keyed("key", 0, FileHashStats::default())
                .rebuilt(success, outputs, Some("package".into())),
        );
        assert!(event.rebuilt_package.is_none());
        assert!(event.rebuilt_fingerprint.is_none());
        assert!(event.rebuilt_path.is_none());
        assert!(event.rebuilt_paths.is_empty());
        let json = serde_json::to_value(event).unwrap();
        for field in [
            "rebuilt_package",
            "rebuilt_fingerprint",
            "rebuilt_path",
            "rebuilt_paths",
        ] {
            assert!(json.get(field).is_none(), "{field}: {json}");
        }
    }
    // Build-script execution only supplies package attribution, never outputs.
    let event = build_event_details(
        &config,
        EventInputs::new("/repo", "build-script", EventResult::Miss, 1).package("package".into()),
    );
    assert_eq!(event.package, "package");
    assert!(event.rebuilt_paths.is_empty());
}

#[test]
fn rebuilt_event_keeps_unknown_package_and_unkeyed_fingerprint_absent() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    let event = build_event_details(
        &config,
        EventInputs::new("/repo", "source.c", EventResult::Miss, 1).rebuilt(
            true,
            &rebuilt_test_artifacts(),
            None,
        ),
    );
    assert!(event.rebuilt_package.is_none());
    assert!(event.rebuilt_fingerprint.is_none());
    assert!(event.rebuilt_path.is_some());
    let outputs = ArtifactSet::new(
        [
            ArtifactKind::DebugBundle,
            ArtifactKind::DebugBundleManifest,
            ArtifactKind::DebugBundleFile,
        ]
        .into_iter()
        .map(|kind| crate::compiler::Artifact {
            path: PathBuf::from("/staging/temp.dsym.tar"),
            store_name: "bundle.tar".into(),
            kind,
            required: false,
        })
        .collect(),
    );
    let event = build_event_details(
        &config,
        EventInputs::new("/repo", "example", EventResult::Miss, 1)
            .keyed("key", 0, FileHashStats::default())
            .rebuilt(true, &outputs, Some(String::new())),
    );
    assert!(event.rebuilt_paths.is_empty());
    assert!(event.rebuilt_path.is_none());
    assert!(event.rebuilt_package.is_none());
    assert!(event.rebuilt_fingerprint.is_none());
}

#[test]
fn rebuilt_cc_and_nvcc_primary_is_observed_object_not_depinfo() {
    for suffix in [".o", ".obj", ".ptx"] {
        let object = format!("/compiler/result{suffix}");
        let outputs = ArtifactSet::new(vec![
            crate::compiler::Artifact {
                path: PathBuf::from("/compiler/result.d"),
                store_name: "result.d".into(),
                kind: ArtifactKind::DepInfo,
                required: true,
            },
            crate::compiler::Artifact {
                path: PathBuf::from(&object),
                store_name: "result".into(),
                kind: ArtifactKind::Object,
                required: true,
            },
        ]);
        let rebuilt = RebuiltArtifacts::observed(true, &outputs, Some("native-package".into()));
        assert_eq!(rebuilt.primary.as_deref(), Some(object.as_str()));
        assert_eq!(
            rebuilt.paths,
            vec!["/compiler/result.d".to_string(), object]
        );
        assert_eq!(rebuilt.package.as_deref(), Some("native-package"));
    }
}

#[test]
fn rebuilt_primary_handles_each_linked_artifact_kind_and_metadata_only() {
    for kind in [
        ArtifactKind::Executable,
        ArtifactKind::DynamicLibrary,
        ArtifactKind::WasmModule,
        ArtifactKind::Metadata,
        ArtifactKind::Other("llvm-ir"),
    ] {
        let outputs = ArtifactSet::new(vec![crate::compiler::Artifact {
            path: PathBuf::from("/actual/output"),
            store_name: "store-name".into(),
            kind,
            required: true,
        }]);
        let rebuilt = RebuiltArtifacts::observed(true, &outputs, Some(String::new()));
        assert_eq!(rebuilt.primary.as_deref(), Some("/actual/output"));
        assert_eq!(rebuilt.paths, vec!["/actual/output"]);
        assert!(rebuilt.package.is_none());
    }
}

#[test]
fn rebuilt_metadata_is_primary_in_a_check_without_link_outputs() {
    let all = rebuilt_test_artifacts();
    let outputs = ArtifactSet::new(
        all.outputs()
            .iter()
            .filter(|a| a.kind != ArtifactKind::Library)
            .cloned()
            .collect(),
    );
    let rebuilt = RebuiltArtifacts::observed(true, &outputs, None);
    assert_eq!(
        rebuilt.primary.as_deref(),
        Some("/actual/deps/libexample.rmeta")
    );
    assert_eq!(
        rebuilt.paths,
        vec!["/actual/deps/example.d", "/actual/deps/libexample.rmeta"]
    );
}

#[test]
fn cc_publication_candidate_requires_success_before_recording_handoff_outputs() {
    let artifacts = rebuilt_test_artifacts();
    for (exit, has_outputs, inputs_changed, peer_committed, publishes) in [
        (0, true, false, false, true),
        (1, true, false, false, false),
        (0, false, false, false, false),
        (0, true, true, false, false),
        (0, true, false, true, false),
    ] {
        let clean = should_store_cc_result(exit, has_outputs);
        let candidate = cc_store_candidate(clean, inputs_changed, peer_committed);
        assert_eq!(cc_store_decision(candidate, true).should_store, publishes);
        let rebuilt =
            RebuiltArtifacts::observed(candidate, &artifacts, Some("native-package".into()));
        if publishes {
            assert_eq!(
                rebuilt.primary.as_deref(),
                Some("/actual/deps/libexample.rlib")
            );
            assert_eq!(
                rebuilt.paths,
                vec![
                    "/actual/deps/example.d",
                    "/actual/deps/libexample.rlib",
                    "/actual/deps/libexample.rmeta"
                ]
            );
            assert_eq!(rebuilt.package.as_deref(), Some("native-package"));
        } else {
            assert!(rebuilt.paths.is_empty());
            assert!(rebuilt.primary.is_none());
            assert!(rebuilt.package.is_none());
        }
    }
}

#[cfg(unix)]
#[test]
fn cc_successful_compile_and_handoff_preserve_actual_rebuilt_outputs() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("observed.c");
    let object = dir.path().join("observed.o");
    std::fs::write(&source, "int observed(void) { return 7; }\n").unwrap();
    // A key-first store refuses a source written just before it started.
    crate::test_support::settle_writes(&[&source]);
    let cc = crate::compiler::resolve_program_on_path("cc")
        .expect("the test runner requires a C compiler");
    let mut config = test_config(dir.path().join("cache"));
    config.deferred_discovery = false;
    config.daemon_publish = true;
    crate::daemon::prepare_daemon_socket_dir(&config, &config.socket_path()).unwrap();
    let run_lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(config.socket_path().with_extension("run.lock"))
        .unwrap();
    run_lock.lock().unwrap();
    let daemon = RemoteCheckReplyDaemon::with_reply(
        config.socket_path(),
        serde_json::json!({"ok":false,"error":"test daemon declines publication"}),
    );
    let argv = vec![
        cc.display().to_string(),
        "-c".into(),
        source.display().to_string(),
        "-o".into(),
        object.display().to_string(),
    ];
    assert_eq!(run_cc(&config, &argv).unwrap(), 0);
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    let path = object.to_string_lossy().into_owned();
    assert_eq!(events[0].rebuilt_path.as_deref(), Some(path.as_str()));
    assert_eq!(events[0].rebuilt_paths, vec![path.clone()]);
    assert_eq!(
        events[0].rebuilt_fingerprint.as_deref(),
        Some(events[0].cache_key.as_str())
    );
    let requests = daemon.recorded.lock().unwrap();
    let request = requests
        .iter()
        .find_map(|value| value.get("publish_cc_v2"))
        .expect("a successful eligible C compile must offer its outputs to the daemon");
    assert_eq!(request["event"]["rebuilt_path"], path);
    assert_eq!(request["event"]["rebuilt_paths"], serde_json::json!([path]));
    assert_eq!(
        request["event"]["rebuilt_fingerprint"],
        request["cache_key"]
    );
    drop(requests);
    run_lock.unlock().unwrap();
}

#[cfg(unix)]
#[test]
fn cc_failed_compile_does_not_claim_rebuilt_outputs_or_publish_handoff() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("broken.c");
    let object = dir.path().join("broken.o");
    std::fs::write(&source, "this is invalid C source @\n").unwrap();
    let cc = crate::compiler::resolve_program_on_path("cc")
        .expect("the test runner requires a C compiler");
    let mut config = test_config(dir.path().join("cache"));
    config.deferred_discovery = false;
    let argv = vec![
        cc.display().to_string(),
        "-c".into(),
        source.display().to_string(),
        "-o".into(),
        object.display().to_string(),
    ];
    assert_ne!(run_cc(&config, &argv).unwrap(), 0);
    let events = crate::events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert!(events[0].rebuilt_path.is_none());
    assert!(events[0].rebuilt_paths.is_empty());
    assert!(events[0].rebuilt_fingerprint.is_none());
    assert!(events[0].rebuilt_package.is_none());
    assert!(!object.exists());
}

#[test]
fn reused_workers_discard_unfinished_compile_and_event_state() {
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|threads| {
        for exit in [17, 31] {
            let barrier = &barrier;
            threads.spawn(move || {
                for _ in 0..2 {
                    let _request = InvocationWrapperScope::enter();
                    assert_eq!(PRECOMPILED_EXIT.with(std::cell::Cell::get), None);
                    assert_eq!(CC_PRECOMPILED_EXIT.with(std::cell::Cell::get), None);
                    assert!(crate::demand::take().is_empty());
                    assert!(crate::verify_compare::take_last_report().is_empty());
                    PRECOMPILED_EXIT.with(|slot| slot.set(Some(exit)));
                    CC_PRECOMPILED_EXIT.with(|slot| slot.set(Some(exit + 1)));
                    PRECOMPILED_REBUILT
                        .with(|slot| slot.borrow_mut().paths.push("rust-parent".into()));
                    CC_PRECOMPILED_REBUILT
                        .with(|slot| slot.borrow_mut().paths.push("cc-parent".into()));
                    crate::demand::record(&format!("parent-{exit}"));
                    crate::verify_compare::record_report(format!("parent-{exit}"));
                    barrier.wait();
                    let result = std::panic::catch_unwind(|| {
                        let _nested = InvocationWrapperScope::enter();
                        assert_eq!(PRECOMPILED_EXIT.with(std::cell::Cell::get), None);
                        assert_eq!(CC_PRECOMPILED_EXIT.with(std::cell::Cell::get), None);
                        assert!(PRECOMPILED_REBUILT.with(|slot| slot.borrow().paths.is_empty()));
                        assert!(CC_PRECOMPILED_REBUILT.with(|slot| slot.borrow().paths.is_empty()));
                        crate::demand::record("unfinished-child");
                        crate::verify_compare::record_report("unfinished-child".into());
                        PRECOMPILED_EXIT.with(|slot| slot.set(Some(99)));
                        CC_PRECOMPILED_EXIT.with(|slot| slot.set(Some(98)));
                        panic!("request failed before logging its event");
                    });
                    assert!(result.is_err());
                    assert_eq!(PRECOMPILED_EXIT.with(std::cell::Cell::get), Some(exit));
                    assert_eq!(
                        CC_PRECOMPILED_EXIT.with(std::cell::Cell::get),
                        Some(exit + 1)
                    );
                    assert_eq!(
                        PRECOMPILED_REBUILT.with(|slot| slot.borrow().paths.clone()),
                        ["rust-parent"]
                    );
                    assert_eq!(
                        CC_PRECOMPILED_REBUILT.with(|slot| slot.borrow().paths.clone()),
                        ["cc-parent"]
                    );
                    let demands = crate::demand::take();
                    assert_eq!(demands.len(), 1);
                    assert_eq!(demands[0].cache_key, format!("parent-{exit}"));
                    assert_eq!(
                        crate::verify_compare::take_last_report(),
                        format!("parent-{exit}")
                    );
                    // Leave all provisional compiler state populated. The next
                    // iteration must still begin as a fresh request.
                }
            });
        }
    });
}

#[cfg(unix)]
#[test]
fn successful_uncached_rustc_retires_only_its_unused_prestage() {
    let _lock = crate::test_support::process_state_test_lock();
    for exit in [7, 0] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let cache = root.join("cache");
        let donor = root.join("donor/target");
        let target = root.join("recipient/target");
        for checkout in [&donor, &target] {
            std::fs::create_dir_all(checkout.join("debug/deps")).unwrap();
            std::fs::create_dir_all(checkout.join("release/deps")).unwrap();
            std::fs::write(
                checkout.parent().unwrap().join("Cargo.toml"),
                "[package]\nname = \"demo\"\n",
            )
            .unwrap();
        }
        let blob = root.join("blob");
        std::fs::write(&blob, b"old executable").unwrap();
        let hash = blake3::hash(b"old executable").to_hex().to_string();
        let old_rel = Path::new("debug/deps/app-aaaaaaaaaaaaaaaa");
        let other_rel = Path::new("debug/deps/other-aaaaaaaaaaaaaaaa");
        let release_rel = Path::new("release/deps/app-aaaaaaaaaaaaaaaa");
        for rel in [old_rel, other_rel, release_rel] {
            crate::prestage::remember(
                &cache,
                &donor,
                &donor.join(rel),
                &hash,
                crate::prestage::MIN_BYTES,
            );
        }
        crate::prestage::stage(&cache, &target, |_| blob.clone());
        let staged = |rel: &Path| crate::prestage::staged_path(&target.join(rel), &hash).unwrap();
        let fingerprint = |path: &Path| {
            let mut name = path.as_os_str().to_owned();
            name.push(".fp");
            PathBuf::from(name)
        };
        assert!(staged(old_rel).is_file() && fingerprint(&staged(old_rel)).is_file());
        let compiler = root.join("rustc-fixture");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf '%s' 'new executable' > \"$PRESTAGE_OUTPUT\"\nexit \"$PRESTAGE_EXIT\"\n",
        );
        let output = target.join("debug/deps/app-bbbbbbbbbbbbbbbb");
        let source = root.join("main.rs");
        std::fs::write(&source, "fn main() {}\n").unwrap();
        let env = crate::invocation::InvocationEnv::from_parts(
            [
                ("PATH", "/usr/bin:/bin".to_string()),
                ("CARGO_PRIMARY_PACKAGE", "1".to_string()),
                ("PRESTAGE_OUTPUT", output.to_str().unwrap().to_string()),
                ("PRESTAGE_EXIT", exit.to_string()),
            ],
            Some(root.to_path_buf()),
            None,
            root.to_path_buf(),
        );
        let mut config = test_config(cache);
        config.cache_executables = false;
        let argv = vec![
            compiler.to_str().unwrap().to_string(),
            source.to_str().unwrap().to_string(),
            "--crate-name".into(),
            "app".into(),
            "--crate-type".into(),
            "bin".into(),
            "--out-dir".into(),
            target.join("debug/deps").to_str().unwrap().to_string(),
            "-C".into(),
            "extra-filename=-bbbbbbbbbbbbbbbb".into(),
        ];
        assert_eq!(run_for(&config, &argv, &env).unwrap(), exit);
        assert_eq!(std::fs::read(&output).unwrap(), b"new executable");
        assert_eq!(
            staged(old_rel).exists(),
            exit != 0,
            "successful compilation retires the borrowed metadata variant"
        );
        assert_eq!(fingerprint(&staged(old_rel)).exists(), exit != 0);
        for rel in [other_rel, release_rel] {
            assert!(
                staged(rel).is_file() && fingerprint(&staged(rel)).is_file(),
                "other units and profiles keep their predictions"
            );
        }
        assert_eq!(std::fs::read(blob).unwrap(), b"old executable");
    }
}

#[cfg(unix)]
#[test]
fn successful_metadata_or_rlib_compiles_keep_existing_executable_predictions() {
    let _lock = crate::test_support::process_state_test_lock();
    for (crate_type, emit, output_name) in [
        ("bin", "metadata", "libapp-bbbbbbbbbbbbbbbb.rmeta"),
        ("rlib", "link", "libapp-bbbbbbbbbbbbbbbb.rlib"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let cache = root.join("cache");
        let target = root.join("target");
        let deps = target.join("debug/deps");
        std::fs::create_dir_all(&deps).unwrap();
        let blob = root.join("blob");
        std::fs::write(&blob, b"predicted executable").unwrap();
        let hash = blake3::hash(b"predicted executable").to_hex().to_string();
        let predicted =
            ["app-aaaaaaaaaaaaaaaa", "app-aaaaaaaaaaaaaaaa.exe"].map(|name| deps.join(name));
        for path in &predicted {
            crate::prestage::remember(&cache, &target, path, &hash, crate::prestage::MIN_BYTES);
        }
        crate::prestage::stage(&cache, &target, |_| blob.clone());
        let companions = [
            deps.join("app-bbbbbbbbbbbbbbbb"),
            deps.join("app-bbbbbbbbbbbbbbbb.exe"),
        ];
        for companion in &companions {
            kache_fs::testutil::write_executable(companion, "existing executable");
        }
        let compiler = root.join("rustc-fixture");
        kache_fs::testutil::write_executable(
            &compiler,
            "#!/bin/sh\nprintf '%s' 'new compiler output' > \"$PRESTAGE_OUTPUT\"\n",
        );
        let source = root.join("main.rs");
        std::fs::write(&source, "fn main() {}\n").unwrap();
        let output = deps.join(output_name);
        let env = crate::invocation::InvocationEnv::from_parts(
            [
                ("PATH", "/usr/bin:/bin".to_string()),
                ("PRESTAGE_OUTPUT", output.to_str().unwrap().to_string()),
            ],
            Some(root.to_path_buf()),
            None,
            root.to_path_buf(),
        );
        let mut config = test_config(cache);
        // Exercise a successful real wrapper route without requiring a
        // toolchain for the fixture compiler. Retirement still runs at exit.
        config.project_rules.bypass_crates = vec!["app".into()];
        let argv = vec![
            compiler.to_str().unwrap().to_string(),
            source.to_str().unwrap().to_string(),
            "--crate-name".into(),
            "app".into(),
            "--crate-type".into(),
            crate_type.into(),
            "--emit".into(),
            emit.into(),
            "--out-dir".into(),
            deps.to_str().unwrap().into(),
            "-C".into(),
            "extra-filename=-bbbbbbbbbbbbbbbb".into(),
        ];
        assert_eq!(run_for(&config, &argv, &env).unwrap(), 0);
        assert_eq!(std::fs::read(output).unwrap(), b"new compiler output");
        for companion in &companions {
            assert_eq!(std::fs::read(companion).unwrap(), b"existing executable");
        }
        for path in &predicted {
            let staged = crate::prestage::staged_path(path, &hash).unwrap();
            let mut fingerprint = staged.as_os_str().to_owned();
            fingerprint.push(".fp");
            assert!(
                staged.is_file() && Path::new(&fingerprint).is_file(),
                "{crate_type}/{emit} did not produce an executable"
            );
            assert!(
                crate::prestage::take(path, &hash),
                "the later executable restore can still take its prediction"
            );
        }
        assert_eq!(std::fs::read(blob).unwrap(), b"predicted executable");
    }
}

#[cfg(unix)]
#[test]
fn executable_retirement_covers_windows_output_names_and_implicit_bin_outputs() {
    let _lock = crate::test_support::process_state_test_lock();
    for (target_triple, suffix) in [(Some("x86_64-pc-windows-msvc"), ".exe"), (None, "")] {
        for exit in [7, 0] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let target = root.join("target");
            let profile = target_triple
                .map_or_else(|| target.clone(), |triple| target.join(triple))
                .join("debug");
            let deps = profile.join("deps");
            std::fs::create_dir_all(&deps).unwrap();
            let mut config = test_config(root.join("cache"));
            config.cache_executables = false;
            let blob = root.join("blob");
            std::fs::write(&blob, b"predicted executable").unwrap();
            let hash = blake3::hash(b"predicted executable").to_hex().to_string();
            let predicted = deps.join(format!("app-aaaaaaaaaaaaaaaa{suffix}"));
            crate::prestage::remember(
                &config.cache_dir,
                &target,
                &predicted,
                &hash,
                crate::prestage::MIN_BYTES,
            );
            let output = deps.join(format!("app-bbbbbbbbbbbbbbbb{suffix}"));
            let source = root.join("main.rs");
            std::fs::write(&source, "fn main() {}\n").unwrap();
            let compiler_path = root.join("rustc-fixture");
            kache_fs::testutil::write_executable(
                &compiler_path,
                "#!/bin/sh\nprintf '%s' 'new executable' > \"$PRESTAGE_OUTPUT\"\nexit \"$PRESTAGE_EXIT\"\n",
            );
            let env = crate::invocation::InvocationEnv::from_parts(
                [
                    ("PATH", "/usr/bin:/bin".to_string()),
                    ("PRESTAGE_OUTPUT", output.to_str().unwrap().to_string()),
                    ("PRESTAGE_EXIT", exit.to_string()),
                ],
                Some(root.to_path_buf()),
                None,
                root.to_path_buf(),
            );
            let compiler = RustcCompiler::new_for(&env);
            let mut argv = vec![
                compiler_path.to_str().unwrap().to_string(),
                source.to_str().unwrap().to_string(),
                "--crate-name".into(),
                "app".into(),
                "--out-dir".into(),
                deps.to_str().unwrap().into(),
                "-C".into(),
                "extra-filename=-bbbbbbbbbbbbbbbb".into(),
            ];
            if let Some(triple) = target_triple {
                argv.extend([
                    "--crate-type".into(),
                    "bin".into(),
                    "--target".into(),
                    triple.into(),
                ]);
            }
            let args = compiler.parse(&argv).unwrap();
            let output_name = output.file_name().unwrap().to_str().unwrap();
            assert!(args.output.is_none(), "exercise rustc's --out-dir naming");
            assert_eq!(
                prestage_target_dir(&args).as_deref(),
                Some(target.as_path())
            );
            assert!(args.is_user_facing_executable() && args.emits_link());
            if target_triple.is_some() {
                assert_eq!(
                    compiler.classify_output(&args, output_name),
                    ArtifactKind::Executable
                );
                assert_ne!(
                    args.output_stem().as_deref(),
                    Some(output_name),
                    "the .exe filename is selected by its artifact kind"
                );
            } else {
                assert!(args.crate_types.is_empty(), "rustc defaults to a bin");
                assert_eq!(
                    compiler.classify_output(&args, output_name).link_strategy(),
                    link::LinkStrategy::Hardlink
                );
                assert_eq!(
                    args.output_stem().as_deref(),
                    Some(output_name),
                    "the implicit bin needs invocation-owned primary selection"
                );
            }

            // A prior bin can use -o with a metadata-looking filename. Its
            // private-copy record is valid, but this invocation does not
            // produce that companion and must not retire its prediction.
            let custom_name = "app-aaaaaaaaaaaaaaaa.rmeta";
            let custom = deps.join(custom_name);
            let mut prior_argv = vec![
                compiler_path.to_str().unwrap().to_string(),
                source.to_str().unwrap().to_string(),
                "--crate-name".into(),
                "app".into(),
                "--crate-type".into(),
                "bin".into(),
                "-o".into(),
                custom.to_str().unwrap().into(),
            ];
            if let Some(triple) = target_triple {
                prior_argv.extend(["--target".into(), triple.into()]);
            }
            let prior = compiler.parse(&prior_argv).unwrap();
            assert_eq!(
                compiler.classify_output(&prior, custom_name),
                ArtifactKind::Executable
            );
            let mut file = cached_file(custom_name, &hash);
            file.executable = true;
            file.size = crate::prestage::MIN_BYTES;
            let meta = entry_meta(&"1".repeat(64), vec![file], &["link"]);
            remember_prestaged_executables(&config, &compiler, &prior, &deps, None, &meta);
            assert!(crate::prestage::recorded_dests(&config.cache_dir).contains(&custom));
            crate::prestage::stage(&config.cache_dir, &target, |_| blob.clone());
            let custom_companion = deps.join("app-bbbbbbbbbbbbbbbb.rmeta");
            kache_fs::testutil::write_executable(
                &custom_companion,
                "prior custom-named executable",
            );

            assert_eq!(run_for(&config, &argv, &env).unwrap(), exit);
            assert_eq!(std::fs::read(&output).unwrap(), b"new executable");
            let staged = crate::prestage::staged_path(&predicted, &hash).unwrap();
            let mut fingerprint = staged.as_os_str().to_owned();
            fingerprint.push(".fp");
            assert_eq!(
                staged.exists(),
                exit != 0,
                "{target_triple:?}: successful executable compilation retires its prediction"
            );
            assert_eq!(Path::new(&fingerprint).exists(), exit != 0);
            let custom_staged = crate::prestage::staged_path(&custom, &hash).unwrap();
            assert!(
                custom_staged.is_file(),
                "a non-primary companion is not this invocation's output"
            );
            assert!(crate::prestage::take(&custom, &hash));
            assert_eq!(
                std::fs::read(&custom_companion).unwrap(),
                b"prior custom-named executable"
            );
            assert_eq!(std::fs::read(&blob).unwrap(), b"predicted executable");
        }
    }
}

#[cfg(unix)]
#[test]
fn concurrent_passthroughs_and_fallbacks_use_each_clients_environment_and_directory() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|threads| {
        for (root, client, fail_fallback) in
            [(first.path(), "first", "0"), (second.path(), "second", "1")]
        {
            std::fs::create_dir(root.join("bin")).unwrap();
            for compiler in ["cc", "rustc"] {
                kache_fs::testutil::write_executable(
                    &root.join("bin").join(compiler),
                    "#!/bin/sh\nout=\nwhile [ $# -gt 0 ]; do if [ \"$1\" = -o ]; then out=$2; shift 2; else shift; fi; done\nprintf '%s:%s' \"$CLIENT\" \"$CARGO_INCREMENTAL\" > \"$out\"\n",
                );
            }
            kache_fs::testutil::write_executable(
                &root.join("bin/fallback"),
                "#!/bin/sh\nprintf '%s' \"$CLIENT\" > fallback-seen\nif [ \"$FAIL_FALLBACK\" = 1 ]; then exit 42; fi\nexec \"$@\"\n",
            );
            std::fs::write(root.join("input.c"), "int value;\n").unwrap();
            std::fs::write(root.join("input.rs"), "pub fn value() {}\n").unwrap();
            let barrier = &barrier;
            threads.spawn(move || {
                let env = crate::invocation::InvocationEnv::from_parts(
                    [
                        ("PATH", "bin"),
                        ("CLIENT", client),
                        ("FAIL_FALLBACK", fail_fallback),
                        ("CARGO_INCREMENTAL", "1"),
                    ],
                    Some(root.to_owned()),
                    None,
                    root.to_owned(),
                );
                let mut config = test_config(root.join("cache"));
                config.fallback = Some("fallback".into());
                let cc = crate::compiler::cc::CcArgs::parse_for(
                    &[
                        "cc".into(),
                        "-c".into(),
                        "input.c".into(),
                        "-o".into(),
                        "output.o".into(),
                    ],
                    &env,
                )
                .unwrap();
                let rustc = RustcArgs::parse_for(
                    &[
                        "rustc".into(),
                        "--crate-name".into(),
                        "demo".into(),
                        "--crate-type".into(),
                        "lib".into(),
                        "input.rs".into(),
                        "-o".into(),
                        "output.rlib".into(),
                    ],
                    &env,
                )
                .unwrap();
                barrier.wait();
                let cc_result = cc_passthrough(&config, &cc).unwrap();
                assert_eq!(cc_result.exit_code, 0);
                assert_eq!(cc_result.fallback, fail_fallback == "0");
                assert_eq!(
                    std::fs::read_to_string(root.join("output.o")).unwrap(),
                    format!("{client}:1")
                );
                let rust_result = passthrough(&rustc, config.fallback.as_deref(), false).unwrap();
                assert_eq!(rust_result.exit_code, 0);
                assert_eq!(rust_result.fallback, fail_fallback == "0");
                assert_eq!(
                    std::fs::read_to_string(root.join("output.rlib")).unwrap(),
                    format!("{client}:0")
                );
                assert_eq!(
                    std::fs::read_to_string(root.join("fallback-seen")).unwrap(),
                    client
                );
            });
        }
    });
}

#[test]
fn concurrent_requests_keep_progress_and_warning_markers_with_the_client() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|threads| {
        for (root, selector, level) in [(first.path(), "hits", 1), (second.path(), "verbose", 2)] {
            let barrier = &barrier;
            threads.spawn(move || {
                let env = crate::invocation::InvocationEnv::from_parts(
                    [("KACHE_PROGRESS", selector)],
                    Some(root.to_owned()),
                    None,
                    root.to_owned(),
                );
                barrier.wait();
                for _ in 0..2 {
                    let _request = InvocationWrapperScope::enter_for(&env, None);
                    assert_eq!(progress_level(), level);
                    assert!(warn_marker_path("fault", Path::new("cache")).starts_with(root));
                    let mut child = env.clone();
                    child.set("KACHE_PROGRESS", "off");
                    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _child = InvocationWrapperScope::enter_for(&child, None);
                        assert_eq!(progress_level(), 0);
                        panic!("nested request failed");
                    }));
                    assert!(failed.is_err());
                    assert_eq!(progress_level(), level);
                }
                assert!(INVOCATION_SETTINGS.with(|slot| slot.borrow().is_none()));
            });
        }
    });
}

/// PE-looking outputs must parse; ordinary non-PE executables keep their
/// existing handling, even if the caller chose an `.exe` suffix.
#[test]
fn unpaired_executable_debug_info_distinguishes_pe_from_other_formats() {
    let dir = tempfile::tempdir().unwrap();
    let elf = dir.path().join("app-0a1b");
    std::fs::write(&elf, b"\x7fELF").unwrap();
    let not_pe = dir.path().join("app-0a1b.exe");
    let mut malformed = vec![0u8; 128];
    malformed[..2].copy_from_slice(b"MZ");
    std::fs::write(&not_pe, malformed).unwrap();
    let args = rustc_args(&["rustc", "src/main.rs", "--crate-type=bin"]);
    let set = |files: Vec<(PathBuf, &str)>| {
        ArtifactSet::from_output_files(
            files
                .into_iter()
                .map(|(path, name)| (path, name.to_string()))
                .collect(),
            classify_by_filename,
        )
    };
    assert_eq!(
        unpaired_executable_debug_info(&args, &set(vec![(elf.clone(), "app-0a1b")])),
        None
    );
    assert_eq!(
        unpaired_executable_debug_info(&args, &set(vec![(elf, "app.exe")])),
        None
    );
    let reason = unpaired_executable_debug_info(&args, &set(vec![(not_pe, "app-0a1b.exe")]))
        .expect("an MZ executable with invalid PE headers is refused");
    assert!(reason.contains("app-0a1b.exe"), "{reason}");
    assert!(reason.contains("not a PE file"), "{reason}");
}

#[test]
fn explicit_executable_names_keep_pairing_and_copy_ownership() {
    let _lock = crate::test_support::process_state_test_lock();
    let invocation = crate::invocation::InvocationEnv::capture();
    let compiler = RustcCompiler::new_for(&invocation);
    let dir = tempfile::tempdir().unwrap();
    let (exe, pdb) = crate::pe_pdb::fixture_pair();
    for name in ["app", "app.custom"] {
        let output = dir.path().join(name);
        let database = dir.path().join("app.pdb");
        std::fs::write(&output, &exe).unwrap();
        std::fs::write(&database, &pdb).unwrap();
        let parse = |crate_type: &str| {
            RustcArgs::parse_for(
                &s(&[
                    "rustc",
                    "main.rs",
                    "--crate-type",
                    crate_type,
                    "-o",
                    output.to_str().unwrap(),
                ]),
                &invocation,
            )
            .unwrap()
        };
        let args = parse("bin");
        assert_eq!(
            compiler.classify_output(&args, name),
            ArtifactKind::Executable
        );
        assert_eq!(
            compiler.classify_output(&args, name).link_strategy(),
            link::LinkStrategy::Copy
        );
        assert_ne!(
            compiler.classify_output(&parse("rlib"), name),
            ArtifactKind::Executable
        );
        let artifacts = ArtifactSet::from_output_files(
            vec![(output.clone(), name.into())],
            classify_by_filename,
        );
        assert!(
            unpaired_executable_debug_info(&args, &artifacts)
                .unwrap()
                .contains("not among the outputs")
        );
        let pair = ArtifactSet::from_output_files(
            vec![(output, name.into()), (database, "app.pdb".into())],
            classify_by_filename,
        );
        assert_eq!(unpaired_executable_debug_info(&args, &pair), None);
        std::fs::write(&pair.outputs()[0].path, b"\x7fELF native executable").unwrap();
        assert_eq!(
            unpaired_executable_debug_info(&args, &pair),
            None,
            "an explicit output name must not force ELF through the PE parser"
        );
    }
    let args =
        RustcArgs::parse_for(&s(&["rustc", "main.rs", "--crate-type=bin"]), &invocation).unwrap();
    let unknown = ArtifactSet::from_output_files(
        vec![(dir.path().join("app.custom"), "app.custom".into())],
        classify_by_filename,
    );
    assert!(
        unpaired_executable_debug_info(&args, &unknown)
            .unwrap()
            .contains("cannot be identified")
    );
}

/// The native Windows lane produces an actual rustc/LINK pair, then exercises
/// artifact discovery, store admission, persisted blobs and the common restore.
/// It is a default test on Windows; it has no compiler-availability skip.
#[cfg(windows)]
#[test]
fn windows_rustc_pairs_survive_json_and_fallback_cache_roundtrips() {
    let _lock = crate::test_support::process_state_test_lock();
    let snapshot = crate::invocation::InvocationEnv::capture();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let invocation = crate::invocation::InvocationEnv::from_parts(
        snapshot.vars_os().filter(|(key, _)| {
            !["RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "OUT_DIR"]
                .iter()
                .any(|name| key.to_string_lossy().eq_ignore_ascii_case(name))
        }),
        Some(root.clone()),
        snapshot.home_dir().map(Path::to_owned),
        snapshot.temp_dir().to_owned(),
    );
    let source = root.join("main.rs");
    std::fs::write(&source, "fn main() { std::hint::black_box(7); }\n").unwrap();
    let compiler = RustcCompiler::new_for(&invocation);
    let config = test_config(root.join("cache"));
    let store = Store::open(&config).unwrap();
    for (index, (json, name)) in [(true, "app.exe"), (false, "app"), (true, "app.custom")]
        .into_iter()
        .enumerate()
    {
        let producer = root.join(format!("producer-{index}"));
        let consumer = root.join(format!("consumer-{index}"));
        std::fs::create_dir_all(&producer).unwrap();
        let output = producer.join(name);
        let mut argv = s(&[
            "rustc",
            source.to_str().unwrap(),
            "--crate-name=app",
            "--crate-type=bin",
            "--emit=link",
            "-Cdebuginfo=2",
            "-o",
            output.to_str().unwrap(),
        ]);
        if json {
            argv.extend(s(&["--error-format=json", "--json=artifacts"]));
        }
        let args = RustcArgs::parse_for(&argv, &invocation).unwrap();
        let compiled = compiler.execute(&args).unwrap();
        assert_eq!(compiled.exit_code, 0, "{}", compiled.stderr);
        assert_eq!(
            unpaired_executable_debug_info(&args, &compiled.artifacts),
            None,
            "{}",
            compiled.stderr
        );
        let outputs: Vec<_> = compiled
            .artifacts
            .outputs()
            .iter()
            .map(|artifact| (artifact.path.clone(), artifact.store_name.clone()))
            .collect();
        let selected = crate::pe_pdb::executable_output_name(
            true,
            Some(&output),
            outputs.iter().map(|(_, name)| name.as_str()),
        )
        .unwrap();
        assert!(matches!(
            crate::pe_pdb::check_outputs(
                outputs
                    .iter()
                    .map(|(path, name)| (path.as_path(), name.as_str())),
                selected.as_deref()
            )
            .unwrap()[..],
            [crate::pe_pdb::Pairing::Paired { .. }]
        ));
        let expected: Vec<_> = outputs
            .iter()
            .map(|(path, name)| (name.clone(), std::fs::read(path).unwrap()))
            .collect();
        let key = format!("windows-pair-{index}");
        store
            .put(
                &key,
                "app",
                &["bin".into()],
                &[],
                "windows",
                "dev",
                &outputs,
                &compiled.stdout,
                &compiled.stderr,
            )
            .unwrap();
        let meta = store.get(&key).unwrap().unwrap();
        let destination = consumer.join(name);
        let mut restore_argv = s(&[
            "rustc",
            source.to_str().unwrap(),
            "--crate-name=app",
            "--crate-type=bin",
            "--emit=link",
            "-o",
            destination.to_str().unwrap(),
        ]);
        if json {
            restore_argv.extend(s(&["--error-format=json", "--json=artifacts"]));
        }
        let restore_args = RustcArgs::parse_for(&restore_argv, &invocation).unwrap();
        restore_from_cache(&config, &compiler, &store, &restore_args, &meta, None).unwrap();
        let restored: Vec<_> = expected
            .iter()
            .map(|(name, bytes)| {
                let path = consumer.join(name);
                assert_eq!(&std::fs::read(&path).unwrap(), bytes);
                (path, name.as_str())
            })
            .collect();
        assert!(
            crate::pe_pdb::check_outputs(
                restored.iter().map(|(path, name)| (path.as_path(), *name)),
                selected.as_deref()
            )
            .is_ok()
        );
    }
}

#[test]
fn wasm_bin_outputs_keep_module_admission_and_restore_behavior() {
    let _lock = crate::test_support::process_state_test_lock();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let invocation = crate::invocation::InvocationEnv::from_parts(
        std::iter::empty::<(String, String)>(),
        Some(root.clone()),
        None,
        root.clone(),
    );
    let compiler = RustcCompiler::new_for(&invocation);
    let config = test_config(root.join("cache"));
    let store = Store::open(&config).unwrap();
    let wasm = b"\0asm\x01\0\0\0";
    for explicit in [false, true] {
        let producer = root.join(format!("wasm-producer-{explicit}"));
        let consumer = root.join(format!("wasm-consumer-{explicit}"));
        std::fs::create_dir_all(&producer).unwrap();
        let output = producer.join("app.wasm");
        std::fs::write(&output, wasm).unwrap();
        let parse = |directory: &Path| {
            let mut argv = s(&[
                "rustc",
                "main.rs",
                "--crate-name=app",
                "--crate-type=bin",
                "--target=wasm32-unknown-unknown",
                "--emit=link",
                "--out-dir",
                directory.to_str().unwrap(),
            ]);
            if explicit {
                argv.extend(s(&["-o", directory.join("app.wasm").to_str().unwrap()]));
            }
            RustcArgs::parse_for(&argv, &invocation).unwrap()
        };
        let args = parse(&producer);
        let artifacts = ArtifactSet::from_output_files(
            vec![(output.clone(), "app.wasm".into())],
            classify_by_filename,
        );
        assert_eq!(
            compiler.classify_output(&args, "app.wasm"),
            ArtifactKind::WasmModule
        );
        assert_eq!(
            compiler.classify_output(&args, "app.wasm").link_strategy(),
            link::LinkStrategy::Copy
        );
        assert!(
            crate::compiler::plan_post_restore(compiler.classify_output(&args, "app.wasm"))
                .is_empty()
        );
        assert_eq!(unpaired_executable_debug_info(&args, &artifacts), None);
        let key = format!("wasm-compat-{explicit}");
        store
            .put(
                &key,
                "app",
                &["bin".into()],
                &[],
                "wasm32-unknown-unknown",
                "dev",
                &[(output, "app.wasm".into())],
                "",
                "",
            )
            .unwrap();
        let meta = store.get(&key).unwrap().unwrap();
        let restore_args = parse(&consumer);
        restore_from_cache(&config, &compiler, &store, &restore_args, &meta, None).unwrap();
        assert_eq!(&std::fs::read(consumer.join("app.wasm")).unwrap(), wasm);
    }
}

#[test]
fn restore_paths_honor_configured_debug_bundle_budget() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config(root.path().join("cache"));
    let store = Store::open(&config).unwrap();
    let payload = [b'x'; 64];
    let mut header = tar::Header::new_gnu();
    header.set_size(64);
    header.set_mode(0o644);
    header.set_cksum();
    let mut tar = tar::Builder::new(Vec::new());
    tar.append_data(&mut header, "Contents/DWARF/test", &payload[..])
        .unwrap();
    let bytes = tar.into_inner().unwrap();
    let hash = blake3::hash(&bytes).to_hex().to_string();
    create_blob(&store, &hash, &bytes);
    let cached = cached_file("test.dsym.tar", &hash);
    let target = root.path().join("test.dsym.tar");
    let host = platform::current();
    for cap in [63, 64] {
        let result = materialize_cached_artifact(
            cap,
            &store,
            &cached,
            &target,
            ArtifactKind::DebugBundle,
            None,
            root.path(),
            root.path(),
            None,
            &[],
            &*host,
            "test restore",
            RustDepInfo::Unvalidated(None),
        );
        if cap == 63 {
            assert!(format!("{:#}", result.unwrap_err()).contains("63-byte extraction cap"));
            assert!(!root.path().join("test.dSYM").exists());
        } else {
            result.unwrap();
            assert_eq!(
                std::fs::read(root.path().join("test.dSYM/Contents/DWARF/test")).unwrap(),
                payload
            );
        }
    }
    let cc_target = root.path().join("cc.dsym.tar");
    let invocation = crate::invocation::InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.path().to_owned()),
        None,
        root.path().join("tmp"),
    );
    for cap in [63, 64] {
        std::fs::write(&cc_target, &bytes).unwrap();
        let result = apply_cc_post_publish_actions(
            cap,
            &[(cc_target.clone(), ArtifactKind::DebugBundle)],
            &invocation,
        );
        if cap == 63 {
            assert!(format!("{:#}", result.unwrap_err()).contains("63-byte extraction cap"));
            assert!(!root.path().join("cc.dSYM").exists());
        } else {
            result.unwrap();
            assert_eq!(
                std::fs::read(root.path().join("cc.dSYM/Contents/DWARF/test")).unwrap(),
                payload
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn cancelled_scheduler_waits_reach_error_events_without_spawning_compilers() {
    use crate::invocation::{
        InvocationEnv,
        process::{Cancellation, CancellationScope},
    };
    use std::time::Instant;
    for adapter in ["rustc", "cc"] {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path().join("cache"));
        let _counts = crate::opcounts::InvocationScope::enter(Instant::now());
        let token = Cancellation::default();
        token.cancel();
        let _cancel = CancellationScope::enter(Some(token));
        let marker = dir.path().join("compiler-ran");
        let compiler = dir.path().join(adapter);
        kache_fs::testutil::write_executable(
            &compiler,
            format!("#!/bin/sh\nprintf ran > '{}'\nexit 0\n", marker.display()),
        );
        let env = InvocationEnv::from_parts(
            Vec::<(String, String)>::new(),
            Some(dir.path().into()),
            None,
            dir.path().into(),
        );
        let source = dir.path().join(if adapter == "rustc" {
            "lib.rs"
        } else {
            "sample.c"
        });
        std::fs::write(
            &source,
            if adapter == "rustc" {
                "pub fn sample() {}"
            } else {
                "int sample(void) { return 1; }"
            },
        )
        .unwrap();
        // Use the real scheduler cancellation path; it must not invent capacity.
        drop(scheduler::begin_keyless_compile(
            &config.cache_dir,
            true,
            "cancelled",
            false,
            None,
        ));
        let error = if adapter == "rustc" {
            run_for(
                &config,
                &[
                    compiler.to_string_lossy().into_owned(),
                    "--crate-name".into(),
                    "cancelled".into(),
                    "--crate-type".into(),
                    "lib".into(),
                    "--emit=metadata".into(),
                    source.to_string_lossy().into_owned(),
                    "--out-dir".into(),
                    dir.path().to_string_lossy().into_owned(),
                ],
                &env,
            )
            .unwrap_err()
        } else {
            run_cc_for(
                &config,
                &[
                    compiler.to_string_lossy().into_owned(),
                    "-c".into(),
                    source.to_string_lossy().into_owned(),
                    "-o".into(),
                    dir.path().join("sample.o").to_string_lossy().into_owned(),
                ],
                &env,
            )
            .unwrap_err()
        };
        let original = error
            .downcast_ref::<std::io::Error>()
            .expect("original cancellation error");
        assert_eq!(original.kind(), std::io::ErrorKind::Interrupted);
        assert_eq!(original.to_string(), "compiler invocation cancelled");
        assert!(!marker.exists(), "cancelled wrapper spawned {adapter}");
        let events = events::read_events(&config.event_log_path()).unwrap();
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.result, EventResult::Error);
        assert_eq!(event.schema, 32);
        assert_eq!(event.exit_code, None, "there was no compiler exit");
        assert!(event.passthrough_reason.is_empty());
        assert!(
            event
                .scheduler_decisions
                .iter()
                .any(|decision| decision.outcome == kache_protocol::SchedulerOutcome::Cancelled)
        );
        assert!(
            event
                .scheduler_decisions
                .iter()
                .all(|decision| decision.available_slots.is_none())
        );
    }
}

#[test]
fn scheduler_cancellation_guard_keeps_an_existing_error_event() {
    use std::time::Instant;
    let _counts = crate::opcounts::InvocationScope::enter(Instant::now());
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    crate::opcounts::record_scheduler_decision(kache_protocol::SchedulerDecision {
        phase: kache_protocol::SchedulerPhase::Capacity,
        outcome: kache_protocol::SchedulerOutcome::Cancelled,
        elapsed_ms: 17,
        ..Default::default()
    });
    {
        let _guard = SchedulerCancellationEvent {
            config: &config,
            root: "/recorded",
            crate_name: "cancelled",
            start: Instant::now(),
        };
        log_event(
            &config,
            EventInputs::new("/recorded", "cancelled", EventResult::Error, 19).exit_code(101),
        );
    }
    let events = events::read_events(&config.event_log_path()).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].exit_code, Some(101));
    assert_eq!(events[0].elapsed_ms, 19);
    assert_eq!(events[0].scheduler_decisions[0].elapsed_ms, 17);
}

#[test]
fn seed_attempt_is_settled_and_recorded_on_the_event() {
    use super::SeedAttempt::*;
    for (looked, portable, imported, attempt) in [
        (false, true, false, NotTried),
        (true, false, false, Unportable),
        (true, true, false, NoDonor),
        // A donor an earlier preparation imported counts, looked or not.
        (false, false, true, Imported),
        (true, true, true, Imported),
    ] {
        assert_eq!(
            super::SeedAttempt::of(looked, portable, imported),
            attempt,
            "looked={looked} portable={portable} imported={imported}"
        );
    }
    for (attempt, seeded, settled) in [
        (NotTried, true, Imported),
        (NotTried, false, NotTried),
        (Imported, false, Unportable),
        (NoDonor, false, NoDonor),
        (Unportable, false, Unportable),
    ] {
        assert_eq!(
            attempt.settle(seeded),
            settled,
            "{attempt:?} seeded={seeded}"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path().join("cache"));
    for (attempt, recorded) in [
        (Imported, "imported"),
        (NoDonor, "no-donor"),
        (Unportable, "unportable"),
        (NotTried, ""),
    ] {
        let event = super::build_event_details(
            &config,
            EventInputs::new("/repo", "unit", EventResult::Passthrough, 10)
                .incremental_seed_attempt(attempt),
        );
        assert_eq!(event.incremental_seed_attempt, recorded);
        // Older events lack the field; an empty one is not written.
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(
            json.get("incremental_seed_attempt").is_some(),
            !recorded.is_empty()
        );
    }
}

#[cfg(unix)]
#[test]
fn preparation_records_whether_a_fresh_unit_looked_for_a_donor() {
    use super::SeedAttempt::*;
    let _lock = crate::test_support::process_state_test_lock();
    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let _cache = crate::config::tests::set_env_for_test("KACHE_CACHE_DIR", Some(root.as_os_str()));
    let compiler = root.join("rustc-mock");
    kache_fs::testutil::write_executable(&compiler, "#!/bin/sh\nprintf 'rustc 1.99.0 (test)\\n'\n");
    let older = root.join("rustc-older");
    kache_fs::testutil::write_executable(&older, "#!/bin/sh\nprintf 'rustc 1.97.0 (test)\\n'\n");
    let missing = root.join("gone/target/debug");
    // An explicit donor and unstable mode cannot override disabled seeding.
    for (case, (compiler, enabled, explicit, unstable, expected)) in [
        (&compiler, false, false, true, NotTried),
        (&compiler, false, true, false, NotTried),
        (&compiler, false, true, true, NotTried),
        (&compiler, true, false, false, NoDonor),
        (&compiler, true, true, false, NoDonor),
        (&older, true, true, false, NoDonor),
        (&older, true, false, false, NotTried),
        (&older, false, true, true, NotTried),
    ]
    .into_iter()
    .enumerate()
    {
        // A fresh unit per case: each has no incremental state of its own.
        let profile = root.join(format!("receiver-{case}/target/debug"));
        std::fs::create_dir_all(profile.join("deps")).unwrap();
        let args = RustcArgs::parse(&[
            compiler.display().to_string(),
            "--crate-name".into(),
            "sample".into(),
            "src/lib.rs".into(),
            "--out-dir".into(),
            profile.join("deps").display().to_string(),
            "-Cincremental=".to_owned() + profile.join("incremental").to_str().unwrap(),
            "-Cextra-filename=-1234abcd".into(),
            "-Zremap-cwd-prefix=/src".into(),
        ])
        .unwrap();
        let unit = crate::incremental_policy::AdaptiveUnit::eligible(&args, b"guard").unwrap();
        let mut config = test_config(root.join("cache"));
        config.seed_incremental = enabled;
        config.unstable = unstable;
        config.incremental_seed_from = explicit.then(|| missing.clone());
        let mut lease = unit.try_immediate().unwrap();
        let (_, attempt) = super::prepare_worktree_compiler_args(&config, &args, &mut lease);
        assert_eq!(
            attempt, expected,
            "enabled={enabled} explicit={explicit} unstable={unstable}"
        );
    }
}

#[test]
fn only_a_linking_executable_skips_the_cache_when_executables_are_off() {
    let rustc = |extra: &[&str]| {
        let mut argv = vec!["rustc", "--crate-name", "app", "src/main.rs"];
        argv.extend_from_slice(extra);
        RustcArgs::parse(&argv.iter().map(|a| (*a).to_string()).collect::<Vec<_>>()).unwrap()
    };
    let check_bin = rustc(&["--crate-type", "bin", "--emit=dep-info,metadata"]);
    let check_test = rustc(&["--test", "--emit=dep-info,metadata"]);
    let build_bin = rustc(&["--crate-type", "bin", "--emit=dep-info,link"]);
    let build_test = rustc(&["--test", "--emit=link=target/app"]);
    let default_emit = rustc(&["--crate-type", "bin"]);
    let check_lib = rustc(&["--crate-type", "lib", "--emit=dep-info,metadata"]);

    for args in [&build_bin, &build_test, &default_emit] {
        assert!(skips_uncached_executable(args, false), "{:?}", args.emit);
        assert!(!skips_uncached_executable(args, true), "{:?}", args.emit);
    }
    for args in [&check_bin, &check_test, &check_lib] {
        assert!(!skips_uncached_executable(args, false), "{:?}", args.emit);
    }

    let mut build_script = build_bin.clone();
    build_script.crate_name = Some("build_script_build".into());
    build_script.out_dir = Some("target/debug/build/app-0123456789abcdef".into());
    assert_eq!(
        skips_uncached_executable(&build_script, false),
        cfg!(windows)
    );
}

#[test]
fn only_complete_loose_bundles_with_all_object_occurrences_get_the_coff_key() {
    let out = names(&["/", "lib.rmeta", "one.obj", "one.obj", "extra.obj"]);
    assert!(certifies_loose_coff(
        &out,
        &names(&["/", "/", "//", "one.obj", "one.obj"])
    ));
    assert!(!certifies_loose_coff(
        &out,
        &names(&["one.obj", "one.obj", "one.obj"])
    ));
    assert!(!certifies_loose_coff(
        &out,
        &names(&["one.obj", "missing.obj"])
    ));
    assert!(!certifies_loose_coff(&out, &names(&["/", "//"])));
}

/// An rlib that bundles nothing (`-lstatic:-bundle=lua5.3`, as mlua-sys
/// links lua) gets the loose key only when it carries no native member. A
/// bundled library still needs every object it holds in the rlib.
#[test]
fn an_rlib_that_bundles_nothing_is_certified_only_without_native_members() {
    let temp = tempfile::tempdir().unwrap();
    let archive = temp.path().join("lua5.3.lib");
    std::fs::write(&archive, ar_archive(&["lapi.obj", "lcode.obj"])).unwrap();
    let dirs = vec![temp.path().to_owned()];
    let unbundled = keyed_native(vec![archive.clone()], Vec::new(), dirs.clone());
    let bundled = keyed_native(vec![archive.clone()], vec![(archive, false)], dirs);
    let args = rustc_args(&["rustc", "lib.rs", "--crate-type", "rlib"]);
    let check = |deps, entries: &[(&str, &[u8])]| {
        let artifacts = rlib_artifacts(temp.path(), entries);
        let mut loose = false;
        let audit = audit_native_bundle(&args, &artifacts, deps, Some(&mut loose)).unwrap();
        (audit, loose)
    };
    assert_eq!(check(&unbundled, &[("lib.rmeta", b"xx")]), (None, true));
    assert_eq!(
        check(&unbundled, &[("lib.rmeta", b"xx"), ("unit.rcgu.o", b"xx")]),
        (None, true)
    );
    // The ordinary audit filters these names as DLL imports. That cannot
    // prove the rlib contains only rustc output.
    assert_eq!(
        check(
            &unbundled,
            &[("lua.dll", b"\0\0\xff\xff"), ("lua.dll", b"xx")]
        ),
        (None, false)
    );
    assert_eq!(
        check(&unbundled, &[("lua.lib", b"!<arch>\n")]),
        (None, false)
    );
    // A member the scanned archive could have supplied keeps the raw key.
    assert_eq!(
        check(&unbundled, &[("lib.rmeta", b"xx"), ("lapi.obj", b"xx")]),
        (None, false)
    );
    assert_eq!(
        check(&bundled, &[("lib.rmeta", b"xx"), ("lapi.obj", b"xx")]),
        (None, false)
    );
}

#[test]
fn loose_coff_proof_inspects_original_rlib_members_before_import_filtering() {
    let temp = tempfile::tempdir().unwrap();
    let archive = temp.path().join("dep.lib");
    std::fs::write(&archive, ar_archive(&["one.obj"])).unwrap();
    let deps = keyed_native(
        vec![archive.clone()],
        vec![(archive, false)],
        vec![temp.path().to_owned()],
    );
    let args = rustc_args(&["rustc", "lib.rs", "--crate-type", "rlib"]);
    let check = |entries: &[(&str, &[u8])]| {
        let artifacts = rlib_artifacts(temp.path(), entries);
        let mut loose = false;
        assert_eq!(
            audit_native_bundle(&args, &artifacts, &deps, Some(&mut loose)).unwrap(),
            None
        );
        loose
    };
    assert!(check(&[("one.obj", b"xx")]));
    for packed in ["other.lib", "libother.a"] {
        assert!(!check(&[("one.obj", b"xx"), (packed, b"!<arch>\n")]));
        assert!(!check(&[
            ("one.obj", b"xx"),
            (packed, b"\0\0\xff\xff"),
            (packed, b"!<arch>\n")
        ]));
    }
}

#[test]
fn only_a_registry_package_names_its_version_for_eviction() {
    let env = |manifest: &str| {
        crate::invocation::InvocationEnv::from_parts(
            [
                ("CARGO_MANIFEST_DIR", manifest),
                ("CARGO_PKG_NAME", "itoa"),
                ("CARGO_PKG_VERSION", "1.0.11"),
            ],
            None,
            None,
            std::env::temp_dir(),
        )
    };
    let registry = "/h/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/itoa-1.0.11";
    assert_eq!(
        registry_package(&env(registry)).as_deref(),
        Some("itoa@1.0.11")
    );
    assert_eq!(registry_package(&env("/work/itoa")), None);
    assert_eq!(
        registry_package(&env("/h/.cargo/git/checkouts/itoa-1/abc")),
        None
    );
    let unnamed = crate::invocation::InvocationEnv::from_parts(
        [("CARGO_MANIFEST_DIR", registry)],
        None,
        None,
        std::env::temp_dir(),
    );
    assert_eq!(registry_package(&unnamed), None);
}

#[test]
fn only_an_automatic_donor_search_reads_the_seed_store() {
    assert!(reads_seed_store(true, false));
    assert!(!reads_seed_store(true, true));
    assert!(!reads_seed_store(false, false));
    assert!(!reads_seed_store(false, true));
}

#[test]
fn the_seed_store_takes_its_sizes_from_the_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path().to_path_buf());
    assert_eq!(
        seed_store_sizes(&config),
        crate::incremental_policy::SeedStoreSizes {
            seed_bytes: 1_073_741_824,
            store_bytes: 8_589_934_592,
            seeds: 128,
        },
        "the defaults"
    );
    config.incremental_seed_max_size = 11;
    config.incremental_seed_store_max_size = 22;
    config.incremental_seed_store_max_seeds = 33;
    assert_eq!(
        seed_store_sizes(&config),
        crate::incremental_policy::SeedStoreSizes {
            seed_bytes: 11,
            store_bytes: 22,
            seeds: 33,
        }
    );
}
