//! Real Cargo/rustc coverage for worktree incremental seeding.
#![cfg(unix)]

use std::{fs, path::Path, process::Output};

#[allow(dead_code)]
mod common;

fn project(root: &Path, answer: u64) {
    fs::create_dir_all(root.join("src")).unwrap();
    fs::write(
        root.join("Cargo.toml"),
        "[package]\nname='worktree-probe'\nversion='0.1.0'\nedition='2024'\n[workspace]\n",
    )
    .unwrap();
    fs::write(root.join("src/main.rs"), format!(
        "#[inline(never)] fn answer() -> u64 {{ {answer} }}\nfn main() {{ println!(\"{{}}|{{}}\", answer(), env!(\"CARGO_MANIFEST_DIR\")); }}\n"
    )).unwrap();
}

fn build(root: &Path, donor: Option<&Path>, extra_flags: &str) -> serde_json::Value {
    let cache = root.join("cache");
    let mut command = common::hermetic_command("cargo", &cache, Some(&root.join("absent.toml")));
    command
        .current_dir(root)
        .args(["build", "--offline", "--quiet"])
        .env("RUSTC_WRAPPER", env!("CARGO_BIN_EXE_kache"))
        .env("CARGO_TARGET_DIR", root.join("target"))
        .env("CARGO_BUILD_BUILD_DIR", root.join("target"))
        .env("CARGO_INCREMENTAL", "1")
        .env("KACHE_PRESERVE_INCREMENTAL", "0")
        .env("KACHE_INCREMENTAL_CRATES", "worktree_probe")
        .env_remove("KACHE_UNSTABLE")
        .env("KACHE_ADAPTIVE_INCREMENTAL", "0")
        // Only this test's compiler children opt into unstable flags.
        .env("RUSTC_BOOTSTRAP", "1")
        .env(
            "RUSTFLAGS",
            format!("-Zremap-cwd-prefix=/src {extra_flags}"),
        )
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("CARGO_ENCODED_RUSTFLAGS");
    if let Some(donor) = donor {
        command.env("KACHE_INCREMENTAL_SEED_FROM", donor);
    } else {
        command.env_remove("KACHE_INCREMENTAL_SEED_FROM");
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("completely ignoring cache"), "{stderr}");
    fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .rev()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|event| event["crate_name"] == "worktree_probe")
        .expect("worktree probe compile event")
}

fn check_binary(root: &Path, answer: u64) {
    let output = std::process::Command::new(root.join("target/debug/worktree-probe"))
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        format!("{answer}|{}", root.display())
    );
}

fn supports_cwd_remap() -> bool {
    // Some older compilers lack the remapping flag needed for portable seeds.
    let help = std::process::Command::new("rustc")
        .args(["-Z", "help"])
        .env("RUSTC_BOOTSTRAP", "1")
        .output()
        .unwrap();
    String::from_utf8_lossy(&help.stdout).contains("remap-cwd-prefix")
}

fn graph_contents(root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn collect(
        root: &Path,
        path: &Path,
        files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
    ) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                collect(root, &entry.path(), files);
            } else {
                files.insert(
                    entry.path().strip_prefix(root).unwrap().to_path_buf(),
                    fs::read(entry.path()).unwrap(),
                );
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    collect(root, root, &mut files);
    files
}

fn automatic_supported() -> bool {
    let output = std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stdout);
    let release = text.split_whitespace().nth(1).unwrap_or("");
    let mut parts = release.split('.');
    let major = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let minor = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    (major, minor) >= (1, 98) && supports_cwd_remap()
}

fn automatic_build(root: &Path, cache: &Path, enabled: bool, force: bool, library: bool) -> Output {
    managed_command(root, cache, enabled, force, library)
        .output()
        .unwrap()
}

fn managed_command(
    root: &Path,
    cache: &Path,
    enabled: bool,
    force: bool,
    library: bool,
) -> std::process::Command {
    managed_cargo("build", root, cache, enabled, force, library)
}

fn managed_cargo(
    subcommand: &str,
    root: &Path,
    cache: &Path,
    enabled: bool,
    force: bool,
    library: bool,
) -> std::process::Command {
    let mut command = common::hermetic_command("cargo", cache, Some(&cache.join("absent.toml")));
    command
        .current_dir(root)
        .args([subcommand, "--offline", "--quiet"])
        .env("RUSTC_WRAPPER", env!("CARGO_BIN_EXE_kache"))
        .env("CARGO_TARGET_DIR", root.join("target"))
        .env("CARGO_BUILD_BUILD_DIR", root.join("target"))
        .env("CARGO_INCREMENTAL", "1")
        .env("KACHE_BASE_DIR", root)
        .env("KACHE_ADAPTIVE_INCREMENTAL", "1")
        .env("KACHE_PRESERVE_INCREMENTAL", "0")
        .env("KACHE_LOCAL_ONLY", "1")
        .env("KACHE_CACHE_EXECUTABLES", "1")
        .env(
            "KACHE_VERIFY_INPUT_PREDICTIONS",
            if library { "off" } else { "always" },
        )
        .env_remove("KACHE_UNSTABLE")
        .env_remove("KACHE_INCREMENTAL_SEED_FROM")
        .env_remove("KACHE_FALLBACK")
        .env_remove("KACHE_DISABLED")
        .env_remove("KACHE_KEY_ENV_VARS")
        .env_remove("RUSTC_BOOTSTRAP")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_BUILD_RUSTFLAGS")
        .env_remove("KACHE_INCREMENTAL_SEED_MAX_SIZE")
        .env_remove("KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE")
        .env_remove("KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS")
        .env("RUSTFLAGS", "");
    if library {
        command.arg("--lib");
        command.env("KACHE_LOG", "kache=trace");
    }
    if enabled {
        command.env_remove("KACHE_SEED_INCREMENTAL");
    } else {
        command.env("KACHE_SEED_INCREMENTAL", "0");
    }
    if force {
        command.env("KACHE_INCREMENTAL_CRATES", "worktree_probe");
    } else {
        command.env_remove("KACHE_INCREMENTAL_CRATES");
    }
    command
}

fn edited_project(root: &Path, answer: u64) {
    project(root, answer);
    fs::write(
        root.join("src/main.rs"),
        format!("fn main() {{ println!(\"{{}}\", std::hint::black_box({answer}u64)); }}\n"),
    )
    .unwrap();
}

#[test]
fn thin_lto_seed_keeps_the_donor_unchanged_and_linkable() {
    if !supports_cwd_remap() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let donor = root.join("donor");
    let receiver = root.join("receiver");
    let flags = "-Clto=thin -Copt-level=2 -Cembed-bitcode=yes -Ccodegen-units=8";
    let _donor_daemon = common::DaemonGuard::new(common::kache_binary(), donor.join("cache"));
    let _receiver_daemon = common::DaemonGuard::new(common::kache_binary(), receiver.join("cache"));

    project(&donor, 1);
    build(&donor, None, flags);
    check_binary(&donor, 1);
    let state = donor.join("target/debug/incremental.kache-auto");
    let before = graph_contents(&state);
    assert!(
        before
            .keys()
            .any(|path| path.extension().is_some_and(|ext| ext == "bc"))
    );

    project(&receiver, 2);
    let profile = donor.join("target/debug");
    let event = build(&receiver, Some(&profile), flags);
    assert_eq!(
        event["incremental_seed"],
        profile.to_str().unwrap(),
        "{event}"
    );
    check_binary(&receiver, 2);
    assert_eq!(graph_contents(&state), before);
    project(&receiver, 3);
    build(&receiver, Some(&donor.join("target/debug")), flags);
    check_binary(&receiver, 3);
    assert_eq!(graph_contents(&state), before);

    project(&donor, 4);
    build(&donor, None, flags);
    check_binary(&donor, 4);
}

#[test]
fn default_policy_finds_a_donor_after_an_unchanged_cache_restore() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    let donor = root.join("donor");
    let receiver = root.join("receiver");
    let opted_out = root.join("opted-out");
    for answer in [0, 1, 2] {
        edited_project(&donor, answer);
        let output = automatic_build(&donor, &cache, true, false, false);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let original = graph_contents(&donor.join("target/debug/incremental.kache-auto"));
    for (repo, enabled) in [(&receiver, true), (&opted_out, false)] {
        edited_project(repo, 0);
        let output = automatic_build(repo, &cache, enabled, false, false);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        edited_project(repo, 3);
        let output = automatic_build(repo, &cache, enabled, false, false);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let binary = std::process::Command::new(repo.join("target/debug/worktree-probe"))
            .output()
            .unwrap();
        assert!(binary.status.success());
        assert_eq!(String::from_utf8(binary.stdout).unwrap().trim(), "3");
    }
    assert_eq!(
        graph_contents(&donor.join("target/debug/incremental.kache-auto")),
        original
    );
    let events: Vec<serde_json::Value> = fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(
        events
            .iter()
            .any(|event| event["root"] == receiver.to_str().unwrap()
                && event["result"] == "local_hit"),
        "unchanged receiver must restore"
    );
    assert!(
        events
            .iter()
            .any(|event| event["root"] == receiver.to_str().unwrap()
                && event["passthrough_reason"] == "automatic worktree seed"),
        "edited receiver must import"
    );
    assert!(
        !events
            .iter()
            .any(|event| event["root"] == opted_out.to_str().unwrap()
                && event["passthrough_reason"] == "automatic worktree seed"),
        "opt-out must not import"
    );
}

/// `cargo clippy` runs `clippy-driver rustc …`, so its units seed like any
/// other, but only from a checkout that linted under the same configuration.
#[test]
fn clippy_imports_a_seed_and_still_reports_its_lints() {
    let clippy = std::process::Command::new("cargo")
        .args(["clippy", "--version"])
        .output()
        .is_ok_and(|output| output.status.success());
    if !clippy || !automatic_supported() {
        eprintln!("skipping: needs cargo clippy and rustc 1.98");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    let lint = |name: &str, answer: u64, config: Option<&str>| {
        let repo = root.join(name);
        project(&repo, 0);
        // The first lint is the donor's too; only the second is this edit's.
        fs::write(
            repo.join("src/lib.rs"),
            format!(
                "pub fn kept() -> u64 {{ return 7; }}\npub fn edited(v: &[u64]) -> bool {{ v.len() == 0 && v.len() != {answer} }}\n"
            ),
        )
        .unwrap();
        if let Some(config) = config {
            fs::write(repo.join("clippy.toml"), config).unwrap();
        }
        let output = managed_cargo("clippy", &repo, &cache, true, true, true)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(output.status.success(), "{stderr}");
        for lint in ["clippy::needless_return", "clippy::len_zero"] {
            assert!(stderr.contains(lint), "{name} lost {lint}: {stderr}");
        }
        fs::read_to_string(cache.join("events.jsonl"))
            .unwrap()
            .lines()
            .rev()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| {
                event["crate_name"] == "worktree_probe" && event["root"] == repo.to_str().unwrap()
            })
            .expect("clippy compile event")
    };

    let donor = lint("donor", 1, None);
    assert_eq!(donor["incremental_seed_attempt"], "no-donor", "{donor}");
    let receiver = lint("receiver", 2, None);
    assert_eq!(
        receiver["incremental_seed_attempt"], "imported",
        "{receiver}"
    );
    let configured = lint("configured", 3, Some("too-many-arguments-threshold = 3\n"));
    assert_eq!(
        configured["incremental_seed_attempt"], "no-donor",
        "another Clippy configuration is another seed: {configured}"
    );
}

#[test]
fn automatic_bootstrap_retry_preserves_source_observations_and_discards_false_errors() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    project(&root, 0);
    for suffix in ["first", "second"] {
        fs::write(root.join("src/main.rs"), format!(
            "const _: () = assert!(option_env!(\"RUSTC_BOOTSTRAP\").is_none());\nfn main() {{ println!(\"{suffix}:{{}}\", option_env!(\"RUSTC_BOOTSTRAP\").unwrap_or(\"native\")); }}\n"
        )).unwrap();
        let output = automatic_build(&root, &cache, true, true, false);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("E0080"));
        let binary = std::process::Command::new(root.join("target/debug/worktree-probe"))
            .output()
            .unwrap();
        assert!(binary.status.success());
        assert_eq!(
            String::from_utf8(binary.stdout).unwrap().trim(),
            format!("{suffix}:native")
        );
        let events: Vec<serde_json::Value> = fs::read_to_string(cache.join("events.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let event = events
            .iter()
            .rev()
            .find(|event| event["crate_name"] == "worktree_probe")
            .unwrap();
        assert_eq!(
            event["passthrough_reason"], "incremental force-list: worktree_probe",
            "{event:#}"
        );
        assert_eq!(
            event["compiler_runs"],
            if suffix == "first" { 2 } else { 1 },
            "{event:#}"
        );
    }
    assert!(
        graph_contents(&root.join("target/debug/incremental.kache-auto"))
            .keys()
            .any(|path| path
                .file_name()
                .is_some_and(|name| name == "bootstrap-env-dep"))
    );

    let failing = root.join("native-error");
    project(&failing, 0);
    fs::write(
        failing.join("src/main.rs"),
        "const _: () = assert!(option_env!(\"RUSTC_BOOTSTRAP\").is_some());\nfn main() {}\n",
    )
    .unwrap();
    let output = automatic_build(&failing, &cache, true, true, false);
    assert!(
        !output.status.success(),
        "native compile error must remain an error"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("E0080"));
    assert!(
        !failing.join("target/debug/worktree-probe").exists(),
        "discarded bootstrap binary must not survive the failed native retry"
    );
    assert!(
        !common::cargo_unit_outputs(&failing.join("target/debug")).any(|path| {
            path.file_stem().is_some_and(|stem| {
                let stem = stem.to_string_lossy();
                stem == "worktree_probe" || stem.starts_with("worktree_probe-")
            }) && path.extension().is_none()
        }),
        "discarded rustc executable must not survive in the unit output directory either"
    );
}

#[test]
fn bootstrap_retry_keeps_absolute_include_paths_in_explicit_passthroughs() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let _daemon = common::DaemonGuard::new(common::kache_binary(), root.join("cache"));
    project(&root, 0);
    fs::write(
        root.join("native_path.rs"),
        "fn native_path() -> &'static str { file!() }\n",
    )
    .unwrap();
    fs::write(root.join("src/main.rs"), "const _: () = assert!(option_env!(\"RUSTC_BOOTSTRAP\").is_none());\ninclude!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/native_path.rs\"));\nfn main() { println!(\"{}\", native_path()); }\n").unwrap();
    let output = automatic_build(&root, &root.join("cache"), true, true, false);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = std::process::Command::new(root.join("target/debug/worktree-probe"))
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        root.join("native_path.rs").to_str().unwrap()
    );
}

#[test]
fn failed_bootstrap_dep_info_cleanup_keeps_the_native_compile_accounted() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    edited_project(&root, 0);
    let output = automatic_build(&root, &cache, true, true, false);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let dep_info = common::cargo_unit_outputs(&root.join("target/debug"))
        .find(|path| {
            path.file_stem().is_some_and(|stem| {
                let stem = stem.to_string_lossy();
                stem == "worktree_probe" || stem.starts_with("worktree_probe-")
            }) && path.extension().is_some_and(|extension| extension == "d")
        })
        .unwrap();
    fs::remove_file(&dep_info).unwrap();
    fs::create_dir(&dep_info).unwrap();
    edited_project(&root, 1);
    let output = automatic_build(&root, &cache, true, true, false);
    assert!(!output.status.success());
    let events: Vec<serde_json::Value> = fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let event = events
        .iter()
        .rev()
        .find(|event| event["crate_name"] == "worktree_probe")
        .unwrap();
    assert_eq!(event["exit_code"], 1, "{event:#}");
    assert_eq!(
        event["passthrough_reason"], "incremental force-list: worktree_probe",
        "{event:#}"
    );
    assert_eq!(event["compiler_runs"], 1, "{event:#}");
}

#[test]
fn deferred_compiler_error_does_not_retry_a_stale_bootstrap_observation() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    project(&root, 0);
    let output = std::process::Command::new("rustc")
        .args(["--print", "sysroot"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let rustc = std::path::PathBuf::from(String::from_utf8(output.stdout).unwrap().trim())
        .join("bin/rustc");
    let compiler = root.join("tool/rustc");
    fs::create_dir(compiler.parent().unwrap()).unwrap();
    kache_fs::testutil::write_executable(
        &compiler,
        "#!/bin/sh\nfor arg in \"$@\"; do\n case \"$arg\" in src/lib.rs)\n  if test -f \"$WORKTREE_PROBE_STOP\"; then\n   echo 'error: controlled compiler stop before dep-info' >&2\n   exit 1\n  fi;;\n esac\ndone\nexec \"$WORKTREE_PROBE_RUSTC\" \"$@\"\n",
    );
    let stop = root.join("stop-compiler");
    let build = || {
        managed_command(&root, &cache, true, false, true)
            .env("RUSTC", &compiler)
            .env("WORKTREE_PROBE_RUSTC", &rustc)
            .env("WORKTREE_PROBE_STOP", &stop)
            .output()
            .unwrap()
    };
    fs::write(root.join("src/lib.rs"), "pub fn answer() -> u64 { 0 }\n").unwrap();
    let output = build();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let dep_info = common::cargo_unit_outputs(&root.join("target/debug"))
        .find(|path| {
            path.file_stem().is_some_and(|stem| {
                let stem = stem.to_string_lossy();
                stem == "worktree_probe" || stem.starts_with("worktree_probe-")
            }) && path.extension().is_some_and(|extension| extension == "d")
        })
        .unwrap();
    fs::write(&dep_info, "# env-dep:RUSTC_BOOTSTRAP=stale\n").unwrap();
    fs::write(&stop, b"stop before touching dep-info").unwrap();
    fs::write(
        root.join("src/lib.rs"),
        "mod missing; pub fn answer() -> u64 { missing::answer() }\n",
    )
    .unwrap();
    let output = build();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("inputs=compile-while-keying"), "{stderr}");
    let events: Vec<serde_json::Value> = fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let event = events
        .iter()
        .rev()
        .find(|event| event["crate_name"] == "worktree_probe")
        .unwrap();
    assert_eq!(event["passthrough_reason"], "adaptive seed", "{event:#}");
    assert_eq!(
        event["compiler_runs"], 1,
        "a stale observation must not cause another compile: {event:#}"
    );
    assert!(
        !graph_contents(&root.join("target/debug/incremental.kache-auto"))
            .keys()
            .any(|path| path
                .file_name()
                .is_some_and(|name| name == "bootstrap-env-dep"))
    );
}

#[test]
fn deferred_library_seed_retries_bootstrap_before_any_artifact_lookup() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    project(&root, 0);
    let mut last_stderr = String::new();
    for answer in [0, 1] {
        if answer == 1 {
            fs::write(root.join("src/added.rs"), "pub fn value() -> u64 { 1 }\n").unwrap();
        }
        let body = if answer == 0 {
            "pub fn answer() -> u64 { 0 }"
        } else {
            "mod added; pub fn answer() -> u64 { added::value() }"
        };
        fs::write(
            root.join("src/lib.rs"),
            format!("const _: () = assert!(option_env!(\"RUSTC_BOOTSTRAP\").is_none());\n{body}\n"),
        )
        .unwrap();
        let output = automatic_build(&root, &cache, true, false, true);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("E0080"));
        last_stderr = String::from_utf8(output.stderr).unwrap();
    }
    assert!(
        last_stderr.contains("inputs=compile-while-keying"),
        "{last_stderr}"
    );
    let events: Vec<serde_json::Value> = fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let seed = events
        .iter()
        .rev()
        .find(|event| event["crate_name"] == "worktree_probe")
        .unwrap();
    assert_eq!(seed["passthrough_reason"], "adaptive seed", "{seed:#}");
    assert_eq!(
        seed["dep_info_runs"], 1,
        "only the discarded bootstrap discovery counts as dep-info work: {seed:#}"
    );
    assert_eq!(
        seed["compiler_runs"], 1,
        "exactly one native compile follows the discarded discovery: {seed:#}"
    );
    assert!(
        graph_contents(&root.join("target/debug/incremental.kache-auto"))
            .keys()
            .any(|path| path
                .file_name()
                .is_some_and(|name| name == "bootstrap-env-dep"))
    );
    let rlib = root.join("target/debug/libworktree_probe.rlib");
    let source = root.join("consumer.rs");
    let binary = root.join("consumer");
    fs::write(
        &source,
        "fn main() { println!(\"{}\", worktree_probe::answer()); }\n",
    )
    .unwrap();
    let output = std::process::Command::new("rustc")
        .arg(&source)
        .args(["--edition", "2024", "--extern"])
        .arg(format!("worktree_probe={}", rlib.display()))
        .arg("-o")
        .arg(&binary)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let output = std::process::Command::new(binary).output().unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), "1");
}

#[test]
fn deferred_retry_reads_dep_info_when_the_compiler_omits_its_notification() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    project(&root, 0);
    let output = std::process::Command::new("rustc")
        .args(["--print", "sysroot"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let rustc = std::path::PathBuf::from(String::from_utf8(output.stdout).unwrap().trim())
        .join("bin/rustc");
    let compiler = root.join("tool/rustc");
    fs::create_dir(compiler.parent().unwrap()).unwrap();
    kache_fs::testutil::write_executable(
        &compiler,
        r#"#!/usr/bin/env python3
import json, os, subprocess, sys
real = os.environ['WORKTREE_PROBE_RUSTC']
args = sys.argv[1:]
if 'src/lib.rs' in args and os.environ.get('RUSTC_BOOTSTRAP') == '1':
    result = subprocess.run([real, *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    sys.stdout.buffer.write(result.stdout)
    for line in result.stderr.splitlines(keepends=True):
        try:
            if json.loads(line).get('emit') == 'dep-info':
                continue
        except (ValueError, UnicodeDecodeError):
            pass
        sys.stderr.buffer.write(line)
    sys.exit(result.returncode)
os.execv(real, [real, *args])
"#,
    );
    for answer in [0, 1] {
        let body = if answer == 0 {
            "pub fn answer() -> u64 { 0 }"
        } else {
            fs::write(root.join("src/added.rs"), "pub fn value() -> u64 { 1 }\n").unwrap();
            "mod added; pub fn answer() -> u64 { added::value() }"
        };
        fs::write(
            root.join("src/lib.rs"),
            format!("const _: () = assert!(option_env!(\"RUSTC_BOOTSTRAP\").is_none());\n{body}\n"),
        )
        .unwrap();
        let output = managed_command(&root, &cache, true, false, true)
            .env("RUSTC", &compiler)
            .env("WORKTREE_PROBE_RUSTC", &rustc)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("E0080"));
    }
    let events: Vec<serde_json::Value> = fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let event = events
        .iter()
        .rev()
        .find(|event| event["crate_name"] == "worktree_probe")
        .unwrap();
    assert_eq!(event["passthrough_reason"], "adaptive seed", "{event:#}");
    assert_eq!(event["dep_info_runs"], 0, "{event:#}");
    assert_eq!(
        event["compiler_runs"], 2,
        "the reported dep-info still requires a native retry: {event:#}"
    );
}

#[test]
fn imports_across_checkout_paths_and_rechecks_sources_and_compile_time_env() {
    if !supports_cwd_remap() {
        eprintln!("skipping worktree seed test: rustc lacks remap-cwd-prefix");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let donor = root.join("donor");
    let receiver = root.join("deeper/receiver");
    let incompatible = root.join("incompatible");
    let cold = root.join("cold");
    let _daemons = [&donor, &receiver, &incompatible, &cold]
        .map(|project| common::DaemonGuard::new(common::kache_binary(), project.join("cache")));
    project(&donor, 1);
    project(&receiver, 2);
    project(&incompatible, 3);
    project(&cold, 4);
    let profile = donor.join("target/debug");
    assert!(build(&donor, Some(&profile), "")["incremental_seed"].is_null());
    check_binary(&donor, 1);
    let donor_graph = profile.join("incremental.kache-auto");
    let original = graph_contents(&donor_graph);
    let seeded = build(&receiver, Some(&profile), "");
    assert_eq!(
        seeded["incremental_seed"],
        profile.to_str().unwrap(),
        "{seeded}"
    );
    check_binary(&receiver, 2);
    project(&receiver, 3);
    let edited = build(&receiver, Some(&profile), "");
    assert!(edited["incremental_seed"].is_null(), "{edited}");
    check_binary(&receiver, 3);
    assert_eq!(
        graph_contents(&donor_graph),
        original,
        "receiver changed the donor graph"
    );
    check_binary(&donor, 1);
    let changed_flags = build(&incompatible, Some(&profile), "-Copt-level=1");
    assert!(
        changed_flags["incremental_seed"].is_null(),
        "{changed_flags}"
    );
    check_binary(&incompatible, 3);
    assert!(build(&cold, None, "")["incremental_seed"].is_null());
    check_binary(&cold, 4);
}

#[test]
fn absolute_source_keeps_file_macro_semantics_without_publishing_a_seed() {
    if !supports_cwd_remap() {
        eprintln!("skipping worktree seed test: rustc lacks remap-cwd-prefix");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let source = root.join("src/main.rs");
    fs::create_dir(root.join("src")).unwrap();
    fs::write(&source, "fn main() { println!(\"{}\", file!()); }").unwrap();
    let profile = root.join("target/debug");
    let deps = profile.join("deps");
    fs::create_dir_all(&deps).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    let output = common::hermetic_command(
        env!("CARGO_BIN_EXE_kache"),
        &cache,
        Some(&root.join("absent.toml")),
    )
    .current_dir(&root)
    .args([
        "rustc",
        "--crate-name",
        "absolute_probe",
        "--crate-type=bin",
        "-Cextra-filename=-1234abcd",
        "-Zremap-cwd-prefix=/src",
    ])
    .arg(&source)
    .arg("--out-dir")
    .arg(&deps)
    .arg(format!(
        "-Cincremental={}",
        profile.join("incremental").display()
    ))
    .env("KACHE_INCREMENTAL_CRATES", "absolute_probe")
    .env_remove("KACHE_UNSTABLE")
    .env("KACHE_PRESERVE_INCREMENTAL", "0")
    .env("KACHE_ADAPTIVE_INCREMENTAL", "0")
    .env("KACHE_INCREMENTAL_SEED_FROM", &profile)
    .env("RUSTC_BOOTSTRAP", "1")
    .output()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result = std::process::Command::new(deps.join("absolute_probe-1234abcd"))
        .output()
        .unwrap();
    assert!(result.status.success());
    assert_eq!(
        String::from_utf8(result.stdout).unwrap().trim(),
        "/src/src/main.rs"
    );
    for unit in fs::read_dir(profile.join("incremental.kache-auto/v2")).unwrap() {
        assert!(!unit.unwrap().path().join("worktree-seed-v1").exists());
    }
}

fn automatic_project(root: &Path) {
    project(root, 1);
    fs::write(root.join("build.rs"), r#"fn main() {
        println!("cargo:rustc-env=BUILD_BOOTSTRAP={}", option_env!("RUSTC_BOOTSTRAP").unwrap_or("unset"));
    }"#).unwrap();
    fs::write(root.join("src/main.rs"), r#"fn main() {
        println!("{}|{}", option_env!("RUSTC_BOOTSTRAP").unwrap_or("unset"), env!("BUILD_BOOTSTRAP"));
    }"#).unwrap();
}

fn automatic_command(root: &Path, seeding: &str, bootstrap: Option<&str>) -> std::process::Command {
    let mut command = common::hermetic_command(
        "cargo",
        &root.join("cache"),
        Some(&root.join("absent.toml")),
    );
    command
        .current_dir(root)
        .args(["build", "--offline", "--quiet"])
        .env("RUSTC_WRAPPER", env!("CARGO_BIN_EXE_kache"))
        .env("CARGO_TARGET_DIR", root.join("target"))
        .env("CARGO_BUILD_BUILD_DIR", root.join("target"))
        .env("CARGO_INCREMENTAL", "1")
        .env("KACHE_PRESERVE_INCREMENTAL", "0")
        .env("KACHE_INCREMENTAL_CRATES", "worktree_probe")
        .env("KACHE_ADAPTIVE_INCREMENTAL", "0")
        .env("KACHE_SEED_INCREMENTAL", seeding)
        .env_remove("KACHE_UNSTABLE")
        .env("KACHE_INCREMENTAL_SEED_FROM", root.join("target/debug"))
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_BUILD_RUSTFLAGS")
        .env_remove("RUSTC_WORKSPACE_WRAPPER");
    if let Some(value) = bootstrap {
        command.env("RUSTC_BOOTSTRAP", value);
    } else {
        command.env_remove("RUSTC_BOOTSTRAP");
    }
    command
}

fn marker_count(root: &Path) -> usize {
    fs::read_dir(root.join("target/debug/incremental.kache-auto/v2"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|unit| unit.path().join("worktree-seed-v1").is_file())
        .count()
}

fn automatic_output(root: &Path) -> String {
    let result = std::process::Command::new(root.join("target/debug/worktree-probe"))
        .output()
        .unwrap();
    assert!(result.status.success());
    String::from_utf8(result.stdout).unwrap().trim().to_owned()
}

#[test]
fn automatic_mode_scopes_bootstrap_and_preserves_explicit_selections() {
    if !supports_cwd_remap() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    for (name, seeding, bootstrap, expected, markers) in [
        ("off", "0", None, "unset|unset", 0),
        (
            "off-with-existing-permission",
            "false",
            Some("worktree_probe"),
            "worktree_probe|worktree_probe",
            0,
        ),
        ("explicit-denial", "true", Some("-1"), "-1|-1", 0),
        (
            "existing-selection",
            "true",
            Some("worktree_probe"),
            "worktree_probe|worktree_probe",
            1,
        ),
    ] {
        let project = root.join(name);
        let _daemon = common::DaemonGuard::new(common::kache_binary(), project.join("cache"));
        automatic_project(&project);
        let output = automatic_command(&project, seeding, bootstrap)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(automatic_output(&project), expected);
        assert_eq!(marker_count(&project), markers);
    }
    // Exercise the override only when the selected compiler is stable.
    let vv = std::process::Command::new("rustc")
        .arg("-vV")
        .output()
        .unwrap();
    if String::from_utf8_lossy(&vv.stdout).contains("nightly")
        || String::from_utf8_lossy(&vv.stdout).contains("-dev")
    {
        return;
    }
    let project = root.join("scoped");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), project.join("cache"));
    automatic_project(&project);
    let output = automatic_command(&project, "true", None)
        .env_remove("KACHE_INCREMENTAL_SEED_FROM")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        automatic_output(&project),
        "unset|unset",
        "source observations, Cargo and build scripts retain the caller environment"
    );
    assert_eq!(marker_count(&project), 0);
    let project = root.join("source-features");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), project.join("cache"));
    automatic_project(&project);
    fs::write(
        project.join("src/main.rs"),
        "#![feature(test)]\nfn main() {}\n",
    )
    .unwrap();
    let output = automatic_command(&project, "true", None).output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("error[E0725]"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(marker_count(&project), 0);
}

#[test]
fn unsupported_compiler_compiles_normally_and_memoizes_negative_probes() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let _daemon = common::DaemonGuard::new(common::kache_binary(), root.join("cache"));
    automatic_project(&root);
    let shim = root.join("rustc-unsupported");
    kache_fs::testutil::write_executable(
        &shim,
        r#"#!/bin/sh
for flag in "$@"; do
    case "$flag" in -Zremap-cwd-prefix=*) printf '%s\n' "${RUSTC_BOOTSTRAP-unset}" >> "$PROBE_COUNTER"; exit 1;; esac
done
exec "$REAL_RUSTC" "$@"
"#,
    );
    let sysroot = std::process::Command::new("rustc")
        .args(["--print", "sysroot"])
        .output()
        .unwrap();
    let real = Path::new(String::from_utf8_lossy(&sysroot.stdout).trim()).join("bin/rustc");
    let count = root.join("probe-counter");
    for edit in 0..2 {
        fs::write(root.join("src/main.rs"), format!("fn main() {{ println!(\"{edit}:{{}}\", option_env!(\"RUSTC_BOOTSTRAP\").unwrap_or(\"unset\")); }}")).unwrap();
        let output = automatic_command(&root, "true", None)
            .env("RUSTC", &shim)
            .env("REAL_RUSTC", &real)
            .env("PROBE_COUNTER", &count)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(automatic_output(&root), format!("{edit}:unset"));
        assert_eq!(marker_count(&root), 0);
    }
    assert_eq!(
        fs::read_to_string(count)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["unset", "1"]
    );
}

/// A workspace whose library and dependency both include a file their build
/// script generates from `gen.txt`.
fn generated_project(root: &Path) {
    let build = r#"fn main() {
        let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
        std::fs::copy("gen.txt", out.join("gen.rs")).unwrap();
        println!("cargo:rerun-if-changed=gen.txt");
    }"#;
    for (dir, manifest, extra) in [
        (
            root.to_path_buf(),
            "[package]\nname='worktree-probe'\nversion='0.1.0'\nedition='2024'\n\
             [dependencies]\nprobe-dep={path='dep'}\n[workspace]\nmembers=['dep']\n",
            "pub fn call() { probe_dep::made(); }\n",
        ),
        (
            root.join("dep"),
            "[package]\nname='probe-dep'\nversion='0.1.0'\nedition='2024'\n",
            "",
        ),
    ] {
        fs::create_dir_all(dir.join("src")).unwrap();
        fs::write(dir.join("Cargo.toml"), manifest).unwrap();
        fs::write(dir.join("build.rs"), build).unwrap();
        fs::write(
            dir.join("src/lib.rs"),
            format!("include!(concat!(env!(\"OUT_DIR\"), \"/gen.rs\"));\n{extra}"),
        )
        .unwrap();
        fs::write(dir.join("gen.txt"), "pub fn made() {}\n").unwrap();
    }
}

/// Private state remaps the checkout to one directory every worktree shares.
/// Diagnostics must still name files that exist here: in the crate's own
/// generated code, in a dependency's, and in a file rustc cannot parse, for
/// which it writes no dep-info.
#[test]
fn managed_diagnostics_name_generated_files_on_disk() {
    if !automatic_supported() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(common::kache_binary(), &cache);
    generated_project(&root);
    let private = std::cell::Cell::new("worktree_probe,probe_dep");
    let command = |json: bool| {
        let mut command = managed_command(&root, &cache, true, false, false);
        command
            .env("KACHE_INCREMENTAL_CRATES", private.get())
            .env("CARGO_TERM_COLOR", "never");
        if json {
            command.arg("--message-format=json");
        }
        command
    };
    let generated = |json: bool| -> Vec<String> {
        let output = command(json).output().unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        let files: Vec<String> = if json {
            stdout
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .filter(|message| message["reason"] == "compiler-message")
                .flat_map(|message| {
                    let diagnostic = &message["message"];
                    let mut all = vec![diagnostic.clone()];
                    all.extend(diagnostic["children"].as_array().unwrap().iter().cloned());
                    all
                })
                .flat_map(|diagnostic| diagnostic["spans"].as_array().unwrap().clone())
                .map(|span| span["file_name"].as_str().unwrap().to_string())
                .collect()
        } else {
            stderr
                .lines()
                .filter_map(|line| line.trim_start().strip_prefix("--> "))
                // `file:line:col`
                .map(|at| at.rsplitn(3, ':').nth(2).unwrap().to_string())
                .collect()
        };
        let files: Vec<_> = files
            .into_iter()
            .filter(|file| file.ends_with("gen.rs"))
            .collect();
        assert!(!files.is_empty(), "{stdout}{stderr}");
        files
    };
    let assert_real = |files: &[String], what: &str| {
        for file in files {
            assert!(
                Path::new(file).is_absolute() && Path::new(file).is_file(),
                "{what}: {file}"
            );
        }
    };

    let status = command(false).status().unwrap();
    assert!(status.success());
    assert!(marker_count(&root) >= 2, "both crates keep private state");

    for (what, file, text) in [
        ("warning", "gen.txt", "pub fn made() { let unused = 1; }\n"),
        (
            "type error",
            "gen.txt",
            "pub fn made() { let _: u8 = \"\"; }\n",
        ),
        ("parse error", "gen.txt", "pub fn made( { }\n"),
        ("dependency", "dep/gen.txt", "pub fn made(_: u8) {}\n"),
    ] {
        fs::write(root.join("gen.txt"), "pub fn made() {}\n").unwrap();
        fs::write(root.join(file), text).unwrap();
        assert_real(&generated(false), what);
        assert_real(&generated(true), what);
    }

    // The dependent compiles as usual and reads the private path from the
    // dependency's metadata.
    private.set("probe_dep");
    assert_real(&generated(false), "ordinary dependent");
    assert_real(&generated(true), "ordinary dependent");
}

/// A crate that reports the values its target directory decides: the generated
/// file's `file!()`, `OUT_DIR`, and `file!()` of its own source.
fn located_project(root: &Path, answer: u64) {
    project(root, answer);
    fs::write(
        root.join("build.rs"),
        r#"fn main() {
        let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
        std::fs::copy("gen.txt", out.join("gen.rs")).unwrap();
        println!("cargo:rerun-if-changed=gen.txt");
    }"#,
    )
    .unwrap();
    fs::write(
        root.join("gen.txt"),
        format!(
            "#[inline(never)] pub fn generated() -> (u64, &'static str) {{ ({answer}, file!()) }}\n"
        ),
    )
    .unwrap();
    fs::write(
        root.join("src/main.rs"),
        r#"include!(concat!(env!("OUT_DIR"), "/gen.rs"));
fn main() {
    let (answer, file) = generated();
    println!("{answer}\n{file}\n{}\n{}", env!("OUT_DIR"), file!());
}
"#,
    )
    .unwrap();
}

/// State built in `target/b` seeds a checkout that builds in `target/`. The
/// receiver's binary must still hold the receiver's own paths and generated
/// code, whether or not its sources match the donor's.
#[test]
fn a_seed_from_another_inner_target_keeps_the_receivers_own_locations() {
    if !supports_cwd_remap() {
        eprintln!("skipping worktree seed test: rustc lacks remap-cwd-prefix");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let donor = root.join("donor");
    let donor_profile = donor.join("target/b/debug");
    let compile = |checkout: &Path, target: &str| {
        let target = checkout.join(target);
        let output = automatic_command(checkout, "true", Some("1"))
            .env("CARGO_TARGET_DIR", &target)
            .env("CARGO_BUILD_BUILD_DIR", &target)
            .env("KACHE_INCREMENTAL_SEED_FROM", &donor_profile)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        fs::read_to_string(checkout.join("cache/events.jsonl"))
            .unwrap()
            .lines()
            .rev()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|event| event["crate_name"] == "worktree_probe")
            .expect("worktree probe compile event")
    };
    let check = |checkout: &Path, target: &str, answer: u64| {
        let profile = checkout.join(target).join("debug");
        let result = std::process::Command::new(profile.join("worktree-probe"))
            .output()
            .unwrap();
        assert!(result.status.success());
        let text = String::from_utf8(result.stdout).unwrap();
        let [found, file, out_dir, source] = text.lines().collect::<Vec<_>>()[..] else {
            panic!("{text}");
        };
        assert_eq!(found, answer.to_string());
        // Only this checkout's own OUT_DIR lies under its profile directory.
        let unit = Path::new(out_dir).strip_prefix(&profile).expect(out_dir);
        assert!(Path::new(out_dir).join("gen.rs").is_file(), "{out_dir}");
        // The checkout is remapped, the target directory inside it is not.
        let generated = Path::new(target).join("debug").join(unit).join("gen.rs");
        assert!(Path::new(file).ends_with(&generated), "{file}");
        assert_eq!(source, "src/main.rs");
    };

    let _donor_daemon = common::DaemonGuard::new(common::kache_binary(), donor.join("cache"));
    located_project(&donor, 1);
    assert!(compile(&donor, "target/b")["incremental_seed"].is_null());
    check(&donor, "target/b", 1);
    let state = donor_profile.join("incremental.kache-auto");
    let before = graph_contents(&state);

    for (name, answer) in [("same-sources", 1), ("other-sources", 2)] {
        let receiver = root.join(name);
        let _daemon = common::DaemonGuard::new(common::kache_binary(), receiver.join("cache"));
        located_project(&receiver, answer);
        let event = compile(&receiver, "target");
        assert_eq!(
            event["incremental_seed"],
            donor_profile.to_str().unwrap(),
            "{name}: {event}"
        );
        check(&receiver, "target", answer);
    }
    assert_eq!(graph_contents(&state), before);
}
