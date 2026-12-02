//! End-to-end regression for canonical duplicate Cargo config discovery (#766).

#![cfg(unix)]

use serde_json::Value;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const KACHE_BIN: &str = env!("CARGO_BIN_EXE_kache");

// Only the env plumbing is shared; this file drives the Cargo-built binary,
// so the bootstrap helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::hermetic_command;

/// `kache cargo` wired to a throwaway HOME, cache, and target directory.
fn proxied_cargo(home: &Path, cache: &Path, target: &Path) -> Command {
    let mut command = hermetic_command(KACHE_BIN, cache, Some(&cache.join("config.toml")));
    command
        .env("HOME", home)
        .env("CARGO_HOME", home.join(".cargo"))
        .env("CARGO_TARGET_DIR", target)
        .env("CARGO_INCREMENTAL", "0")
        .env("RUSTC_WRAPPER", KACHE_BIN)
        .env("KACHE_LOG", "off")
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_BUILD_RUSTFLAGS")
        // An inherited build-dir turns the proxy's worktree isolation off.
        .env_remove("CARGO_BUILD_BUILD_DIR");
    command
}

fn lease_test_command(shim: &Path, cache: &Path) -> Command {
    let mut command = hermetic_command(shim, cache, None);
    command
        .env("CARGO_HOME", cache.join("cargo-home"))
        .env("KACHE_BLAZE", "false")
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_BUILD_DIR");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("CARGO_UNSTABLE_") {
            command.env_remove(name);
        }
    }
    command
}

#[test]
fn cargo_shim_holds_target_lease_for_whole_test() {
    let dir = tempfile::tempdir().unwrap();
    let project = dir.path().join("project");
    let target = project.join("target");
    let cache = dir.path().join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let shims = dir.path().join("shims");
    let real = dir.path().join("real");
    let ready = dir.path().join("ready");
    let go = dir.path().join("go");
    std::fs::create_dir_all(target.join("debug")).unwrap();
    std::fs::create_dir_all(&shims).unwrap();
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(project.join("Cargo.toml"), "[workspace]\n").unwrap();
    std::fs::write(target.join("debug/output"), "still needed").unwrap();
    std::os::unix::fs::symlink(KACHE_BIN, shims.join("cargo")).unwrap();
    let fake = real.join("cargo");
    std::fs::write(
        &fake,
        "#!/bin/sh\n[ \"$1\" = test ] || exit 12\n: > \"$READY\"\nwhile [ ! -e \"$GO\" ]; do sleep 0.02; done\n[ -e \"$TARGET/debug/output\" ] || exit 13\n",
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();

    let base_path = std::env::var_os("PATH").unwrap();
    let path = std::env::join_paths(
        [shims.clone(), real.clone()]
            .into_iter()
            .chain(std::env::split_paths(&base_path)),
    )
    .unwrap();
    let mut command = lease_test_command(&shims.join("cargo"), &cache);
    let mut child = command
        .arg("test")
        .current_dir(&project)
        .env("PATH", path)
        .env("READY", &ready)
        .env("GO", &go)
        .env("TARGET", &target)
        .env_remove("KACHE_REAL_CARGO")
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "Cargo exited before test started"
        );
        assert!(Instant::now() < deadline, "Cargo did not start the test");
        std::thread::sleep(Duration::from_millis(10));
    }

    let lease = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(common::target_use_lock(&cache, &project))
        .unwrap();
    assert!(
        matches!(lease.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
        "the cargo shim released the target while its test was running"
    );
    // Older cleaners request a whole-file lock, even on a scoped workspace.
    let everything = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(cache.join("target-use.lock"))
        .unwrap();
    assert!(matches!(
        everything.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    assert!(target.join("debug/output").exists());

    std::fs::write(&go, "").unwrap();
    assert!(child.wait().unwrap().success());
    lease.lock().unwrap();
    lease.unlock().unwrap();
}

#[test]
fn cargo_shim_says_it_waits_for_target_cleanup_unless_quiet() {
    const WAITING: &str = "kache: waiting for target cleanup to finish\n";
    for quiet in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        let cache = dir.path().join("cache");
        let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
        let shims = dir.path().join("shims");
        let real = dir.path().join("real");
        let started = dir.path().join("started");
        let stdout = dir.path().join("stdout");
        let stderr = dir.path().join("stderr");
        for path in [&project, &cache, &shims, &real] {
            std::fs::create_dir_all(path).unwrap();
        }
        std::fs::write(project.join("Cargo.toml"), "[workspace]\n").unwrap();
        std::os::unix::fs::symlink(KACHE_BIN, shims.join("cargo")).unwrap();
        kache_fs::testutil::write_executable(&real.join("cargo"), "#!/bin/sh\n: > \"$STARTED\"\n");
        // Held the way `kache clean` and the daemon hold it while they delete
        // the project's target.
        let lock = common::target_use_lock(&cache, &project);
        std::fs::create_dir_all(lock.parent().unwrap()).unwrap();
        let cleanup = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock)
            .unwrap();
        cleanup.lock().unwrap();

        let base_path = std::env::var_os("PATH").unwrap();
        let path = std::env::join_paths(
            [shims.clone(), real.clone()]
                .into_iter()
                .chain(std::env::split_paths(&base_path)),
        )
        .unwrap();
        let mut command = lease_test_command(&shims.join("cargo"), &cache);
        command
            .arg("build")
            .args(quiet.then_some("-q"))
            .current_dir(&project)
            .env("PATH", path)
            .env("STARTED", &started)
            .env("KACHE_LOG", "off")
            .env_remove("KACHE_REAL_CARGO")
            .stdout(std::fs::File::create(&stdout).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap());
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
            let deadline = Instant::now() + Duration::from_secs(20);
            while !std::fs::read_to_string(&stderr).unwrap().contains(WAITING) {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "the shim exited without waiting"
                );
                assert!(Instant::now() < deadline, "the shim never said it waits");
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(
            !started.exists(),
            "quiet={quiet}: Cargo started while cleanup held the lock"
        );

        cleanup.unlock().unwrap();
        assert!(child.wait().unwrap().success(), "quiet={quiet}");
        assert!(started.exists(), "quiet={quiet}: Cargo never started");
        let said = std::fs::read_to_string(&stderr).unwrap();
        assert_eq!(said.matches(WAITING).count(), usize::from(!quiet), "{said}");
        assert_eq!(
            std::fs::read_to_string(&stdout).unwrap(),
            "",
            "quiet={quiet}"
        );
    }
}

#[test]
fn canonical_cargo_home_alias_keeps_existing_cargo_unit_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let project = home.join("work/project");
    let cargo_home = home.join(".cargo");
    let cache = dir.path().join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let cold_target = dir.path().join("target-cold");
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::create_dir_all(&cargo_home).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname = \"proxy_fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::write(project.join("src/lib.rs"), "pub fn answer() -> u8 { 42 }\n").unwrap();
    std::fs::write(
        cargo_home.join("config.toml"),
        "[build]\nrustflags = [\"--cfg\", \"kache_proxy_fixture\"]\n",
    )
    .unwrap();

    let mut cold = proxied_cargo(&home, &cache, &cold_target);
    cold.args(["cargo", "--", "check", "--quiet"])
        .current_dir(&project)
        .env("KACHE_REAL_CARGO", env!("CARGO"));
    let cold = cold.output().unwrap();
    assert!(
        cold.status.success(),
        "cold cargo failed: {}",
        String::from_utf8_lossy(&cold.stderr)
    );

    std::os::unix::fs::symlink(&cargo_home, home.join("work/.cargo")).unwrap();

    let mut warm = proxied_cargo(&home, &cache, &cold_target);
    warm.args(["cargo", "--", "check", "--verbose", "--color=never"])
        .current_dir(&project)
        .env("KACHE_REAL_CARGO", env!("CARGO"))
        .env("CARGO_TERM_COLOR", "always");
    let warm = warm.output().unwrap();
    assert!(
        warm.status.success(),
        "proxied cargo failed: {}",
        String::from_utf8_lossy(&warm.stderr)
    );
    assert!(
        String::from_utf8_lossy(&warm.stderr).contains("Fresh proxy_fixture"),
        "Cargo should keep the existing unit fresh: {}",
        String::from_utf8_lossy(&warm.stderr)
    );

    let events: Vec<Value> = std::fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .filter(|event: &Value| event["crate_name"] == "proxy_fixture")
        .collect();
    assert_eq!(
        events.len(),
        1,
        "a fresh Cargo unit must not invoke the wrapper again: {events:#?}"
    );
    assert_eq!(events[0]["result"], "miss", "events: {events:#?}");
    assert_eq!(events[0]["compiler_runs"], 1, "events: {events:#?}");
}

fn write_key_fixture(project: &Path) {
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname = \"proxy_key_fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::write(
        project.join("src/lib.rs"),
        "#[cfg(not(kache_proxy_fixture))]\ncompile_error!(\"config rustflags were lost\");\n\
         pub fn answer() -> u8 { 42 }\n",
    )
    .unwrap();
}

#[test]
fn collapsed_rustflags_stay_out_of_the_environment_cargo_passes_on() {
    // Canonical, so the plain clone has no `/var` vs `/private/var` alias of
    // CARGO_HOME on macOS.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let home = root.join("home");
    let cargo_home = home.join(".cargo");
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let plain = home.join("plain/project");
    let aliased = home.join("aliased/project");
    std::fs::create_dir_all(&cargo_home).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(
        cargo_home.join("config.toml"),
        "[build]\nrustflags = [\"--cfg\", \"kache_proxy_fixture\"]\n",
    )
    .unwrap();
    write_key_fixture(&plain);
    write_key_fixture(&aliased);
    std::os::unix::fs::symlink(&cargo_home, home.join("aliased/.cargo")).unwrap();

    // Both clones give rustc the same arguments. Only the aliased clone needs
    // collapsed flags, and only Cargo may see them: the wrapper keys
    // `CARGO_ENCODED_RUSTFLAGS` from its environment, and a nested Cargo
    // started by rustc or a proc macro would adopt it as its own flags.
    for (project, target) in [(&plain, "target-plain"), (&aliased, "target-aliased")] {
        let mut command = proxied_cargo(&home, &cache, &root.join(target));
        command
            .args(["cargo", "--", "check", "--quiet"])
            .current_dir(project)
            .env("KACHE_REAL_CARGO", env!("CARGO"));
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "proxied cargo failed in {}: {}",
            project.display(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let events: Vec<Value> = std::fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .filter(|event: &Value| event["crate_name"] == "proxy_key_fixture")
        .collect();
    assert_eq!(events.len(), 2, "events: {events:#?}");
    assert_eq!(events[0]["result"], "miss", "events: {events:#?}");
    assert_eq!(
        events[1]["result"], "local_hit",
        "the wrapper saw the proxy's rustflags in its environment: {events:#?}"
    );
    assert_eq!(events[0]["cache_key"], events[1]["cache_key"]);
}

#[test]
fn worktree_build_dir_stays_out_of_nested_cargo_builds() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let home = root.join("home");
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let guest = root.join("guest");
    let host = root.join("host");
    let nested_target = root.join("nested-target");
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::create_dir_all(guest.join("src")).unwrap();
    std::fs::create_dir_all(host.join("src")).unwrap();
    std::fs::write(
        guest.join("Cargo.toml"),
        "[package]\nname = \"proxy_guest\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[workspace]\n",
    )
    .unwrap();
    std::fs::write(guest.join("src/lib.rs"), "pub fn guest() {}\n").unwrap();
    std::fs::write(
        host.join("Cargo.toml"),
        "[package]\nname = \"proxy_host\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::write(host.join("src/lib.rs"), "pub fn host() {}\n").unwrap();
    // The usual guest-build shape: a build script runs Cargo on another
    // workspace and picks a private target directory for it.
    std::fs::write(
        host.join("build.rs"),
        format!(
            "fn main() {{\n    \
                 let status = std::process::Command::new(std::env::var_os(\"CARGO\").unwrap())\n        \
                     .args([\"build\", \"--quiet\", \"--manifest-path\", {:?}, \"--target-dir\", {:?}])\n        \
                     .status()\n        \
                     .unwrap();\n    \
                 assert!(status.success(), \"nested cargo failed\");\n\
             }}\n",
            guest.join("Cargo.toml"),
            nested_target,
        ),
    )
    .unwrap();

    let mut command = proxied_cargo(&home, &cache, &root.join("target"));
    command
        .args(["cargo", "--", "build", "--quiet"])
        .current_dir(&host)
        .env("KACHE_REAL_CARGO", env!("CARGO"))
        .env_remove("RUSTC_WRAPPER");
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "proxied cargo failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    assert!(
        common::cargo_fingerprints(&host.join("target/debug"), "proxy_host")
            .next()
            .is_some(),
        "the proxied build keeps its own intermediates in the worktree"
    );
    assert!(
        common::cargo_fingerprints(&nested_target.join("debug"), "proxy_guest")
            .next()
            .is_some(),
        "the nested build must keep its intermediates where its build script put them"
    );
    assert!(
        !guest.join("target").exists(),
        "the proxy's build-dir redirected a nested Cargo build into its source tree"
    );
}

#[test]
fn collapsed_single_use_rustc_option_passes_cargo_target_probe() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let home = root.join("home");
    let cargo_home = home.join(".cargo");
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let project = home.join("work/project");
    std::fs::create_dir_all(&cargo_home).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    // rustc rejects a repeated `--diagnostic-width`, as it does `--sysroot`.
    // Cargo's first target-info probe runs before `cfg` keys match, so a
    // `cfg(all())` override would leave it with the duplicated source.
    std::fs::write(
        cargo_home.join("config.toml"),
        "[build]\nrustflags = [\"--diagnostic-width\", \"80\", \"--cfg\", \"kache_proxy_fixture\"]\n",
    )
    .unwrap();
    write_key_fixture(&project);
    std::os::unix::fs::symlink(&cargo_home, home.join("work/.cargo")).unwrap();

    let mut command = proxied_cargo(&home, &cache, &root.join("target"));
    command
        .args(["cargo", "--", "check", "--quiet"])
        .current_dir(&project)
        .env("KACHE_REAL_CARGO", env!("CARGO"));
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "proxied cargo failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn explicit_cargo_checks_depth_before_probing_and_passes_it_to_children() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let cache = dir.path().join("cache");
    let cargo = dir.path().join("cargo");
    let calls = dir.path().join("calls");
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    kache_fs::testutil::write_executable(
        &cargo,
        r#"#!/bin/sh
echo "$KACHE_CARGO_SHIM_DEPTH $*" >> "$CALLS"
echo 'cargo 1.99.0'
"#,
    );
    let run = |depth| {
        let mut command = hermetic_command(KACHE_BIN, &cache, Some(&cache.join("config.toml")));
        command
            .current_dir(&home)
            .args(["cargo", "--", "build"])
            .env("HOME", &home)
            .env("CARGO_HOME", home.join(".cargo"))
            .env("CALLS", &calls)
            .env("KACHE_REAL_CARGO", &cargo)
            .env_remove("CARGO_BUILD_BUILD_DIR")
            .env("KACHE_CARGO_SHIM_DEPTH", depth)
            .output()
            .unwrap()
    };
    let blocked = run("8");
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("8 levels deep"));
    assert!(!calls.exists());
    let allowed = run("7");
    assert!(
        allowed.status.success(),
        "{}",
        String::from_utf8_lossy(&allowed.stderr)
    );
    let calls = std::fs::read_to_string(calls).unwrap();
    assert!(calls.lines().any(|line| line == "8 -V"), "{calls}");
    assert!(
        calls
            .lines()
            .any(|line| line.starts_with("8 ") && line.ends_with(" build")),
        "{calls}"
    );
}

/// `kache cargo` finds Cargo another way than the `cargo` shim does: after
/// `KACHE_REAL_CARGO` it runs the Cargo that `CARGO` names, and only then the
/// first one on `PATH`.
#[test]
fn kache_cargo_still_honours_the_cargo_variable() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let cache = dir.path().join("cache");
    let named = dir.path().join("named");
    let first = dir.path().join("first-on-path");
    let calls = dir.path().join("calls");
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    for (directory, who) in [(&named, "named"), (&first, "first-on-path")] {
        std::fs::create_dir_all(directory).unwrap();
        kache_fs::testutil::write_executable(
            &directory.join("cargo"),
            format!("#!/bin/sh\necho \"{who} $*\" >> \"$CALLS\"\necho 'cargo 1.99.0'\n"),
        );
    }
    let path = std::env::join_paths(
        std::iter::once(first.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let output = hermetic_command(KACHE_BIN, &cache, Some(&cache.join("config.toml")))
        .current_dir(&home)
        .args(["cargo", "--", "build"])
        .env("HOME", &home)
        .env("CARGO_HOME", home.join(".cargo"))
        .env("CALLS", &calls)
        .env("PATH", path)
        .env("CARGO", named.join("cargo"))
        .env_remove("KACHE_REAL_CARGO")
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let calls = std::fs::read_to_string(calls).unwrap();
    assert!(
        calls
            .lines()
            .any(|line| line.starts_with("named ") && line.ends_with(" build")),
        "{calls}"
    );
    assert!(
        calls.lines().all(|line| line.starts_with("named ")),
        "{calls}"
    );
}

/// A stand-in Cargo that reports 1.91.0 under the `+new` selector and
/// `version` otherwise, and records the arguments of any other command.
fn versioned_fake_cargo(path: &Path, version: &str) {
    kache_fs::testutil::write_executable(
        path,
        format!(
            "#!/bin/sh\ncase \"$*\" in\n  \
                 '+new -V') echo 'cargo 1.91.0 (0000000 2025-10-10)' ;;\n  \
                 *-V) echo 'cargo {version} (0000000 2020-01-01)' ;;\n  \
                 *) printf '%s' \"$*\" > \"$KACHE_TEST_CAPTURE\" ;;\n\
             esac\n"
        ),
    );
}

#[test]
fn build_dir_override_needs_a_cargo_that_knows_the_key() {
    let isolated = "--config build.build-dir=\"{workspace-root}/target\"";
    for (args, version, expected) in [
        // Before 1.63 Cargo rejects `--config`; before 1.91 it warns about the
        // unknown key. Both ignored the exported variable this replaced.
        (&["build"][..], "1.62.1", "build".to_string()),
        (&["build"], "1.90.0", "build".to_string()),
        (&["build"], "1.91.0", format!("{isolated} build")),
        (
            &["+new", "check"],
            "1.62.1",
            format!("+new {isolated} check"),
        ),
        (&["build"], "unknown", "build".to_string()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let project = dir.path().join("project");
        let fake_cargo = dir.path().join("cargo");
        let capture = dir.path().join("captured-args");
        std::fs::create_dir_all(home.join(".cargo")).unwrap();
        std::fs::create_dir_all(&project).unwrap();
        versioned_fake_cargo(&fake_cargo, version);

        let cache = dir.path().join("cache");
        let output = hermetic_command(
            KACHE_BIN,
            &cache,
            Some(&common::isolated_config_path(&cache)),
        )
        .arg("cargo")
        .arg("--")
        .args(args)
        .current_dir(&project)
        .env("HOME", &home)
        .env("CARGO_HOME", home.join(".cargo"))
        .env("KACHE_REAL_CARGO", &fake_cargo)
        .env("KACHE_TEST_CAPTURE", &capture)
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_BUILD_RUSTFLAGS")
        .output()
        .unwrap();
        assert!(
            output.status.success(),
            "proxy failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            std::fs::read_to_string(&capture).unwrap(),
            expected,
            "args {args:?} on Cargo {version}"
        );
    }
}

#[test]
fn explicit_rustflags_keep_their_cargo_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let project = home.join("work/project");
    let cargo_home = home.join(".cargo");
    let cache = dir.path().join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let target = dir.path().join("target");
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::create_dir_all(&cargo_home).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname = \"proxy_env_fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::write(
        project.join("src/lib.rs"),
        "#[cfg(not(from_env))]\ncompile_error!(\"explicit RUSTFLAGS was replaced\");\n",
    )
    .unwrap();
    std::fs::write(
        cargo_home.join("config.toml"),
        "[build]\nrustflags = [\"--cfg\", \"from_config\"]\n",
    )
    .unwrap();
    std::os::unix::fs::symlink(&cargo_home, home.join("work/.cargo")).unwrap();

    let mut command = proxied_cargo(&home, &cache, &target);
    command
        .args(["cargo", "--", "check", "--quiet"])
        .current_dir(&project)
        .env("KACHE_REAL_CARGO", env!("CARGO"));
    command.env("RUSTFLAGS", "--cfg from_env");
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "explicit RUSTFLAGS lost precedence: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The lease's record names the command only while it runs: a finished
/// `kache cargo` leaves none behind, whatever Cargo's exit code.
#[test]
fn a_finished_cargo_run_leaves_no_lease_record() {
    for shimmed in [false, true] {
        for code in [0, 3] {
            let script = format!(
                "#!/bin/sh\nls \"$KACHE_TEST_HOLDERS\" > \"$KACHE_TEST_CAPTURE\"\nexit {code}\n"
            );
            let (_dir, holders, seen, output) = cargo_lease_probe(shimmed, &script);
            assert_eq!(
                output.status.code(),
                Some(code),
                "shim={shimmed}: {output:?}"
            );
            assert_eq!(output.status.signal(), None, "{output:?}");
            let while_running = std::fs::read_to_string(&seen).unwrap();
            assert_eq!(while_running.lines().count(), 1, "{while_running:?}");
            assert_cargo_lease_gone(&holders);
        }
    }
}

#[test]
fn a_signalled_cargo_run_releases_its_lease_before_reraising_the_signal() {
    for shimmed in [false, true] {
        let (_dir, holders, seen, output) = cargo_lease_probe(
            shimmed,
            "#!/bin/sh\nls \"$KACHE_TEST_HOLDERS\" > \"$KACHE_TEST_CAPTURE\"\nkill -TERM $$\n",
        );
        assert_eq!(output.status.code(), None, "shim={shimmed}: {output:?}");
        assert_eq!(output.status.signal(), Some(libc::SIGTERM), "{output:?}");
        let while_running = std::fs::read_to_string(&seen).unwrap();
        assert_eq!(while_running.lines().count(), 1, "{while_running:?}");
        assert_cargo_lease_gone(&holders);
    }
}

#[test]
fn a_cargo_spawn_error_releases_its_lease_and_remains_an_error() {
    for shimmed in [false, true] {
        let (_dir, holders, _seen, output) =
            cargo_lease_probe(shimmed, "#!/kache-test-missing-interpreter\n");
        assert_eq!(output.status.code(), Some(1), "shim={shimmed}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("running Cargo program"),
            "{output:?}"
        );
        assert_cargo_lease_gone(&holders);
    }
}

fn cargo_lease_probe(shimmed: bool, script: &str) -> (tempfile::TempDir, PathBuf, PathBuf, Output) {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let holders = cache.join("target-use.holders");
    let seen = dir.path().join("seen");
    let fake_cargo = dir.path().join("cargo");
    std::fs::create_dir_all(&cache).unwrap();
    let config = cache.join("config.toml");
    std::fs::write(&config, "[cache]\nblaze=false\nlocal_only=true\n").unwrap();
    kache_fs::testutil::write_executable(&fake_cargo, script);
    let program = if shimmed {
        let shim = dir.path().join("shims/cargo");
        std::fs::create_dir_all(shim.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(KACHE_BIN, &shim).unwrap();
        shim
    } else {
        PathBuf::from(KACHE_BIN)
    };
    let mut command = hermetic_command(program, &cache, Some(&config));
    if !shimmed {
        command.arg("cargo");
    }
    let output = command
        .arg("build")
        .current_dir(dir.path())
        .env("HOME", dir.path())
        .env("CARGO_HOME", dir.path().join(".cargo"))
        .env("CARGO_TARGET_DIR", dir.path().join("target"))
        .env("KACHE_BLAZE", "false")
        .env("KACHE_LOG", "off")
        .env("KACHE_REAL_CARGO", &fake_cargo)
        .env("KACHE_TEST_HOLDERS", &holders)
        .env("KACHE_TEST_CAPTURE", &seen)
        .output()
        .unwrap();
    (dir, holders, seen, output)
}

fn assert_cargo_lease_gone(holders: &Path) {
    let left: Vec<_> = std::fs::read_dir(holders)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(left.is_empty(), "records left behind: {left:?}");
    let cache = holders.parent().unwrap();
    let mut paths = vec![cache.join("target-use.lock")];
    let scoped = cache.join("target-use.d");
    if scoped.exists() {
        paths.extend(
            std::fs::read_dir(scoped)
                .unwrap()
                .map(|entry| entry.unwrap().path()),
        );
    }
    for path in paths {
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        lock.try_lock().unwrap();
        lock.unlock().unwrap();
    }
}

#[test]
fn non_utf8_cargo_argument_passes_through_without_cli_panic() {
    let dir = tempfile::tempdir().unwrap();
    let fake_cargo = dir.path().join("cargo");
    kache_fs::testutil::write_executable(&fake_cargo, "#!/bin/sh\nexit 0\n");

    // Hermetic: the proxy leases the store's target-use lock while Cargo
    // runs, and the developer's own store must never be the one it locks.
    let cache = dir.path().join("cache");
    let output = hermetic_command(
        KACHE_BIN,
        &cache,
        Some(&common::isolated_config_path(&cache)),
    )
    .args(["cargo", "--", "build"])
    .arg(OsString::from_vec(vec![b'f', b'o', 0x80]))
    .env("KACHE_REAL_CARGO", &fake_cargo)
    .output()
    .unwrap();

    assert!(
        output.status.success(),
        "non-UTF-8 passthrough failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn non_utf8_wrapper_argument_fails_closed_before_compiler_execution() {
    let dir = tempfile::tempdir().unwrap();
    let fake_rustc = dir.path().join("rustc");
    let sentinel = dir.path().join("compiler-ran");
    kache_fs::testutil::write_executable(
        &fake_rustc,
        format!("#!/bin/sh\ntouch '{}'\n", sentinel.display()),
    );

    // Hermetic: the client asks a daemon to compile, and the developer's
    // own (their config's socket) must never be the one it reaches.
    let cache = dir.path().join("cache");
    let output = hermetic_command(
        KACHE_BIN,
        &cache,
        Some(&common::isolated_config_path(&cache)),
    )
    .arg(&fake_rustc)
    .arg(OsString::from_vec(vec![b's', b'r', b'c', b'/', 0x80]))
    .env("RUSTC", &fake_rustc)
    .output()
    .unwrap();

    assert!(!output.status.success());
    assert!(!sentinel.exists(), "unsafe compiler fallback was executed");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cannot be cached safely"),
        "unexpected error: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn configured_build_dir_reaches_cargo_without_proxy_override() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let project = dir.path().join("project");
    let config_dir = project.join(".cargo");
    let fake_cargo = dir.path().join("cargo");
    let capture = dir.path().join("captured-build-dir");
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::write(
        config_dir.join("config.toml"),
        "[build]\nbuild-dir = \"configured-build\"\n",
    )
    .unwrap();
    kache_fs::testutil::write_executable(
        &fake_cargo,
        "#!/bin/sh\nprintf '%s %s' \"${CARGO_BUILD_BUILD_DIR-unset}\" \"$*\" > \"$KACHE_TEST_CAPTURE\"\n",
    );

    let cache = dir.path().join("cache");
    let output = hermetic_command(
        KACHE_BIN,
        &cache,
        Some(&common::isolated_config_path(&cache)),
    )
    .args(["cargo", "--", "build"])
    .current_dir(&project)
    .env("HOME", &home)
    .env("CARGO_HOME", home.join(".cargo"))
    .env("KACHE_REAL_CARGO", &fake_cargo)
    .env("KACHE_TEST_CAPTURE", &capture)
    .env_remove("CARGO_BUILD_BUILD_DIR")
    .output()
    .unwrap();

    assert!(
        output.status.success(),
        "proxy failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        std::fs::read_to_string(capture).unwrap(),
        "unset build",
        "a config-defined build-dir must retain Cargo precedence"
    );
}

fn write_shared_target_project(root: &Path, value: &str) {
    std::fs::create_dir_all(root.join("src")).unwrap();
    let manifest = root.join("Cargo.toml");
    let source = root.join("src/main.rs");
    std::fs::write(
        &manifest,
        "[package]\nname = \"proxy_shared_target\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::write(&source, format!("fn main() {{ print!({value:?}); }}\n")).unwrap();

    // Make both worktrees older than the first produced artifact. This pins
    // Cargo's shared-fingerprint failure deterministically: without a private
    // build-dir, the second worktree is incorrectly declared Fresh.
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    filetime::set_file_mtime(&manifest, old).unwrap();
    filetime::set_file_mtime(&source, old).unwrap();
}

fn proxied_shared_target_build(project: &Path, home: &Path, cache: &Path, target: &Path) -> Output {
    let mut command = proxied_cargo(home, cache, target);
    command
        .args(["cargo", "--", "build", "--quiet"])
        .current_dir(project)
        .env("KACHE_REAL_CARGO", env!("CARGO"))
        .env("KACHE_CACHE_EXECUTABLES", "1");
    command.output().unwrap()
}

fn run_shared_target_binary(target: &Path) -> String {
    let mut binary = target.join("debug/proxy_shared_target");
    if cfg!(windows) {
        binary.set_extension("exe");
    }
    let output = Command::new(&binary).output().unwrap();
    assert!(output.status.success(), "{} failed", binary.display());
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn cargo_proxy_isolates_fingerprints_while_sharing_final_target_and_kache() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let cache = dir.path().join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    let shared_target = dir.path().join("shared-target");
    let worktree_a = dir.path().join("worktree-a");
    let worktree_b = dir.path().join("worktree-b");
    let worktree_c = dir.path().join("worktree-c");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::create_dir_all(&cache).unwrap();
    write_shared_target_project(&worktree_a, "alpha");
    write_shared_target_project(&worktree_b, "bravo");
    write_shared_target_project(&worktree_c, "alpha");

    let first = proxied_shared_target_build(&worktree_a, &home, &cache, &shared_target);
    assert!(
        first.status.success(),
        "worktree A failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    assert_eq!(run_shared_target_binary(&shared_target), "alpha");

    let second = proxied_shared_target_build(&worktree_b, &home, &cache, &shared_target);
    assert!(
        second.status.success(),
        "worktree B failed: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert_eq!(
        run_shared_target_binary(&shared_target),
        "bravo",
        "Cargo reused worktree A's shared fingerprint without invoking Kache"
    );

    let back_to_a = proxied_shared_target_build(&worktree_a, &home, &cache, &shared_target);
    assert!(back_to_a.status.success());
    assert_eq!(
        run_shared_target_binary(&shared_target),
        "alpha",
        "a Fresh worktree-local unit did not refresh the shared final artifact"
    );

    let relocated = proxied_shared_target_build(&worktree_c, &home, &cache, &shared_target);
    assert!(relocated.status.success());
    assert_eq!(run_shared_target_binary(&shared_target), "alpha");

    for worktree in [&worktree_a, &worktree_b, &worktree_c] {
        assert!(
            common::cargo_fingerprints(&worktree.join("target/debug"), "proxy_shared_target")
                .next()
                .is_some(),
            "intermediate fingerprints must be private to {}",
            worktree.display()
        );
    }
    assert!(
        common::cargo_fingerprints(&shared_target.join("debug"), "proxy_shared_target")
            .next()
            .is_none(),
        "the shared final target must not contain Cargo fingerprint state"
    );

    let events: Vec<Value> = std::fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .filter(|event: &Value| event["crate_name"] == "proxy_shared_target")
        .collect();
    assert_eq!(events.len(), 3, "events: {events:#?}");
    assert_eq!(events[0]["result"], "miss");
    assert_ne!(events[1]["result"], "local_hit");
    assert_eq!(events[2]["result"], "local_hit", "events: {events:#?}");
    assert_eq!(events[2]["compiler_runs"], 0, "events: {events:#?}");
    assert_eq!(events[0]["cache_key"], events[2]["cache_key"]);
}

/// A fresh unit is protected by Cargo's graph even with an ancient atime.
/// Feature variants that predate the observation may be collected.
#[test]
fn receipt_cleanup_removes_old_feature_units_and_keeps_next_check_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    let project = dir.path().join("project");
    let target = project.join("target");
    let cache = dir.path().join("cache");
    let _daemon = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache);
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='liveness_fixture'\nversion='0.1.0'\nedition='2024'\n[features]\nold=[]\n",
    )
    .unwrap();
    std::fs::write(project.join("src/lib.rs"), "pub fn answer() -> u8 { 42 }\n").unwrap();
    let run = |args: &[&str], enabled: bool| {
        let mut command = proxied_cargo(&home, &cache, &target);
        let output = command
            .current_dir(&project)
            .args(args)
            .env("KACHE_REAL_CARGO", env!("CARGO"))
            .env("KACHE_TARGET_LIVENESS", if enabled { "1" } else { "0" })
            .env("KACHE_AUTO_GC", "0")
            .env("KACHE_LOG", "warn")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        eprintln!("{}", String::from_utf8_lossy(&output.stderr));
        output
    };
    run(
        &["cargo", "--", "check", "--offline", "--features", "old"],
        false,
    );
    run(&["cargo", "--", "check", "--offline"], true);
    // Cargo may materialize its own metadata during the first observation.
    run(&["cargo", "--", "check", "--offline"], true);
    let inspect = run(&["clean", "--units", "--json"], true);
    let json: Value = serde_json::from_slice(&inspect.stdout).unwrap();
    assert_eq!(json["preview"], true);
    assert_eq!(json["targets"].as_array().unwrap().len(), 1, "{json}");
    assert_eq!(json["targets"][0]["plan"]["status"], "ready", "{json}");
    assert!(
        json["targets"][0]["plan"]["units"].as_u64().unwrap() > 0,
        "{json}"
    );
    assert!(json["targets"][0]["plan"]["bytes"].as_u64().unwrap() > 0);
    assert!(json["targets"][0]["plan"]["protected"].as_u64().unwrap() > 0);
    let planned_bytes = json["targets"][0]["plan"]["bytes"].clone();
    // Access time is intentionally misleading for every fingerprint file.
    let fingerprints: Vec<_> =
        common::cargo_fingerprints(&target.join("debug"), "liveness_fixture").collect();
    assert!(!fingerprints.is_empty());
    for fingerprint in fingerprints {
        for file in common::dir_entries(&fingerprint) {
            filetime::set_file_atime(file, filetime::FileTime::from_unix_time(1, 0)).unwrap();
        }
    }
    let clean = run(&["clean", "--artifacts", "--json", "--yes"], true);
    let json: Value = serde_json::from_slice(&clean.stdout).unwrap();
    assert_eq!(json["preview"], false);
    assert_eq!(json["targets"][0]["removed"]["bytes"], planned_bytes);
    assert!(
        json["targets"][0]["removed"]["units"].as_u64().unwrap() > 0,
        "{json}"
    );
    let warm = run(
        &["cargo", "--", "check", "--offline", "--message-format=json"],
        true,
    );
    let records: Vec<Value> = String::from_utf8(warm.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let artifacts: Vec<_> = records
        .iter()
        .filter(|r| r["reason"] == "compiler-artifact")
        .collect();
    assert!(!artifacts.is_empty());
    assert!(artifacts.iter().all(|a| a["fresh"] == true), "{records:?}");
    let events: Vec<Value> = std::fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let cleanup: Vec<_> = events
        .iter()
        .filter(|e| e["event"] == "target-cleanup")
        .collect();
    assert_eq!(cleanup.len(), 1);
    assert_eq!(cleanup[0]["removed_bytes"], planned_bytes);
    assert_eq!(
        cleanup[0]["removed_units"],
        json["targets"][0]["removed"]["units"]
    );
    // A source edit invalidates evidence rather than authorizing a rebuild.
    std::fs::write(project.join("src/lib.rs"), "pub fn answer() -> u8 { 43 }\n").unwrap();
    let changed = run(&["clean", "--units", "--json", "--yes"], true);
    let changed: Value = serde_json::from_slice(&changed.stdout).unwrap();
    assert_eq!(changed["targets"][0]["plan"]["units"], 0);
    assert_ne!(changed["targets"][0]["plan"]["status"], "ready");
}

struct ReceiptAcceptance {
    _daemon: common::DaemonGuard,
    _dir: tempfile::TempDir,
    home: std::path::PathBuf,
    project: std::path::PathBuf,
    target: std::path::PathBuf,
    cache: std::path::PathBuf,
    dependency: std::path::PathBuf,
    script_input: std::path::PathBuf,
}

impl ReceiptAcceptance {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let project = dir.path().join("project");
        let target = project.join("target");
        let cache = dir.path().join("cache");
        let dependency = dir.path().join("external-dependency");
        let script_input = dir.path().join("external-input.txt");
        std::fs::create_dir_all(project.join("src")).unwrap();
        std::fs::create_dir_all(dependency.join("src")).unwrap();
        std::fs::create_dir_all(home.join(".cargo")).unwrap();
        std::fs::write(
            project.join("Cargo.toml"),
            "[package]\nname='receipt_acceptance'\nversion='0.1.0'\nedition='2024'\n\
             [dependencies]\nexternal_dep={path='../external-dependency'}\n\
             [features]\nold=['external_dep/old']\n",
        )
        .unwrap();
        std::fs::write(
            dependency.join("Cargo.toml"),
            "[package]\nname='external_dep'\nversion='0.1.0'\nedition='2024'\n[features]\nold=[]\n",
        )
        .unwrap();
        std::fs::write(
            dependency.join("src/lib.rs"),
            "pub fn answer() -> u8 { 42 }\n",
        )
        .unwrap();
        std::fs::write(&script_input, "alpha").unwrap();
        std::fs::create_dir_all(dir.path().join("external-watch")).unwrap();
        std::fs::write(dir.path().join("external-watch/first.txt"), "watched").unwrap();
        std::fs::write(
            project.join("src/lib.rs"),
            "include!(concat!(env!(\"OUT_DIR\"), \"/generated.rs\"));\n\
             pub fn answer() -> u8 { external_dep::answer() }\n",
        )
        .unwrap();
        std::fs::write(
            project.join("build.rs"),
            "fn main() {\n\
             println!(\"cargo:rerun-if-changed=../external-input.txt\");\n\
             println!(\"cargo:rerun-if-changed=../external-watch\");\n\
             println!(\"cargo:rerun-if-env-changed=RECEIPT_BUILD_VALUE\");\n\
             let input = std::fs::read_to_string(\"../external-input.txt\").unwrap();\n\
             let env = std::env::var(\"RECEIPT_BUILD_VALUE\").unwrap();\n\
             let output = std::path::PathBuf::from(std::env::var_os(\"OUT_DIR\").unwrap());\n\
             std::fs::write(output.join(\"generated.rs\"), format!(\"pub const GENERATED: &str = {:?};\\n\", input + &env)).unwrap();\n\
             }\n",
        )
        .unwrap();
        let fixture = Self {
            _daemon: common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), &cache),
            _dir: dir,
            home,
            project,
            target,
            cache,
            dependency,
            script_input,
        };
        fixture.run(
            &["cargo", "--", "check", "--offline", "--features", "old"],
            false,
            "alpha",
        );
        fixture.capture();
        fixture
    }

    fn run(&self, args: &[&str], enabled: bool, environment: &str) -> Output {
        let output = proxied_cargo(&self.home, &self.cache, &self.target)
            .current_dir(&self.project)
            .args(args)
            .env("KACHE_REAL_CARGO", env!("CARGO"))
            .env("KACHE_TARGET_LIVENESS", if enabled { "1" } else { "0" })
            .env("KACHE_AUTO_GC", "0")
            .env("KACHE_LOG", "kache::target_processes=debug")
            .env("RECEIPT_BUILD_VALUE", environment)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{args:?}: {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn capture(&self) {
        // The first successful command can create Cargo's own metadata.
        for _ in 0..2 {
            self.run(&["cargo", "--", "check", "--offline"], true, "alpha");
        }
        let preview = self.clean(&["--json"], "alpha");
        assert_eq!(preview["targets"].as_array().unwrap().len(), 1, "{preview}");
        assert_eq!(
            preview["targets"][0]["plan"]["status"], "ready",
            "{preview}"
        );
        assert!(
            preview["targets"][0]["plan"]["units"].as_u64().unwrap() > 0,
            "fixture must contain proven obsolete dependency units: {preview}"
        );
    }

    fn receipt_path(&self) -> std::path::PathBuf {
        let receipts: Vec<_> = std::fs::read_dir(self.cache.join("target-liveness"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(receipts.len(), 1);
        receipts.into_iter().next().unwrap()
    }

    fn receipt_diagnostics(&self) -> Value {
        let receipts = match std::fs::read_dir(self.cache.join("target-liveness")) {
            Ok(entries) => entries
                .map(|entry| {
                    let path = match entry {
                        Ok(entry) => entry.path(),
                        Err(error) => return serde_json::json!({"error": error.to_string()}),
                    };
                    let receipt = std::fs::read(&path)
                        .map_err(|error| error.to_string())
                        .and_then(|bytes| {
                            serde_json::from_slice::<Value>(&bytes)
                                .map_err(|error| error.to_string())
                        });
                    match receipt {
                        Ok(receipt) => serde_json::json!({
                            "path": path,
                            "schema": receipt["schema"],
                            "target": receipt["target"],
                            "workspace": receipt["workspace"],
                            "recorded": receipt["recorded"],
                            "command": receipt["command"],
                            "units": receipt["units"],
                        }),
                        Err(error) => serde_json::json!({"path": path, "error": error}),
                    }
                })
                .collect::<Vec<_>>(),
            Err(error) => vec![serde_json::json!({"error": error.to_string()})],
        };
        let profiles = ["debug", "release"].map(|profile| {
            let path = self.target.join(profile);
            let fingerprints = match std::fs::read_dir(path.join(".fingerprint")) {
                Ok(entries) => entries
                    .map(|entry| format!("{:?}", entry.map(|entry| entry.path())))
                    .collect::<Vec<_>>(),
                Err(error) => vec![error.to_string()],
            };
            serde_json::json!({
                "path": path,
                "metadata": format!("{:?}", std::fs::metadata(&path)),
                "fingerprints": fingerprints,
            })
        });
        serde_json::json!({"receipts": receipts, "profiles": profiles})
    }

    fn clean_with_output(&self, flags: &[&str], environment: &str) -> (Output, Value) {
        let args: Vec<_> = ["clean", "--units"]
            .into_iter()
            .chain(flags.iter().copied())
            .collect();
        let output = self.run(&args, true, environment);
        let parsed: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "cannot parse clean output: {error}\nstatus: {}\nstdout:\n{}\nstderr:\n{}\nfixture: {}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
                self.receipt_diagnostics(),
            )
        });
        if parsed["targets"].as_array().is_some_and(|targets| {
            targets
                .iter()
                .any(|target| target["plan"]["status"] == "busy")
        }) {
            eprintln!(
                "clean reported a busy target: {}\nflags: {flags:?}\nstderr:\n{}",
                self.target.display(),
                String::from_utf8_lossy(&output.stderr),
            );
        }
        (output, parsed)
    }

    fn clean(&self, flags: &[&str], environment: &str) -> Value {
        self.clean_with_output(flags, environment).1
    }
}

fn receipt_target_files(target: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut result = std::collections::BTreeMap::new();
    let mut pending = vec![target.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                result.insert(entry.path(), std::fs::read(entry.path()).unwrap());
            }
        }
    }
    result
}

#[test]
fn receipt_cleanup_preserves_live_build_script_and_external_dependency_units() {
    let fixture = ReceiptAcceptance::new();
    let cleaned = fixture.clean(&["--json", "--yes"], "alpha");
    assert!(
        cleaned["targets"][0]["removed"]["units"].as_u64().unwrap() > 0,
        "{cleaned}"
    );
    let warm = fixture.run(
        &["cargo", "--", "check", "--offline", "--message-format=json"],
        true,
        "alpha",
    );
    let records: Vec<Value> = String::from_utf8(warm.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let artifacts: Vec<_> = records
        .iter()
        .filter(|record| record["reason"] == "compiler-artifact")
        .collect();
    assert!(
        artifacts
            .iter()
            .any(|record| record["target"]["name"] == "external_dep")
    );
    assert!(artifacts.iter().any(|record| {
        record["target"]["kind"]
            .as_array()
            .unwrap()
            .iter()
            .any(|kind| kind == "custom-build")
    }));
    assert!(
        artifacts.iter().all(|record| record["fresh"] == true),
        "all live units, including the build script and path dependency, must stay fresh: {records:?}"
    );
    let generated: Vec<_> = receipt_target_files(&fixture.target)
        .into_iter()
        .filter(|(path, _)| path.file_name().is_some_and(|name| name == "generated.rs"))
        .collect();
    assert!(
        !generated.is_empty(),
        "build script outputs must survive cleanup"
    );
    assert!(
        generated
            .iter()
            .all(|(_, contents)| String::from_utf8_lossy(contents).contains("alphaalpha"))
    );
}

#[test]
fn receipt_cleanup_keeps_outputs_after_external_inputs_or_environment_change() {
    let fixture = ReceiptAcceptance::new();
    let unchanged = receipt_target_files(&fixture.target);
    let environment = fixture.clean(&["--json", "--yes"], "beta");
    assert_ne!(
        environment["targets"][0]["plan"]["status"], "ready",
        "{environment}"
    );
    assert_eq!(environment["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), unchanged);

    std::fs::write(
        fixture.dependency.join("src/lib.rs"),
        "pub fn answer() -> u8 { 43 }\n",
    )
    .unwrap();
    let dependency = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(
        dependency["targets"][0]["plan"]["status"], "ready",
        "{dependency}"
    );
    assert_eq!(dependency["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), unchanged);
    fixture.capture();

    let before_script_change = receipt_target_files(&fixture.target);
    std::fs::write(&fixture.script_input, "bravo").unwrap();
    let script = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(script["targets"][0]["plan"]["status"], "ready", "{script}");
    assert_eq!(script["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), before_script_change);
}

#[test]
fn receipt_cleanup_skips_busy_profiles_and_corrupted_receipts() {
    let fixture = ReceiptAcceptance::new();
    let before = receipt_target_files(&fixture.target);
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.target.join("debug/.cargo-lock"))
        .unwrap();
    lock.lock().unwrap();
    let busy = fixture.clean(&["--json", "--yes"], "alpha");
    assert_eq!(busy["targets"][0]["plan"]["status"], "busy", "{busy}");
    let receipt: Value =
        serde_json::from_slice(&std::fs::read(fixture.receipt_path()).unwrap()).unwrap();
    assert_eq!(
        busy["targets"][0]["plan"]["command"], receipt["command"],
        "a busy plan must preserve the recorded command"
    );
    assert_eq!(busy["targets"][0]["plan"]["command"][0], "kache");
    assert_eq!(busy["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), before);
    lock.unlock().unwrap();

    let receipts: Vec<_> = std::fs::read_dir(fixture.cache.join("target-liveness"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(receipts.len(), 1);
    std::fs::write(&receipts[0], b"{broken JSON").unwrap();
    let invalid = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(
        invalid["targets"][0]["plan"]["status"], "ready",
        "{invalid}"
    );
    assert_eq!(invalid["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), before);
}

#[test]
fn receipt_cleanup_json_preview_and_dry_run_preserve_target_inventory() {
    let fixture = ReceiptAcceptance::new();
    let before = receipt_target_files(&fixture.target);
    for flags in [&["--json"][..], &["--json", "--yes", "--dry-run"][..]] {
        let preview = fixture.clean(flags, "alpha");
        assert_eq!(preview["preview"], true);
        assert_eq!(
            preview["targets"][0]["plan"]["status"], "ready",
            "{preview}"
        );
        assert!(
            preview["targets"][0]["plan"]["units"].as_u64().unwrap() > 0,
            "{preview}"
        );
        assert_eq!(preview["targets"][0]["removed"]["units"], 0);
        assert_eq!(receipt_target_files(&fixture.target), before);
    }
}

#[test]
fn receipt_cleanup_rejects_workspace_configuration_and_unreported_source_changes() {
    let fixture = ReceiptAcceptance::new();
    for (relative, appended) in [
        ("src/unused_module.rs", "pub fn unused() {}\n"),
        ("Cargo.toml", "\n# manifest changed\n"),
        ("Cargo.lock", "\n# lockfile changed\n"),
        (".cargo/config.toml", "[build]\njobs=1\n"),
    ] {
        let path = fixture.project.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let original = std::fs::read(&path).unwrap_or_default();
        let mut changed = original;
        changed.extend_from_slice(appended.as_bytes());
        let before = receipt_target_files(&fixture.target);
        std::fs::write(&path, changed).unwrap();
        let result = fixture.clean(&["--json", "--yes"], "alpha");
        assert_ne!(
            result["targets"][0]["plan"]["status"], "ready",
            "{relative}: {result}"
        );
        assert_eq!(result["targets"][0]["removed"]["units"], 0);
        assert_eq!(receipt_target_files(&fixture.target), before, "{relative}");
        fixture.capture();
    }
}

#[test]
fn receipt_cleanup_rejects_new_external_build_script_inputs() {
    let fixture = ReceiptAcceptance::new();
    let before = receipt_target_files(&fixture.target);
    std::fs::write(
        fixture._dir.path().join("external-watch/new.txt"),
        "new input",
    )
    .unwrap();
    let result = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(result["targets"][0]["plan"]["status"], "ready", "{result}");
    assert_eq!(result["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), before);
}

#[test]
fn receipt_cleanup_keeps_outputs_when_a_live_fingerprint_changes() {
    let fixture = ReceiptAcceptance::new();
    let receipt: Value =
        serde_json::from_slice(&std::fs::read(fixture.receipt_path()).unwrap()).unwrap();
    let unit = receipt["units"]
        .as_array()
        .unwrap()
        .iter()
        .find(|unit| {
            unit["live"] == true
                && unit["fingerprint"]
                    .as_str()
                    .unwrap()
                    .contains("external_dep")
        })
        .unwrap();
    let fingerprint = Path::new(unit["fingerprint"].as_str().unwrap());
    let file = std::fs::read_dir(fingerprint)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("lib-")
                && path.extension().is_none()
        })
        .unwrap();
    std::fs::write(&file, "changed freshness evidence").unwrap();
    let before = receipt_target_files(&fixture.target);
    let result = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(result["targets"][0]["plan"]["status"], "ready", "{result}");
    assert_eq!(result["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), before);
}

#[test]
fn receipt_cleanup_rejects_parent_directory_paths_in_a_receipt() {
    let fixture = ReceiptAcceptance::new();
    let outside = fixture.project.join("valuable.txt");
    std::fs::write(&outside, "must survive hostile receipt paths").unwrap();
    fixture.capture();
    let receipt_path = fixture.receipt_path();
    let mut receipt: Value =
        serde_json::from_slice(&std::fs::read(&receipt_path).unwrap()).unwrap();
    let unit = receipt["units"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|unit| unit["live"] == false && unit["known"] == true)
        .unwrap();
    unit["parts"] = serde_json::json!([fixture.target.join("../valuable.txt")]);
    std::fs::write(receipt_path, serde_json::to_vec(&receipt).unwrap()).unwrap();
    let before = receipt_target_files(&fixture.target);
    let result = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(result["targets"][0]["plan"]["status"], "ready", "{result}");
    assert_eq!(result["targets"][0]["removed"]["units"], 0);
    assert_eq!(
        std::fs::read_to_string(outside).unwrap(),
        "must survive hostile receipt paths"
    );
    assert_eq!(receipt_target_files(&fixture.target), before);
}

#[test]
fn receipt_cleanup_rejects_a_changed_custom_cargo_executable() {
    let fixture = ReceiptAcceptance::new();
    let cargo = fixture._dir.path().join("custom-cargo");
    let real_cargo = env!("CARGO").replace('\'', "'\\''");
    let script = format!("#!/bin/sh\nexec '{real_cargo}' \"$@\"\n");
    kache_fs::testutil::write_executable(&cargo, &script);
    let run = |args: &[&str]| {
        let output = proxied_cargo(&fixture.home, &fixture.cache, &fixture.target)
            .current_dir(&fixture.project)
            .args(args)
            .env("KACHE_REAL_CARGO", &cargo)
            .env("KACHE_TARGET_LIVENESS", "1")
            .env("KACHE_AUTO_GC", "0")
            .env("RECEIPT_BUILD_VALUE", "alpha")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    };
    for _ in 0..2 {
        run(&["cargo", "--", "check", "--offline"]);
    }
    let before = run(&["clean", "--units", "--json"]);
    let before: Value = serde_json::from_slice(&before.stdout).unwrap();
    assert_eq!(before["targets"][0]["plan"]["status"], "ready", "{before}");
    assert!(before["targets"][0]["plan"]["units"].as_u64().unwrap() > 0);
    let files = receipt_target_files(&fixture.target);
    std::fs::write(&cargo, format!("{script}# updated executable\n")).unwrap();
    let changed = run(&["clean", "--units", "--json", "--yes"]);
    let changed: Value = serde_json::from_slice(&changed.stdout).unwrap();
    assert_ne!(changed["targets"][0]["plan"]["status"], "ready");
    assert_eq!(changed["targets"][0]["plan"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), files);
}

#[test]
fn receipt_cleanup_tracks_default_build_script_inputs_outside_the_workspace() {
    let fixture = ReceiptAcceptance::new();
    let input = fixture.dependency.join("default-input.txt");
    std::fs::write(&input, "old input").unwrap();
    std::fs::write(
        fixture.dependency.join("build.rs"),
        "fn main() { let input = std::fs::read_to_string(\"default-input.txt\").unwrap(); println!(\"cargo:rustc-env=DEFAULT_INPUT={input}\"); }\n",
    ).unwrap();
    for _ in 0..2 {
        fixture.run(&["cargo", "--", "check", "--offline"], true, "alpha");
    }
    let preview = fixture.clean(&["--json"], "alpha");
    assert_eq!(
        preview["targets"][0]["plan"]["status"], "ready",
        "{preview}"
    );
    let warm = fixture.run(
        &["cargo", "--", "check", "--offline", "--message-format=json"],
        true,
        "alpha",
    );
    let artifacts: Vec<Value> = String::from_utf8(warm.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|record| record["reason"] == "compiler-artifact")
        .collect();
    assert!(!artifacts.is_empty());
    assert!(artifacts.iter().all(|artifact| artifact["fresh"] == true));
    let files = receipt_target_files(&fixture.target);
    std::fs::write(input, "changed default input").unwrap();
    let changed = fixture.clean(&["--json", "--yes"], "alpha");
    assert_ne!(
        changed["targets"][0]["plan"]["status"], "ready",
        "{changed}"
    );
    assert_eq!(changed["targets"][0]["removed"]["units"], 0);
    assert_eq!(receipt_target_files(&fixture.target), files);
}

#[test]
fn receipt_cleanup_preserves_units_in_unobserved_profiles() {
    let fixture = ReceiptAcceptance::new();
    let release_output = fixture.run(
        &[
            "cargo",
            "--",
            "check",
            "--offline",
            "--release",
            "--features",
            "old",
        ],
        false,
        "alpha",
    );
    fixture.capture();
    let diagnostics = |output: &Output, parsed: Option<&Value>| {
        let parsed = parsed.map_or_else(|| "not parsed".to_string(), Value::to_string);
        format!(
            "status: {}\nstdout:\n{}\nstderr:\n{}\nparsed output: {parsed}\nfixture: {}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
            fixture.receipt_diagnostics(),
        )
    };
    let before = receipt_target_files(&fixture.target.join("release"));
    assert!(!before.is_empty(), "{}", diagnostics(&release_output, None));
    let (preview_output, preview) = fixture.clean_with_output(&["--json"], "alpha");
    assert!(
        preview["targets"][0]["plan"]["unknown"]
            .as_u64()
            .unwrap_or_else(|| panic!("{}", diagnostics(&preview_output, Some(&preview))))
            > 0,
        "{}",
        diagnostics(&preview_output, Some(&preview)),
    );
    let (cleaned_output, cleaned) = fixture.clean_with_output(&["--json", "--yes"], "alpha");
    assert!(
        cleaned["targets"][0]["removed"]["units"]
            .as_u64()
            .unwrap_or_else(|| panic!("{}", diagnostics(&cleaned_output, Some(&cleaned))))
            > 0,
        "{}",
        diagnostics(&cleaned_output, Some(&cleaned)),
    );
    assert_eq!(
        receipt_target_files(&fixture.target.join("release")),
        before,
        "preview: {preview}\n{}",
        diagnostics(&cleaned_output, Some(&cleaned)),
    );
}

/// Both front ends must move checks' outputs AND Cargo's lock, while explicit
/// caller layouts and the opt-out retain their original environment.
#[test]
fn checks_use_a_separate_target_through_the_shim_and_explicit_proxy() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let project = root.join("project");
    let home = root.join("home");
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(KACHE_BIN, &cache);
    let shims = root.join("shims");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    std::fs::create_dir_all(&shims).unwrap();
    std::fs::write(project.join("Cargo.toml"), "[workspace]\n").unwrap();
    let cargo = root.join("real-cargo");
    std::fs::write(&cargo, "#!/bin/sh\ncase \"$*\" in *locate-project*) echo \"$PROJECT/Cargo.toml\"; exit 0;; *--version*) echo 'cargo 1.99.1'; exit 0;; esac\nprintf 'target=%s\\nbuild=%s\\n' \"${CARGO_TARGET_DIR-unset}\" \"${CARGO_BUILD_BUILD_DIR-unset}\"\n").unwrap();
    std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o755)).unwrap();
    let shim = shims.join("cargo");
    std::os::unix::fs::symlink(KACHE_BIN, &shim).unwrap();
    for front in [&shim, Path::new(KACHE_BIN)] {
        for (subcommand, setting, expected) in [
            ("check", "1", "check"),
            ("clippy", "1", "check"),
            ("check", "0", "unset"),
            ("build", "1", "unset"),
        ] {
            let mut command = hermetic_command(front, &cache, Some(&cache.join("config.toml")));
            command
                .current_dir(&project)
                .env("HOME", &home)
                .env("CARGO_HOME", home.join(".cargo"))
                .env("PROJECT", &project)
                .env("KACHE_REAL_CARGO", &cargo)
                .env("KACHE_SEPARATE_CHECK_TARGETS", setting)
                .env_remove("CARGO_TARGET_DIR")
                .env_remove("CARGO_BUILD_TARGET_DIR")
                .env_remove("CARGO_BUILD_BUILD_DIR");
            if front == Path::new(KACHE_BIN) {
                command.arg("cargo");
            }
            let output = command.arg(subcommand).output().unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let target = if expected == "check" {
                project.join("target/check").display().to_string()
            } else {
                expected.to_string()
            };
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(
                stdout.contains(&format!("target={target}\n")),
                "{front:?} {subcommand}: {stdout}"
            );
            assert!(
                stdout.contains(&format!("build={target}\n")),
                "{front:?} {subcommand}: {stdout}"
            );
        }
    }
}

#[test]
fn a_real_check_finishes_while_the_build_target_is_locked_and_records_its_compiler() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let home = root.join("home");
    let project = root.join("project");
    let cache = root.join("cache");
    let _daemon = common::DaemonGuard::new(KACHE_BIN, &cache);
    let target = project.join("target");
    std::fs::create_dir_all(home.join(".cargo")).unwrap();
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::create_dir_all(target.join("debug")).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname = \"compiler_gc_probe\"\nversion = \"0.1.0\"\nedition = \"2024\"\n",
    )
    .unwrap();
    std::fs::write(project.join("src/lib.rs"), "pub fn answer() -> u8 { 42 }\n").unwrap();
    let held = std::fs::File::create(target.join("debug/.cargo-lock")).unwrap();
    held.lock().unwrap();
    let mut command = proxied_cargo(&home, &cache, &target);
    command
        .current_dir(&project)
        .args(["cargo", "check", "--offline"])
        .env("KACHE_REAL_CARGO", env!("CARGO"))
        .env("KACHE_SEPARATE_CHECK_TARGETS", "1")
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            let output = child.wait_with_output().unwrap();
            panic!(
                "check waited on the build lock: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        common::cargo_fingerprints(&target.join("check/debug"), "compiler_gc_probe")
            .next()
            .is_some()
    );
    held.unlock().unwrap();
    let version = Command::new("rustc").arg("--version").output().unwrap();
    let version = String::from_utf8(version.stdout).unwrap();
    let release = version.split_whitespace().nth(1).unwrap();
    let preview = hermetic_command(KACHE_BIN, &cache, Some(&cache.join("config.toml")))
        .args(["clean", "--cache", "--rustc-version", release, "--json"])
        .output()
        .unwrap();
    assert!(
        preview.status.success(),
        "{}",
        String::from_utf8_lossy(&preview.stderr)
    );
    let preview: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(preview["preview"], true, "{preview}");
    assert!(
        preview["selected"]["entries"].as_u64().unwrap() > 0,
        "{preview}"
    );
    assert!(
        preview["selected"]["versions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().starts_with(release)),
        "{preview}"
    );
    let clippy = proxied_cargo(&home, &cache, &target)
        .current_dir(&project)
        .args(["cargo", "clippy", "--offline"])
        .env("KACHE_REAL_CARGO", env!("CARGO"))
        .env("KACHE_SEPARATE_CHECK_TARGETS", "1")
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .output()
        .unwrap();
    assert!(
        clippy.status.success(),
        "{}",
        String::from_utf8_lossy(&clippy.stderr)
    );
    let run = |args: &[&str]| {
        hermetic_command(KACHE_BIN, &cache, Some(&cache.join("config.toml")))
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap()
    };
    let after_clippy = run(&["clean", "--cache", "--rustc-version", release, "--json"]);
    assert!(after_clippy.status.success());
    let after_clippy: Value = serde_json::from_slice(&after_clippy.stdout).unwrap();
    assert!(
        after_clippy["selected"]["entries"].as_u64().unwrap()
            > preview["selected"]["entries"].as_u64().unwrap(),
        "Clippy must be recorded under its underlying Rust compiler: {after_clippy}"
    );
    let legacy = run(&["gc", "--rustc-version", release, "--dry-run", "--json"]);
    assert!(
        legacy.status.success(),
        "{}",
        String::from_utf8_lossy(&legacy.stderr)
    );
    let legacy: Value = serde_json::from_slice(&legacy.stdout).unwrap();
    assert_eq!(legacy["preview"], true);
    assert_eq!(legacy["command"], "gc");
    let human = run(&["clean", "--cache", "--rustc-version", release, "--dry-run"]);
    assert!(human.status.success());
    assert!(String::from_utf8_lossy(&human.stdout).contains("selected"));
    let unconfirmed = run(&["clean", "--cache", "--rustc-version", release]);
    assert!(
        !unconfirmed.status.success(),
        "non-terminal cleanup requires confirmation"
    );
    let removed = run(&[
        "clean",
        "--cache",
        "--rustc-version",
        release,
        "--yes",
        "--json",
    ]);
    assert!(
        removed.status.success(),
        "{}",
        String::from_utf8_lossy(&removed.stderr)
    );
    let removed: Value = serde_json::from_slice(&removed.stdout).unwrap();
    assert_eq!(removed["preview"], false);
    assert!(removed["eviction"].is_object(), "{removed}");
    let absent = run(&[
        "clean",
        "--cache",
        "--rustc-version",
        "1.0.0",
        "--json",
        "--yes",
    ]);
    assert!(absent.status.success());
    let absent: Value = serde_json::from_slice(&absent.stdout).unwrap();
    assert_eq!(absent["selected"]["entries"], 0);
    assert!(absent.get("eviction").is_none());
}

/// A `cargo` that stands in for mise's shim in a project where mise does not
/// manage Rust: it skips its own directory and execs the first other `cargo`
/// on PATH, with PATH unchanged. Each run appends one line to
/// `$FAKE_MISE_LOG`. It exits 97 past 30 levels, so the chain ends even when
/// kache does not end it.
const FAKE_MISE_CARGO: &str = r#"#!/bin/sh
d=$(( ${FAKE_MISE_DEPTH:-0} + 1 ))
export FAKE_MISE_DEPTH=$d
echo "level=$d KACHE_CARGO_SHIM_DEPTH=${KACHE_CARGO_SHIM_DEPTH-unset}" >> "$FAKE_MISE_LOG"
if [ "$d" -gt 30 ]; then
  echo "fake mise: depth cap 30 reached" >&2
  exit 97
fi
self=$(cd "${0%/*}" && pwd)
IFS=:
for dir in $PATH; do
  [ "$dir" = "$self" ] && continue
  if [ -x "$dir/cargo" ]; then exec "$dir/cargo" "$@"; fi
done
echo "fake mise: no cargo on PATH" >&2
exit 98
"#;

/// How long a chain of Cargo shims may run before the test kills it.
const SHIM_CHAIN_LIMIT: Duration = Duration::from_secs(60);

/// `cargo --version` through a marked kache shim farm under `root`. `dirs`
/// follow the farm on PATH, ahead of the inherited PATH.
fn shimmed_cargo_version(root: &Path, dirs: &[&Path]) -> Command {
    let shims = root.join("shims");
    let cache = root.join("cache");
    let project = root.join("project");
    for dir in [&shims, &cache, &project] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::os::unix::fs::symlink(KACHE_BIN, shims.join("cargo")).unwrap();
    std::fs::write(shims.join(".kache-shims"), "").unwrap();
    let base_path = std::env::var_os("PATH").unwrap();
    let path = std::env::join_paths(
        std::iter::once(shims.clone())
            .chain(dirs.iter().map(|dir| dir.to_path_buf()))
            .chain(std::env::split_paths(&base_path)),
    )
    .unwrap();
    let mut command = hermetic_command(shims.join("cargo"), &cache, None);
    command
        .arg("--version")
        .current_dir(&project)
        .env("PATH", path)
        .env("KACHE_LOG", "off")
        .env_remove("KACHE_REAL_CARGO")
        .stdin(std::process::Stdio::null());
    command
}

/// Run `command` in a process group of its own, with stdout and stderr in
/// files under `dir`. Past [`SHIM_CHAIN_LIMIT`] the whole group is killed and
/// the test fails, so a chain of shims cannot hang the suite. Returns the
/// exit status and stderr.
fn run_shim_chain(mut command: Command, dir: &Path) -> (std::process::ExitStatus, String) {
    use std::os::unix::process::CommandExt;
    let stderr = dir.join("stderr");
    let mut child = command
        .process_group(0)
        .stdout(std::fs::File::create(dir.join("stdout")).unwrap())
        .stderr(std::fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + SHIM_CHAIN_LIMIT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            // SAFETY: the child leads its own process group and has not been
            // waited on, so the group id is still the child's.
            unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
            child.wait().unwrap();
            panic!(
                "the Cargo shim chain still ran after {SHIM_CHAIN_LIMIT:?}; stderr:\n{}",
                std::fs::read_to_string(&stderr).unwrap()
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    (status, std::fs::read_to_string(&stderr).unwrap())
}

#[test]
fn cargo_shim_stops_a_loop_through_another_tools_cargo_shim() {
    let dir = tempfile::tempdir().unwrap();
    let mise = dir.path().join("mise-shims");
    let real = dir.path().join("real");
    std::fs::create_dir_all(&mise).unwrap();
    std::fs::create_dir_all(&real).unwrap();
    kache_fs::testutil::write_executable(&mise.join("cargo"), FAKE_MISE_CARGO);
    kache_fs::testutil::write_executable(
        &real.join("cargo"),
        "#!/bin/sh\n: > \"$REAL_CARGO_RAN\"\n",
    );
    let log = dir.path().join("fake-mise.log");
    let ran = dir.path().join("real-cargo-ran");
    let mut command = shimmed_cargo_version(dir.path(), &[&mise, &real]);
    command
        .env("FAKE_MISE_LOG", &log)
        .env("REAL_CARGO_RAN", &ran)
        .env_remove("FAKE_MISE_DEPTH");

    let (status, stderr) = run_shim_chain(command, dir.path());
    let levels = std::fs::read_to_string(&log).unwrap_or_default();
    assert_eq!(
        levels.lines().count(),
        8,
        "fake mise levels:\n{levels}\nstderr:\n{stderr}"
    );
    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!("`{}`", mise.join("cargo").display())),
        "{stderr}"
    );
    assert!(stderr.contains("KACHE_REAL_CARGO"), "{stderr}");
    assert!(!ran.exists(), "the real Cargo ran");
}

#[test]
fn a_cargo_shim_without_a_real_cargo_names_what_it_looked_for() {
    let dir = tempfile::tempdir().unwrap();
    let mut command = shimmed_cargo_version(dir.path(), &[]);
    command
        .env("PATH", dir.path().join("shims"))
        .env_remove("KACHE_BLAZE_REAL_CARGO")
        .env_remove("CARGO");

    let (status, stderr) = run_shim_chain(command, dir.path());
    assert_eq!(status.code(), Some(1), "{stderr}");
    assert!(
        stderr
            .trim_end()
            .ends_with("finding Cargo behind the kache shim"),
        "{stderr}"
    );
}

#[test]
fn nested_cargo_shims_hand_cargo_one_more_level() {
    for (depth, expected) in [(Some("7"), "8"), (None, "1")] {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir_all(&real).unwrap();
        kache_fs::testutil::write_executable(
            &real.join("cargo"),
            "#!/bin/sh\nprintf '%s' \"${KACHE_CARGO_SHIM_DEPTH-unset}\" > \"$REAL_CARGO_RAN\"\n",
        );
        let recorded = dir.path().join("real-cargo-depth");
        let mut command = shimmed_cargo_version(dir.path(), &[&real]);
        command.env("REAL_CARGO_RAN", &recorded);
        match depth {
            Some(depth) => command.env("KACHE_CARGO_SHIM_DEPTH", depth),
            None => command.env_remove("KACHE_CARGO_SHIM_DEPTH"),
        };

        let (status, stderr) = run_shim_chain(command, dir.path());
        assert!(status.success(), "depth {depth:?}: {stderr}");
        assert_eq!(
            std::fs::read_to_string(&recorded).unwrap(),
            expected,
            "depth {depth:?}"
        );
    }
}

#[test]
fn stats_attribute_crate_compiles_to_the_cargo_launch() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let project = root.join("project");
    let cache = root.join("cache");
    let target = project.join("target");
    let _daemon = common::DaemonGuard::new(KACHE_BIN, &cache);
    std::fs::create_dir_all(project.join("src")).unwrap();
    std::fs::write(
        project.join("Cargo.toml"),
        "[package]\nname='attributed'\nversion='0.1.0'\nedition='2024'\n",
    )
    .unwrap();
    std::fs::write(project.join("src/lib.rs"), "pub const N: u32 = 1;").unwrap();
    let shim = root.join("cargo");
    std::os::unix::fs::symlink(KACHE_BIN, &shim).unwrap();
    for (exe, prefix, verb) in [
        (Path::new(KACHE_BIN), &["cargo", "--"][..], "check"),
        (shim.as_path(), &[][..], "build"),
    ] {
        let output = hermetic_command(exe, &cache, Some(&cache.join("config.toml")))
            .current_dir(&project)
            .args(prefix)
            .args([
                verb,
                "--workspace",
                "--config",
                "env.FIXTURE_PRIVATE_VALUE='private-argument'",
            ])
            .env("RUSTC_WRAPPER", KACHE_BIN)
            .env("KACHE_REAL_CARGO", env!("CARGO"))
            .env("CARGO_INCREMENTAL", "0")
            .env("CARGO_TARGET_DIR", &target)
            .env_remove("CARGO_BUILD_BUILD_DIR")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    for flags in [&["--last-build"][..], &["--since", "1h"][..]] {
        let output = hermetic_command(KACHE_BIN, &cache, Some(&cache.join("config.toml")))
            .current_dir(&project)
            .args(["stats", "--format", "json"])
            .args(flags)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let redacted = hermetic_command(KACHE_BIN, &cache, Some(&cache.join("config.toml")))
            .current_dir(&project)
            .args(["stats", "--format", "json", "--redact"])
            .args(flags)
            .output()
            .unwrap();
        assert!(redacted.status.success());
        assert!(!String::from_utf8_lossy(&redacted.stdout).contains(project.to_str().unwrap()));
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        let meta = &report["meta"];
        let scope = meta.get("session").unwrap_or(meta);
        let commands = scope["commands"].as_array().unwrap();
        assert_eq!(commands.len(), 2);
        for (command, verb) in commands.iter().zip(["check", "build"]) {
            assert_eq!(
                command["argv"],
                serde_json::json!(["cargo", verb, "--workspace"])
            );
            assert_eq!(command["cwd"], project.to_str().unwrap());
            assert!(
                report["all_events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| e["crate_name"] == "attributed"
                        && e.get("cargo_command") == Some(command))
            );
        }
        assert!(!String::from_utf8_lossy(&output.stdout).contains("private-argument"));
    }
}
