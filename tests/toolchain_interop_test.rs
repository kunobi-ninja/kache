//! End-to-end coverage of two toolchains that run one inside the other. This
//! is the one test suite that may name two. Unix-only: the fake tools are shell
//! scripts. The tests with a real go skip on a machine without it.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::time::Duration;

// Only the env plumbing and the Go, process and scheduler helpers are shared;
// this file drives the Cargo-built binary, so the bootstrap helpers in
// `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::go::{GoProject, path_of, step_fixture};
use common::process::{WAIT_FOR_RELEASE, finish, spawn, succeed, wait_for_file};
use common::scheduler::{has_test_slots, held_permits, lock_slots, pool};
use common::{hermetic_command, strip_ambient_kache_env};

/// How long a lease-holding scenario may run before it counts as deadlocked.
const NESTED_BOUND: Duration = Duration::from_secs(120);

fn kache_binary() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_kache"))
}

/// The directory of `PATH` that holds `cc`, with a note on a machine without one.
fn cc_dir(test: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let dir = std::env::split_paths(&path).find(|dir| dir.join("cc").is_file());
    if dir.is_none() {
        eprintln!("skipping {test}: no cc on PATH");
    }
    dir
}

/// `go test ./...` run, by `go_program`, by the script of a `kache test-runner`
/// that holds a test lease. Once the script has started, the test holds every
/// compile permit slot the lease does not: a compile that asked for a permit
/// of its own could not finish.
fn go_test_inside_a_runner_lease(project: &GoProject, go_program: &str) {
    project.edit_first_package();
    let script = project.root.join("probe-0123456789abcdef");
    kache_fs::testutil::write_executable(
        &script,
        format!(
            "#!/bin/sh
: > \"$D/ready\"
{WAIT_FOR_RELEASE}cd \"$MODULE\" || exit 4
\"$GO_PROGRAM\" test -count=1 ./...
"
        ),
    );
    let mut command = project.command(kache_binary());
    command
        .current_dir(&project.root)
        .arg("test-runner")
        .arg(&script)
        .env("D", &project.root)
        .env("MODULE", &project.module)
        .env("GO_PROGRAM", go_program);
    let mut child = spawn(command);
    wait_for_file(&project.root.join("ready"), &mut child);
    // The lease is held; take every other compile slot.
    let _held = lock_slots(&project.cache(), 0..pool());
    fs::write(project.root.join("release"), "").unwrap();
    let output = finish(child, NESTED_BOUND);
    assert!(output.status.success(), "{output:?}");
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("ok  \t"), "{text}");
}

#[test]
fn go_test_inside_a_cargo_test_runner_lease() {
    let test = "go_test_inside_a_cargo_test_runner_lease";
    if !has_test_slots(test) {
        return;
    }
    if let Some(project) = GoProject::new(test, 3, false) {
        go_test_inside_a_runner_lease(&project, "go");
    }
}

#[test]
fn kache_go_shim_by_absolute_path_inside_a_lease() {
    let test = "kache_go_shim_by_absolute_path_inside_a_lease";
    if !has_test_slots(test) {
        return;
    }
    if let Some(project) = GoProject::new(test, 3, false) {
        let shim = project.shims.join("go");
        go_test_inside_a_runner_lease(&project, shim.to_str().unwrap());
    }
}

#[test]
fn a_kache_test_runner_inside_go_test() {
    let test = "a_kache_test_runner_inside_go_test";
    if !has_test_slots(test) {
        return;
    }
    let Some(project) = GoProject::new(test, 1, false) else {
        return;
    };
    let probe = project.root.join("probe-0123456789abcdef");
    kache_fs::testutil::write_executable(
        &probe,
        "#!/bin/sh\n[ -n \"${KACHE_TEST_LEASE-}\" ] || exit 13\nexit 0\n",
    );
    fs::write(
        project.module.join("runner_test.go"),
        r#"package main

import (
	"os"
	"os/exec"
	"testing"
)

func TestRunnerInsideGoTest(t *testing.T) {
	out, err := exec.Command(os.Getenv("KACHE_BIN"), "test-runner", os.Getenv("PROBE")).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}
"#,
    )
    .unwrap();
    // go's lease takes the one slot left. A runner inside it that asked for a
    // lease of its own would find no slot and outlast the bound of the command.
    let _held = lock_slots(&project.cache(), 0..pool() - 1);
    let mut command = project.shim_go(&["test", "-count=1", "."]);
    command
        .env("KACHE_BIN", kache_binary())
        .env("PROBE", &probe);
    succeed(command);
}

#[test]
fn cgo_with_a_kache_cc_shim_builds() {
    let test = "cgo_with_a_kache_cc_shim_builds";
    let Some(cc_dir) = cc_dir(test) else {
        return;
    };
    let Some(project) = GoProject::new(test, 1, true) else {
        return;
    };
    let farm = project.root.join("farm");
    fs::create_dir_all(&farm).unwrap();
    symlink(kache_binary(), farm.join("cc")).unwrap();
    let out = project.module.join("out");
    for _ in 0..2 {
        let mut command = project.shim_go(&["build", "-o", out.to_str().unwrap(), "."]);
        command
            .env("CGO_ENABLED", "1")
            .env("CC", farm.join("cc"))
            .env("PATH", path_of(&[&project.shims, &project.tools, &cc_dir]));
        succeed(command);
    }
}

#[test]
fn a_link_child_runs_kache_cc_directly() {
    let test = "a_link_child_runs_kache_cc_directly";
    if cc_dir(test).is_none() {
        return;
    }
    if !has_test_slots(test) {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    // An unmeasured link weighs 2, so with the rest held a link takes slots 0 and 1.
    let _held = lock_slots(&cache, 2..pool());
    let shims = dir.path().join("shims");
    fs::create_dir_all(&shims).unwrap();
    symlink(kache_binary(), shims.join("cc")).unwrap();
    fs::write(
        dir.path().join("probe.c"),
        "int probe(void) { return 0; }\n",
    )
    .unwrap();
    let hook = step_fixture();
    let tool = (hook.paced_tool)(
        dir.path(),
        hook.link_kind,
        &format!(
            "printf '%s' \"$KACHE_ACTIVE\" > \"$D/active\"
: > \"$D/ready\"
{WAIT_FOR_RELEASE}exec \"$D/shims/cc\" -c \"$D/probe.c\" -o \"$D/probe.o\"
"
        ),
    );
    let mut command = hermetic_command(
        kache_binary(),
        &cache,
        Some(&cache.join("missing-kache.toml")),
    );
    strip_ambient_kache_env(&mut command);
    command
        .arg(hook.command)
        .arg(&tool)
        .args(["-o", "x"])
        .env("D", dir.path())
        .env("KACHE_SCHEDULER_MEMORY_PRESSURE", "0")
        .env_remove(hook.unit_env);
    let mut child = spawn(command);
    wait_for_file(&dir.path().join("ready"), &mut child);
    assert_eq!(held_permits(&cache, 0..2), 2);
    fs::write(dir.path().join("release"), "").unwrap();
    // Every slot is held, so a `kache cc` that waited for a permit could not finish.
    let output = finish(child, Duration::from_secs(10));
    assert!(output.status.success(), "{output:?}");
    assert!(dir.path().join("probe.o").exists());
    assert_eq!(fs::read_to_string(dir.path().join("active")).unwrap(), "1");
}
