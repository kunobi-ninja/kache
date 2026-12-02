//! End-to-end coverage of `kache go-toolexec` with the real Go toolchain.
//!
//! The generic properties of the hook are in `paced_step_test`. Every test
//! here skips on a machine without Go.

#![cfg(unix)]

use std::process::Command;

// Only the env plumbing and the Go and process helpers are shared; this file
// drives the Cargo-built binary, so the bootstrap helpers in `common` stay
// unused here.
#[allow(dead_code)]
mod common;
use common::go::{go_command, go_tool_dir, real_go, write_probe_module};
use common::process::{stdout, succeed};
use common::{hermetic_command, strip_ambient_kache_env};

fn kache_binary() -> &'static str {
    env!("CARGO_BIN_EXE_kache")
}

#[test]
fn version_queries_match_the_real_tools_byte_for_byte() {
    let Some(go) = real_go("version_queries_match_the_real_tools_byte_for_byte") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let tools = go_tool_dir(&go, dir.path());
    for name in ["compile", "asm", "link", "vet"] {
        let tool = tools.join(name);
        let mut own = Command::new(&tool);
        own.arg("-V=full");
        let own = succeed(own);
        let mut through = hermetic_command(
            kache_binary(),
            &cache,
            Some(&cache.join("missing-kache.toml")),
        );
        strip_ambient_kache_env(&mut through);
        through.arg("go-toolexec").arg(&tool).arg("-V=full");
        assert_eq!(succeed(through).stdout, own.stdout, "{name}");
    }
}

#[test]
fn a_hand_set_toolexec_build_is_a_no_op_the_second_time() {
    let Some(go) = real_go("a_hand_set_toolexec_build_is_a_no_op_the_second_time") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let module = dir.path().join("module");
    write_probe_module(&module, 2, false);
    let flag = format!("-toolexec={} go-toolexec", kache_binary());
    let go_in_module = |args: &[&str]| {
        let mut command = go_command(&go, &cache, dir.path());
        command.current_dir(&module).args(args);
        succeed(command)
    };
    let tools = go_tool_dir(&go, dir.path());
    let out = module.join("out");
    let out = out.to_str().unwrap();
    go_in_module(&["build", &flag, "-o", out, "."]);
    let second = go_in_module(&["build", &flag, "-o", out, "-x", "."]);
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        !stderr
            .lines()
            .any(|line| line.contains(tools.to_str().unwrap())),
        "the second build ran a tool:\n{stderr}"
    );
    go_in_module(&["test", &flag, "./..."]);
    let again = stdout(&go_in_module(&["test", &flag, "./..."]));
    assert!(again.contains("(cached)"), "{again}");
}
