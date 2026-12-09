//! A compile kache runs itself, without the daemon, stops waiting for a slot
//! once the process that started it exits. Unix-only: the parent check polls
//! `getppid`.

#![cfg(unix)]

use std::path::Path;
use std::process::Command;

mod common;

/// `kache rustc` compiling a one-function library into `out`, run locally:
/// the socket path runs through a regular file, so no daemon can start and
/// the wrapper falls back to compiling in its own process.
fn local_compile(root: &Path, cache: &Path) -> Command {
    let mut command = common::hermetic_command(
        common::kache_binary(),
        cache,
        Some(&common::isolated_config_path(cache)),
    );
    command
        .env("KACHE_SOCKET_PATH", root.join("blocker/k.sock"))
        .arg("rustc")
        .args(["--crate-name", "orphan", "--crate-type", "lib"])
        .args(["--edition", "2021"])
        .arg(root.join("src/lib.rs"))
        .arg("--out-dir")
        .arg(root.join("out"));
    command
}

#[test]
fn a_queued_compile_whose_parent_dies_leaves_without_compiling() {
    common::build_kache();
    let scratch = tempfile::TempDir::new_in(common::scratch_dir()).unwrap();
    let root = scratch.path();
    let cache = root.join("cache");
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::create_dir_all(root.join("out")).unwrap();
    std::fs::write(root.join("src/lib.rs"), "pub fn orphan() {}\n").unwrap();
    std::fs::write(root.join("blocker"), b"").unwrap();

    let pool = std::thread::available_parallelism().map_or(1, |n| n.get() as u32);
    let held = common::lock_slots(&cache, 0..pool + 8);
    assert_eq!(held.len() as u32, pool + 8);
    let mut shell = common::behind_a_shell(&local_compile(root, &cache));
    common::wait_until_queued(&shell, &cache, "the compile never queued");

    common::wait_for_orphan_exit(&mut shell, "the orphaned compile kept waiting");
    assert_eq!(
        common::queue_tickets(&cache),
        0,
        "the compile left its ticket behind"
    );
    assert!(
        !root.join("out/liborphan.rlib").exists(),
        "an orphaned compile ran"
    );
    assert!(
        !common::daemon_is_running(&cache),
        "a daemon served the compile"
    );
    drop(held);
}
