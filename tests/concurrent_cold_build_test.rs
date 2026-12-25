//! Five independent Cargo builds share a cold local store.
use std::env::consts::EXE_SUFFIX;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::Value;

#[allow(dead_code)]
mod common;

// Cargo invokes rustc for probes too. Gate only the real compile, leaving
// discovery and version probes alone. Count contending *processes* by their
// separate logs, so a slow machine cannot turn this into a warm-hit test.
fn gated_rustc(root: &Path) -> PathBuf {
    let source = root.join("gate.rs");
    let compiler = root.join(format!("rustc{EXE_SUFFIX}"));
    fs::write(&source, include_str!("concurrent_cold_build/gate.rs")).unwrap();
    assert!(
        Command::new("rustc")
            .arg(source)
            .arg("-o")
            .arg(&compiler)
            .status()
            .unwrap()
            .success()
    );
    compiler
}

#[test]
fn five_cold_checkouts_compile_once_and_four_wait() {
    race(false);
}

#[test]
fn a_failed_owner_leaves_one_waiter_to_compile() {
    race(true);
}

fn race(fail_once: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    if fail_once {
        fs::write(root.join("fail_once"), []).unwrap();
    }
    let cache = root.join("cache");
    fs::create_dir(&cache).unwrap();
    let config = cache.join("config.toml");
    let quoted = toml::Value::String(cache.to_string_lossy().into_owned());
    fs::write(
        &config,
        format!(
            "[cache]\nlocal_only = true\nignore_env = true\ninput_predictions = true\n\
             scheduler = true\nlocal_store = {quoted}\nruntime_dir = {quoted}\n"
        ),
    )
    .unwrap();
    let kache = common::kache_binary();
    let _daemon = common::DaemonGuard::new(&kache, &cache);
    let compiler = gated_rustc(root);
    let sysroot = Command::new("rustc")
        .args(["--print", "sysroot"])
        .output()
        .unwrap();
    let rustc = Path::new(std::str::from_utf8(&sysroot.stdout).unwrap().trim())
        .join(format!("bin/rustc{EXE_SUFFIX}"));
    assert!(sysroot.status.success() && rustc.is_file());
    let tree = root.join("source");
    fs::create_dir_all(tree.join("src")).unwrap();
    // Windows skips user-facing executables by default. Race on the library
    // and run each consuming binary to check the restored artifact.
    fs::write(
        tree.join("Cargo.toml"),
        "[package]\nname='consumer'\nversion='0.1.0'\nedition='2021'\n[lib]\nname='cold_probe'\n",
    )
    .unwrap();
    fs::write(tree.join("src/lib.rs"), "pub fn answer() -> u32 { 42 }\n").unwrap();
    fs::write(
        tree.join("src/main.rs"),
        "fn main() { println!(\"{}\", cold_probe::answer()); }\n",
    )
    .unwrap();
    assert!(
        common::hermetic_command(env!("CARGO"), &cache, Some(&config))
            .current_dir(&tree)
            .args(["generate-lockfile", "--offline"])
            .env("CARGO_HOME", root.join("home"))
            .status()
            .unwrap()
            .success()
    );
    let git = |args: &[&str]| {
        let mut cmd = Command::new("git");
        // A caller inside a Git hook may have exported its own index and worktree.
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("GIT_") {
                cmd.env_remove(name);
            }
        }
        let output = cmd
            .current_dir(&tree)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", root.join("empty-config"))
            .args([
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=test@example.invalid",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    git(&["init", "--template="]);
    git(&[
        "add",
        "Cargo.toml",
        "Cargo.lock",
        "src/lib.rs",
        "src/main.rs",
    ]);
    git(&["commit", "-m", "fixture"]);
    let mut builds = Vec::new();
    for i in 0..5 {
        git(&["worktree", "add", "--detach", &format!("../tree{i}")]);
        let tree = root.join(format!("tree{i}"));
        let target = root.join(format!("target{i}"));
        builds.push((tree, target));
    }
    common::settle_writes(
        &builds
            .iter()
            .map(|(tree, _)| tree.as_path())
            .collect::<Vec<_>>(),
    );
    let mut children: Vec<_> = builds
        .iter()
        .enumerate()
        .map(|(i, (tree, target))| {
            common::hermetic_command(env!("CARGO"), &cache, Some(&config))
                .current_dir(tree)
                .args(["build", "--offline", "--locked"])
                .env("CARGO_HOME", root.join("home"))
                .env("CARGO_TARGET_DIR", target)
                .env("CARGO_INCREMENTAL", "0")
                .env("RUSTC_WRAPPER", &kache)
                .env("RUSTC", &compiler)
                .env("REAL_RUSTC", &rustc)
                .env("KACHE_LOG_FILE", "kache=debug")
                .env("KACHE_LOG_FILE_PATH", root.join(format!("{i}.log")))
                .env("KACHE_EVENT_ROOT", tree)
                .env_remove("RUSTFLAGS")
                .env_remove("CARGO_ENCODED_RUSTFLAGS")
                .stderr(fs::File::create(root.join(format!("{i}.stderr"))).unwrap())
                .spawn()
                .unwrap()
        })
        .collect();
    let deadline = Instant::now() + Duration::from_secs(90);
    while children.iter_mut().any(|c| c.try_wait().unwrap().is_none()) {
        if Instant::now() >= deadline {
            for child in &mut children {
                let _ = child.kill();
                let _ = child.wait();
            }
            panic!("concurrent cargo build timed out");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let mut failed = 0;
    for (i, child) in children.iter_mut().enumerate() {
        if !child.wait().unwrap().success() {
            let stderr = fs::read_to_string(root.join(format!("{i}.stderr"))).unwrap();
            assert!(
                fail_once && stderr.contains("injected cold compile failure"),
                "{stderr} {:?}",
                fs::read_to_string(root.join(format!("{i}.log")))
            );
            failed += 1;
            continue;
        }
        let output = Command::new(builds[i].1.join(format!("debug/consumer{EXE_SUFFIX}")))
            .output()
            .unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), "42");
    }
    assert_eq!(failed, usize::from(fail_once));
    assert!(root.join("compiled").exists());
    let events: Vec<Value> = fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<Value>(s).unwrap())
        .filter(|e| e["crate_name"] == "cold_probe")
        .collect();
    assert_eq!(events.len(), 5, "{events:?}");
    let events: Vec<_> = events
        .into_iter()
        .filter(|e| e["result"] != "error")
        .collect();
    assert_eq!(events.len(), 5 - failed, "{events:?}");
    let key = events[0]["cache_key"].as_str().unwrap();
    assert!(!key.is_empty());
    let mut hits = 0;
    for e in &events {
        assert_eq!(e["cache_key"], key, "{e:?}");
        if e["result"] == "local_hit" {
            assert_eq!(e["compiler_runs"], 0);
            assert!(
                e["scheduler_decisions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|d| d["outcome"] == "peer_completed"),
                "{e:?}"
            );
            hits += 1;
        } else {
            assert_eq!(e["result"], "miss", "{e:?}");
            assert_eq!(e["compiler_runs"], 1);
        }
    }
    assert_eq!(hits, 4 - failed);
}
