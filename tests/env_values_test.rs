//! Kache does not record the value of a variable a crate reads with `env!`,
//! and a restore still leaves Cargo the dep-info rustc would have written.

use serde_json::Value;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

mod common;
use common::{build_kache, dir_entries, hermetic_command, isolated_config_path, kache_binary};

const TOKEN: &str = "canary-9f3e7711";

/// Build `package` with `token` set and return the events of all builds.
fn build(package: &Path, target: &Path, cache: &Path, token: &str) -> Vec<Value> {
    let output = hermetic_command("cargo", cache, Some(&isolated_config_path(cache)))
        .args(["build", "--offline"])
        .current_dir(package)
        .env("RUSTC_WRAPPER", kache_binary())
        .env("CARGO_TARGET_DIR", target)
        .env("CARGO_INCREMENTAL", "0")
        .env("KACHE_LOG", "off")
        .env("KACHE_T_TOKEN", token)
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env_remove("KACHE_DISABLED")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::read_to_string(cache.join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["crate_name"] == "reads_env")
        .collect()
}

fn files_holding(root: &Path, needle: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for path in dir_entries(root) {
        if path.is_dir() {
            found.extend(files_holding(&path, needle));
        } else if std::fs::read(&path).is_ok_and(|bytes| {
            bytes
                .windows(needle.len())
                .any(|window| window == needle.as_bytes())
        }) {
            found.push(path);
        }
    }
    found
}

#[test]
fn an_env_value_is_restored_without_being_recorded() {
    build_kache();
    let root = TempDir::new().unwrap();
    let (package, cache) = (root.path().join("package"), root.path().join("cache"));
    std::fs::create_dir_all(package.join("src")).unwrap();
    std::fs::write(
        package.join("Cargo.toml"),
        "[package]\nname = \"reads-env\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .unwrap();
    std::fs::write(
        package.join("src/lib.rs"),
        "pub const LEN: usize = env!(\"KACHE_T_TOKEN\").len();\n",
    )
    .unwrap();
    let _daemon = common::DaemonGuard::new(kache_binary(), &cache);
    let (first, second) = (root.path().join("first"), root.path().join("second"));

    assert_eq!(build(&package, &first, &cache, TOKEN).len(), 1);
    let line = format!("# env-dep:KACHE_T_TOKEN={TOKEN}");
    assert_eq!(files_holding(&cache, &line), Vec::<PathBuf>::new());
    // rustc keeps the literal in the library's own metadata.
    let artifacts = cache.join("store/blobs");
    let mut elsewhere = files_holding(&cache, TOKEN);
    elsewhere.retain(|path| !path.starts_with(&artifacts));
    assert_eq!(elsewhere, Vec::<PathBuf>::new());

    let events = build(&package, &second, &cache, TOKEN);
    assert_eq!(events.len(), 2, "{events:#?}");
    assert_eq!(events[1]["result"], "local_hit");
    assert!(
        !files_holding(&second, &line).is_empty(),
        "the restored dep-info holds this build's value"
    );
    assert_eq!(
        files_holding(&second, "kache-env-value"),
        Vec::<PathBuf>::new()
    );

    let events = build(&package, &second, &cache, TOKEN);
    assert_eq!(events.len(), 2, "Cargo finds the restored unit fresh");

    let events = build(&package, &second, &cache, "canary-of-another-length");
    assert_eq!(events.len(), 3, "Cargo sees the new value");
    assert_ne!(events[2]["result"], "local_hit");
    assert_ne!(events[2]["cache_key"], events[1]["cache_key"]);
}
