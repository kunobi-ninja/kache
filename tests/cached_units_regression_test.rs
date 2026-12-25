//! Regression tests for the cached-unit paths that a single `cargo` process
//! cannot exercise: several jobs sharing one store, build-script runs
//! restored from the store, Clippy units served from the store, and misses
//! keyed from the compile's own dep-info.
//!
//! Every test drives real `cargo` through `RUSTC_WRAPPER=kache` against a
//! small workspace written into a temporary directory, with the store,
//! runtime and configuration pinned under one cache directory, and reads
//! `events.jsonl` to check what kache did.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;
use tempfile::TempDir;

#[allow(dead_code)]
mod common;
use common::{SCAN_MACRO, hermetic_command, kache_binary};

/// A workspace with the unit shapes the cache treats differently: a plain
/// library, a library with a build script (an `OUT_DIR`), a proc-macro and a
/// crate depending on all of them.
fn write_workspace(root: &Path) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[workspace]\nmembers = [\"leaf\", \"withbuild\", \"shout\", \"app\"]\nresolver = \"2\"\n",
    );
    write(
        "leaf/Cargo.toml",
        "[package]\nname = \"leaf\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    );
    write(
        "leaf/src/lib.rs",
        "mod extra;\npub fn leaf() -> u32 { extra::extra() + 1 }\n",
    );
    write("leaf/src/extra.rs", "pub fn extra() -> u32 { 40 }\n");
    write(
        "withbuild/Cargo.toml",
        "[package]\nname = \"withbuild\"\nversion = \"0.1.0\"\nedition = \"2021\"\nbuild = \"build.rs\"\n",
    );
    write(
        "withbuild/build.rs",
        r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/data.txt");
    println!("cargo:rerun-if-env-changed=WITHBUILD_FLAVOUR");
    let data = std::fs::read_to_string("src/data.txt").unwrap();
    let flavour = std::env::var("WITHBUILD_FLAVOUR").unwrap_or_default();
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap());
    std::fs::create_dir_all(out.join("nested")).unwrap();
    std::fs::write(
        out.join("gen.rs"),
        format!("pub const DATA: &str = {data:?};\npub const FLAVOUR: &str = {flavour:?};\n"),
    )
    .unwrap();
    std::fs::write(out.join("nested/marker.txt"), "marker\n").unwrap();
    println!("cargo:warning=withbuild ran for {}", data.trim());
}
"#,
    );
    write("withbuild/src/data.txt", "alpha\n");
    write(
        "withbuild/src/lib.rs",
        "include!(concat!(env!(\"OUT_DIR\"), \"/gen.rs\"));\npub fn data() -> &'static str { DATA }\n",
    );
    write(
        "shout/Cargo.toml",
        "[package]\nname = \"shout\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\nproc-macro = true\n",
    );
    write(
        "shout/src/lib.rs",
        "use proc_macro::TokenStream;\n#[proc_macro]\npub fn shout(input: TokenStream) -> TokenStream { input }\n",
    );
    write(
        "app/Cargo.toml",
        "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nleaf = { path = \"../leaf\" }\nwithbuild = { path = \"../withbuild\" }\nshout = { path = \"../shout\" }\n",
    );
    write(
        "app/src/lib.rs",
        "pub fn answer() -> u32 { shout::shout!(leaf::leaf()) + withbuild::data().len() as u32 }\n",
    );
    // Old timestamps: the tree memo only memoises settled trees, and Cargo's
    // freshness must not see sources newer than the outputs.
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    for entry in walkdir(root) {
        let _ = filetime::set_file_mtime(&entry, old);
    }
}

fn walkdir(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path.clone());
            }
            out.push(path);
        }
    }
    out
}

fn write_config(cache: &Path) -> PathBuf {
    let config = cache.join("config.toml");
    let quoted = toml::Value::String(cache.to_string_lossy().into_owned()).to_string();
    std::fs::write(
        &config,
        format!(
            "[cache]\nlocal_only = true\nignore_env = true\ninput_predictions = true\n\
             scheduler = true\nlocal_store = {quoted}\nruntime_dir = {quoted}\n"
        ),
    )
    .unwrap();
    config
}

/// [`write_config`] with hermetic build-script runs on, as `KACHE_CONFIG` for
/// [`cargo`]'s `env`. The fixture config sets `ignore_env`, so the setting has
/// to come from the file.
fn write_hermetic_config(cache: &Path) -> String {
    let base = std::fs::read_to_string(write_config(cache)).unwrap();
    let config = cache.join("config-hermetic.toml");
    std::fs::write(&config, format!("{base}build_script_hermetic = true\n")).unwrap();
    config.to_string_lossy().into_owned()
}

/// `cargo <subcommand>` on the workspace through kache, with its own target
/// directory and the shared cache directory.
fn cargo(
    subcommand: &str,
    workspace: &Path,
    home: &Path,
    cache: &Path,
    target: &Path,
    env: &[(&str, &str)],
) -> Command {
    let mut command = hermetic_command(env!("CARGO"), cache, Some(&write_config(cache)));
    command
        .arg(subcommand)
        .current_dir(workspace)
        .env("HOME", home)
        .env("CARGO_HOME", home.join(".cargo"))
        .env("CARGO_TARGET_DIR", target)
        .env("CARGO_BUILD_BUILD_DIR", target)
        .env("CARGO_INCREMENTAL", "0")
        .env("RUSTC_WRAPPER", kache_binary())
        .env("KACHE_LOG", "off")
        .env_remove("RUSTFLAGS")
        .env_remove("CARGO_ENCODED_RUSTFLAGS")
        .env_remove("CARGO_BUILD_RUSTFLAGS")
        .env_remove("WITHBUILD_FLAVOUR")
        .env_remove("KACHE_BUILD_SCRIPT_CACHE");
    for (name, value) in env {
        command.env(name, value);
    }
    command
}

fn run(command: &mut Command) -> Output {
    let output = command.output().expect("spawning cargo");
    assert!(
        output.status.success(),
        "cargo failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Events written since `mark`, oldest first.
fn events_since(cache: &Path, mark: usize) -> Vec<Value> {
    let path = cache.join("events.jsonl");
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    text.lines()
        .skip(mark)
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).expect("event json"))
        .collect()
}

fn event_count(cache: &Path) -> usize {
    std::fs::read_to_string(cache.join("events.jsonl"))
        .map(|text| text.lines().count())
        .unwrap_or(0)
}

fn field<'a>(event: &'a Value, name: &str) -> &'a str {
    event[name].as_str().unwrap_or("")
}

fn number(event: &Value, name: &str) -> u64 {
    event[name].as_u64().unwrap_or(0)
}

fn rustc_units(events: &[Value]) -> Vec<&Value> {
    events
        .iter()
        .filter(|e| {
            let name = field(e, "crate_name");
            !name.starts_with("build_script")
                && !name.ends_with(".c")
                && name != "unknown"
                && name != "___"
        })
        .collect()
}

fn results_for<'a>(events: &'a [Value], crate_name: &str) -> Vec<&'a str> {
    events
        .iter()
        .filter(|e| field(e, "crate_name") == crate_name)
        .map(|e| field(e, "result"))
        .collect()
}

struct Fixture {
    _daemon: common::DaemonGuard,
    _dirs: Vec<TempDir>,
    workspace: PathBuf,
    home: PathBuf,
    cache: PathBuf,
    targets: TempDir,
}

fn fixture() -> Fixture {
    fixture_from(write_workspace)
}

/// A fixture around the workspace `write` lays out.
fn fixture_from(write: fn(&Path)) -> Fixture {
    let workspace = TempDir::new().unwrap();
    let home = TempDir::new().unwrap();
    let cache = TempDir::new().unwrap();
    write(workspace.path());
    std::fs::create_dir_all(home.path().join(".cargo")).unwrap();
    Fixture {
        _daemon: common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), cache.path()),
        workspace: workspace.path().to_path_buf(),
        home: home.path().to_path_buf(),
        cache: cache.path().to_path_buf(),
        targets: TempDir::new().unwrap(),
        _dirs: vec![workspace, home, cache],
    }
}

fn target(fixture: &Fixture, name: &str) -> PathBuf {
    let dir = fixture.targets.path().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn fixture_target_directories_are_removed_when_the_fixture_drops() {
    let dir = {
        let fixture = fixture();
        let dir = target(&fixture, "cold");
        assert!(!dir.starts_with(&fixture.workspace));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("artifact"), b"compiled").unwrap();
        dir
    };
    assert!(!dir.exists());
}

/// Two `cargo check`s of the same workspace at once, each with its own
/// target directory and one shared store, then a third in a fresh target
/// directory. The shape that broke twice during development: a unit compiled
/// before its key was known must never be compiled or replayed twice within
/// one job (Cargo panics in its dependency queue when a unit finishes twice),
/// and the third build must be served from the store.
#[test]
fn concurrent_jobs_share_one_store_without_repeating_a_compile() {
    let fx = fixture();
    let (a, b, c) = (target(&fx, "a"), target(&fx, "b"), target(&fx, "c"));
    let mark = event_count(&fx.cache);

    let first = cargo("check", &fx.workspace, &fx.home, &fx.cache, &a, &[])
        .spawn()
        .unwrap();
    let second = cargo("check", &fx.workspace, &fx.home, &fx.cache, &b, &[])
        .spawn()
        .unwrap();
    let first = first.wait_with_output().unwrap();
    let second = second.wait_with_output().unwrap();
    for (name, output) in [("first", first), ("second", second)] {
        assert!(
            output.status.success(),
            "{name} cargo check failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !String::from_utf8_lossy(&output.stderr).contains("panicked"),
            "{name} cargo panicked:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let events = events_since(&fx.cache, mark);
    // Two jobs may each compile a unit once; nothing may compile more often
    // than there are jobs (a unit compiled, then compiled again uncached,
    // is what made Cargo see it finish twice).
    let mut runs = std::collections::HashMap::new();
    for event in rustc_units(&events) {
        *runs
            .entry(field(event, "crate_name").to_string())
            .or_insert(0) += number(event, "compiler_runs");
    }
    let repeated: Vec<_> = runs.iter().filter(|(_, n)| **n > 2).collect();
    assert!(
        repeated.is_empty(),
        "units compiled more often than there are jobs: {repeated:?}"
    );
    assert!(
        runs.values().any(|n| *n == 1),
        "at least one unit was compiled by one job and served to the other: {runs:?}"
    );

    let mark = event_count(&fx.cache);
    run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &c,
        &[],
    ));
    let events = events_since(&fx.cache, mark);
    for event in rustc_units(&events) {
        assert_eq!(
            field(event, "result"),
            "local_hit",
            "{} in a fresh target directory should be a hit: {event}",
            field(event, "crate_name")
        );
        assert_eq!(number(event, "compiler_runs"), 0, "{event}");
    }
    assert_eq!(results_for(&events, "build_script_run"), vec!["local_hit"]);
}

/// Independent checkouts must share cold compiles, including workspace
/// units that expand proc macros and binaries that invoke the linker.
#[test]
fn concurrent_checkouts_compile_each_cache_key_once() {
    concurrent_checkout_builds(false);
}

#[test]
fn concurrent_checkouts_keep_changed_sources_separate() {
    concurrent_checkout_builds(true);
}

fn concurrent_checkout_builds(changed_source: bool) {
    let fx = fixture();
    let second = TempDir::new().unwrap();
    write_workspace(second.path());
    let workspaces = [fx.workspace.as_path(), second.path()];
    for (index, workspace) in workspaces.into_iter().enumerate() {
        let extra = usize::from(changed_source) * index;
        let bin = workspace.join("app/src/bin");
        std::fs::create_dir(&bin).unwrap();
        std::fs::write(
            bin.join("checkout_answer.rs"),
            format!("fn main() {{ println!(\"{{}}\", app::answer() + {extra}); }}\n"),
        )
        .unwrap();
        let status = Command::new(env!("CARGO"))
            .args(["generate-lockfile", "--offline"])
            .current_dir(workspace)
            .status()
            .unwrap();
        assert!(status.success());
        common::settle_writes(&[workspace]);
    }
    let targets = [
        target(&fx, "first-checkout"),
        target(&fx, "second-checkout"),
    ];
    let mark = event_count(&fx.cache);
    let children: Vec<_> = workspaces
        .into_iter()
        .zip(&targets)
        .map(|(workspace, target)| {
            cargo("build", workspace, &fx.home, &fx.cache, target, &[])
                .args(["--offline", "--locked"])
                .env("KACHE_EVENT_ROOT", workspace)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "cargo build failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let events = events_since(&fx.cache, mark);
    let mut compiles = std::collections::BTreeMap::new();
    let mut binary_keys = std::collections::BTreeSet::new();
    for event in &events {
        let key = field(event, "cache_key");
        if key.is_empty() {
            continue;
        }
        if field(event, "crate_name") == "checkout_answer" {
            binary_keys.insert(key);
        }
        if number(event, "compiler_runs") != 0 {
            assert_eq!(number(event, "compiler_runs"), 1, "{event}");
            compiles.entry(key).or_insert_with(Vec::new).push(event);
        }
    }
    assert_eq!(
        binary_keys.len(),
        1 + usize::from(changed_source),
        "{events:?}"
    );
    assert!(!compiles.is_empty());
    for (key, runs) in compiles {
        match runs.as_slice() {
            [_] => {}
            [first, second] if changed_source && raced_other_checkout(first, second) => {}
            _ => panic!("checkouts repeated a compile for {key}: {runs:?}"),
        }
    }
    for (index, target) in targets.iter().enumerate() {
        let output = Command::new(target.join("debug/checkout_answer"))
            .output()
            .unwrap();
        assert!(output.status.success());
        let expected = (47 + usize::from(changed_source) * index).to_string();
        assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), expected);
    }
}

/// A crate whose build script declares a header through an absolute symlink,
/// as a build system's installed include directory holds them.
#[cfg(unix)]
fn write_linked_header_workspace(root: &Path) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[workspace]\nmembers = [\"app\"]\nresolver = \"2\"\n",
    );
    write(
        "app/Cargo.toml",
        "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    );
    write(
        "app/build.rs",
        "fn main() { println!(\"cargo:rerun-if-changed=../include/value.h\"); }\n",
    );
    write("app/src/lib.rs", "pub const VALUE: u32 = 7;\n");
    write("headers/value.h", "#define VALUE 7\n");
    std::fs::create_dir(root.join("include")).unwrap();
    let header = root.canonicalize().unwrap().join("headers/value.h");
    std::os::unix::fs::symlink(header, root.join("include/value.h")).unwrap();
}

#[cfg(unix)]
#[test]
fn a_declared_absolute_symlink_does_not_split_checkouts() {
    let fx = fixture_from(write_linked_header_workspace);
    let second = TempDir::new().unwrap();
    write_linked_header_workspace(second.path());
    let build = |workspace: &Path, target: &Path| {
        common::settle_writes(&[workspace]);
        let mark = event_count(&fx.cache);
        run(&mut cargo(
            "build",
            workspace,
            &fx.home,
            &fx.cache,
            target,
            &[],
        ));
        results_for(&events_since(&fx.cache, mark), "app").join(",")
    };
    let (one, two) = (target(&fx, "one"), target(&fx, "two"));
    assert_eq!(build(&fx.workspace, &one), "miss");
    assert_eq!(build(second.path(), &two), "local_hit");

    std::fs::write(second.path().join("headers/value.h"), "#define VALUE 8\n").unwrap();
    // Compiled again, to the bytes the store already holds: the crate does
    // not use the header.
    assert_eq!(build(second.path(), &two), "dup", "a changed header");
}

/// A crate whose generated code is included by another crate's macro, as with
/// `tonic::include_proto!`. `located` uses `OUT_DIR` for nothing else; `baked`
/// also returns it. Neither crate's source names `OUT_DIR`.
fn write_macro_include_workspace(root: &Path) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[workspace]\nmembers = [\"generated\", \"located\", \"baked\", \"app\"]\nresolver = \"2\"\n\
         [profile.release]\nlto = true\n",
    );
    let manifest = |name: &str, dependencies: &str| {
        format!(
            "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\n{dependencies}"
        )
    };
    write("generated/Cargo.toml", &manifest("generated", ""));
    write(
        "generated/src/lib.rs",
        r#"#[macro_export]
macro_rules! include_code {
    ($name:literal) => { include!(concat!(env!("OUT_DIR"), "/", $name)); };
}
#[macro_export]
macro_rules! code_dir { () => { env!("OUT_DIR") }; }
"#,
    );
    for (name, extra) in [
        ("located", ""),
        (
            "baked",
            "#[inline(never)]\npub fn dir() -> &'static str { generated::code_dir!() }\n",
        ),
    ] {
        write(
            &format!("{name}/Cargo.toml"),
            &manifest(name, "generated = { path = \"../generated\" }\n"),
        );
        write(
            &format!("{name}/build.rs"),
            r#"fn main() {
    println!("cargo:rerun-if-changed=value.txt");
    let value = std::fs::read_to_string("value.txt").unwrap();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(out.join("code.rs"), format!("pub const VALUE: u32 = {};\n", value.trim())).unwrap();
}
"#,
        );
        write(&format!("{name}/value.txt"), "7\n");
        write(
            &format!("{name}/src/lib.rs"),
            &format!("generated::include_code!(\"code.rs\");\n{extra}"),
        );
    }
    write(
        "app/Cargo.toml",
        &manifest(
            "app",
            "located = { path = \"../located\" }\nbaked = { path = \"../baked\" }\n",
        ),
    );
    write(
        "app/src/main.rs",
        "fn main() { println!(\"{} {}\", located::VALUE, baked::dir()); }\n",
    );
}

#[test]
fn code_included_by_another_crates_macro_is_shared_unless_it_keeps_the_path() {
    let fx = fixture_from(write_macro_include_workspace);
    let second = TempDir::new().unwrap();
    write_macro_include_workspace(second.path());
    let build_profile = |profile: &str, workspace: &Path, target: &Path| {
        common::settle_writes(&[workspace]);
        let mark = event_count(&fx.cache);
        run(cargo("build", workspace, &fx.home, &fx.cache, target, &[])
            .args(["--profile", profile]));
        let folder = if profile == "dev" { "debug" } else { profile };
        let output = run(&mut Command::new(target.join(folder).join("app")));
        let printed = String::from_utf8(output.stdout).unwrap();
        let (value, dir) = printed.trim().split_once(' ').unwrap();
        // A baked path from another build would name another target directory.
        assert!(Path::new(dir).starts_with(target), "{dir} in {target:?}");
        let events = events_since(&fx.cache, mark);
        let result = |name| results_for(&events, name).join(",");
        (value.to_owned(), result("located"), result("baked"))
    };
    let build = |workspace: &Path, target: &Path| build_profile("dev", workspace, target);
    let outcome = |value: &str, located: &str, baked: &str| {
        (value.to_owned(), located.to_owned(), baked.to_owned())
    };
    let (one, two) = (target(&fx, "one"), target(&fx, "two"));
    assert_eq!(build(&fx.workspace, &one), outcome("7", "miss", "miss"));
    assert_eq!(
        build(second.path(), &two),
        outcome("7", "local_hit", "miss")
    );

    // The same directory again: the path it keeps is the right one.
    std::fs::remove_dir_all(&two).unwrap();
    assert_eq!(
        build(second.path(), &two),
        outcome("7", "local_hit", "local_hit")
    );

    // LTO compiles both to bitcode, which does not show the path it holds.
    assert_eq!(
        build_profile("release", &fx.workspace, &one),
        outcome("7", "miss", "miss")
    );
    assert_eq!(
        build_profile("release", second.path(), &two),
        outcome("7", "dup", "miss"),
        "both compile again; `located` to the same bytes"
    );

    // Changed generated code is a different input, whoever includes it.
    for name in ["located", "baked"] {
        std::fs::write(second.path().join(name).join("value.txt"), "8\n").unwrap();
    }
    std::fs::remove_dir_all(&two).unwrap();
    assert_eq!(build(second.path(), &two), outcome("8", "miss", "miss"));
}

/// Integration tests of a package with a binary `tool`. `named` holds paths
/// that a proc macro read with `std::env::var`, which rustc does not report.
/// `plain` runs the same macro and holds none.
fn write_macro_test_paths_workspace(root: &Path) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[workspace]\nmembers = [\"macros\", \"app\"]\nresolver = \"2\"\n",
    );
    write(
        "macros/Cargo.toml",
        "[package]\nname = \"macros\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\nproc-macro = true\n",
    );
    write(
        "macros/src/lib.rs",
        r#"use proc_macro::TokenStream;
#[proc_macro]
pub fn value_of(input: TokenStream) -> TokenStream {
    let name = input.to_string();
    let value = std::env::var(name.trim_matches('"')).unwrap();
    format!("{value:?}").parse().unwrap()
}
"#,
    );
    write(
        "app/Cargo.toml",
        "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n\
         [dev-dependencies]\nmacros = { path = \"../macros\" }\n\n\
         [[bin]]\nname = \"tool\"\npath = \"src/main.rs\"\n\n\
         [[test]]\nname = \"named\"\nharness = false\n\n\
         [[test]]\nname = \"plain\"\nharness = false\n\n\
         [[test]]\nname = \"compared\"\nharness = false\n",
    );
    write("app/src/main.rs", "fn main() {}\n");
    write(
        "app/tests/named.rs",
        r#"fn main() {
    println!("{}", macros::value_of!("CARGO_BIN_EXE_tool"));
    println!("{}", macros::value_of!("CARGO_TARGET_TMPDIR"));
}
"#,
    );
    write(
        "app/tests/plain.rs",
        "fn main() { println!(\"{}\", macros::value_of!(\"CARGO_PKG_NAME\")); }\n",
    );
    write(
        "app/tests/compared.rs",
        r#"fn main() {
    let given = std::env::args().nth(1).unwrap();
    println!("{}", given == macros::value_of!("CARGO_BIN_EXE_tool"));
}
"#,
    );
}

#[test]
fn a_test_path_only_a_macro_read_is_not_restored_into_another_target() {
    let fx = fixture_from(write_macro_test_paths_workspace);
    let second = TempDir::new().unwrap();
    write_macro_test_paths_workspace(second.path());
    let test = |workspace: &Path, target: &Path| {
        common::settle_writes(&[workspace]);
        let mark = event_count(&fx.cache);
        let output = run(cargo("test", workspace, &fx.home, &fx.cache, target, &[])
            .args(["-q", "--test", "named", "--test", "plain"]));
        let printed = String::from_utf8(output.stdout).unwrap();
        let paths: Vec<_> = printed
            .lines()
            .filter(|line| Path::new(line).is_absolute())
            .collect();
        assert_eq!(paths.len(), 2, "{printed}");
        for path in paths {
            assert!(
                Path::new(path).starts_with(target),
                "{path} in {target:?}: {printed}"
            );
        }
        let events = events_since(&fx.cache, mark);
        let result = |name| results_for(&events, name).join(",");
        (result("named"), result("plain"))
    };
    let outcome = |named: &str, plain: &str| (named.to_owned(), plain.to_owned());
    let (one, two, three) = (target(&fx, "one"), target(&fx, "two"), target(&fx, "three"));
    assert_eq!(test(&fx.workspace, &one), outcome("miss", "miss"));
    assert_eq!(test(second.path(), &two), outcome("miss", "local_hit"));
    // Another target directory of the same checkout.
    assert_eq!(test(&fx.workspace, &three), outcome("miss", "local_hit"));
    // Back in the first target directory the path is the right one.
    std::fs::remove_dir_all(&one).unwrap();
    assert_eq!(test(&fx.workspace, &one), outcome("local_hit", "local_hit"));
}

/// Optimized code compares with a constant in pieces, so the output holds no
/// path to find. Short targets, as LLVM only does this up to a length.
#[cfg(unix)]
#[test]
fn an_optimized_test_that_compares_a_path_is_not_shared_between_targets() {
    let fx = fixture_from(write_macro_test_paths_workspace);
    let targets = tempfile::Builder::new().tempdir_in("/tmp").unwrap();
    let targets = targets.path().canonicalize().unwrap();
    for (name, expected) in [("one", "miss"), ("two", "miss"), ("one", "local_hit")] {
        let target = targets.join(name);
        let _ = std::fs::remove_dir_all(&target);
        common::settle_writes(&[&fx.workspace]);
        let mark = event_count(&fx.cache);
        let output = run(
            cargo("test", &fx.workspace, &fx.home, &fx.cache, &target, &[])
                .args(["-q", "--release", "--test", "compared", "--"])
                .arg(target.join("release/tool")),
        );
        let printed = String::from_utf8(output.stdout).unwrap();
        assert!(
            printed.lines().any(|line| line == "true"),
            "{name}: {printed}"
        );
        let events = events_since(&fx.cache, mark);
        assert_eq!(results_for(&events, "compared"), [expected], "{name}");
    }
}

/// Discovery can time out on a different tree before the owner knows its
/// final key. Both checkouts can then compile; only one may publish.
fn raced_other_checkout(first: &Value, second: &Value) -> bool {
    let root = field(first, "root");
    let other = field(second, "root");
    !root.is_empty()
        && !other.is_empty()
        && root != other
        && [first, second].iter().any(|event| {
            event["scheduler_decisions"]
                .as_array()
                .is_some_and(|decisions| {
                    decisions.iter().any(|d| {
                        field(d, "phase") == "discovery"
                            && field(d, "outcome") == "timeout_fallback"
                    })
                })
        })
        && [first, second]
            .iter()
            .any(|e| matches!(field(e, "result"), "miss" | "dup"))
        && [first, second].iter().any(|e| {
            field(e, "result") == "skipped" && field(e, "skip_reason") == "peer-already-committed"
        })
}

#[test]
fn a_duplicate_compile_needs_another_checkout_a_discovery_timeout_and_one_publisher() {
    let stored = serde_json::json!({
        "root": "first", "result": "miss",
        "scheduler_decisions": [{"phase": "discovery", "outcome": "timeout_fallback"}]
    });
    let mut skipped = serde_json::json!({
        "root": "second", "result": "skipped", "skip_reason": "peer-already-committed"
    });
    assert!(raced_other_checkout(&stored, &skipped));
    assert!(!raced_other_checkout(&stored, &stored));
    let mut no_timeout = stored.clone();
    no_timeout["scheduler_decisions"][0]["phase"] = "capacity".into();
    assert!(!raced_other_checkout(&no_timeout, &skipped));
    skipped["root"] = "first".into();
    assert!(!raced_other_checkout(&stored, &skipped));
    skipped["root"] = "second".into();
    skipped["result"] = "miss".into();
    assert!(!raced_other_checkout(&stored, &skipped));
}

/// A miss with no closure record and no remote keys from the compile's own
/// dep-info instead of a pre-pass; the record it leaves lets the next fresh
/// target directory hit, and a module edit produces a new key.
#[test]
fn record_less_misses_key_from_the_emitted_dep_info() {
    let fx = fixture();
    let mark = event_count(&fx.cache);
    run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "cold"),
        &[],
    ));
    let events = events_since(&fx.cache, mark);
    let leaf: Vec<&Value> = events
        .iter()
        .filter(|e| field(e, "crate_name") == "leaf")
        .collect();
    assert_eq!(leaf.len(), 1, "one leaf unit: {leaf:?}");
    assert_eq!(field(leaf[0], "result"), "miss");
    assert_eq!(
        number(leaf[0], "dep_info_runs"),
        0,
        "no pre-pass on a certain miss"
    );
    let cold_key = field(leaf[0], "cache_key").to_string();

    let mark = event_count(&fx.cache);
    run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "warm"),
        &[],
    ));
    let events = events_since(&fx.cache, mark);
    assert_eq!(results_for(&events, "leaf"), vec!["local_hit"]);

    let extra = fx.workspace.join("leaf/src/extra.rs");
    std::fs::write(&extra, "pub fn extra() -> u32 { 41 }\n").unwrap();
    let mark = event_count(&fx.cache);
    run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "edited"),
        &[],
    ));
    let events = events_since(&fx.cache, mark);
    let leaf: Vec<&Value> = events
        .iter()
        .filter(|e| field(e, "crate_name") == "leaf")
        .collect();
    assert_eq!(field(leaf[0], "result"), "miss", "a changed module misses");
    assert_ne!(field(leaf[0], "cache_key"), cold_key);
}

/// A workspace whose `app` lists `app/assets` through `scan::scan!`, a proc
/// macro it reaches only through `facade`, an rlib that re-exports it, as
/// `sqlx::migrate!` reaches `sqlx-macros` through `sqlx`.
fn write_scanning_workspace(root: &Path) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[workspace]\nmembers = [\"scan\", \"facade\", \"app\"]\nresolver = \"2\"\n",
    );
    write(
        "scan/Cargo.toml",
        "[package]\nname = \"scan\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\nproc-macro = true\n",
    );
    write("scan/src/lib.rs", SCAN_MACRO);
    write(
        "facade/Cargo.toml",
        "[package]\nname = \"facade\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nscan = { path = \"../scan\" }\n",
    );
    write("facade/src/lib.rs", "pub use scan::scan;\n");
    write(
        "app/Cargo.toml",
        "[package]\nname = \"app\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nfacade = { path = \"../facade\" }\n",
    );
    write(
        "app/src/lib.rs",
        "facade::scan!();\npub fn count() -> usize { ASSETS.len() }\n",
    );
    write(
        "app/src/main.rs",
        "fn main() { println!(\"{}\", app::count()); }\n",
    );
    write("app/assets/0001.sql", "select 1;\n");
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    for entry in walkdir(root) {
        let _ = filetime::set_file_mtime(&entry, old);
    }
}

/// A file added where `app`'s macro lists changes nothing `app`'s closure
/// names, and Cargo hands `app` only the rlib that re-exports the macro. The
/// next build after removing the target directory, or into a new one, must
/// compile `app` again rather than restore what counted one file.
#[test]
fn a_file_added_where_a_re_exported_macro_lists_is_compiled_in() {
    for fresh_target in [false, true] {
        let fx = fixture_from(write_scanning_workspace);
        let first = target(&fx, "first");
        run(&mut cargo(
            "build",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &first,
            &[],
        ));
        let count = |target: &Path| {
            let output = Command::new(target.join("debug/app")).output().unwrap();
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        };
        assert_eq!(count(&first), "1");

        std::fs::write(fx.workspace.join("app/assets/0002.sql"), "select 2;\n").unwrap();
        let next = if fresh_target {
            target(&fx, "second")
        } else {
            std::fs::remove_dir_all(&first).unwrap();
            first.clone()
        };
        let mark = event_count(&fx.cache);
        run(&mut cargo(
            "build",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &next,
            &[],
        ));
        let app = results_for(&events_since(&fx.cache, mark), "app")
            .into_iter()
            .map(str::to_string)
            .collect::<Vec<_>>();
        assert!(
            !app.is_empty() && !app.iter().any(|result| result == "local_hit"),
            "fresh_target={fresh_target}: {app:?}"
        );
        assert_eq!(count(&next), "2", "fresh_target={fresh_target}");
    }
}

/// A build-script run is restored from the store with its OUT_DIR intact and
/// its declared inputs and variables in the key; the switch turns it off.
#[test]
fn build_script_runs_are_restored_and_keyed_on_their_declarations() {
    let fx = fixture();
    let out_dir_contents = |target: &Path| -> Vec<(String, String)> {
        let mut found = Vec::new();
        for out in common::cargo_build_script_out_dirs(&target.join("debug"), "withbuild") {
            for entry in walkdir(&out) {
                if entry.is_file() {
                    found.push((
                        entry.strip_prefix(&out).unwrap().display().to_string(),
                        std::fs::read_to_string(&entry).unwrap(),
                    ));
                }
            }
        }
        found.sort();
        found
    };

    let cold = target(&fx, "cold");
    let mark = event_count(&fx.cache);
    let output = run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &cold,
        &[],
    ));
    assert!(String::from_utf8_lossy(&output.stderr).contains("withbuild ran for alpha"));
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["miss"]
    );
    let cold_out = out_dir_contents(&cold);
    assert_eq!(
        cold_out.len(),
        2,
        "gen.rs and nested/marker.txt: {cold_out:?}"
    );

    let warm = target(&fx, "warm");
    let mark = event_count(&fx.cache);
    let output = run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &warm,
        &[],
    ));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("withbuild ran for alpha"),
        "the recorded warning is replayed on a hit"
    );
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["local_hit"]
    );
    assert_eq!(
        out_dir_contents(&warm),
        cold_out,
        "OUT_DIR restored byte for byte"
    );

    // A declared input changes: the run must miss and the output follow.
    std::fs::write(fx.workspace.join("withbuild/src/data.txt"), "beta\n").unwrap();
    let mark = event_count(&fx.cache);
    let output = run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "data"),
        &[],
    ));
    assert!(String::from_utf8_lossy(&output.stderr).contains("withbuild ran for beta"));
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["miss"]
    );

    // A declared variable changes: miss again.
    let mark = event_count(&fx.cache);
    run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "flavour"),
        &[("WITHBUILD_FLAVOUR", "spicy")],
    ));
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["miss"]
    );
    let mark = event_count(&fx.cache);
    run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "flavour-again"),
        &[("WITHBUILD_FLAVOUR", "spicy")],
    ));
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["local_hit"]
    );

    // Switched off: the script runs and no run event is recorded.
    let mark = event_count(&fx.cache);
    let output = run(&mut cargo(
        "check",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &target(&fx, "off"),
        &[("KACHE_BUILD_SCRIPT_CACHE", "0")],
    ));
    assert!(String::from_utf8_lossy(&output.stderr).contains("withbuild ran for beta"));
    assert!(results_for(&events_since(&fx.cache, mark), "build_script_run").is_empty());
}

/// A package whose build script declares the package directory, writes
/// `body` into it, and appends a line to `$SELFWRITER_RUNS` on every run.
fn write_selfwriter(root: &Path, body: &str) {
    std::fs::write(
        root.join("Cargo.toml"),
        "[package]\nname = \"selfwriter\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )
    .unwrap();
    std::fs::write(
        root.join("build.rs"),
        format!(
            r#"use std::io::Write;
fn main() {{
    let package = std::path::PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").unwrap());
    println!("cargo:rerun-if-changed={{}}", package.display());
    println!("cargo:warning=selfwriter ran");
    let runs = std::env::var_os("SELFWRITER_RUNS").unwrap();
    let mut runs = std::fs::OpenOptions::new().create(true).append(true).open(runs).unwrap();
    writeln!(runs, "run").unwrap();
    {body}
}}
"#
        ),
    )
    .unwrap();
    std::fs::create_dir_all(root.join("src")).unwrap();
    std::fs::write(root.join("src/lib.rs"), "").unwrap();
}

/// A script that writes into its own declared inputs is not recorded from
/// that run: the key computed afterwards describes neither the tree the run
/// read nor one a restore would leave. A generator that creates its data
/// directory on the first run leaves the tree alone on the next, so kache
/// runs it once more and records that run. A script that writes into its
/// inputs every time is refused, and later misses run it only once.
#[test]
fn a_build_script_writing_into_its_inputs_is_recorded_once_it_settles() {
    let runs_of = |fx: &Fixture, name: &str| -> (Vec<String>, String, usize) {
        let runs = fx.home.join(format!("runs-{name}"));
        let mark = event_count(&fx.cache);
        let output = run(&mut cargo(
            "check",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target(fx, name),
            &[("SELFWRITER_RUNS", runs.to_str().unwrap())],
        ));
        let events = events_since(&fx.cache, mark);
        let event = events
            .iter()
            .find(|e| field(e, "crate_name") == "build_script_run")
            .unwrap();
        assert_eq!(field(event, "package"), "selfwriter", "{event}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        let reason = field(event, "passthrough_reason").to_string();
        let ran = std::fs::read_to_string(&runs).map_or(0, |text| text.lines().count());
        assert!(
            stderr.matches("selfwriter ran").count() <= 1,
            "Cargo sees one run's output: {stderr}"
        );
        (
            results_for(&events, "build_script_run")
                .iter()
                .map(|r| r.to_string())
                .collect(),
            reason,
            ran,
        )
    };

    let settles = fixture_from(|root| {
        write_selfwriter(
            root,
            r#"std::fs::create_dir_all(package.join("data")).unwrap();"#,
        )
    });
    let (results, _, ran) = runs_of(&settles, "first");
    assert_eq!(
        (results, ran),
        (vec!["miss".to_string()], 2),
        "recorded from the second run"
    );
    let (results, _, ran) = runs_of(&settles, "restored");
    assert_eq!((results, ran), (vec!["local_hit".to_string()], 0));

    let never = fixture_from(|root| {
        write_selfwriter(
            root,
            r#"std::fs::write(package.join("stamp"), format!("{:?}", std::time::SystemTime::now())).unwrap();"#,
        )
    });
    for (name, expected_runs) in [("first", 2), ("again", 1)] {
        let (results, reason, ran) = runs_of(&never, name);
        assert_eq!(results, vec!["passthrough".to_string()], "{name}");
        assert!(
            reason.contains("changed while the script ran"),
            "{name}: {reason}"
        );
        assert_eq!(
            ran, expected_runs,
            "{name}: a second run only until it fails to settle"
        );
    }

    // Cargo gets the exit status of the run whose output it sees: the second
    // when the first wrote into its inputs, else the first.
    let fails = fixture_from(|root| {
        write_selfwriter(
            root,
            r#"if package.join("data").exists() { std::process::exit(3) }
    std::fs::create_dir_all(package.join("data")).unwrap();"#,
        )
    });
    for (name, expected_runs) in [("second-fails", 2), ("first-fails", 1)] {
        let runs = fails.home.join(format!("runs-{name}"));
        let mark = event_count(&fails.cache);
        let output = cargo(
            "check",
            &fails.workspace,
            &fails.home,
            &fails.cache,
            &target(&fails, name),
            &[("SELFWRITER_RUNS", runs.to_str().unwrap())],
        )
        .output()
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{name}: {stderr}");
        assert!(stderr.contains("exit status: 3"), "{name}: {stderr}");
        let ran = std::fs::read_to_string(&runs).map_or(0, |text| text.lines().count());
        assert_eq!(ran, expected_runs, "{name}");
        assert!(
            results_for(&events_since(&fails.cache, mark), "build_script_run").is_empty(),
            "{name}: a failed run is not an event"
        );
    }
}

/// Cargo passes a `links` dependency's metadata to its dependents as
/// `DEP_<LINKS>_<KEY>`, spelling the key as the script printed it. Tauri prints
/// `cargo:core:window__CORE_PLUGIN___PERMISSION_FILES_PATH=...`, and under a
/// `/bin/sh` launcher dash dropped the resulting variable before the dependent
/// script ever ran. Both runs must see every key, cold and restored.
#[test]
fn links_metadata_reaches_dependent_build_scripts_whatever_its_spelling() {
    let workspace = TempDir::new().unwrap();
    let home = TempDir::new().unwrap();
    let cache = TempDir::new().unwrap();
    let root = workspace.path();
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[workspace]\nmembers = [\"linked\", \"consumer\"]\nresolver = \"2\"\n",
    );
    write(
        "linked/Cargo.toml",
        "[package]\nname = \"linked\"\nversion = \"0.1.0\"\nedition = \"2021\"\nlinks = \"linked\"\n",
    );
    write("linked/src/lib.rs", "");
    write(
        "linked/build.rs",
        r#"fn main() {
    use std::io::Write;
    let runs = std::path::PathBuf::from(std::env::var_os("LINKS_TEST_RUNS").unwrap());
    let mut runs = std::fs::OpenOptions::new()
        .create(true).append(true).open(runs.join("linked")).unwrap();
    writeln!(runs, "run").unwrap();
    println!("cargo:rerun-if-changed=build.rs");
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let files = out.join("core-window-permission-files");
    std::fs::write(&files, "[]").unwrap();
    println!("cargo:core:window__CORE_PLUGIN___PERMISSION_FILES_PATH={}", files.display());
    println!("cargo:dashed-key.with.dots=yes");
    println!("cargo:plain=yes");
}
"#,
    );
    write(
        "consumer/Cargo.toml",
        "[package]\nname = \"consumer\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nlinked = { path = \"../linked\" }\n",
    );
    write("consumer/src/lib.rs", "");
    write(
        "consumer/build.rs",
        r#"fn main() {
    use std::io::Write;
    let runs = std::path::PathBuf::from(std::env::var_os("LINKS_TEST_RUNS").unwrap());
    let mut runs = std::fs::OpenOptions::new()
        .create(true).append(true).open(runs.join("consumer")).unwrap();
    writeln!(runs, "run").unwrap();
    println!("cargo:rerun-if-changed=build.rs");
    for name in [
        "DEP_LINKED_CORE:WINDOW__CORE_PLUGIN___PERMISSION_FILES_PATH",
        "DEP_LINKED_DASHED_KEY.WITH.DOTS",
        "DEP_LINKED_PLAIN",
    ] {
        let Some(value) = std::env::var_os(name) else {
            let seen: Vec<String> = std::env::vars_os()
                .filter_map(|(name, _)| name.into_string().ok())
                .filter(|name| name.starts_with("DEP_"))
                .collect();
            panic!("{name} is missing; the script saw {seen:?}");
        };
        if name.ends_with("_PATH") {
            assert!(std::path::Path::new(&value).is_file(), "{value:?}");
        }
    }
    println!("cargo:warning=consumer saw every linked key");
}
"#,
    );
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    for entry in walkdir(root) {
        let _ = filetime::set_file_mtime(&entry, old);
    }
    std::fs::create_dir_all(home.path().join(".cargo")).unwrap();
    let fx = Fixture {
        _daemon: common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), cache.path()),
        workspace: root.to_path_buf(),
        home: home.path().to_path_buf(),
        cache: cache.path().to_path_buf(),
        targets: TempDir::new().unwrap(),
        _dirs: vec![workspace, home, cache],
    };

    let runs = fx.home.join("script-runs");
    std::fs::create_dir(&runs).unwrap();
    for (name, enabled, expected_runs) in [("cold", "1", 1), ("warm", "1", 1), ("uncached", "0", 2)]
    {
        let output = run(&mut cargo(
            "check",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target(&fx, name),
            &[
                ("LINKS_TEST_RUNS", runs.to_str().unwrap()),
                ("KACHE_BUILD_SCRIPT_CACHE", enabled),
            ],
        ));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("consumer saw every linked key"),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        for script in ["linked", "consumer"] {
            assert_eq!(
                std::fs::read_to_string(runs.join(script))
                    .unwrap()
                    .lines()
                    .count(),
                expected_runs,
                "{name}: {script} execution count"
            );
        }
    }
}

/// A `links` crate that builds a bundled C library the way libz-sys does:
/// a pkg-config file naming its `OUT_DIR`, and objects whose debug info names
/// sources under the Cargo home. A dependent reads the pkg-config file
/// through `DEP_*`, as libgit2-sys does. Another target directory must hit
/// both scripts, and the restored file must name the new `OUT_DIR`.
#[test]
fn bundled_c_library_scripts_hit_in_another_target_directory() {
    let fx = fixture_from(|root| {
        let write = |relative: &str, content: &str| {
            let path = root.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        };
        write(
            "Cargo.toml",
            "[workspace]\nmembers = [\"bundled\", \"consumer\"]\nresolver = \"2\"\n",
        );
        write(
            "bundled/Cargo.toml",
            "[package]\nname = \"bundled\"\nversion = \"0.1.0\"\nedition = \"2021\"\nlinks = \"bundled\"\n",
        );
        write("bundled/src/lib.rs", "");
        write(
            "bundled/build.rs",
            r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let pkgconfig = out.join("lib/pkgconfig");
    std::fs::create_dir_all(&pkgconfig).unwrap();
    std::fs::write(
        pkgconfig.join("bundled.pc"),
        format!("prefix={}\nlibdir=${{prefix}}/lib\n", out.display()),
    )
    .unwrap();
    let source = format!("{}/registry/src/bundled/adler32.c", std::env::var("CARGO_HOME").unwrap());
    let mut object = b"\x7fELF\0\0".to_vec();
    object.extend_from_slice(source.as_bytes());
    object.push(0);
    std::fs::write(out.join("lib/adler32.o"), object).unwrap();
    println!("cargo:root={}", out.display());
}
"#,
        );
        write(
            "consumer/Cargo.toml",
            "[package]\nname = \"consumer\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nbundled = { path = \"../bundled\" }\n",
        );
        write("consumer/src/lib.rs", "");
        write(
            "consumer/build.rs",
            r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let root = std::env::var("DEP_BUNDLED_ROOT").unwrap();
    let pc = std::fs::read_to_string(format!("{root}/lib/pkgconfig/bundled.pc")).unwrap();
    assert_eq!(pc.lines().next().unwrap(), format!("prefix={root}"), "{pc}");
    println!("cargo:warning=consumer read prefix={root}");
}
"#,
        );
        let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
        for entry in walkdir(root) {
            let _ = filetime::set_file_mtime(&entry, old);
        }
    });

    for (name, expected) in [("cold", "miss"), ("warm", "local_hit")] {
        let target = target(&fx, name);
        let mark = event_count(&fx.cache);
        let output = run(&mut cargo(
            "check",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target,
            &[],
        ));
        let stderr = String::from_utf8_lossy(&output.stderr);
        let out_dir = common::cargo_build_script_out_dirs(&target.join("debug"), "bundled")
            .find(|out| out.join("lib/pkgconfig/bundled.pc").is_file())
            .expect("the bundled OUT_DIR");
        assert!(
            stderr.contains(&format!("consumer read prefix={}", out_dir.display())),
            "{name}: {stderr}"
        );
        assert_eq!(
            std::fs::read_to_string(out_dir.join("lib/pkgconfig/bundled.pc")).unwrap(),
            format!("prefix={}\nlibdir=${{prefix}}/lib\n", out_dir.display()),
            "{name}: the pkg-config file names this OUT_DIR"
        );
        assert_eq!(
            results_for(&events_since(&fx.cache, mark), "build_script_run"),
            vec![expected, expected],
            "{name}"
        );
    }
}

/// `cargo clippy` units are served from the store with their diagnostics,
/// and a change to the lint arguments is a different key.
#[test]
fn clippy_units_hit_with_their_diagnostics() {
    let clippy = Command::new(env!("CARGO"))
        .args(["clippy", "--version"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);
    if !clippy {
        eprintln!("skipping: cargo clippy is not installed");
        return;
    }
    let fx = fixture();
    std::fs::write(
        fx.workspace.join("leaf/src/extra.rs"),
        "pub fn extra() -> u32 { return 40; }\n",
    )
    .unwrap();

    // The assertions below use leaf's event. Other workspace members can
    // contend for the same event log while the wrapper is reporting its hit.
    let clippy_leaf = |phase: &str| {
        let mut cmd = cargo(
            "clippy",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target(&fx, phase),
            &[],
        );
        cmd.args(["-p", "leaf"]);
        cmd
    };
    let mark = event_count(&fx.cache);
    let cold = run(&mut clippy_leaf("cold"));
    let cold_err = String::from_utf8_lossy(&cold.stderr).into_owned();
    assert!(cold_err.contains("needless_return"), "{cold_err}");
    let events = events_since(&fx.cache, mark);
    assert_eq!(results_for(&events, "leaf"), vec!["miss"]);

    let mark = event_count(&fx.cache);
    let warm = run(&mut clippy_leaf("warm"));
    let warm_err = String::from_utf8_lossy(&warm.stderr).into_owned();
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "leaf"),
        vec!["local_hit"]
    );
    let warning = |text: &str| -> String {
        text.lines()
            .filter(|line| line.contains("needless_return") || line.contains("unneeded `return`"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(
        warning(&warm_err),
        warning(&cold_err),
        "the hit replays the lint"
    );

    // Different lint arguments are a different unit.
    let mark = event_count(&fx.cache);
    let mut allowed = clippy_leaf("allowed");
    allowed.args(["--", "-A", "clippy::needless_return"]);
    let allowed = run(&mut allowed);
    assert!(!String::from_utf8_lossy(&allowed.stderr).contains("needless_return"));
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "leaf"),
        vec!["miss"]
    );
}

/// The variable `bundler`'s build script bakes into its archive.
const BUNDLED_VALUE: &str = "KACHE_TEST_BUNDLED_VALUE";

/// `bundler`'s build script writes a one-object archive whose function returns
/// `KACHE_TEST_BUNDLED_VALUE` into its OUT_DIR, adds that dir to the search
/// path, and prints `link` (a `cargo:rustc-link-lib` line, or nothing). The
/// object comes from `$RUSTC --emit=obj` and the archive is written by hand, so
/// no C toolchain or `ar` is involved.
fn bundler_build_script(link: &str) -> String {
    format!(
        r##"use std::path::PathBuf;

/// A one-object ar archive. ld64 wants each object on an 8-byte boundary, so
/// for Apple targets the name follows the header, NUL-padded, as Apple's own
/// tools write it.
fn archive(object: &[u8], apple: bool) -> Vec<u8> {{
    let header = |name: &str, size: usize| {{
        format!("{{name:<16}}{{:<12}}{{:<6}}{{:<6}}{{:<8}}{{size:<10}}`\n", 0, 0, 0, 644)
    }};
    let mut bytes = b"!<arch>\n".to_vec();
    if apple {{
        let name = b"value.o\0\0\0\0\0";
        bytes.extend_from_slice(header("#1/12", name.len() + object.len()).as_bytes());
        bytes.extend_from_slice(name);
    }} else {{
        bytes.extend_from_slice(header("value.o/", object.len()).as_bytes());
    }}
    bytes.extend_from_slice(object);
    if bytes.len() % 2 == 1 {{
        bytes.push(b'\n');
    }}
    bytes
}}

fn main() {{
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=KACHE_TEST_BUNDLED_VALUE");
    let value: u32 = std::env::var("KACHE_TEST_BUNDLED_VALUE").unwrap().parse().unwrap();
    let out = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let source = out.join("value.rs");
    std::fs::write(
        &source,
        format!("#![no_std]\n#[no_mangle]\npub extern \"C\" fn bundled_value() -> u32 {{{{ {{value}} }}}}\n"),
    )
    .unwrap();
    let object = out.join("value.o");
    let status = std::process::Command::new(std::env::var("RUSTC").unwrap())
        .args(["--crate-type=lib", "--crate-name=value", "--emit=obj"])
        .args(["-Cpanic=abort", "-Ccodegen-units=1", "--target"])
        .arg(std::env::var("TARGET").unwrap())
        .arg("-o")
        .arg(&object)
        .arg(&source)
        .status()
        .unwrap();
    assert!(status.success(), "compiling the archive's object failed");
    let apple = std::env::var("CARGO_CFG_TARGET_VENDOR").unwrap() == "apple";
    let bytes = archive(&std::fs::read(&object).unwrap(), apple);
    std::fs::write(out.join("libbundled.a"), bytes).unwrap();
    println!("cargo:rustc-link-search=native={{}}", out.display());
    {link}
}}
"##
    )
}

/// Where the `extern` block that calls the archive's function lives.
#[derive(Clone, Copy, PartialEq)]
enum Caller {
    /// In `bundler`; `app` depends on it.
    Bundler,
    /// In `bundler`; `app` reaches it only through a `mid` library.
    BundlerBehindMid,
    /// In `mid`, which depends on `bundler` for its `-L` alone; `app`
    /// depends on mid.
    Mid,
}

/// A workspace of `bundler` (see [`bundler_build_script`]), a library that
/// calls the archive's function (see [`Caller`]), and `app`, which prints its
/// value. `attribute` goes on the `extern` block.
fn write_bundler_workspace(root: &Path, link: &str, attribute: &str, caller: Caller) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    let package = |name: &str, dependency: Option<&str>| {
        let mut manifest =
            format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
        if let Some(dependency) = dependency {
            manifest.push_str(&format!(
                "\n[dependencies]\n{dependency} = {{ path = \"../{dependency}\" }}\n"
            ));
        }
        manifest
    };
    let mid = caller != Caller::Bundler;
    let members = if mid {
        "[\"bundler\", \"mid\", \"app\"]"
    } else {
        "[\"bundler\", \"app\"]"
    };
    write(
        "Cargo.toml",
        &format!("[workspace]\nmembers = {members}\nresolver = \"2\"\n"),
    );
    write("bundler/Cargo.toml", &package("bundler", None));
    write("bundler/build.rs", &bundler_build_script(link));
    let calling = format!(
        "{attribute}\nextern \"C\" {{\n    fn bundled_value() -> u32;\n}}\n\n\
         pub fn value() -> u32 {{\n    unsafe {{ bundled_value() }}\n}}\n"
    );
    let forwarding = "pub fn value() -> u32 {\n    bundler::value()\n}\n";
    let (bundler, mid_source) = match caller {
        Caller::Bundler | Caller::BundlerBehindMid => (calling.as_str(), forwarding),
        Caller::Mid => (
            "//! Only the build script's search path is used.\n",
            calling.as_str(),
        ),
    };
    write("bundler/src/lib.rs", bundler);
    let direct = if mid {
        write("mid/Cargo.toml", &package("mid", Some("bundler")));
        write("mid/src/lib.rs", mid_source);
        "mid"
    } else {
        "bundler"
    };
    write("app/Cargo.toml", &package("app", Some(direct)));
    write(
        "app/src/main.rs",
        &format!("fn main() {{\n    println!(\"bundled value {{}}\", {direct}::value());\n}}\n"),
    );
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    for entry in walkdir(root) {
        let _ = filetime::set_file_mtime(&entry, old);
    }
}

/// `bundler` names its archive with a link modifier, as scripts that need
/// every object linked do.
fn write_bundling_workspace(root: &Path) {
    write_bundler_workspace(
        root,
        "println!(\"cargo:rustc-link-lib=static:+whole-archive=bundled\");",
        "",
        Caller::Bundler,
    );
}

/// `app` reaches `bundler` through `mid`, and bundler names its archive with
/// a plain `static=` spec.
fn write_transitive_bundling_workspace(root: &Path) {
    write_bundler_workspace(
        root,
        "println!(\"cargo:rustc-link-lib=static=bundled\");",
        "",
        Caller::BundlerBehindMid,
    );
}

/// `bundler` names its archive only in a `#[link]` attribute; its build
/// script adds the search path and no `-l`.
fn write_attribute_bundling_workspace(root: &Path) {
    write_bundler_workspace(
        root,
        "",
        "#[link(name = \"bundled\", kind = \"static\")]",
        Caller::Bundler,
    );
}

/// `mid` names bundler's archive in a `#[link]` attribute, so it bundles an
/// archive from a dependency's OUT_DIR, not its own.
fn write_dependency_attribute_bundling_workspace(root: &Path) {
    write_bundler_workspace(
        root,
        "",
        "#[link(name = \"bundled\", kind = \"static\")]",
        Caller::Mid,
    );
}

/// Build the workspace in `target` with `value` baked into the archive, then
/// run `app`. Returns each named crate's results and what app printed. The
/// binary is cached too, so a stale restore of it would show.
fn build_bundled(
    fx: &Fixture,
    target: &Path,
    value: &str,
    crates: &[&str],
) -> (Vec<Vec<String>>, String) {
    let mark = event_count(&fx.cache);
    let mut command = cargo(
        "build",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        target,
        &[(BUNDLED_VALUE, value)],
    );
    let base = std::fs::read_to_string(fx.cache.join("config.toml")).unwrap();
    let config = fx.cache.join("config-executables.toml");
    std::fs::write(&config, format!("{base}cache_executables = true\n")).unwrap();
    run(command.env("KACHE_CONFIG", &config));
    let events = events_since(&fx.cache, mark);
    let results = crates
        .iter()
        .map(|name| {
            results_for(&events, name)
                .into_iter()
                .map(String::from)
                .collect()
        })
        .collect();
    let output = Command::new(target.join("debug/app")).output().unwrap();
    assert!(output.status.success(), "app failed: {output:?}");
    let printed = String::from_utf8(output.stdout).unwrap().trim().to_string();
    (results, printed)
}

/// A build script that rewrites its archive in place, named
/// `static:+whole-archive=bundled`. The rlib that bundles the archive must
/// recompile when the archive changes. Restoring the rlib built from the old
/// archive links the old object into the binary (#421).
#[test]
fn a_rebuilt_whole_archive_lib_reaches_the_binary() {
    let fx = fixture_from(write_bundling_workspace);
    let build = |target: &Path, value: &str| -> (Vec<String>, String) {
        let (mut results, printed) = build_bundled(&fx, target, value, &["bundler"]);
        (results.remove(0), printed)
    };

    let cold = target(&fx, "cold");
    assert_eq!(
        build(&cold, "1"),
        (vec!["miss".to_string()], "bundled value 1".to_string())
    );
    // A fresh target directory restores the library, so the rebuild below
    // cannot pass because the library was never cached.
    let warm = target(&fx, "warm");
    assert_eq!(
        build(&warm, "1"),
        (vec!["local_hit".to_string()], "bundled value 1".to_string())
    );
    // The declared variable changes: Cargo reruns the script, which rewrites
    // the archive under the same name, and recompiles the library.
    assert_eq!(
        build(&warm, "2"),
        (vec!["miss".to_string()], "bundled value 2".to_string()),
        "the library must recompile against the rebuilt archive"
    );
}

/// `app` depends on `mid`, which depends on `bundler`. A rebuilt archive
/// changes bundler's rlib but not its metadata, which is what mid compiles
/// against, so mid's rlib stays byte for byte the same, and app names only mid
/// in its `--extern`s. App links the archive through bundler's rlib, so it
/// must still miss: Cargo hands it bundler's `-L`, and the archive there is
/// part of its key.
#[test]
fn a_rebuilt_archive_two_crates_down_reaches_the_binary() {
    let fx = fixture_from(write_transitive_bundling_workspace);
    let crates = ["bundler", "mid", "app"];
    let results = |values: &[&str]| -> Vec<Vec<String>> {
        values.iter().map(|value| vec![value.to_string()]).collect()
    };

    let (cold, printed) = build_bundled(&fx, &target(&fx, "cold"), "1", &crates);
    assert_eq!(cold, results(&["miss", "miss", "miss"]));
    assert_eq!(printed, "bundled value 1");
    let warm = target(&fx, "warm");
    let (restored, printed) = build_bundled(&fx, &warm, "1", &crates);
    assert_eq!(restored, results(&["local_hit", "local_hit", "local_hit"]));
    assert_eq!(printed, "bundled value 1");

    let (rebuilt, printed) = build_bundled(&fx, &warm, "2", &crates);
    assert_eq!(
        printed, "bundled value 2",
        "the binary must link the rebuilt archive: {rebuilt:?}"
    );
    assert_eq!(rebuilt[0], ["miss"], "bundler bundles the new archive");
    assert_eq!(rebuilt[2], ["miss"], "app links it");
}

/// A `#[link(kind = "static")]` attribute bundles the archive into the rlib
/// with no `-l` on the command line. The archive is in bundler's own OUT_DIR,
/// whose archives key its rlib, so the rlib is stored and restored, and a
/// rebuilt archive re-keys it.
#[test]
fn rlib_bundling_its_own_out_dir_archive_is_keyed() {
    let fx = fixture_from(write_attribute_bundling_workspace);
    let crates = ["bundler", "app"];

    let (cold, printed) = build_bundled(&fx, &target(&fx, "cold"), "1", &crates);
    assert_eq!(cold[0], ["miss"]);
    assert_eq!(printed, "bundled value 1");

    let warm = target(&fx, "warm");
    let (second, printed) = build_bundled(&fx, &warm, "1", &crates);
    assert_eq!(second[0], ["local_hit"], "bundler is restored");
    assert_eq!(printed, "bundled value 1");

    let (rebuilt, printed) = build_bundled(&fx, &warm, "2", &crates);
    assert_eq!(printed, "bundled value 2", "{rebuilt:?}");
    assert_eq!(rebuilt[0], ["miss"], "the rebuilt archive re-keys bundler");
}

/// An attribute in `mid` bundles an archive from bundler's OUT_DIR, which
/// Cargo hands mid only as a search path. The key cannot see that archive, so
/// mid's rlib is not stored: a fresh target directory compiles it again, and
/// a rebuilt archive reaches the binary.
#[test]
fn rlib_bundling_unkeyed_archive_is_not_stored() {
    let fx = fixture_from(write_dependency_attribute_bundling_workspace);
    let crates = ["mid", "app"];

    let (cold, printed) = build_bundled(&fx, &target(&fx, "cold"), "1", &crates);
    assert_eq!(cold[0], ["skipped"], "mid is compiled, not stored");
    assert_eq!(printed, "bundled value 1");

    let warm = target(&fx, "warm");
    let (second, printed) = build_bundled(&fx, &warm, "1", &crates);
    assert_eq!(second[0], ["skipped"], "the second build must compile mid");
    assert_eq!(printed, "bundled value 1");

    let (rebuilt, printed) = build_bundled(&fx, &warm, "2", &crates);
    assert_eq!(printed, "bundled value 2", "{rebuilt:?}");
}

fn write_overlapping_native_archive(native: &Path, name: &str, value: u32) {
    let source_dir = native.join(name);
    std::fs::create_dir_all(&source_dir).unwrap();
    let source = source_dir.join("util.c");
    let object = source_dir.join("util.o");
    std::fs::write(
        &source,
        format!("unsigned {name}_value(void) {{ return {value}; }}\n"),
    )
    .unwrap();
    run(Command::new("cc")
        .args(["-c", "-o"])
        .arg(&object)
        .arg(&source));
    run(Command::new("ar")
        .arg("crs")
        .arg(native.join(format!("lib{name}.a")))
        .arg(&object));
}

fn repeated_link_specs_cannot_hide_an_unkeyed_archive(specs: &[&str]) {
    let fx = fixture_from(|_| {});
    let native = fx.workspace.join("native");
    write_overlapping_native_archive(&native, "foo", 10);
    write_overlapping_native_archive(&native, "bar", 1);
    let source = fx.workspace.join("lib.rs");
    std::fs::write(
        &source,
        "#[link(name = \"bar\", kind = \"static\")]\nextern \"C\" {\n\
         fn bar_value() -> u32;\nfn foo_value() -> u32;\n}\n\
         pub fn value() -> u32 { unsafe { foo_value() + bar_value() } }\n",
    )
    .unwrap();
    let app_source = fx.workspace.join("app.rs");
    std::fs::write(
        &app_source,
        "fn main() { println!(\"{}\", overlap::value()); }\n",
    )
    .unwrap();
    let config = write_config(&fx.cache);
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace("scheduler = true", "scheduler = false"),
    )
    .unwrap();

    let build = |name: &str| {
        let target = target(&fx, name);
        std::fs::create_dir_all(&target).unwrap();
        let mark = event_count(&fx.cache);
        let mut compile = hermetic_command(kache_binary(), &fx.cache, Some(&config));
        compile
            .arg("rustc")
            .arg(&source)
            .args([
                "--crate-name=overlap",
                "--crate-type=rlib",
                "--edition=2021",
            ])
            .arg("--out-dir")
            .arg(&target)
            .arg("-L")
            .arg(format!("native={}", native.display()))
            .current_dir(&fx.workspace)
            .env("HOME", &fx.home)
            .env("CARGO_TARGET_DIR", &target);
        for spec in specs {
            compile.args(["-l", spec]);
        }
        run(&mut compile);
        let events = events_since(&fx.cache, mark);
        let app = target.join("app");
        run(Command::new("rustc")
            .arg(&app_source)
            .arg("--extern")
            .arg(format!(
                "overlap={}",
                target.join("liboverlap.rlib").display()
            ))
            .arg("-L")
            .arg(format!("native={}", native.display()))
            .arg("-o")
            .arg(&app));
        let output = run(&mut Command::new(app));
        (
            results_for(&events, "overlap")
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>(),
            String::from_utf8(output.stdout).unwrap().trim().to_string(),
        )
    };

    let (cold, printed) = build("cold");
    assert_eq!(printed, "11");
    write_overlapping_native_archive(&native, "bar", 2);
    let (rebuilt, printed) = build("rebuilt");
    assert_eq!(
        printed, "12",
        "the changed attribute archive must reach the binary"
    );
    assert_eq!(cold, ["skipped"], "the first rlib must not be stored");
    assert_eq!(
        rebuilt,
        ["skipped"],
        "a fresh target must recompile the rlib"
    );
}

#[test]
fn repeated_static_specs_do_not_hide_an_unkeyed_bundle() {
    repeated_link_specs_cannot_hide_an_unkeyed_archive(&["static=foo", "static=foo"]);
}

#[test]
fn overridden_static_spec_does_not_hide_an_unkeyed_bundle() {
    repeated_link_specs_cannot_hide_an_unkeyed_archive(&["static=foo", "dylib=foo"]);
}

#[test]
fn single_static_spec_does_not_hide_an_unkeyed_bundle() {
    repeated_link_specs_cannot_hide_an_unkeyed_archive(&["static=foo"]);
}

/// Two target directories inside the workspace give an rlib one key, though
/// each holds its own archive in a dependency's OUT_DIR or behind a symlink
/// out of the unit's own. The rlib bundles that archive through an attribute,
/// so neither build may store it for the other to restore.
#[test]
fn nested_target_directories_do_not_share_an_unkeyed_bundle() {
    let fx = fixture_from(|_| {});
    let source = fx.workspace.join("lib.rs");
    std::fs::write(
        &source,
        "#[link(name = \"bar\", kind = \"static\")]\nextern \"C\" {\n\
         fn bar_value() -> u32;\n}\n\
         pub fn value() -> u32 { unsafe { bar_value() } }\n",
    )
    .unwrap();
    let app_source = fx.workspace.join("app.rs");
    std::fs::write(
        &app_source,
        "fn main() { println!(\"{}\", nested::value()); }\n",
    )
    .unwrap();
    let config = write_config(&fx.cache);
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace("scheduler = true", "scheduler = false"),
    )
    .unwrap();

    let build = |target: &Path, through_link: bool, value: u32| {
        let profile = target.join("debug");
        let deps = profile.join("deps");
        let own = profile.join("build/nested-0123456789abcdef/out");
        let sibling = profile.join("build/bar-sys-0123456789abcdef/out");
        for dir in [&deps, &own, &sibling] {
            std::fs::create_dir_all(dir).unwrap();
        }
        write_overlapping_native_archive(&sibling, "bar", value);
        let search = if through_link {
            let link = own.join("linked");
            std::os::unix::fs::symlink(&sibling, &link).unwrap();
            link
        } else {
            sibling
        };
        let mark = event_count(&fx.cache);
        run(hermetic_command(kache_binary(), &fx.cache, Some(&config))
            .arg("rustc")
            .arg(&source)
            .args(["--crate-name=nested", "--crate-type=rlib", "--edition=2021"])
            .arg("--out-dir")
            .arg(&deps)
            .arg("-L")
            .arg(format!("native={}", search.display()))
            .current_dir(&fx.workspace)
            .env("HOME", &fx.home)
            .env("CARGO_TARGET_DIR", target)
            .env("OUT_DIR", &own));
        let events = events_since(&fx.cache, mark);
        let app = deps.join("app");
        run(Command::new("rustc")
            .arg(&app_source)
            .arg("--extern")
            .arg(format!("nested={}", deps.join("libnested.rlib").display()))
            .arg("-L")
            .arg(format!("native={}", search.display()))
            .arg("-o")
            .arg(&app));
        let output = run(&mut Command::new(app));
        (
            results_for(&events, "nested")
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>(),
            String::from_utf8(output.stdout).unwrap().trim().to_string(),
        )
    };

    for (shape, through_link) in [("sibling", false), ("symlink", true)] {
        for (name, value) in [("target-a", 1), ("target-b", 2)] {
            let target = fx.workspace.join(format!("{shape}-{name}"));
            assert_eq!(
                build(&target, through_link, value),
                (vec!["skipped".to_string()], value.to_string()),
                "{shape} {name}"
            );
        }
    }
}

/// `stamped`'s build script reports the `ZERO_AR_DATE` it runs with.
#[cfg(target_os = "macos")]
fn write_stamped_workspace(root: &Path) {
    let write = |relative: &str, content: &str| {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    };
    write(
        "Cargo.toml",
        "[package]\nname = \"stamped\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[workspace]\n",
    );
    write(
        "build.rs",
        r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let seen = std::env::var("ZERO_AR_DATE").unwrap_or_else(|_| "unset".to_string());
    println!("cargo:warning=stamped saw ZERO_AR_DATE={seen}");
}
"#,
    );
    write("src/lib.rs", "");
    let old = filetime::FileTime::from_unix_time(1_600_000_000, 0);
    for entry in walkdir(root) {
        let _ = filetime::set_file_mtime(&entry, old);
    }
}

/// Apple `ar` stamps each member with its mtime unless `ZERO_AR_DATE` is set,
/// so a script that archives without it writes new bytes on every run. kache
/// runs build scripts with `ZERO_AR_DATE=1` on macOS, keeps a value the user
/// set, and does not restore a run recorded under another value.
#[cfg(target_os = "macos")]
#[test]
fn build_scripts_run_with_zero_ar_date_on_macos() {
    let fx = fixture_from(write_stamped_workspace);
    for (name, value, seen) in [
        ("default", None, "stamped saw ZERO_AR_DATE=1"),
        ("user", Some("0"), "stamped saw ZERO_AR_DATE=0"),
    ] {
        let mut command = cargo(
            "check",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target(&fx, name),
            &[],
        );
        match value {
            Some(value) => command.env("ZERO_AR_DATE", value),
            None => command.env_remove("ZERO_AR_DATE"),
        };
        let mark = event_count(&fx.cache);
        let output = run(&mut command);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(seen), "{name}: {stderr}");
        assert_eq!(
            results_for(&events_since(&fx.cache, mark), "build_script_run"),
            vec!["miss"],
            "{name}: a run recorded under another ZERO_AR_DATE is not restored"
        );
    }
}

/// A build script that declares `rerun-if-env-changed=OUT_DIR`, as ring 0.17
/// does, still shares one hermetic run across target directories: the run sees
/// the sandbox's `OUT_DIR`, never Cargo's.
#[test]
fn a_declared_out_dir_does_not_split_a_hermetic_run() {
    let fx = fixture_from(|root| {
        let write = |relative: &str, content: &str| {
            let path = root.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        };
        write(
            "Cargo.toml",
            "[package]\nname = \"declares\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        write(
            "build.rs",
            r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=OUT_DIR");
    let out = std::env::var("OUT_DIR").unwrap();
    std::fs::write(std::path::Path::new(&out).join("value.rs"), "const VALUE: u8 = 7;\n").unwrap();
}
"#,
        );
        write(
            "src/main.rs",
            r#"include!(concat!(env!("OUT_DIR"), "/value.rs"));
fn main() {
    println!("{VALUE}");
}
"#,
        );
    });
    let hermetic_config = write_hermetic_config(&fx.cache);
    let hermetic = [("KACHE_CONFIG", hermetic_config.as_str())];
    for (name, expected) in [
        ("first", "miss"),
        ("second", "miss"),
        ("third-with-a-longer-name", "local_hit"),
    ] {
        let target = target(&fx, name);
        let mark = event_count(&fx.cache);
        let output = run(&mut cargo(
            "run",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target,
            &hermetic,
        ));
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "7",
            "{name}"
        );
        assert_eq!(
            results_for(&events_since(&fx.cache, mark), "build_script_run"),
            vec![expected],
            "{name}: the first run records the declarations, the second seals, the third links"
        );
    }
}

#[cfg(unix)]
fn macro_consumer_fixture() -> Fixture {
    fixture_from(|root| {
        let write = |file: &str, contents: &str| {
            let path = root.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, contents).unwrap();
        };
        write(
            "Cargo.toml",
            "[package]\nname='consumer'\nversion='0.1.0'\nedition='2021'\n[dependencies]\nfacade={path='facade'}\n",
        );
        write(
            "facade/Cargo.toml",
            "[package]\nname='facade'\nversion='0.1.0'\nedition='2021'\n[dependencies]\nasset={path='../asset'}\n",
        );
        write("facade/src/lib.rs", "pub use asset::asset;");
        write(
            "asset/Cargo.toml",
            "[package]\nname='asset'\nversion='0.1.0'\nedition='2021'\n[lib]\nproc-macro=true\n",
        );
        write(
            "asset/src/lib.rs",
            r#"use proc_macro::TokenStream;
#[proc_macro]
pub fn asset(input: TokenStream) -> TokenStream {
    if input.to_string() == "idle" {
        return format!("{:?}", "idle").parse().unwrap();
    }
    let dir = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    let value = std::fs::read_to_string(dir.join("seed")).unwrap();
    let file = dir.join("nested/expanded");
    if let Err(error) = std::fs::write(&file, value) {
        if input.to_string() == "catch" && error.kind() == std::io::ErrorKind::PermissionDenied {
            return format!("{:?}", "silently stale").parse().unwrap();
        }
        panic!("{error}");
    }
    format!("include_str!({:?})", file).parse().unwrap()
}
"#,
        );
        write(
            "build.rs",
            r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let dir = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::create_dir_all(dir.join("nested")).unwrap();
    std::fs::write(dir.join("seed"), "generated").unwrap();
}
"#,
        );
        write(
            "src/main.rs",
            r#"fn main() { print!("{}", facade::asset!()); }"#,
        );
    })
}

/// Expansion runs after the build script; both phases need the same writable OUT_DIR.
#[cfg(unix)]
#[test]
fn a_macro_can_update_its_consumers_out_dir_after_build_script_reuse() {
    let fx = macro_consumer_fixture();
    let hermetic_config = write_hermetic_config(&fx.cache);
    let hermetic = [("KACHE_CONFIG", hermetic_config.as_str())];
    let first = target(&fx, "one");
    let second = target(&fx, "two");
    for (round, dir) in [&first, &first, &second].into_iter().enumerate() {
        if round == 1 {
            run(&mut cargo(
                "clean",
                &fx.workspace,
                &fx.home,
                &fx.cache,
                dir,
                &hermetic,
            ));
        }
        let output = run(&mut cargo(
            "run",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            dir,
            &hermetic,
        ));
        assert_eq!(output.stdout, b"generated");
        let expanded = walkdir(&dir.join("debug/build"))
            .into_iter()
            .find(|path| path.ends_with("out/nested/expanded"))
            .expect("the macro's side effect exists in this target");
        assert_eq!(std::fs::read(expanded).unwrap(), b"generated");
    }
}

#[cfg(unix)]
#[test]
fn a_reexported_macro_can_start_writing_after_its_implementation_changes() {
    let fx = macro_consumer_fixture();
    let config = write_hermetic_config(&fx.cache);
    let path = target(&fx, "same-target");
    let run_target = || {
        run(&mut cargo(
            "run",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &path,
            &[("KACHE_CONFIG", &config)],
        ))
    };
    std::fs::write(
        fx.workspace.join("src/main.rs"),
        r#"fn main() { print!("{}", facade::asset!(idle)); }"#,
    )
    .unwrap();
    assert_eq!(run_target().stdout, b"idle");
    let source = fx.workspace.join("asset/src/lib.rs");
    let script = std::fs::read_to_string(&source).unwrap();
    std::fs::write(&source, script.replace(r#"== "idle""#, r#"== "unused""#)).unwrap();
    assert_eq!(run_target().stdout, b"generated");
    assert!(
        walkdir(&path.join("debug/build"))
            .iter()
            .any(|p| p.ends_with("out/nested/expanded"))
    );
}

/// Older stores have sealed runs but no evidence that the consumer tolerates them.
#[cfg(unix)]
#[test]
fn upgrading_a_sealed_run_preserves_a_consumers_writable_outputs() {
    let fx = macro_consumer_fixture();
    let config = write_hermetic_config(&fx.cache);
    let hermetic = [("KACHE_CONFIG", config.as_str())];
    let command =
        |verb: &str, path: &Path| cargo(verb, &fx.workspace, &fx.home, &fx.cache, path, &hermetic);
    let main = fx.workspace.join("src/main.rs");
    let change_macro = |mode: &str| {
        std::fs::write(
            &main,
            format!("fn main() {{ print!(\"{{}}\", facade::asset!({mode})); }}"),
        )
        .unwrap();
    };
    let existing = target(&fx, "existing");
    change_macro("idle");
    assert_eq!(
        run(&mut command("run", &target(&fx, "first"))).stdout,
        b"idle"
    );
    // Reproduce an older learner that considered the idle macro read-only.
    // The build script will create a genuine sealed run in the next target.
    let markers = fx.cache.join("out-dirs/writable-consumers");
    let marker = std::fs::read_dir(&markers)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("consumer-")
        })
        .unwrap();
    std::fs::rename(&marker, marker.with_extension("observed")).unwrap();
    let old_observation = command("run", &existing).output().unwrap();
    assert!(
        !old_observation.status.success(),
        "a previous read-only observation cannot authorize a macro"
    );
    assert!(String::from_utf8_lossy(&old_observation.stderr).contains("cargo clean -p consumer"));
    let out = walkdir(&existing.join("debug/build"))
        .into_iter()
        .find(|dir| dir.is_symlink() && dir.join("seed").is_file())
        .expect("a genuine sealed run in the target");
    let sealed = out.canonicalize().unwrap();
    std::fs::remove_dir_all(&markers).unwrap();
    change_macro("catch");
    let stopped = command("run", &existing).output().unwrap();
    assert!(!stopped.status.success());
    assert!(String::from_utf8_lossy(&stopped.stderr).contains("cargo clean -p consumer"));
    assert!(!sealed.join("nested/expanded").exists());
    run(command("clean", &existing).args(["-p", "consumer"]));
    assert_eq!(run(&mut command("run", &existing)).stdout, b"generated");
    assert!(!out.is_symlink());
    // A fresh target and an old store recover in the same Cargo invocation.
    std::fs::remove_dir_all(&markers).unwrap();
    assert_eq!(
        run(&mut command("run", &target(&fx, "fresh"))).stdout,
        b"generated"
    );
    assert_eq!(std::fs::read(sealed.join("seed")).unwrap(), b"generated");
    assert!(!sealed.join("nested/expanded").exists());
}

#[test]
fn declined_hermetic_runs_keep_generated_files_and_cargo_values_together() {
    let fx = fixture_from(|root| {
        std::fs::create_dir(root.join("src")).unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname='path_values'\nversion='0.1.0'\nedition='2021'\n",
        )
        .unwrap();
        std::fs::write(
            root.join("build.rs"),
            r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let dir = std::env::var("OUT_DIR").unwrap();
    let path = std::path::Path::new(&dir);
    // Writing beside OUT_DIR prevents sealing the hermetic run.
    std::fs::write(path.parent().unwrap().join("side-file"), "").unwrap();
    std::fs::write(path.join("values.rs"),
        format!("const RECORDED: (&str, usize) = ({dir:?}, {});", dir.len())).unwrap();
    println!("cargo:rustc-env=SCRIPT_DIR={dir}");
    println!("cargo:rustc-env=SCRIPT_LEN={}", dir.len());
}"#,
        )
        .unwrap();
        std::fs::write(
            root.join("src/main.rs"),
            r#"include!(concat!(env!("OUT_DIR"), "/values.rs"));
fn main() {
    let dir = env!("OUT_DIR");
    assert_eq!(RECORDED, (dir, dir.len()));
    assert_eq!(env!("SCRIPT_DIR"), dir);
    assert_eq!(env!("SCRIPT_LEN"), dir.len().to_string());
}"#,
        )
        .unwrap();
    });
    let config = write_hermetic_config(&fx.cache);
    for (name, expected) in [
        ("a", "miss"),
        ("longer-target", "miss"),
        ("longer-target", "local_hit"),
    ] {
        let mark = event_count(&fx.cache);
        run(&mut cargo(
            "run",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target(&fx, name),
            &[("KACHE_CONFIG", &config)],
        ));
        assert_eq!(
            results_for(&events_since(&fx.cache, mark), "build_script_run"),
            [expected],
            "{name}"
        );
    }
}

/// A build script that derives values from its `OUT_DIR` path (its length, a
/// sum of its bytes) leaves no path in its outputs, so only a hermetic run can
/// share it: the script sees the same `OUT_DIR` in every target directory,
/// and Cargo's `OUT_DIR` links to it. Each target directory's binary must
/// agree with the directory its `OUT_DIR` resolves to.
#[test]
fn hermetic_runs_keep_values_derived_from_out_dir_consistent() {
    let fx = fixture_from(|root| {
        let write = |relative: &str, content: &str| {
            let path = root.join(relative);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        };
        write(
            "Cargo.toml",
            "[package]\nname = \"derives\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[dependencies]\nleaf={path='leaf'}\n",
        );
        write(
            "leaf/Cargo.toml",
            "[package]\nname='leaf'\nversion='0.1.0'\nedition='2021'\n",
        );
        write("leaf/src/lib.rs", "pub fn answer() -> u8 { 42 }");
        write(
            "build.rs",
            r#"fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let out = std::env::var("OUT_DIR").unwrap();
    let sum: u64 = out.bytes().map(u64::from).sum();
    std::fs::write(
        std::path::Path::new(&out).join("derived.rs"),
        format!("const DIR: &str = {out:?};\nconst LEN: usize = {};\nconst SUM: u64 = {sum};\n", out.len()),
    )
    .unwrap();
}
"#,
        );
        write(
            "src/main.rs",
            r#"include!(concat!(env!("OUT_DIR"), "/derived.rs"));
fn main() {
    let seen = std::fs::canonicalize(DIR).unwrap();
    let cargo = std::fs::canonicalize(env!("OUT_DIR")).unwrap();
    let sum: u64 = DIR.bytes().map(u64::from).sum();
    assert_eq!(seen, cargo, "the script's OUT_DIR is where Cargo's resolves");
    assert_eq!((LEN, SUM), (DIR.len(), sum), "values derived from the OUT_DIR the script saw");
    assert_eq!(leaf::answer(), 42);
    println!("consistent");
}
"#,
        );
    });
    let hermetic_config = write_hermetic_config(&fx.cache);
    let hermetic = [("KACHE_CONFIG", hermetic_config.as_str())];
    for (name, expected, linked) in [
        ("first", "miss", false),
        ("second", "miss", true),
        ("third-with-a-longer-name", "local_hit", true),
    ] {
        let target = target(&fx, name);
        let mark = event_count(&fx.cache);
        let output = run(&mut cargo(
            "run",
            &fx.workspace,
            &fx.home,
            &fx.cache,
            &target,
            &hermetic,
        ));
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "consistent",
            "{name}"
        );
        assert_eq!(
            results_for(&events_since(&fx.cache, mark), "build_script_run"),
            vec![expected],
            "{name}: the first run records the declarations, the second seals, the rest link"
        );
        let out_dir = walkdir(&target.join("debug/build"))
            .into_iter()
            .find(|path| {
                path.file_name().is_some_and(|name| name == "out")
                    && path.join("derived.rs").is_file()
            })
            .expect("the OUT_DIR holding derived.rs");
        assert_eq!(
            std::fs::symlink_metadata(&out_dir)
                .unwrap()
                .file_type()
                .is_symlink(),
            linked,
            "{name}: {}",
            out_dir.display()
        );
    }

    // The script reruns in a target directory whose OUT_DIR is a link. A
    // hermetic rerun links the same shared run again. A regular one gets a
    // directory of its own instead of writing through the link into the
    // read-only shared one.
    let second = target(&fx, "second");
    let out_dir_of = |target: &Path| {
        walkdir(&target.join("debug/build"))
            .into_iter()
            .find(|path| {
                path.file_name().is_some_and(|name| name == "out")
                    && path.join("derived.rs").exists()
            })
            .expect("the OUT_DIR holding derived.rs")
    };
    run(&mut cargo(
        "run",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &second,
        &hermetic,
    ));
    let shared = std::fs::read_link(out_dir_of(&second)).unwrap();
    let sealed = std::fs::read(shared.join("derived.rs")).unwrap();
    let touch_build_rs = || {
        let build_rs = fx.workspace.join("build.rs");
        std::fs::write(&build_rs, std::fs::read(&build_rs).unwrap()).unwrap();
    };

    // Losing Cargo's saved stdout reruns the script with unchanged inputs,
    // while OUT_DIR remains a link. The sealed run must be linked again.
    let out_dir = out_dir_of(&second);
    let unit = out_dir.parent().unwrap();
    let saved_stdout = if unit.join("run").is_dir() {
        unit.join("run/stdout")
    } else {
        unit.join("output")
    };
    std::fs::remove_file(saved_stdout).unwrap();
    let mark = event_count(&fx.cache);
    let output = run(&mut cargo(
        "run",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &second,
        &hermetic,
    ));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "consistent");
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["local_hit"]
    );
    assert_eq!(std::fs::read_link(out_dir_of(&second)).unwrap(), shared);

    // A changed declared timestamp selects a different sealed run.
    touch_build_rs();
    let mark = event_count(&fx.cache);
    let output = run(&mut cargo(
        "run",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &second,
        &hermetic,
    ));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "consistent");
    assert_eq!(
        results_for(&events_since(&fx.cache, mark), "build_script_run"),
        vec!["miss"]
    );
    assert_ne!(std::fs::read_link(out_dir_of(&second)).unwrap(), shared);
    assert_eq!(std::fs::read(shared.join("derived.rs")).unwrap(), sealed);

    touch_build_rs();
    run(&mut cargo(
        "build",
        &fx.workspace,
        &fx.home,
        &fx.cache,
        &second,
        &[],
    ));
    let out_dir = out_dir_of(&second);
    assert!(
        std::fs::symlink_metadata(&out_dir).unwrap().is_dir(),
        "a regular run detaches the link: {}",
        out_dir.display()
    );
    assert_eq!(std::fs::read(shared.join("derived.rs")).unwrap(), sealed);
    make_writable(&fx.cache);
}

/// Sealed hermetic directories are read-only; let the temporary directory go.
fn make_writable(root: &Path) {
    use std::os::unix::fs::PermissionsExt;
    for path in walkdir(root) {
        if let Ok(meta) = std::fs::symlink_metadata(&path)
            && !meta.file_type().is_symlink()
        {
            let mode = meta.permissions().mode() | 0o200;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode));
        }
    }
}

#[test]
fn image_sync_supplies_a_build_scripts_first_run_only_for_matching_inputs_and_image() {
    let fx = fixture_from(|root| {
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname='producer'\nversion='0.1.0'\nedition='2021'\n",
        )
        .unwrap();
        std::fs::write(root.join("input"), "first").unwrap();
        std::fs::write(
            root.join("build.rs"),
            r#"fn main() {
    println!("cargo:rerun-if-changed=input");
    println!("cargo:rerun-if-env-changed=IMAGE_FIXTURE_SUFFIX");
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::create_dir_all(out.join("nested")).unwrap();
    let value = std::fs::read_to_string("input").unwrap() + &std::env::var("IMAGE_FIXTURE_SUFFIX").unwrap_or_default();
    std::fs::write(out.join("nested/result"), value).unwrap();
}"#,
        )
        .unwrap();
        std::fs::write(root.join("src/main.rs"), r#"fn main() { print!("{}", include_str!(concat!(env!("OUT_DIR"), "/nested/result"))); }"#).unwrap();
    });
    let image = format!("sha256:{}", "a".repeat(64));
    let other = format!("sha256:{}", "b".repeat(64));
    let remote = TempDir::new().unwrap();
    let configure = |cache: &Path, image: Option<&str>| {
        let base = std::fs::read_to_string(write_config(cache))
            .unwrap()
            .replace("local_only = true", "local_only = false");
        let option = image.map_or_else(String::new, |v| format!("build_script_image = {v:?}\n"));
        let path = cache.join("image.toml");
        std::fs::write(
            &path,
            format!(
                "{base}{option}\n[cache.remote]\ntype='filesystem'\npath={}\nprefix='images'\n",
                toml::Value::String(remote.path().display().to_string())
            ),
        )
        .unwrap();
        path
    };
    let sync = |cache: &Path, config: &Path, options: &[&str]| {
        let mut cmd = hermetic_command(kache_binary(), cache, Some(config));
        // The producer writes only to the fixture's temporary filesystem remote.
        cmd.env_remove("GITHUB_ACTIONS")
            .env_remove("GITLAB_CI")
            .current_dir(&fx.workspace)
            .arg("sync")
            .args(options);
        run(&mut cmd);
    };
    let build =
        |cache: &Path, config: &Path, name: &str, expected: &str, value: &str, suffix: &str| {
            let at = event_count(cache);
            let out = run(&mut cargo(
                "run",
                &fx.workspace,
                &fx.home,
                cache,
                &target(&fx, name),
                &[
                    ("KACHE_CONFIG", config.to_str().unwrap()),
                    ("IMAGE_FIXTURE_SUFFIX", suffix),
                ],
            ));
            assert_eq!(String::from_utf8_lossy(&out.stdout), value, "{name}");
            assert_eq!(
                results_for(&events_since(cache, at), "build_script_run"),
                vec![expected],
                "{name}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            events_since(cache, at)
                .into_iter()
                .find(|event| {
                    field(event, "crate_name") == "build_script_build"
                        && !field(event, "cache_key").is_empty()
                })
                .expect("Rust artifact key for compiling build.rs")["cache_key"]
                .as_str()
                .unwrap()
                .to_owned()
        };
    let config = configure(&fx.cache, Some(&image));
    let rust_key = build(&fx.cache, &config, "producer", "miss", "first", "");
    let producer_key = events_since(&fx.cache, 0)
        .into_iter()
        .find(|e| field(e, "crate_name") == "build_script_run")
        .unwrap()["cache_key"]
        .as_str()
        .unwrap()
        .to_owned();
    sync(&fx.cache, &config, &["--push"]);
    for (name, identity, result) in [
        ("matching", Some(image.as_str()), "local_hit"),
        ("unrelated-image", Some(other.as_str()), "miss"),
        ("default", None, "miss"),
    ] {
        let cache = TempDir::new().unwrap();
        let _stop = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), cache.path());
        let config = configure(cache.path(), identity);
        let matched = identity == Some(image.as_str());
        let args = if matched {
            &["--pull"][..]
        } else {
            &["--pull", "--all"][..]
        };
        sync(cache.path(), &config, args);
        assert_eq!(
            cache
                .path()
                .join("store")
                .join(&producer_key)
                .join("meta.json")
                .exists(),
            matched,
            "a full listing must respect the selected image"
        );
        assert_eq!(
            build(cache.path(), &config, name, result, "first", ""),
            rust_key,
            "the Rust compiler artifact must share outside the image"
        );
    }
    let changed_env = TempDir::new().unwrap();
    let _stop_env = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), changed_env.path());
    let env_config = configure(changed_env.path(), Some(&image));
    sync(changed_env.path(), &env_config, &["--pull"]);
    build(
        changed_env.path(),
        &env_config,
        "changed-env",
        "miss",
        "first!",
        "!",
    );
    std::fs::write(fx.workspace.join("input"), "second").unwrap();
    let cache = TempDir::new().unwrap();
    let _stop = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), cache.path());
    let config = configure(cache.path(), Some(&image));
    sync(cache.path(), &config, &["--pull"]);
    build(cache.path(), &config, "changed-input", "miss", "second", "");
}

#[test]
fn image_sync_shares_build_scripts_declaring_trailing_slash_directories() {
    let fx = fixture_from(|root| {
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(root.join("inputs")).unwrap();
        std::fs::write(
            root.join("Cargo.toml"),
            "[package]\nname='producer'\nversion='0.1.0'\nedition='2021'\n",
        )
        .unwrap();
        std::fs::write(root.join("inputs/data"), "first").unwrap();
        std::fs::write(
            root.join("build.rs"),
            r#"fn main() {
    println!("cargo:rerun-if-changed=inputs/");
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    let value = std::fs::read_to_string("inputs/data").unwrap();
    std::fs::write(out.join("result"), value).unwrap();
}"#,
        )
        .unwrap();
        std::fs::write(
            root.join("src/main.rs"),
            r#"fn main() { print!("{}", include_str!(concat!(env!("OUT_DIR"), "/result"))); }"#,
        )
        .unwrap();
    });
    let image = format!("sha256:{}", "c".repeat(64));
    let remote = TempDir::new().unwrap();
    let configure = |cache: &Path| {
        let base = std::fs::read_to_string(write_config(cache))
            .unwrap()
            .replace("local_only = true", "local_only = false");
        let path = cache.join("image.toml");
        std::fs::write(
            &path,
            format!(
                "{base}build_script_image = {image:?}\n\n[cache.remote]\ntype='filesystem'\npath={}\nprefix='images'\n",
                toml::Value::String(remote.path().display().to_string())
            ),
        )
        .unwrap();
        path
    };
    let sync = |cache: &Path, config: &Path, options: &[&str]| {
        let mut cmd = hermetic_command(kache_binary(), cache, Some(config));
        cmd.env_remove("GITHUB_ACTIONS")
            .env_remove("GITLAB_CI")
            .current_dir(&fx.workspace)
            .arg("sync")
            .args(options);
        run(&mut cmd);
    };
    let build = |cache: &Path, config: &Path, name: &str, expected: &str, value: &str| {
        let at = event_count(cache);
        let out = run(&mut cargo(
            "run",
            &fx.workspace,
            &fx.home,
            cache,
            &target(&fx, name),
            &[("KACHE_CONFIG", config.to_str().unwrap())],
        ));
        assert_eq!(String::from_utf8_lossy(&out.stdout), value, "{name}");
        assert_eq!(
            results_for(&events_since(cache, at), "build_script_run"),
            vec![expected],
            "{name}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let config = configure(&fx.cache);
    build(&fx.cache, &config, "producer", "miss", "first");
    sync(&fx.cache, &config, &["--push"]);
    let consumer = TempDir::new().unwrap();
    let _stop = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), consumer.path());
    let consumer_config = configure(consumer.path());
    sync(consumer.path(), &consumer_config, &["--pull"]);
    build(
        consumer.path(),
        &consumer_config,
        "matching",
        "local_hit",
        "first",
    );
    std::fs::write(fx.workspace.join("inputs/data"), "second").unwrap();
    let changed = TempDir::new().unwrap();
    let _stop_changed = common::DaemonGuard::new(env!("CARGO_BIN_EXE_kache"), changed.path());
    let changed_config = configure(changed.path());
    sync(changed.path(), &changed_config, &["--pull"]);
    build(
        changed.path(),
        &changed_config,
        "changed-input",
        "miss",
        "second",
    );
}
