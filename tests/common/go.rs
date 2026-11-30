//! Helpers for the tests that drive Go or fake Go tools through kache's
//! scheduler. Unix only: the fake tools are shell scripts.

use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::hermetic_command;

/// The permit pool size kache uses on this machine.
pub fn pool() -> u32 {
    std::thread::available_parallelism().map_or(1, |n| n.get() as u32)
}

/// Lock every permit slot file in `range` that is free, as a compile would.
pub fn lock_slots(cache: &Path, range: Range<u32>) -> Vec<fs::File> {
    let permits = cache.join("scheduler/permits");
    fs::create_dir_all(&permits).unwrap();
    range
        .filter_map(|index| {
            let file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(permits.join(index.to_string()))
                .unwrap();
            file.try_lock().ok().map(|()| file)
        })
        .collect()
}

/// The `go` binary on `PATH`, if any.
pub fn go_on_path() -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("go"))
        .find(|candidate| candidate.is_file())
}

/// Clear every variable that would make a child kache take a lease, a runner
/// or a switch from the environment of the machine running the suite.
pub fn strip_ambient_kache_env(command: &mut Command) {
    command
        .env_remove("KACHE_TEST_LEASE")
        .env_remove("KACHE_SCHEDULER")
        .env_remove("KACHE_DISABLED");
    for (name, _) in std::env::vars_os() {
        let text = name.to_string_lossy();
        // `kache init` may have exported a runner for this machine.
        let runner = text.starts_with("CARGO_TARGET_") && text.ends_with("_RUNNER");
        if text.starts_with("NEXTEST") || runner {
            command.env_remove(name);
        }
    }
}

/// `go` with a hermetic environment: kache's cache in `cache`, no user
/// configuration, no network, the local toolchain, one `GOCACHE` shared by
/// every test in the build and `home` standing in for the user's home.
pub fn go_command(go: &Path, cache: &Path, home: &Path) -> Command {
    let mut command = hermetic_command(go, cache, Some(&cache.join("missing-kache.toml")));
    strip_ambient_kache_env(&mut command);
    let go_cache = Path::new(env!("CARGO_TARGET_TMPDIR")).join("go-cache");
    command
        .env("GOTOOLCHAIN", "local")
        .env("GOENV", "off")
        .env("GOPROXY", "off")
        .env("GOWORK", "off")
        .env("GOCACHE", go_cache)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home)
        .env_remove("GOFLAGS");
    command
}

/// A module `example.com/kacheprobe` of `packages` small packages that the
/// main package imports, each with one test. `cgo` adds a C function.
pub fn write_probe_module(dir: &Path, packages: usize, cgo: bool) {
    fs::create_dir_all(dir).unwrap();
    fs::write(
        dir.join("go.mod"),
        "module example.com/kacheprobe\n\ngo 1.21\n",
    )
    .unwrap();
    let mut imports = String::new();
    let mut calls = String::new();
    for index in 1..=packages {
        let package = dir.join(format!("pkg{index}"));
        fs::create_dir_all(&package).unwrap();
        fs::write(
            package.join(format!("pkg{index}.go")),
            format!("package pkg{index}\n\nfunc Value() int {{ return {index} }}\n"),
        )
        .unwrap();
        fs::write(
            package.join(format!("pkg{index}_test.go")),
            format!(
                "package pkg{index}\n\nimport \"testing\"\n\nfunc TestValue(t *testing.T) {{\n\tif Value() != {index} {{\n\t\tt.Fatal(\"wrong value\")\n\t}}\n}}\n"
            ),
        )
        .unwrap();
        imports.push_str(&format!("\t\"example.com/kacheprobe/pkg{index}\"\n"));
        calls.push_str(&format!("\t_ = pkg{index}.Value()\n"));
    }
    let (preamble, cgo_call) = if cgo {
        (
            "/*\nstatic int probe_value(void) { return 1; }\n*/\nimport \"C\"\n\n",
            "\t_ = C.probe_value()\n",
        )
    } else {
        ("", "")
    };
    fs::write(
        dir.join("main.go"),
        format!(
            "package main\n\n{preamble}import (\n{imports})\n\nfunc main() {{\n{calls}{cgo_call}}}\n"
        ),
    )
    .unwrap();
}
