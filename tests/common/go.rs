//! Fixtures for the tests that drive Go or fake Go tools through kache. Unix
//! only: the fake tools are shell scripts.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::{StepFixture, hermetic_command, strip_ambient_kache_env};

/// What the generic step suite needs to know about Go's step hook.
#[allow(dead_code)]
pub fn step_fixture() -> StepFixture {
    StepFixture {
        command: "go-toolexec",
        id: "go",
        kind: "compile",
        link_kind: "link",
        paced_tool: fake_tool,
        direct_args: &["-V=full"],
        unit_env: "TOOLEXEC_IMPORTPATH",
    }
}

/// Write `root/pkg/tool/linux_amd64/<name>`, laid out like a tool of the Go
/// toolchain. It runs `script` after a shebang line.
#[allow(dead_code)]
fn fake_tool(root: &Path, name: &str, script: &str) -> PathBuf {
    let path = root.join("pkg/tool/linux_amd64").join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    kache_fs::testutil::write_executable(&path, format!("#!/bin/sh\n{script}"));
    path
}

/// The `go` binary on `PATH`, if any.
#[allow(dead_code)]
pub fn go_on_path() -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("go"))
        .find(|candidate| candidate.is_file())
}

/// `go` with a hermetic environment: kache's cache in `cache`, no user
/// configuration, no network, the local toolchain, one `GOCACHE` shared by
/// every test in the build and `home` standing in for the user's home.
#[allow(dead_code)]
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
#[allow(dead_code)]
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
