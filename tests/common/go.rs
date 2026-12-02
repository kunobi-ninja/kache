//! Fixtures for the tests that drive Go or fake Go tools through kache. Unix
//! only: the fake tools are shell scripts.

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::Command;

use super::process::succeed;
use super::{
    DaemonGuard, OptionalShimFixture, StepFixture, hermetic_command, strip_ambient_kache_env,
};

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

/// What the optional-shim suite needs to know about the `go` shim.
#[allow(dead_code)]
pub fn shim_fixture() -> OptionalShimFixture {
    OptionalShimFixture {
        name: "go",
        fake_tool: fake_go,
        offer_title: "go shim (EXPERIMENTAL)",
        doctor_label: "Go shim (experimental)",
    }
}

/// Write `dir/go`, a fake go: `version` prints a version line, anything else is
/// logged one argument per line, then the shim depth and the test lease it saw.
/// With `FAKE_GO_RELEASE` set it then signals `<file>.ready` and waits for that
/// file (a TERM makes it write `<file>.term` and exit 0). The waiting loop gives
/// up after a minute. It uses no external command but `sleep`.
#[allow(dead_code)]
pub fn fake_go(dir: &Path) -> PathBuf {
    let path = dir.join("go");
    fs::create_dir_all(dir).unwrap();
    kache_fs::testutil::write_executable(
        &path,
        r#"#!/bin/sh
if [ "$1" = version ]; then
  echo "go version go1.99.0 fake/arch"
  exit 0
fi
for arg in "$@"; do
  printf '%s\n' "$arg" >> "$FAKE_GO_LOG"
done
printf 'depth=%s\n' "$KACHE_GO_SHIM_DEPTH" >> "$FAKE_GO_LOG"
printf 'lease=%s\n' "${KACHE_TEST_LEASE-unset}" >> "$FAKE_GO_LOG"
if [ -n "$FAKE_GO_RELEASE" ]; then
  trap ': > "$FAKE_GO_RELEASE.term"; exit 0' TERM
  : > "$FAKE_GO_RELEASE.ready"
  i=0
  while [ ! -e "$FAKE_GO_RELEASE" ] && [ "$i" -lt 1200 ]; do sleep 0.05; i=$((i + 1)); done
fi
exit ${FAKE_GO_EXIT-0}
"#,
    );
    path
}

/// `root/shims`, holding `go` linked to `kache`.
#[allow(dead_code)]
pub fn shim_dir(root: &Path, kache: &Path) -> PathBuf {
    let dir = root.join("shims");
    fs::create_dir_all(&dir).unwrap();
    symlink(kache, dir.join("go")).unwrap();
    dir
}

/// `root/tools`, holding `sleep`, the one external command the scripts of these
/// tests use, so that no system directory has to be on their `PATH`.
#[allow(dead_code)]
pub fn sleep_dir(root: &Path) -> PathBuf {
    let dir = root.join("tools");
    fs::create_dir_all(&dir).unwrap();
    let path = std::env::var_os("PATH").unwrap_or_default();
    let sleep = std::env::split_paths(&path)
        .map(|entry| entry.join("sleep"))
        .find(|candidate| candidate.is_file())
        .expect("a sleep on PATH");
    symlink(sleep, dir.join("sleep")).unwrap();
    dir
}

#[allow(dead_code)]
pub fn path_of(dirs: &[&Path]) -> OsString {
    std::env::join_paths(dirs).unwrap()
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

/// [`go_on_path`], with a note on a machine that has none.
#[allow(dead_code)]
pub fn real_go(test: &str) -> Option<PathBuf> {
    let go = go_on_path();
    if go.is_none() {
        eprintln!("skipping {test}: no go on PATH");
    }
    go
}

/// Where `go` keeps its tools.
#[allow(dead_code)]
pub fn go_tool_dir(go: &Path, home: &Path) -> PathBuf {
    let mut command = go_command(go, &home.join("cache"), home);
    command.args(["env", "GOTOOLDIR"]);
    let output = succeed(command);
    PathBuf::from(String::from_utf8_lossy(&output.stdout).trim())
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

/// A generated module and a real go, with the shim directory and `sleep` on a
/// `PATH` of their own.
#[allow(dead_code)]
pub struct GoProject {
    _daemon: DaemonGuard,
    _dir: tempfile::TempDir,
    pub root: PathBuf,
    pub go: PathBuf,
    pub shims: PathBuf,
    pub tools: PathBuf,
    pub module: PathBuf,
}

#[allow(dead_code)]
impl GoProject {
    /// None, after saying so, when there is no go to run.
    pub fn new(test: &str, packages: usize, cgo: bool) -> Option<Self> {
        let go = real_go(test)?;
        let kache = Path::new(env!("CARGO_BIN_EXE_kache"));
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let module = root.join("module");
        write_probe_module(&module, packages, cgo);
        Some(Self {
            _daemon: DaemonGuard::new(kache, root.join("cache")),
            shims: shim_dir(&root, kache),
            tools: sleep_dir(&root),
            _dir: dir,
            root,
            go,
            module,
        })
    }

    pub fn cache(&self) -> PathBuf {
        self.root.join("cache")
    }

    /// `program` in the module, with the shim directory first on `PATH` and the
    /// real go named. Memory pressure is off: on a machine short of memory it
    /// would hold back slots these tests count.
    pub fn command(&self, program: &Path) -> Command {
        let mut command = go_command(program, &self.cache(), &self.root);
        command
            .current_dir(&self.module)
            .env("PATH", path_of(&[&self.shims, &self.tools]))
            .env("KACHE_REAL_GO", &self.go)
            .env("KACHE_SCHEDULER_MEMORY_PRESSURE", "0")
            .env("CGO_ENABLED", "0")
            .env("GOBIN", self.root.join("bin"));
        command
    }

    /// go through the shim.
    pub fn shim_go(&self, args: &[&str]) -> Command {
        let mut command = self.command(&self.shims.join("go"));
        command.args(args);
        command
    }

    /// go itself: no shim, no `-toolexec`.
    pub fn plain_go(&self, args: &[&str]) -> Command {
        let mut command = self.command(&self.go);
        command.env("PATH", &self.tools).args(args);
        command
    }

    /// Edit package 1 so that go has to compile it (and what imports it)
    /// again, whatever an earlier test left in the shared build cache.
    pub fn edit_first_package(&self) {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = self.module.join("pkg1/pkg1.go");
        let mut text = fs::read_to_string(&path).unwrap();
        text.push_str(&format!("// {}-{nanos}\n", self.root.display()));
        fs::write(path, text).unwrap();
    }
}
