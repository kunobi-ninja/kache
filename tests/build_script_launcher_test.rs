//! Build-script launchers as the rustc wrapper installs them, run the way
//! Cargo runs a build script.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

#[allow(dead_code)]
mod common;
use common::{hermetic_command, stop_daemon};

#[allow(dead_code)]
#[path = "../launcher/build_script_windows.rs"]
mod windows;

#[test]
fn invalid_engine_paths_start_only_the_preserved_script() {
    let dir = tempfile::tempdir().unwrap();
    for (engine, profile) in [
        ("", "../../"),
        ("/engine", "../../"),
        (r"\engine", "../../"),
        (r"C:\engine", "../../"),
        ("C:engine", "../../"),
        (r"\\server\share\engine", "../../"),
        ("pin/../engine", "../../"),
        (r"pin\..\engine", "../../"),
        ("engine", ""),
        ("engine", ".."),
        ("engine", r"..\"),
        ("engine", "../pin/../"),
        ("engine", "/"),
    ] {
        fs::write(
            dir.path().join(".kache-launch"),
            format!("script.kache-real\0{engine}\0{profile}\0"),
        )
        .unwrap();
        let result = windows::launch_at(&dir.path().join("script.exe"), |command| {
            assert_eq!(
                Path::new(command.get_program()),
                dir.path().join("script.kache-real")
            );
            Some(Ok(7))
        });
        assert_eq!(result, Ok(7));
    }
}

#[test]
fn only_a_failed_spawn_retries_the_script() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join(".kache-launch"),
        b"script.kache-real\0pin\\kache.exe\0../../\0",
    )
    .unwrap();
    for engine in [None, Some(Ok(3)), Some(Err("wait failed".to_string()))] {
        let mut started = Vec::new();
        let result = windows::launch_at(&dir.path().join("script.exe"), |command| {
            started.push(PathBuf::from(command.get_program()));
            if started.len() == 1 {
                engine.clone()
            } else {
                Some(Ok(7))
            }
        });
        let mut expected = vec![dir.path().join("../../").join(r"pin\kache.exe")];
        if engine.is_none() {
            expected.push(dir.path().join("script.kache-real"));
        }
        assert_eq!(started, expected);
        assert_eq!(result, engine.unwrap_or(Ok(7)));
    }
}

struct Fixture(tempfile::TempDir);

impl Fixture {
    fn new() -> Self {
        let fixture = Self(tempfile::tempdir().unwrap());
        fs::write(fixture.path().join("empty.toml"), "").unwrap();
        fs::write(fixture.path().join("build.rs"), "fn main() {}\n").unwrap();
        fs::create_dir_all(fixture.unit()).unwrap();
        fixture
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn cache(&self) -> PathBuf {
        self.path().join("cache")
    }

    fn profile(&self) -> PathBuf {
        self.path().join("target/debug")
    }

    fn unit(&self) -> PathBuf {
        self.profile().join("build/pkg-1")
    }

    fn command(&self, binary: &Path) -> Command {
        let mut command =
            hermetic_command(binary, &self.cache(), Some(&self.path().join("empty.toml")));
        command
            .current_dir(self.path())
            .env("KACHE_SOCKET_PATH", self.path().join("k.sock"))
            .env("CARGO_MANIFEST_DIR", self.path())
            .env("CARGO_PKG_NAME", "pkg")
            .env("KACHE_DAEMON_PUBLISH", "0")
            .env("KACHE_CACHE_EXECUTABLES", "1");
        command
    }

    fn compile(&self, binary: &Path) -> Output {
        self.compile_with(binary, true)
    }

    fn compile_with(&self, binary: &Path, cache_executables: bool) -> Output {
        self.command(binary)
            .env(
                "KACHE_CACHE_EXECUTABLES",
                if cache_executables { "1" } else { "0" },
            )
            .args([
                "rustc",
                "--crate-name",
                "build_script_build",
                "--crate-type",
                "bin",
                "build.rs",
                "--out-dir",
            ])
            .arg(self.unit())
            .args(["-C", "extra-filename=-1"])
            .output()
            .unwrap()
    }

    /// The path Cargo runs after [`Self::compile`].
    fn script(&self) -> PathBuf {
        self.unit().join(format!(
            "build_script_build-1{}",
            std::env::consts::EXE_SUFFIX
        ))
    }

    fn assert_stopped(self) {
        let state: serde_json::Value =
            serde_json::from_slice(&fs::read(self.path().join("k.state.json")).unwrap()).unwrap();
        let pid = kunobi_daemon::ProcessId::new(state["pid"].as_u64().unwrap().try_into().unwrap())
            .unwrap();
        let mut process = kunobi_daemon::local::ProcessHandle::open(pid).unwrap();
        drop(self);
        assert!(
            process
                .wait_until(std::time::Instant::now() + std::time::Duration::from_secs(3))
                .unwrap(),
            "fixture cleanup left its custom-socket daemon running"
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let mut command = self.command(Path::new(env!("CARGO_BIN_EXE_kache")));
        command.args(["daemon", "stop"]);
        stop_daemon(&mut command, &self.cache());
    }
}

#[test]
fn only_unix_installs_a_launcher_with_executable_caching_off() {
    let fixture = Fixture::new();
    let output = fixture.compile_with(Path::new(env!("CARGO_BIN_EXE_kache")), false);
    assert!(output.status.success(), "{output:?}");
    assert!(fixture.script().is_file());
    assert_eq!(fixture.unit().join(".kache-launch").is_file(), cfg!(unix));
}

/// Cargo's run of a compiled build script goes through the launcher into
/// kache: the first run is recorded and the second is restored without
/// running the script. On Windows this is the only test that starts the
/// launcher Cargo would start.
#[test]
fn a_launched_build_script_run_is_recorded_then_restored() {
    let fixture = Fixture::new();
    fs::write(
        fixture.path().join("build.rs"),
        r#"fn main() {
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    let runs = out.parent().unwrap().join("runs");
    let count = std::fs::read_to_string(&runs).map_or(0, |text| text.len());
    std::fs::write(&runs, "x".repeat(count + 1)).unwrap();
    std::fs::write(out.join("generated.rs"), "pub const N: u32 = 7;").unwrap();
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rustc-cfg=ran");
    assert_eq!(std::env::args().nth(1).as_deref(), Some("an argument"));
}
"#,
    )
    .unwrap();
    let output = fixture.compile(Path::new(env!("CARGO_BIN_EXE_kache")));
    assert!(output.status.success(), "{output:?}");
    assert!(fixture.unit().join(".kache-launch").is_file());

    let run_dir = fixture.profile().join("build/pkg-2");
    let out_dir = run_dir.join("out");
    for _ in 0..2 {
        let _ = fs::remove_dir_all(&out_dir);
        fs::create_dir_all(&out_dir).unwrap();
        let output = fixture
            .command(&fixture.script())
            .arg("an argument")
            .env("OUT_DIR", &out_dir)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert!(stdout.contains("cargo:rustc-cfg=ran"), "{stdout}");
        assert_eq!(
            fs::read_to_string(out_dir.join("generated.rs")).unwrap(),
            "pub const N: u32 = 7;"
        );
    }
    assert_eq!(
        fs::read_to_string(run_dir.join("runs")).unwrap(),
        "x",
        "the second run is restored, not run"
    );
    let log = fs::read_to_string(fixture.cache().join("events.jsonl")).unwrap();
    let results: Vec<String> = log
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|event| event["crate_name"] == "build_script_run")
        .map(|event| event["result"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(results, ["miss", "local_hit"]);
    fixture.assert_stopped();
}

#[cfg(unix)]
#[test]
fn a_relative_kache_symlink_installs_an_executable_pin() {
    let fixture = Fixture::new();
    let cell = fixture.path().join("Cellar/kache/1/bin");
    let bin = fixture.path().join("bin");
    fs::create_dir_all(&cell).unwrap();
    fs::create_dir(&bin).unwrap();
    fs::copy(env!("CARGO_BIN_EXE_kache"), cell.join("kache")).unwrap();
    fs::copy(
        env!("CARGO_BIN_EXE_kache-engine"),
        cell.join("kache-engine"),
    )
    .unwrap();
    let symlink = bin.join("kache");
    std::os::unix::fs::symlink("../Cellar/kache/1/bin/kache", &symlink).unwrap();
    let output = fixture.compile(&symlink);
    assert!(output.status.success(), "{output:?}");
    let record = fs::read_to_string(fixture.unit().join(".kache-launch")).unwrap();
    let relative = record.split('\0').nth(1).unwrap();
    let pinned = fixture.profile().join(relative);
    assert!(fs::symlink_metadata(&pinned).unwrap().is_file());
    let output = fixture.command(&pinned).arg("--version").output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.starts_with(b"kache "));
    fixture.assert_stopped();
}

#[test]
fn an_install_failure_records_why_the_script_will_run_uncached() {
    let fixture = Fixture::new();
    fs::write(
        fixture.profile().join(".kache-build-script-shims"),
        "blocked",
    )
    .unwrap();
    let output = fixture.compile(Path::new(env!("CARGO_BIN_EXE_kache")));
    assert!(output.status.success(), "{output:?}");
    assert!(!fixture.unit().join(".kache-launch").exists());
    let output = fixture.command(&fixture.script()).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let log = fs::read_to_string(fixture.cache().join("events.jsonl")).unwrap();
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let event = events
        .iter()
        .find(|event| event["crate_name"] == "build_script_run")
        .expect("the install failure needs a build-script event");
    assert_eq!(event["result"], "passthrough");
    assert_eq!(
        event["passthrough_reason"],
        "refused|build-script cache bypassed: installing the build-script launcher"
    );
    fixture.assert_stopped();
}
