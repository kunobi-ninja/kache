//! End-to-end coverage for the opt-in `go` shim: kache invoked through a link
//! named `go` runs a fake go that logs what it was given. Unix-only: the fake
//! tools are shell scripts.

#![cfg(unix)]

use std::fs;
use std::io::BufRead;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

// Only the env plumbing and the Go helpers are shared; the bootstrap helpers in
// `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::go::{
    go_command, go_on_path, lock_slots, pool, strip_ambient_kache_env, write_probe_module,
};
use common::hermetic_command;

/// A fake go: `version` prints a version line, anything else is logged one
/// argument per line, then the shim depth and the test lease it saw. With
/// `FAKE_GO_RELEASE` set it then signals `<file>.ready` and waits for that file
/// (a TERM makes it write `<file>.term` and exit 0).
fn fake_go(dir: &Path) -> PathBuf {
    write_script(
        &dir.join("go"),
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
    )
}

fn write_script(path: &Path, text: &str) -> PathBuf {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    path.to_path_buf()
}

/// A directory holding `go` linked to this build of kache.
fn shim_dir(root: &Path) -> PathBuf {
    let dir = root.join("shims");
    fs::create_dir_all(&dir).unwrap();
    symlink(env!("CARGO_BIN_EXE_kache"), dir.join("go")).unwrap();
    dir
}

/// `sleep` linked into `dir`, the one external command the waiting fake go
/// uses, so that no system directory has to be on its `PATH`.
fn tool_dir(dir: &Path) -> PathBuf {
    fs::create_dir_all(dir).unwrap();
    let path = std::env::var_os("PATH").unwrap_or_default();
    let sleep = std::env::split_paths(&path)
        .map(|entry| entry.join("sleep"))
        .find(|candidate| candidate.is_file())
        .expect("a sleep on PATH");
    symlink(sleep, dir.join("sleep")).unwrap();
    dir.to_path_buf()
}

/// One scenario's directories and the fake go on a `PATH` of its own. The
/// fake scripts use no external command but `sleep`, so no system directory is
/// on it.
struct Fixture {
    _root: tempfile::TempDir,
    root: PathBuf,
    shims: PathBuf,
    tools: PathBuf,
    log: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        fake_go(&root.join("fake"));
        let shims = shim_dir(&root);
        let tools = tool_dir(&root.join("tools"));
        let log = root.join("go.log");
        Self {
            _root: dir,
            root,
            shims,
            tools,
            log,
        }
    }

    fn command(&self) -> Command {
        let cache = self.root.join("cache");
        let mut command = hermetic_command(
            self.shims.join("go"),
            &cache,
            Some(&cache.join("missing-kache.toml")),
        );
        strip_ambient_kache_env(&mut command);
        command
            .current_dir(&self.root)
            .env(
                "PATH",
                std::env::join_paths([&self.shims, &self.root.join("fake"), &self.tools]).unwrap(),
            )
            .env("FAKE_GO_LOG", &self.log)
            .env("GOENV", "off")
            .env_remove("GOFLAGS")
            .env_remove("KACHE_REAL_GO")
            .env_remove("FAKE_GO_EXIT")
            .env_remove("FAKE_GO_RELEASE");
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    fn logged(&self) -> Vec<String> {
        fs::read_to_string(&self.log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

/// Go's quoted splitting of a flag value, as far as the launcher uses it.
fn quoted_split(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut started = false;
    for ch in text.chars() {
        match (quote, ch) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), c) => current.push(c),
            (None, '\'' | '"') => {
                quote = Some(ch);
                started = true;
            }
            (None, c) if c.is_whitespace() => {
                if started || !current.is_empty() {
                    parts.push(std::mem::take(&mut current));
                    started = false;
                }
            }
            (None, c) => current.push(c),
        }
    }
    if started || !current.is_empty() {
        parts.push(current);
    }
    parts
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn go_build_gets_toolexec_after_a_leading_chdir() {
    let fixture = Fixture::new();
    let output = fixture.run(&["build", "-C", "sub", "./..."]);
    assert!(output.status.success(), "{}", stderr(&output));
    let logged = fixture.logged();
    assert_eq!(&logged[..3], ["build", "-C", "sub"]);
    let value = logged[3]
        .strip_prefix("-toolexec=")
        .expect("a toolexec line");
    let parts = quoted_split(value);
    assert!(parts[0].ends_with("kache"), "{parts:?}");
    assert_eq!(
        parts[1..],
        [
            "toolexec".to_owned(),
            format!("--root={}", fixture.root.display())
        ]
    );
    assert_eq!(logged[4..], ["./...", "depth=1", "lease=unset"]);
}

/// The test slots a lease of the cache holds right now: marker files another
/// handle has locked.
fn held_test_slots(cache: &Path) -> usize {
    let Ok(entries) = fs::read_dir(cache.join("scheduler/tests")) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .filter(|entry| {
            let file = fs::File::open(entry.path()).unwrap();
            matches!(file.try_lock_shared(), Err(fs::TryLockError::WouldBlock))
        })
        .count()
}

/// The test slots above the compile reserve in a pool of `pool`.
fn test_slots(pool: u32) -> u32 {
    pool - (pool / 4).max(1)
}

fn wait_for_file(path: &Path, child: &mut std::process::Child) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !path.exists() {
        assert!(
            Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        assert!(child.try_wait().unwrap().is_none(), "the shim ended early");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn is_injected_p(line: &str) -> bool {
    line.starts_with("-p=")
}

#[test]
fn go_test_runs_under_a_lease_with_p_from_the_slots_held() {
    if pool() < 2 {
        return; // No test slot above the compile reserve.
    }
    let fixture = Fixture::new();
    let output = fixture.run(&["test", "./..."]);
    assert!(output.status.success(), "{}", stderr(&output));
    let logged = fixture.logged();
    let slots = test_slots(pool());
    let held = slots.min(1 + slots / 2);
    assert_eq!(logged[0], "test");
    assert_eq!(logged[1], format!("-p={held}"), "{logged:?}");
    assert!(logged[2].starts_with("-toolexec="), "{logged:?}");
    assert_eq!(logged[3], "./...");
    assert_eq!(logged[4], "depth=1");
    let lease = logged[5].strip_prefix("lease=").unwrap();
    assert!(
        Path::new(lease).starts_with(fixture.root.join("cache/scheduler/tests")),
        "{logged:?}"
    );
}

#[test]
fn a_user_p_is_kept_and_gets_a_fixed_lease() {
    if pool() < 2 {
        return;
    }
    let fixture = Fixture::new();
    let release = fixture.root.join("release");
    let mut child = fixture
        .command()
        .env("FAKE_GO_RELEASE", &release)
        .args(["test", "-p=2", "./..."])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_file(&fixture.root.join("release.ready"), &mut child);
    let held = held_test_slots(&fixture.root.join("cache"));
    fs::write(&release, "").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(held, test_slots(pool()).min(2) as usize);
    let logged = fixture.logged();
    assert_eq!(
        logged.iter().filter(|line| line.starts_with("-p")).count(),
        1,
        "{logged:?}"
    );
    assert_eq!(logged[2], "-p=2", "{logged:?}");
}

#[test]
fn a_p_in_goflags_is_kept() {
    let fixture = Fixture::new();
    let output = fixture
        .command()
        .env("GOFLAGS", "-p=3")
        .args(["test", "./..."])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let logged = fixture.logged();
    assert!(!logged.iter().any(|line| is_injected_p(line)), "{logged:?}");
    assert!(logged[1].starts_with("-toolexec="), "{logged:?}");
}

#[test]
fn go_test_c_and_list_take_no_lease() {
    let fixture = Fixture::new();
    for args in [
        ["test", "-c", "./x"],
        ["test", "-list=.", "./x"],
        ["test", "-list", "."],
    ] {
        let _ = fs::remove_file(&fixture.log);
        let output = fixture.run(&args);
        assert!(output.status.success(), "{}", stderr(&output));
        let logged = fixture.logged();
        assert!(logged.contains(&"lease=unset".to_owned()), "{logged:?}");
        assert!(!logged.iter().any(|line| is_injected_p(line)), "{logged:?}");
        assert!(logged[1].starts_with("-toolexec="), "{logged:?}");
    }
}

#[test]
fn go_test_under_a_covering_lease_takes_no_lease_or_p() {
    if pool() < 2 {
        return;
    }
    let fixture = Fixture::new();
    let tests = fixture.root.join("cache/scheduler/tests");
    fs::create_dir_all(&tests).unwrap();
    let marker = tests.join((pool() - 1).to_string());
    let held = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&marker)
        .unwrap();
    held.try_lock().unwrap();
    let output = fixture
        .command()
        .env("KACHE_TEST_LEASE", &marker)
        .args(["test", "./..."])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let logged = fixture.logged();
    assert!(
        logged.contains(&format!("lease={}", marker.display())),
        "{logged:?}"
    );
    assert!(!logged.iter().any(|line| is_injected_p(line)), "{logged:?}");
}

#[test]
fn go_test_exit_codes_and_termination_pass_through() {
    if pool() < 2 {
        return;
    }
    let fixture = Fixture::new();
    let output = fixture
        .command()
        .env("FAKE_GO_EXIT", "3")
        .args(["test", "./..."])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3), "{}", stderr(&output));

    let release = fixture.root.join("release");
    let mut child = fixture
        .command()
        .env("FAKE_GO_RELEASE", &release)
        .args(["test", "./..."])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_file(&fixture.root.join("release.ready"), &mut child);
    // SAFETY: signals the shim process only.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let status = finish_within(child, Duration::from_secs(30));
    assert!(
        fixture.root.join("release.term").exists(),
        "go never saw the TERM"
    );
    assert_eq!(status.code(), Some(0));
}

#[test]
fn a_disabled_scheduler_or_kache_runs_go_test_unleased() {
    let fixture = Fixture::new();
    for (name, value) in [("KACHE_SCHEDULER", "0"), ("KACHE_DISABLED", "1")] {
        let _ = fs::remove_file(&fixture.log);
        let output = fixture
            .command()
            .env(name, value)
            .args(["test", "./..."])
            .output()
            .unwrap();
        assert!(output.status.success(), "{name}: {}", stderr(&output));
        let logged = fixture.logged();
        assert!(
            logged.contains(&"lease=unset".to_owned()),
            "{name}: {logged:?}"
        );
        assert!(
            !logged.iter().any(|line| is_injected_p(line)),
            "{name}: {logged:?}"
        );
        assert!(logged[1].starts_with("-toolexec="), "{name}: {logged:?}");
    }
}

#[test]
fn a_config_error_runs_go_test_unleased() {
    let fixture = Fixture::new();
    // Valid TOML that configuration loading rejects.
    let config = fixture.root.join("bad.toml");
    fs::write(&config, "[cache]\nbuild_script_image = \"x\"\n").unwrap();
    let output = fixture
        .command()
        .env("KACHE_CONFIG", &config)
        .args(["test", "./..."])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let logged = fixture.logged();
    assert!(logged.contains(&"lease=unset".to_owned()), "{logged:?}");
    assert!(!logged.iter().any(|line| is_injected_p(line)), "{logged:?}");
    assert!(logged[1].starts_with("-toolexec="), "{logged:?}");
}

#[test]
fn go_list_passes_through_untouched() {
    let fixture = Fixture::new();
    assert!(fixture.run(&["list", "-export", "./..."]).status.success());
    assert_eq!(
        fixture.logged(),
        ["list", "-export", "./...", "depth=1", "lease=unset"]
    );
}

#[test]
fn a_user_toolexec_in_goflags_or_the_env_file_is_kept() {
    let fixture = Fixture::new();
    let output = fixture
        .command()
        .env("GOFLAGS", "-toolexec=mine")
        .arg("build")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fixture.logged(), ["build", "depth=1", "lease=unset"]);

    fs::remove_file(&fixture.log).unwrap();
    let env_file = fixture.root.join("go.env");
    fs::write(&env_file, "GOFLAGS=-toolexec=mine\n").unwrap();
    let output = fixture
        .command()
        .env("GOENV", &env_file)
        .env("GOFLAGS", "")
        .arg("build")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fixture.logged(), ["build", "depth=1", "lease=unset"]);
}

#[test]
fn kache_real_go_selects_the_tool() {
    let fixture = Fixture::new();
    let other = write_script(
        &fixture.root.join("other/go"),
        "#!/bin/sh\nprintf 'other %s\\n' \"$1\" >> \"$FAKE_GO_LOG\"\n",
    );
    let output = fixture
        .command()
        .env("KACHE_REAL_GO", &other)
        .arg("version")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fixture.logged(), ["other version"]);
}

#[test]
fn a_shim_loop_stops_at_eight_levels() {
    let fixture = Fixture::new();
    let looping = write_script(
        &fixture.root.join("loop/go"),
        &format!(
            "#!/bin/sh\nexec \"{}/go\" \"$@\"\n",
            fixture.shims.display()
        ),
    );
    let output = fixture
        .command()
        .env("KACHE_REAL_GO", &looping)
        .arg("version")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let text = stderr(&output);
    assert!(
        text.contains("KACHE_REAL_GO") && text.contains("8 levels"),
        "{text}"
    );
}

#[test]
fn the_exit_code_passes_through() {
    let fixture = Fixture::new();
    let output = fixture
        .command()
        .env("FAKE_GO_EXIT", "3")
        .arg("list")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
}

#[test]
fn a_missing_real_go_is_named() {
    let fixture = Fixture::new();
    fs::remove_file(fixture.root.join("fake/go")).unwrap();
    let output = fixture.run(&["version"]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("no real go found behind kache's go shim"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn a_root_with_both_quotes_runs_go_unscheduled_and_says_why() {
    let fixture = Fixture::new();
    let odd = fixture.root.join("a'b\"c");
    fs::create_dir_all(&odd).unwrap();
    let output = fixture
        .command()
        .current_dir(&odd)
        .arg("build")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(
        stderr(&output).contains(
            "kache go: the kache path or the working directory contains both quote characters; \
             running go without scheduling"
        ),
        "{}",
        stderr(&output)
    );
    let logged = fixture.logged();
    assert!(
        logged.iter().all(|line| !line.starts_with("-toolexec=")),
        "{logged:?}"
    );
    assert_eq!(logged[0], "build");
}

#[test]
fn a_real_go_that_cannot_be_run_is_named_with_the_go_prefix() {
    let fixture = Fixture::new();
    let broken = fixture.root.join("broken-go");
    fs::write(&broken, "").unwrap();
    let output = fixture
        .command()
        .env("KACHE_REAL_GO", &broken)
        .arg("build")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("kache go: cannot run"),
        "{}",
        stderr(&output)
    );
}

/// Run the packaged `prerm` with its two fixed paths replaced by temp paths.
fn run_prerm(lib: &Path, kache: &Path) -> Output {
    let text =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("packaging/debian/prerm"))
            .unwrap()
            .replace("/usr/lib/kache", &lib.display().to_string())
            .replace("/usr/bin/kache", &kache.display().to_string());
    Command::new("sh")
        .args(["-c", &text, "prerm", "remove"])
        .output()
        .unwrap()
}

#[test]
fn prerm_removes_only_a_kache_owned_go_link_and_distro_farms_do_not_ship_one() {
    let dir = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(dir.path()).unwrap();
    let kache = root.join("usr-bin-kache");
    fs::write(&kache, "").unwrap();
    let lib = root.join("lib");
    fs::create_dir_all(&lib).unwrap();
    symlink(&kache, lib.join("go")).unwrap();
    symlink(&kache, lib.join("cargo")).unwrap();
    symlink(&kache, lib.join("gcc-13")).unwrap();
    let output = run_prerm(&lib, &kache);
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fs::symlink_metadata(lib.join("go")).is_err());
    assert!(fs::symlink_metadata(lib.join("cargo")).is_err());
    assert!(fs::symlink_metadata(lib.join("gcc-13")).is_ok());
    assert!(lib.is_dir());

    let elsewhere = root.join("elsewhere");
    fs::write(&elsewhere, "").unwrap();
    symlink(&elsewhere, lib.join("go")).unwrap();
    assert!(run_prerm(&lib, &kache).status.success());
    assert!(fs::symlink_metadata(lib.join("go")).is_ok(), "not kache's");
    assert!(lib.is_dir());

    for file in [
        "packaging/debian/prerm",
        "packaging/nix/package.nix",
        "packaging/aur/kache-bin/PKGBUILD",
        "packaging/aur/kache-git/PKGBUILD",
    ] {
        let text = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(file)).unwrap();
        for line in text
            .lines()
            .filter(|l| l.trim_start().starts_with("for name in "))
        {
            assert!(
                !line.split_whitespace().any(|word| word == "go"),
                "{file}: {line}"
            );
        }
    }
}

/// `kache init` in a home of its own, with `path` as its PATH.
fn init_command(root: &Path, path: &std::ffi::OsStr) -> Command {
    init_command_as(Path::new(env!("CARGO_BIN_EXE_kache")), root, path)
}

/// [`init_command`], run through `program`.
fn init_command_as(program: &Path, root: &Path, path: &std::ffi::OsStr) -> Command {
    let cache = root.join("cache");
    let home = root.join("home");
    fs::create_dir_all(&home).unwrap();
    let mut command = hermetic_command(program, &cache, Some(&cache.join("missing-kache.toml")));
    strip_ambient_kache_env(&mut command);
    command
        .current_dir(root)
        .env("PATH", path)
        .env("HOME", &home)
        .env("CARGO_HOME", home.join(".cargo"))
        .env("SHELL", "/bin/bash")
        .env_remove("ZDOTDIR")
        .env("XDG_CONFIG_HOME", home.join(".config"))
        .env("XDG_DATA_HOME", home.join(".local/share"))
        .env("KACHE_LOG", "off")
        .env_remove("KACHE_REAL_GO");
    command
}

fn is_kache_link(path: &Path) -> bool {
    fs::canonicalize(path)
        .is_ok_and(|real| real == fs::canonicalize(env!("CARGO_BIN_EXE_kache")).unwrap())
}

fn path_of(dirs: &[&Path]) -> std::ffi::OsString {
    std::env::join_paths(dirs).unwrap()
}

#[test]
fn init_shims_links_go_only_when_asked_and_go_is_on_path() {
    let fixture = Fixture::new();
    let fake = fixture.root.join("fake");
    let path = path_of(&[&fake]);

    let with = fixture.root.join("with-go");
    let output = init_command(&fixture.root, &path)
        .args(["init", "--shims"])
        .arg(&with)
        .arg("--go-shim")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(is_kache_link(&with.join("go")));

    let without = fixture.root.join("without-flag");
    let output = init_command(&fixture.root, &path)
        .args(["init", "--shims"])
        .arg(&without)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(without.join("cc").exists());
    assert!(fs::symlink_metadata(without.join("go")).is_err());

    let empty = fixture.root.join("empty");
    fs::create_dir_all(&empty).unwrap();
    let no_go = fixture.root.join("no-go");
    let output = init_command(&fixture.root, &path_of(&[&empty]))
        .args(["init", "--shims"])
        .arg(&no_go)
        .arg("--go-shim")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(fs::symlink_metadata(no_go.join("go")).is_err());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("go shim (EXPERIMENTAL): skipped (no go on PATH)"),
        "{stdout}"
    );
}

#[test]
fn canonical_only_still_links_go_when_asked() {
    let fixture = Fixture::new();
    let farm = fixture.root.join("farm");
    let output = init_command(&fixture.root, &path_of(&[&fixture.root.join("fake")]))
        .args(["init", "--shims"])
        .arg(&farm)
        .args(["--canonical-only", "--go-shim"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    assert!(is_kache_link(&farm.join("go")));
}

#[test]
fn a_rerun_keeps_go_and_prune_removes_it_once_go_is_gone() {
    let fixture = Fixture::new();
    let farm = fixture.root.join("farm");
    let with_go = path_of(&[&fixture.root.join("fake")]);
    let empty = fixture.root.join("empty");
    fs::create_dir_all(&empty).unwrap();
    let run = |path: &std::ffi::OsStr, flag: bool| {
        let mut command = init_command(&fixture.root, path);
        command.args(["init", "--shims"]).arg(&farm);
        if flag {
            command.arg("--go-shim");
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
    };
    run(&with_go, true);
    assert!(is_kache_link(&farm.join("go")));
    run(&with_go, false);
    assert!(is_kache_link(&farm.join("go")), "a rerun keeps go");
    run(&path_of(&[&empty]), false);
    assert!(
        fs::symlink_metadata(farm.join("go")).is_err(),
        "no go left on PATH"
    );
}

#[test]
fn a_check_preview_offers_the_go_shim_only_when_asked() {
    let fixture = Fixture::new();
    let inherited = std::env::var_os("PATH").unwrap_or_default();
    let path = std::env::join_paths(
        std::iter::once(fixture.root.join("fake")).chain(std::env::split_paths(&inherited)),
    )
    .unwrap();
    let check = |flag: bool| {
        let mut command = init_command(&fixture.root, &path);
        command.args(["init", "--check", "--no-service"]);
        if flag {
            command.arg("--go-shim");
        }
        let output = command.output().unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    let asked = check(true);
    let install = asked
        .find("Would install Cargo and compiler links")
        .unwrap();
    let link = asked
        .find("    Would link the go shim (EXPERIMENTAL).")
        .unwrap_or_else(|| panic!("{asked}"));
    assert!(install < link, "{asked}");
    assert!(
        asked.contains("Go support is scheduling only and may change."),
        "{asked}"
    );
    assert!(!asked.contains("not linked"), "{asked}");
    assert!(asked.contains("--go-shim to apply"), "{asked}");
    let plain = check(false);
    assert!(!plain.contains("Would link the go shim"), "{plain}");
    assert!(
        !plain.contains("go shim (EXPERIMENTAL): go build"),
        "{plain}"
    );
}

/// The inherited PATH with `first` in front, so cargo and rustdoc answer
/// init's checks; `go_free` also drops every directory that holds a go.
fn init_path(first: Option<&Path>, go_free: bool) -> std::ffi::OsString {
    let inherited = std::env::var_os("PATH").unwrap_or_default();
    let rest =
        std::env::split_paths(&inherited).filter(|dir| !(go_free && dir.join("go").exists()));
    std::env::join_paths(first.map(Path::to_path_buf).into_iter().chain(rest)).unwrap()
}

/// The shim directory `kache init` sets up in the fixture's home.
fn init_shims(fixture: &Fixture) -> PathBuf {
    fixture.root.join("home/.local/lib/kache/shims")
}

/// Runs `kache init --yes --no-service` plus `flags` through `program`;
/// stdout, after asserting success. Stdin is not a terminal.
fn init_yes(fixture: &Fixture, program: &Path, path: &std::ffi::OsStr, flags: &[&str]) -> String {
    init_yes_with(&mut init_command_as(program, &fixture.root, path), flags)
}

/// [`init_yes`] through a prepared init `command`.
fn init_yes_with(command: &mut Command, flags: &[&str]) -> String {
    let output = command
        .args(["init", "--yes", "--no-service"])
        .args(flags)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    String::from_utf8_lossy(&output.stdout).into_owned()
}

const LINKED: &str = "  ✓ go shim (EXPERIMENTAL): linked";
const NOT_LINKED: &str = "  • go shim (EXPERIMENTAL): not linked (pass --go-shim to link it)";
const SKIPPED: &str = "  • go shim (EXPERIMENTAL): skipped (no go on PATH)";
const MANUAL_HINT: &str =
    "    To link the go shim (EXPERIMENTAL), use kache init --shims --go-shim.";

#[test]
fn init_go_shim_links_go_and_a_rerun_keeps_it() {
    let fixture = Fixture::new();
    let kache = Path::new(env!("CARGO_BIN_EXE_kache"));
    let path = init_path(Some(&fixture.root.join("fake")), false);
    let linked = init_yes(&fixture, kache, &path, &["--go-shim"]);
    assert!(linked.contains(LINKED), "{linked}");
    assert!(is_kache_link(&init_shims(&fixture).join("go")));
    let rerun = init_yes(&fixture, kache, &path, &[]);
    assert!(rerun.contains(LINKED), "{rerun}");
    assert!(!rerun.contains("not linked"), "{rerun}");
    assert!(is_kache_link(&init_shims(&fixture).join("go")));
}

#[test]
fn init_without_the_flag_offers_go_but_never_links_it() {
    let fixture = Fixture::new();
    let kache = Path::new(env!("CARGO_BIN_EXE_kache"));
    let path = init_path(Some(&fixture.root.join("fake")), false);
    let fresh = init_yes(&fixture, kache, &path, &[]);
    assert!(fresh.contains(NOT_LINKED), "{fresh}");
    assert!(fs::symlink_metadata(init_shims(&fixture).join("go")).is_err());
    // Without --yes and with no terminal on stdin, init asks nothing.
    // A go prompt would take the one answer, `y`, and link go.
    let mut child = init_command(&fixture.root, &path)
        .args(["init", "--no-service"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        child.stdin.take().unwrap().write_all(b"y\n").unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let piped = String::from_utf8_lossy(&output.stdout);
    assert!(!piped.contains("Link the go shim"), "{piped}");
    assert!(!piped.contains("go build and go test wait"), "{piped}");
    assert!(piped.contains(NOT_LINKED), "{piped}");
    assert!(fs::symlink_metadata(init_shims(&fixture).join("go")).is_err());
}

#[test]
fn init_mentions_a_missing_go_only_when_asked() {
    let fixture = Fixture::new();
    let kache = Path::new(env!("CARGO_BIN_EXE_kache"));
    let path = init_path(None, true);
    let plain = init_yes(&fixture, kache, &path, &[]);
    assert!(!plain.contains("go shim"), "{plain}");
    let asked = init_yes(&fixture, kache, &path, &["--go-shim"]);
    assert!(asked.contains(SKIPPED), "{asked}");
    assert!(fs::symlink_metadata(init_shims(&fixture).join("go")).is_err());
}

#[test]
fn a_rerun_relinks_a_linked_go_to_a_new_kache() {
    let fixture = Fixture::new();
    // An older kache in a version directory, with the engine it runs beside
    // it; init refreshes links into a version directory.
    let installs = fixture.root.join("mise/installs");
    let old = installs.join("kache/1.0.0/bin/kache");
    fs::create_dir_all(old.parent().unwrap()).unwrap();
    let kache = Path::new(env!("CARGO_BIN_EXE_kache"));
    for (from, to) in [
        (kache, old.clone()),
        (
            Path::new(env!("CARGO_BIN_EXE_kache-engine")),
            old.with_file_name("kache-engine"),
        ),
    ] {
        if fs::hard_link(from, &to).is_err() {
            fs::copy(from, &to).unwrap();
        }
    }
    let path = init_path(Some(&fixture.root.join("fake")), false);
    let init = |program: &Path, flags: &[&str]| {
        init_yes_with(
            init_command_as(program, &fixture.root, &path).env("MISE_INSTALLS_DIR", &installs),
            flags,
        )
    };
    init(&old, &["--go-shim"]);
    let go = init_shims(&fixture).join("go");
    assert_eq!(fs::read_link(&go).unwrap(), old);
    let rerun = init(kache, &[]);
    assert!(rerun.contains(LINKED), "{rerun}");
    assert_eq!(fs::read_link(&go).unwrap(), kache);
}

#[test]
fn go_shim_without_a_shell_setup_points_to_init_shims() {
    let fixture = Fixture::new();
    let path = init_path(Some(&fixture.root.join("fake")), false);
    let run = |flags: &[&str]| {
        init_yes_with(
            init_command(&fixture.root, &path).env("SHELL", "/bin/tcsh"),
            flags,
        )
    };
    let asked = run(&["--go-shim"]);
    assert!(asked.contains("shell not supported"), "{asked}");
    assert!(asked.contains(MANUAL_HINT), "{asked}");
    assert!(!run(&[]).contains(MANUAL_HINT));
}

// Real go, through the shim. Each test skips on a machine without go.

/// How long a lease-holding scenario may run before it counts as deadlocked.
const NESTED_BOUND: Duration = Duration::from_secs(120);

/// A generated module and a real go, with the shim directory and the one
/// external command the scripts use (`sleep`) on a `PATH` of their own.
struct GoProject {
    _dir: tempfile::TempDir,
    root: PathBuf,
    go: PathBuf,
    shims: PathBuf,
    tools: PathBuf,
    module: PathBuf,
}

impl GoProject {
    /// None, after saying so, when there is no go to run.
    fn new(test: &str, packages: usize, cgo: bool) -> Option<Self> {
        let Some(go) = go_on_path() else {
            eprintln!("skipping {test}: no go on PATH");
            return None;
        };
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let module = root.join("module");
        write_probe_module(&module, packages, cgo);
        Some(Self {
            shims: shim_dir(&root),
            tools: tool_dir(&root.join("tools")),
            _dir: dir,
            root,
            go,
            module,
        })
    }

    fn cache(&self) -> PathBuf {
        self.root.join("cache")
    }

    /// `program` with go's hermetic environment, the shim directory on
    /// `PATH` and the real go named, in the module.
    fn command(&self, program: &Path) -> Command {
        let mut command = go_command(program, &self.cache(), &self.root);
        command
            .current_dir(&self.module)
            .env("PATH", path_of(&[&self.shims, &self.tools]))
            .env("KACHE_REAL_GO", &self.go)
            .env("CGO_ENABLED", "0")
            .env("GOBIN", self.root.join("bin"));
        command
    }

    /// go through the shim.
    fn shim_go(&self, args: &[&str]) -> Command {
        let mut command = self.command(&self.shims.join("go"));
        command.args(args);
        command
    }

    /// go itself: no shim, no `-toolexec`.
    fn plain_go(&self, args: &[&str]) -> Command {
        let mut command = self.command(&self.go);
        command.env("PATH", &self.tools).args(args);
        command
    }

    fn tool_dir(&self) -> String {
        let output = self.plain_go(&["env", "GOTOOLDIR"]).output().unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        String::from_utf8_lossy(&output.stdout).trim().to_owned()
    }

    /// Edit package 1 so that go has to compile it (and what imports it)
    /// again, whatever an earlier test left in the shared build cache.
    fn edit_first_package(&self) {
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

fn assert_ok(output: &Output) {
    assert!(
        output.status.success(),
        "{:?}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        stderr(output)
    );
}

/// The status of `child` once it ends, killing it after `bound`.
fn finish_within(mut child: std::process::Child, bound: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + bound;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("still running after {bound:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_shim_build_is_a_no_op_the_second_time() {
    let Some(project) = GoProject::new("a_shim_build_is_a_no_op_the_second_time", 2, false) else {
        return;
    };
    let out = project.module.join("out");
    let out = out.to_str().unwrap();
    // The first build is plain go's: if the injected -toolexec value reached go's
    // cache keys, the build through the shim would not be a no-op.
    assert_ok(
        &project
            .plain_go(&["build", "-o", out, "."])
            .output()
            .unwrap(),
    );
    let second = project
        .shim_go(&["build", "-x", "-o", out, "."])
        .output()
        .unwrap();
    assert_ok(&second);
    let tool_dir = project.tool_dir();
    let text = stderr(&second);
    assert!(
        !text.lines().any(|line| line.contains(&tool_dir)),
        "the second build ran a tool:\n{text}"
    );
}

#[test]
fn a_repeated_shim_go_test_prints_cached() {
    let Some(project) = GoProject::new("a_repeated_shim_go_test_prints_cached", 2, false) else {
        return;
    };
    assert_ok(&project.shim_go(&["test", "./..."]).output().unwrap());
    let again = project.shim_go(&["test", "./..."]).output().unwrap();
    assert_ok(&again);
    let stdout = String::from_utf8_lossy(&again.stdout);
    assert!(stdout.contains("(cached)"), "{stdout}");
}

/// `go test ./...` run, by `go_program`, by the script of a `kache test-runner`
/// that holds a test lease. Once the script has started, the test holds every
/// compile permit slot the lease does not: a compile that asked for a permit
/// of its own could not finish.
fn go_test_inside_a_runner_lease(project: &GoProject, go_program: &str) {
    project.edit_first_package();
    let script = write_script(
        &project.root.join("probe-0123456789abcdef"),
        r#"#!/bin/sh
: > "$PROBE_DIR/ready"
i=0
while [ ! -e "$PROBE_DIR/go" ] && [ "$i" -lt 3000 ]; do sleep 0.02; i=$((i + 1)); done
[ -e "$PROBE_DIR/go" ] || exit 3
cd "$MODULE" || exit 4
"$GO_PROGRAM" test -count=1 ./...
"#,
    );
    let log = fs::File::create(project.root.join("runner.log")).unwrap();
    let mut command = project.command(Path::new(env!("CARGO_BIN_EXE_kache")));
    command
        .current_dir(&project.root)
        .arg("test-runner")
        .arg(&script)
        .env("PROBE_DIR", &project.root)
        .env("MODULE", &project.module)
        .env("GO_PROGRAM", go_program)
        .stdout(Stdio::from(log.try_clone().unwrap()))
        .stderr(Stdio::from(log));
    let mut child = command.spawn().unwrap();
    wait_for_file(&project.root.join("ready"), &mut child);
    // The lease is held; take every other compile slot.
    let _held = lock_slots(&project.cache(), 0..pool());
    fs::write(project.root.join("go"), "").unwrap();
    let status = finish_within(child, NESTED_BOUND);
    let text = fs::read_to_string(project.root.join("runner.log")).unwrap();
    assert!(status.success(), "{status:?}\n{text}");
    assert!(text.contains("ok  \t"), "{text}");
}

#[test]
fn go_test_inside_a_cargo_test_runner_lease() {
    let Some(project) = GoProject::new("go_test_inside_a_cargo_test_runner_lease", 3, false) else {
        return;
    };
    go_test_inside_a_runner_lease(&project, "go");
}

#[test]
fn kache_go_shim_by_absolute_path_inside_a_lease() {
    let Some(project) = GoProject::new("kache_go_shim_by_absolute_path_inside_a_lease", 3, false)
    else {
        return;
    };
    let shim = project.shims.join("go");
    go_test_inside_a_runner_lease(&project, shim.to_str().unwrap());
}

#[test]
fn a_kache_test_runner_inside_go_test() {
    let Some(project) = GoProject::new("a_kache_test_runner_inside_go_test", 1, false) else {
        return;
    };
    let probe = write_script(
        &project.root.join("probe-0123456789abcdef"),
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
    let output = project
        .shim_go(&["test", "-count=1", "."])
        .env("KACHE_BIN", env!("CARGO_BIN_EXE_kache"))
        .env("PROBE", &probe)
        .output()
        .unwrap();
    assert_ok(&output);
}

#[test]
fn cgo_with_a_kache_cc_shim_builds() {
    let Some(project) = GoProject::new("cgo_with_a_kache_cc_shim_builds", 1, true) else {
        return;
    };
    let path = std::env::var_os("PATH").unwrap_or_default();
    let Some(cc_dir) = std::env::split_paths(&path).find(|dir| dir.join("cc").is_file()) else {
        eprintln!("skipping cgo_with_a_kache_cc_shim_builds: no cc on PATH");
        return;
    };
    let farm = project.root.join("farm");
    fs::create_dir_all(&farm).unwrap();
    symlink(env!("CARGO_BIN_EXE_kache"), farm.join("cc")).unwrap();
    let out = project.module.join("out");
    let out = out.to_str().unwrap();
    for _ in 0..2 {
        let output = project
            .shim_go(&["build", "-o", out, "."])
            .env("CGO_ENABLED", "1")
            .env("CC", farm.join("cc"))
            .env("PATH", path_of(&[&project.shims, &project.tools, &cc_dir]))
            .output()
            .unwrap();
        assert_ok(&output);
    }
}

#[test]
fn a_project_goflags_in_env_is_kept() {
    let Some(project) = GoProject::new("a_project_goflags_in_env_is_kept", 1, false) else {
        return;
    };
    fs::write(
        project.module.join("tagged.go"),
        "//go:build kacheprobe_tag\n\npackage main\n\nfunc tagged() {}\n",
    )
    .unwrap();
    let main = project.module.join("main.go");
    let text = fs::read_to_string(&main).unwrap();
    fs::write(
        &main,
        text.replace("func main() {", "func main() {\n\ttagged()"),
    )
    .unwrap();
    project.edit_first_package();
    let out = project.module.join("out");
    let output = project
        .shim_go(&["build", "-x", "-o", out.to_str().unwrap(), "."])
        .env("GOFLAGS", "-tags=kacheprobe_tag")
        .output()
        .unwrap();
    assert_ok(&output);
    assert!(
        stderr(&output).contains(" toolexec --root="),
        "{}",
        stderr(&output)
    );
}

#[test]
fn queued_builds_are_silent_and_a_queued_go_test_notices_once() {
    const NOTICE: &str = "kache go: waited 10s for ";
    let Some(project) = GoProject::new(
        "queued_builds_are_silent_and_a_queued_go_test_notices_once",
        2,
        false,
    ) else {
        return;
    };
    project.edit_first_package();
    let held = lock_slots(&project.cache(), 0..pool());
    let spawn = |args: &[&str]| {
        project
            .shim_go(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let out = project.module.join("out");
    let mut commands = [
        ("build", spawn(&["build", "-o", out.to_str().unwrap(), "."])),
        ("install", spawn(&["install", "."])),
        ("vet", spawn(&["vet", "./..."])),
        ("run", spawn(&["run", "."])),
        ("test", spawn(&["test", "./..."])),
    ];
    // Release the slots only once the queued go test has said it is waiting.
    let test_stderr = commands[4].1.stderr.take().unwrap();
    let (lines_tx, lines_rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in std::io::BufReader::new(test_stderr)
            .lines()
            .map_while(Result::ok)
        {
            let _ = lines_tx.send(line);
        }
    });
    let mut test_lines = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let line = lines_rx
            .recv_timeout(remaining)
            .unwrap_or_else(|_| panic!("no notice within 60 s; go test printed {test_lines:?}"));
        let is_notice = line.starts_with(NOTICE);
        test_lines.push(line);
        if is_notice {
            break;
        }
    }
    // And only once every command queues: the test lease and a step of each build.
    let queue = project.cache().join("scheduler/queue");
    let queued = || fs::read_dir(&queue).map_or(0, Iterator::count);
    while queued() < commands.len() {
        assert!(
            Instant::now() < deadline,
            "only {} requests queued within 60 s",
            queued()
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(held);
    for (name, child) in commands {
        let output = child.wait_with_output().unwrap();
        assert_ok(&output);
        if name != "test" {
            let text = stderr(&output);
            assert!(
                !text.lines().any(|line| line.contains("kache")),
                "go {name} printed:\n{text}"
            );
        }
    }
    reader.join().unwrap();
    test_lines.extend(lines_rx.try_iter());
    let notices = test_lines
        .iter()
        .filter(|line| line.starts_with(NOTICE))
        .count();
    assert_eq!(notices, 1, "{test_lines:?}");
    // The builds queued: steps that waited logged their events.
    let events = fs::read_to_string(project.cache().join("events.jsonl")).unwrap_or_default();
    assert!(
        events
            .lines()
            .any(|line| line.contains("Go toolchain step: scheduled only")),
        "no Go step event in {:?}:\n{events}",
        project.cache()
    );
}
