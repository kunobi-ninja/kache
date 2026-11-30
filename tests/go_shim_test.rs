//! End-to-end coverage for the opt-in `go` shim: kache invoked through a link
//! named `go` runs a fake go that logs what it was given. Unix-only: the fake
//! tools are shell scripts.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

// Only the env plumbing and the Go helpers are shared; the bootstrap helpers in
// `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::go::strip_ambient_kache_env;
use common::hermetic_command;

/// A fake go: `version` prints a version line, anything else is logged one
/// argument per line, then the shim depth and the test lease it saw.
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

/// One scenario's directories and the fake go on a `PATH` of its own. The
/// fake scripts need no external command, so no system directory is on it.
struct Fixture {
    _root: tempfile::TempDir,
    root: PathBuf,
    shims: PathBuf,
    log: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        fake_go(&root.join("fake"));
        let shims = shim_dir(&root);
        let log = root.join("go.log");
        Self {
            _root: dir,
            root,
            shims,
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
                std::env::join_paths([&self.shims, &self.root.join("fake")]).unwrap(),
            )
            .env("FAKE_GO_LOG", &self.log)
            .env("GOENV", "off")
            .env_remove("GOFLAGS")
            .env_remove("KACHE_REAL_GO")
            .env_remove("FAKE_GO_EXIT");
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
