//! End-to-end coverage of `kache init` and `kache doctor` for optional driver
//! shims, once for every one of them.
//!
//! The real tools are fakes from the fixture list in `common`, on a `PATH` the
//! test chooses. Unix-only: the fakes are shell scripts and shims are links.

#![cfg(unix)]

use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

// Only the env plumbing, the fixtures, the init helpers and the process
// helpers are shared; this file drives the built binary, so the bootstrap
// helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::process::{run, stderr, stdout, succeed};
use common::{
    DaemonGuard, OptionalShimFixture, init_command, init_command_as, init_path,
    optional_shim_fixtures,
};

fn kache_binary() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_kache"))
}

/// One optional shim, with its fake tool in a directory of its own and a home
/// for `kache init`.
struct Case {
    shim: OptionalShimFixture,
    _daemon: DaemonGuard,
    _dir: tempfile::TempDir,
    root: PathBuf,
    /// The directory of the fake tool.
    fake: PathBuf,
    /// An empty directory.
    empty: PathBuf,
}

impl Case {
    fn new(shim: OptionalShimFixture) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(dir.path()).unwrap();
        let (fake, empty) = (root.join("fake"), root.join("empty"));
        (shim.fake_tool)(&fake);
        fs::create_dir(&empty).unwrap();
        Self {
            shim,
            _daemon: DaemonGuard::new(kache_binary(), root.join("cache")),
            _dir: dir,
            root,
            fake,
            empty,
        }
    }

    /// A PATH with the fake tool and the tools init checks.
    fn with_tool(&self) -> OsString {
        init_path(Some(&self.fake), None)
    }

    /// `kache init --shims <farm>` plus `flags`. It must succeed. Returns its
    /// stdout.
    fn init_shims(&self, path: &OsStr, farm: &Path, flags: &[&str]) -> String {
        self.init_shims_as(kache_binary(), path, farm, flags)
    }

    /// [`Self::init_shims`], run through `program`.
    fn init_shims_as(&self, program: &Path, path: &OsStr, farm: &Path, flags: &[&str]) -> String {
        let mut command = init_command_as(program, &self.root, path);
        command
            .env("MISE_INSTALLS_DIR", self.installs())
            .args(["init", "--shims"])
            .arg(farm)
            .args(flags);
        stdout(&succeed(command))
    }

    /// `kache init --yes --no-service` plus `flags`. It must succeed. Returns
    /// its stdout. Stdin is not a terminal.
    fn init_yes(&self, path: &OsStr, flags: &[&str]) -> String {
        self.init_yes_as(kache_binary(), path, flags)
    }

    /// [`Self::init_yes`], run through `program`.
    fn init_yes_as(&self, program: &Path, path: &OsStr, flags: &[&str]) -> String {
        let mut command = init_command_as(program, &self.root, path);
        command.env("MISE_INSTALLS_DIR", self.installs());
        yes(command, flags)
    }

    /// The shim's link in the directory `kache init` sets up.
    fn home_link(&self) -> PathBuf {
        self.root
            .join("home/.local/lib/kache/shims")
            .join(self.shim.name)
    }

    /// The version directories of a manager that installed kache.
    fn installs(&self) -> PathBuf {
        self.root.join("mise/installs")
    }

    /// An older kache in a version directory, with the engine it runs beside
    /// it. Init refreshes links into a version directory.
    fn older_kache(&self) -> PathBuf {
        let old = self.installs().join("kache/1.0.0/bin/kache");
        fs::create_dir_all(old.parent().unwrap()).unwrap();
        for (from, to) in [
            (kache_binary(), old.clone()),
            (
                Path::new(env!("CARGO_BIN_EXE_kache-engine")),
                old.with_file_name("kache-engine"),
            ),
        ] {
            if fs::hard_link(from, &to).is_err() {
                common::process::copy_binary(from, &to);
            }
        }
        old
    }

    fn linked_line(&self) -> String {
        format!("  ✓ {}: linked", self.shim.offer_title)
    }

    fn not_linked_line(&self) -> String {
        format!(
            "  • {}: not linked (pass --with {} to link it)",
            self.shim.offer_title, self.shim.name
        )
    }

    fn skipped_line(&self) -> String {
        format!(
            "  • {}: skipped (no {} on PATH)",
            self.shim.offer_title, self.shim.name
        )
    }
}

/// A fresh case for every optional shim.
fn cases() -> impl Iterator<Item = Case> {
    optional_shim_fixtures().into_iter().map(Case::new)
}

/// Run a prepared `command` as `init --yes --no-service` plus `flags`.
fn yes(mut command: Command, flags: &[&str]) -> String {
    command.args(["init", "--yes", "--no-service"]).args(flags);
    stdout(&succeed(command))
}

/// Whether `text` presents the offer of the shim titled `title`: the line that
/// says what the shim does.
fn presents_offer(text: &str, title: &str) -> bool {
    let pitch = format!("  {title}: ");
    text.lines().any(|line| line.starts_with(&pitch))
}

fn has_line(text: &str, line: &str) -> bool {
    text.lines().any(|candidate| candidate == line)
}

fn exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn is_kache_link(path: &Path) -> bool {
    fs::canonicalize(path).is_ok_and(|real| real == fs::canonicalize(kache_binary()).unwrap())
}

#[test]
fn every_optional_driver_has_a_fixture() {
    let registered: Vec<_> = kache_shims::toolchain::drivers()
        .filter(|driver| driver.optional)
        .map(|driver| driver.name)
        .collect();
    let covered: Vec<_> = optional_shim_fixtures()
        .iter()
        .map(|fixture| fixture.name)
        .collect();
    assert!(!registered.is_empty(), "no optional driver is registered");
    assert_eq!(
        covered, registered,
        "optional_shim_fixtures in tests/common/mod.rs lists every optional driver"
    );
}

#[test]
fn init_shims_links_an_optional_shim_only_when_asked_and_its_tool_is_on_path() {
    for case in cases() {
        let name = case.shim.name;
        let path = case.fake.as_os_str();

        let with = case.root.join("with");
        let text = case.init_shims(path, &with, &["--with", name]);
        assert!(is_kache_link(&with.join(name)), "{text}");

        let without = case.root.join("without");
        case.init_shims(path, &without, &[]);
        assert!(without.join("cc").exists());
        assert!(!exists(&without.join(name)));

        let no_tool = case.root.join("no-tool");
        let text = case.init_shims(case.empty.as_os_str(), &no_tool, &["--with", name]);
        assert!(!exists(&no_tool.join(name)));
        assert!(has_line(&text, &case.skipped_line()), "{text}");
    }
}

#[test]
fn canonical_only_still_links_an_optional_shim_when_asked() {
    for case in cases() {
        let farm = case.root.join("farm");
        let flags = ["--canonical-only", "--with", case.shim.name];
        case.init_shims(case.fake.as_os_str(), &farm, &flags);
        assert!(is_kache_link(&farm.join(case.shim.name)));
    }
}

#[test]
fn an_entry_of_the_name_is_left_in_place_and_not_called_linked() {
    for case in cases() {
        let name = case.shim.name;
        let farm = case.root.join("farm");
        let entry = (case.shim.fake_tool)(&farm);
        let before = fs::read_to_string(&entry).unwrap();
        let text = case.init_shims(case.fake.as_os_str(), &farm, &["--with", name]);
        let skipped = format!("Skipped 1 existing entry: {name} (use --force to replace)");
        assert!(text.contains(&skipped), "{text}");
        assert!(!text.contains(&case.linked_line()), "{text}");
        assert!(!fs::symlink_metadata(&entry).unwrap().is_symlink());
        assert_eq!(fs::read_to_string(&entry).unwrap(), before);
    }
}

#[test]
fn a_rerun_keeps_an_optional_shim_and_prunes_it_once_its_tool_is_gone() {
    for case in cases() {
        let farm = case.root.join("farm");
        let link = farm.join(case.shim.name);
        let with_tool = case.fake.as_os_str();
        case.init_shims(with_tool, &farm, &["--with", case.shim.name]);
        assert!(is_kache_link(&link));
        case.init_shims(with_tool, &farm, &[]);
        assert!(is_kache_link(&link), "a rerun keeps the shim");
        case.init_shims(case.empty.as_os_str(), &farm, &[]);
        assert!(!exists(&link), "no real tool is left on PATH");
    }
}

#[test]
fn a_check_preview_offers_an_optional_shim_only_when_asked() {
    for case in cases() {
        let title = case.shim.offer_title;
        let path = case.with_tool();
        let check = |flags: &[&str]| {
            let mut command = init_command(&case.root, &path);
            command
                .args(["init", "--check", "--no-service"])
                .args(flags);
            stdout(&succeed(command))
        };
        let would = format!("    Would link the {title}.");
        let flag = format!("--with {}", case.shim.name);

        let asked = check(&["--with", case.shim.name]);
        let install = asked.find("compiler links and save the shell setup");
        let link = asked.find(&would);
        assert!(install.is_some() && install < link, "{asked}");
        assert!(presents_offer(&asked, title), "{asked}");
        assert!(!asked.contains("not linked"), "{asked}");
        assert!(asked.contains(&format!("{flag} to apply")), "{asked}");

        let plain = check(&[]);
        assert!(!plain.contains(&would), "{plain}");
        assert!(!presents_offer(&plain, title), "{plain}");
        assert!(!plain.contains(&flag), "{plain}");
        assert!(!exists(&case.home_link()));
    }
}

#[test]
fn init_links_a_named_optional_shim_and_a_rerun_keeps_it() {
    for case in cases() {
        let path = case.with_tool();
        for flags in [&["--with", case.shim.name][..], &[]] {
            let text = case.init_yes(&path, flags);
            assert!(has_line(&text, &case.linked_line()), "{text}");
            assert!(!text.contains("not linked"), "{text}");
            assert!(is_kache_link(&case.home_link()));
        }
    }
}

#[test]
fn init_offers_an_unnamed_optional_shim_but_never_links_it() {
    for case in cases() {
        let path = case.with_tool();
        let text = case.init_yes(&path, &[]);
        assert!(has_line(&text, &case.not_linked_line()), "{text}");
        assert!(!exists(&case.home_link()));
        // Without --yes and with no terminal on stdin, init asks nothing.
        // A prompt for the shim would take the one answer, `y`, and link it.
        let mut child = init_command(&case.root, &path)
            .args(["init", "--no-service"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"y\n").unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{}", stderr(&output));
        let piped = stdout(&output);
        let question = format!("Link the {}", case.shim.offer_title);
        assert!(!piped.contains(&question), "{piped}");
        assert!(!presents_offer(&piped, case.shim.offer_title), "{piped}");
        assert!(has_line(&piped, &case.not_linked_line()), "{piped}");
        assert!(!exists(&case.home_link()));
    }
}

#[test]
fn init_mentions_an_optional_shim_without_its_tool_only_when_asked() {
    for case in cases() {
        let path = init_path(None, Some(case.shim.name));
        let plain = case.init_yes(&path, &[]);
        assert!(!plain.contains(case.shim.offer_title), "{plain}");
        let asked = case.init_yes(&path, &["--with", case.shim.name]);
        assert!(has_line(&asked, &case.skipped_line()), "{asked}");
        assert!(!exists(&case.home_link()));
    }
}

#[test]
fn a_rerun_points_a_linked_optional_shim_at_a_new_kache() {
    for case in cases() {
        let old = case.older_kache();
        let path = case.with_tool();
        case.init_yes_as(&old, &path, &["--with", case.shim.name]);
        assert_eq!(fs::read_link(case.home_link()).unwrap(), old);
        let rerun = case.init_yes(&path, &[]);
        assert!(has_line(&rerun, &case.linked_line()), "{rerun}");
        assert_eq!(fs::read_link(case.home_link()).unwrap(), kache_binary());
    }
}

#[test]
fn a_shims_rerun_points_a_linked_optional_shim_at_a_new_kache() {
    for case in cases() {
        let old = case.older_kache();
        let path = case.fake.as_os_str();
        let farm = case.root.join("farm");
        let link = farm.join(case.shim.name);
        let named = ["--with", case.shim.name];
        case.init_shims_as(&old, path, &farm, &named);
        assert_eq!(fs::read_link(&link).unwrap(), old);
        case.init_shims(path, &farm, &[]);
        assert_eq!(fs::read_link(&link).unwrap(), kache_binary());
    }
}

#[test]
fn an_optional_shim_without_a_shell_setup_points_to_init_shims() {
    for case in cases() {
        let path = case.with_tool();
        let init = |flags: &[&str]| {
            let mut command = init_command(&case.root, &path);
            command.env("SHELL", "/bin/tcsh");
            yes(command, flags)
        };
        let hint = format!(
            "    To link the {}, use kache init --shims --with {}.",
            case.shim.offer_title, case.shim.name
        );
        let asked = init(&["--with", case.shim.name]);
        assert!(asked.contains("shell not supported"), "{asked}");
        assert!(has_line(&asked, &hint), "{asked}");
        assert!(!init(&[]).contains(&hint));
    }
}

#[test]
fn an_unknown_with_name_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<_> = optional_shim_fixtures()
        .iter()
        .map(|fixture| fixture.name)
        .collect();
    let expected = format!(
        "unknown optional shim `no-such-shim`; available: {}",
        names.join(", ")
    );
    let farm = dir.path().join("farm");
    let mut shims = init_command(dir.path(), &init_path(None, None));
    shims.args(["init", "--shims"]).arg(&farm);
    let mut plain = init_command(dir.path(), &init_path(None, None));
    plain.args(["init", "--yes", "--no-service"]);
    for mut command in [shims, plain] {
        command.args(["--with", "no-such-shim"]);
        let output = run(command);
        assert!(!output.status.success(), "{output:?}");
        assert!(stderr(&output).contains(&expected), "{}", stderr(&output));
    }
    assert!(!farm.exists());
    assert!(!dir.path().join("home/.local/lib/kache/shims").exists());
}

#[test]
fn doctor_reports_an_unlinked_optional_shim_as_not_installed() {
    for case in cases() {
        let mut command = init_command(&case.root, case.fake.as_os_str());
        command.args(["--json", "doctor"]);
        let output = succeed(command);
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let rows: Vec<_> = report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|check| check["label"] == case.shim.doctor_label)
            .collect();
        assert_eq!(rows.len(), 1, "{report}");
        assert_eq!(rows[0]["pass"], true, "{}", rows[0]);
        assert_eq!(rows[0]["detail"], "not installed", "{}", rows[0]);
    }
}
