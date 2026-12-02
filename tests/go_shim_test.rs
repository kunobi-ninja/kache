//! End-to-end coverage of the opt-in `go` shim: kache invoked through a link
//! named `go` runs a fake go that logs what it was given, or the real go where
//! a test needs one. The tests with a real go skip on a machine without it.
//! Unix-only: the fake tools are shell scripts.

#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::Duration;

// Only the env plumbing and the Go, process and scheduler helpers are shared;
// this file drives the Cargo-built binary, so the bootstrap helpers in
// `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::go::{GoProject, fake_go, go_tool_dir, path_of, shim_dir, sleep_dir};
#[cfg(target_os = "macos")]
use common::process::{build_dyld_probe, hardened_kache};
use common::process::{finish, run, spawn, stderr, succeed, wait_for_file, wait_until};
use common::scheduler::{
    has_test_slots, held_permits, lock_slots, pool, test_slots, wait_until_queued,
};
use common::{hermetic_command, strip_ambient_kache_env};

/// One scenario's directories and the fake go on a `PATH` of its own. The
/// fake scripts use no external command but `sleep`, so no system directory is
/// on it.
struct Fixture {
    _dir: tempfile::TempDir,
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
        Self {
            shims: shim_dir(&root, Path::new(env!("CARGO_BIN_EXE_kache"))),
            tools: sleep_dir(&root),
            log: root.join("go.log"),
            _dir: dir,
            root,
        }
    }

    fn cache(&self) -> PathBuf {
        self.root.join("cache")
    }

    fn release(&self) -> PathBuf {
        self.root.join("release")
    }

    /// The shim at `program`, run with `args`. Memory pressure is off: on a
    /// machine short of memory it would hold back slots these tests count.
    fn command_as(&self, program: &Path, args: &[&str]) -> Command {
        let cache = self.cache();
        let mut command =
            hermetic_command(program, &cache, Some(&cache.join("missing-kache.toml")));
        strip_ambient_kache_env(&mut command);
        command
            .current_dir(&self.root)
            .args(args)
            .env(
                "PATH",
                path_of(&[&self.shims, &self.root.join("fake"), &self.tools]),
            )
            .env("FAKE_GO_LOG", &self.log)
            .env("GOENV", "off")
            .env("KACHE_SCHEDULER_MEMORY_PRESSURE", "0")
            .env_remove("GOFLAGS")
            .env_remove("KACHE_REAL_GO")
            .env_remove("FAKE_GO_EXIT")
            .env_remove("FAKE_GO_RELEASE");
        command
    }

    fn command(&self, args: &[&str]) -> Command {
        self.command_as(&self.shims.join("go"), args)
    }

    /// Run the shim with `args`. It must succeed.
    fn run(&self, args: &[&str]) -> Vec<String> {
        succeed(self.command(args));
        self.logged()
    }

    /// Start the shim with a go that waits for `release`, and wait until kache
    /// has named the lease's holder, which it does after it handles signals.
    fn spawn_holding(&self, args: &[&str]) -> Child {
        let mut command = self.command(args);
        command.env("FAKE_GO_RELEASE", self.release());
        let mut child = spawn(command);
        wait_for_file(&self.root.join("release.ready"), &mut child);
        let holders = self.cache().join("scheduler/test-holders");
        wait_until(&mut child, "the lease names its holder", || {
            fs::read_dir(&holders).is_ok_and(|mut entries| entries.next().is_some())
        });
        child
    }

    /// Let the waiting go exit. The shim must succeed.
    fn release_and_finish(&self, child: Child) {
        fs::write(self.release(), "").unwrap();
        let output = finish(child, Duration::from_secs(30));
        assert!(output.status.success(), "{}", stderr(&output));
    }

    /// What the fake go logged since the last call.
    fn logged(&self) -> Vec<String> {
        let text = fs::read_to_string(&self.log).unwrap();
        fs::remove_file(&self.log).unwrap();
        text.lines().map(str::to_owned).collect()
    }
}

/// Go's quoted splitting of a flag value, as far as the shim uses it.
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

/// The go ran with the step hook injected and neither a lease nor a `-p`.
fn assert_unleased(logged: &[String], what: &str) {
    assert!(
        logged.contains(&"lease=unset".to_owned()),
        "{what}: {logged:?}"
    );
    assert!(
        !logged.iter().any(|line| line.starts_with("-p=")),
        "{what}: {logged:?}"
    );
    assert!(logged[1].starts_with("-toolexec="), "{what}: {logged:?}");
}

#[test]
fn go_build_gets_toolexec_after_a_leading_chdir() {
    let fixture = Fixture::new();
    let logged = fixture.run(&["build", "-C", "sub", "./..."]);
    assert_eq!(&logged[..3], ["build", "-C", "sub"]);
    let value = logged[3]
        .strip_prefix("-toolexec=")
        .expect("a toolexec line");
    let parts = quoted_split(value);
    assert!(parts[0].ends_with("kache"), "{parts:?}");
    assert_eq!(
        parts[1..],
        [
            "go-toolexec".to_owned(),
            format!("--root={}", fixture.root.display())
        ]
    );
    assert_eq!(logged[4..], ["./...", "depth=1", "lease=unset"]);
}

#[test]
fn go_test_runs_under_a_lease_with_p_from_the_slots_held() {
    if !has_test_slots("go_test_runs_under_a_lease_with_p_from_the_slots_held") {
        return;
    }
    let fixture = Fixture::new();
    let logged = fixture.run(&["test", "./..."]);
    let slots = test_slots();
    let held = slots.min(1 + slots / 2);
    assert_eq!(logged[0], "test");
    assert_eq!(logged[1], format!("-p={held}"), "{logged:?}");
    assert!(logged[2].starts_with("-toolexec="), "{logged:?}");
    assert_eq!(logged[3], "./...");
    assert_eq!(logged[4], "depth=1");
    let lease = logged[5].strip_prefix("lease=").unwrap();
    assert!(
        Path::new(lease).starts_with(fixture.cache().join("scheduler/tests")),
        "{logged:?}"
    );
}

#[test]
fn go_test_keeps_its_whole_lease_until_it_exits() {
    if !has_test_slots("go_test_keeps_its_whole_lease_until_it_exits") {
        return;
    }
    let fixture = Fixture::new();
    let slots = test_slots();
    let child = fixture.spawn_holding(&["test", "./..."]);
    let held = held_permits(&fixture.cache(), 0..pool());
    fixture.release_and_finish(child);
    assert_eq!(held, slots.min(1 + slots / 2) as usize);
    assert_eq!(held_permits(&fixture.cache(), 0..pool()), 0);
}

#[test]
fn a_user_p_is_kept_and_gets_a_fixed_lease() {
    if !has_test_slots("a_user_p_is_kept_and_gets_a_fixed_lease") {
        return;
    }
    let fixture = Fixture::new();
    let child = fixture.spawn_holding(&["test", "-p=2", "./..."]);
    let held = held_permits(&fixture.cache(), 0..pool());
    fixture.release_and_finish(child);
    assert_eq!(held, test_slots().min(2) as usize);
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
    let mut command = fixture.command(&["test", "./..."]);
    command.env("GOFLAGS", "-p=3");
    succeed(command);
    let logged = fixture.logged();
    assert!(
        !logged.iter().any(|line| line.starts_with("-p=")),
        "{logged:?}"
    );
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
        assert_unleased(&fixture.run(&args), &args.join(" "));
    }
}

#[test]
fn go_test_under_a_covering_lease_takes_no_lease_or_p() {
    if !has_test_slots("go_test_under_a_covering_lease_takes_no_lease_or_p") {
        return;
    }
    let fixture = Fixture::new();
    let tests = fixture.cache().join("scheduler/tests");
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
    // A real lease holds the slot of its marker too. A second lease would take
    // the other slots.
    let _slot = lock_slots(&fixture.cache(), pool() - 1..pool());
    let mut command = fixture.command(&["test", "./..."]);
    command.env("KACHE_TEST_LEASE", &marker);
    succeed(command);
    let logged = fixture.logged();
    assert!(
        logged.contains(&format!("lease={}", marker.display())),
        "{logged:?}"
    );
    assert!(
        !logged.iter().any(|line| line.starts_with("-p=")),
        "{logged:?}"
    );
}

#[test]
fn a_term_reaches_a_leased_go_test() {
    if !has_test_slots("a_term_reaches_a_leased_go_test") {
        return;
    }
    let fixture = Fixture::new();
    let child = fixture.spawn_holding(&["test", "./..."]);
    // SAFETY: signals the shim process only.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let output = finish(child, Duration::from_secs(30));
    assert!(
        fixture.root.join("release.term").exists(),
        "go never saw the TERM"
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
}

#[test]
fn a_disabled_scheduler_or_kache_runs_go_test_unleased() {
    let fixture = Fixture::new();
    for (name, value) in [("KACHE_SCHEDULER", "0"), ("KACHE_DISABLED", "1")] {
        let mut command = fixture.command(&["test", "./..."]);
        command.env(name, value);
        succeed(command);
        assert_unleased(&fixture.logged(), name);
    }
}

#[test]
fn a_config_error_runs_go_test_unleased() {
    let fixture = Fixture::new();
    // Valid TOML that configuration loading rejects.
    let config = fixture.root.join("bad.toml");
    fs::write(&config, "[cache]\nbuild_script_image = \"x\"\n").unwrap();
    let mut command = fixture.command(&["test", "./..."]);
    command.env("KACHE_CONFIG", &config);
    succeed(command);
    assert_unleased(&fixture.logged(), "a config error");
}

#[test]
fn go_list_passes_through_untouched() {
    let fixture = Fixture::new();
    assert_eq!(
        fixture.run(&["list", "-export", "./..."]),
        ["list", "-export", "./...", "depth=1", "lease=unset"]
    );
}

#[test]
fn a_user_toolexec_in_goflags_or_the_env_file_is_kept() {
    let fixture = Fixture::new();
    let mut command = fixture.command(&["build"]);
    command.env("GOFLAGS", "-toolexec=mine");
    succeed(command);
    assert_eq!(fixture.logged(), ["build", "depth=1", "lease=unset"]);

    let env_file = fixture.root.join("go.env");
    fs::write(&env_file, "GOFLAGS=-toolexec=mine\n").unwrap();
    let mut command = fixture.command(&["build"]);
    command.env("GOENV", &env_file).env("GOFLAGS", "");
    succeed(command);
    assert_eq!(fixture.logged(), ["build", "depth=1", "lease=unset"]);
}

#[test]
fn a_root_with_both_quotes_runs_go_without_toolexec_and_says_why() {
    let fixture = Fixture::new();
    let odd = fixture.root.join("a'b\"c");
    fs::create_dir_all(&odd).unwrap();
    for subcommand in ["build", "test"] {
        let mut command = fixture.command(&[subcommand]);
        command.current_dir(&odd);
        let output = succeed(command);
        assert!(
            stderr(&output).contains(
                "kache go: the kache path or the working directory contains both quote characters; \
                 running go without -toolexec, so its build steps are not scheduled"
            ),
            "{subcommand}: {}",
            stderr(&output)
        );
        let logged = fixture.logged();
        assert!(
            logged.iter().all(|line| !line.starts_with("-toolexec=")),
            "{logged:?}"
        );
        assert_eq!(logged[0], subcommand);
    }
}

#[test]
fn the_exit_code_passes_through_and_a_go_that_cannot_run_is_named() {
    let fixture = Fixture::new();
    let broken = fixture.root.join("broken-go");
    fs::write(&broken, "").unwrap();
    for subcommand in ["build", "test"] {
        let mut command = fixture.command(&[subcommand]);
        command.env("FAKE_GO_EXIT", "3");
        assert_eq!(run(command).status.code(), Some(3), "{subcommand}");

        let mut command = fixture.command(&[subcommand]);
        command.env("KACHE_REAL_GO", &broken);
        let output = run(command);
        let text = stderr(&output);
        assert_eq!(output.status.code(), Some(1), "{subcommand}: {text}");
        let expected = format!("kache go: cannot run {}", broken.display());
        assert!(text.contains(&expected), "{subcommand}: {text}");
    }
}

/// The released binaries run with the hardened runtime, and dyld removes every
/// `DYLD_*` variable from their environment. A go, and the tests it runs, must
/// still see them, through the plain run and the leased one.
#[cfg(target_os = "macos")]
#[test]
fn a_hardened_go_shim_passes_the_dyld_variables_on() {
    let fixture = Fixture::new();
    let hardened = fixture.root.join("hardened");
    let client = hardened_kache(Path::new(env!("CARGO_BIN_EXE_kache")), &hardened);
    let shim = shim_dir(&hardened, &client).join("go");
    let probe = fixture.root.join("probe-go");
    build_dyld_probe(&probe);
    for subcommand in ["list", "test"] {
        let mut command = fixture.command_as(&shim, &[subcommand]);
        command
            .env("KACHE_REAL_GO", &probe)
            .env("DYLD_LIBRARY_PATH", "/kache-go");
        let output = succeed(command);
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "/kache-go\n",
            "{subcommand}"
        );
    }
}

// Real go, through the shim. Each test skips on a machine without go.

#[test]
fn a_shim_build_is_a_no_op_the_second_time() {
    let Some(project) = GoProject::new("a_shim_build_is_a_no_op_the_second_time", 2, false) else {
        return;
    };
    let out = project.module.join("out");
    let out = out.to_str().unwrap();
    // The first build is plain go's: if the injected -toolexec value reached go's
    // cache keys, the build through the shim would not be a no-op.
    succeed(project.plain_go(&["build", "-o", out, "."]));
    let second = succeed(project.shim_go(&["build", "-x", "-o", out, "."]));
    let tools = go_tool_dir(&project.go, &project.root);
    let text = stderr(&second);
    assert!(
        !text
            .lines()
            .any(|line| line.contains(tools.to_str().unwrap())),
        "the second build ran a tool:\n{text}"
    );
}

#[test]
fn a_repeated_shim_go_test_prints_cached() {
    let Some(project) = GoProject::new("a_repeated_shim_go_test_prints_cached", 2, false) else {
        return;
    };
    succeed(project.shim_go(&["test", "./..."]));
    let again = succeed(project.shim_go(&["test", "./..."]));
    let stdout = String::from_utf8_lossy(&again.stdout);
    assert!(stdout.contains("(cached)"), "{stdout}");
}

#[test]
fn a_project_goflags_in_env_is_kept() {
    let Some(project) = GoProject::new("a_project_goflags_in_env_is_kept", 1, false) else {
        return;
    };
    let out = project.module.join("out");
    let out = out.to_str().unwrap();
    // Fills a cold build cache first, so the -x output below stays small.
    succeed(project.plain_go(&["build", "-o", out, "."]));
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
    let mut command = project.shim_go(&["build", "-x", "-o", out, "."]);
    command.env("GOFLAGS", "-tags=kacheprobe_tag");
    let text = stderr(&succeed(command));
    assert!(text.contains(" go-toolexec --root="), "{text}");
}

#[test]
fn queued_builds_are_silent() {
    let Some(project) = GoProject::new("queued_builds_are_silent", 1, false) else {
        return;
    };
    let out = project.module.join("out");
    let out = out.to_str().unwrap();
    // With the standard library built, one step of each build queues first.
    succeed(project.plain_go(&["vet", "./..."]));
    succeed(project.plain_go(&["build", "-o", out, "."]));
    project.edit_first_package();
    let held = lock_slots(&project.cache(), 0..pool());
    let mut builds = Vec::new();
    for args in [
        vec!["build", "-o", out, "."],
        vec!["install", "."],
        vec!["run", "."],
        vec!["vet", "./..."],
    ] {
        let mut child = spawn(project.shim_go(&args));
        wait_until_queued(&project.cache(), builds.len() + 1, &mut child);
        builds.push((args[0], child));
    }
    drop(held);
    for (name, child) in builds {
        let output = finish(child, Duration::from_secs(60));
        let text = stderr(&output);
        assert!(output.status.success(), "go {name}: {text}");
        assert!(
            !text.lines().any(|line| line.contains("kache")),
            "go {name} printed:\n{text}"
        );
    }
    // The builds queued: steps that waited logged their events.
    let events = fs::read_to_string(project.cache().join("events.jsonl")).unwrap_or_default();
    assert!(
        events.contains("scheduled-only|Go step"),
        "no Go step event in {:?}:\n{events}",
        project.cache()
    );
}
