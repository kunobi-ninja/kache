//! End-to-end coverage for `kache toolexec`, the hidden launcher behind
//! `go -toolexec`.
//!
//! Fake tools laid out like Go's `pkg/tool/<os>_<arch>` directory stand in for
//! the compiler, assembler and linker; their waiting loops give up after a
//! minute, so a failed test leaves nothing running. The last tests drive the
//! real `go` and skip without one. Unix-only: the fake tools are shell scripts
//! and the signal checks are Unix signals.

#![cfg(unix)]

use std::fs;
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::time::{Duration, Instant};

// Only the env plumbing and the Go helpers are shared; this file drives the
// Cargo-built binary, so the bootstrap helpers in `common` stay unused here.
#[allow(dead_code)]
mod common;
use common::go::{
    go_command, go_on_path, lock_slots, pool, strip_ambient_kache_env, write_probe_module,
};
use common::hermetic_command;

const REASON: &str = "Go toolchain step: scheduled only; kache does not cache Go outputs";

/// Waits for `$D/go`, a minute at most.
const WAIT_FOR_GO: &str = "i=0
while [ ! -e \"$D/go\" ] && [ \"$i\" -lt 1200 ]; do sleep 0.05; i=$((i + 1)); done
[ -e \"$D/go\" ] || exit 3
";

fn kache_binary() -> &'static str {
    env!("CARGO_BIN_EXE_kache")
}

/// A scratch directory holding the fake tools, their cache and their marker
/// files; the tools see it as `$D`.
struct Fixture {
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn cache(&self) -> PathBuf {
        self.path().join("cache")
    }

    /// A fake tool `name` that runs `script` after a shebang line.
    fn tool(&self, name: &str, script: &str) -> PathBuf {
        fake_tool(self.path(), name, script)
    }

    /// A compile that signals `$D/ready` and waits for `$D/go`.
    fn holding_compile(&self) -> PathBuf {
        self.tool("compile", &format!("touch \"$D/ready\"\n{WAIT_FOR_GO}"))
    }

    fn toolexec(&self, tool: &Path, args: &[&str]) -> Command {
        toolexec(&self.cache(), tool, args)
    }

    fn events(&self) -> Vec<serde_json::Value> {
        fs::read_to_string(self.cache().join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    fn go(&self) {
        fs::write(self.path().join("go"), "").unwrap();
    }
}

/// Write `root/pkg/tool/linux_amd64/<name>`, executable.
fn fake_tool(root: &Path, name: &str, script: &str) -> PathBuf {
    let path = root.join("pkg/tool/linux_amd64").join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    kache_fs::testutil::write_executable(&path, format!("#!/bin/sh\n{script}"));
    path
}

/// `kache toolexec <tool> <args>` in its own process group, with every
/// variable the launcher reads cleared. The fixture directory is `$D`, the
/// cache's parent.
fn toolexec(cache: &Path, tool: &Path, args: &[&str]) -> Command {
    toolexec_in(cache, None, tool, args)
}

/// [`toolexec`] with `--root=<root>`, as the shim passes it.
fn toolexec_in(cache: &Path, root: Option<&Path>, tool: &Path, args: &[&str]) -> Command {
    toolexec_via(Path::new(kache_binary()), cache, root, tool, args)
}

/// [`toolexec_in`] through the frontend at `program`.
fn toolexec_via(
    program: &Path,
    cache: &Path,
    root: Option<&Path>,
    tool: &Path,
    args: &[&str],
) -> Command {
    let mut command = hermetic_command(program, cache, Some(&cache.join("missing-kache.toml")));
    strip_ambient_kache_env(&mut command);
    command.arg("toolexec");
    if let Some(root) = root {
        command.arg(format!("--root={}", root.display()));
    }
    command
        .arg(tool)
        .args(args)
        .env("D", cache.parent().unwrap())
        .env_remove("TOOLEXEC_IMPORTPATH")
        .process_group(0);
    command
}

fn spawn(mut command: Command) -> Child {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn kache toolexec")
}

fn kill_group(child: &Child, signal: libc::c_int) {
    // SAFETY: signals the process group the launcher leads.
    unsafe { libc::kill(-(child.id() as libc::pid_t), signal) };
}

fn collect(mut child: Child, status: ExitStatus) -> Output {
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    if let Some(mut pipe) = child.stdout.take() {
        pipe.read_to_end(&mut stdout).unwrap();
    }
    if let Some(mut pipe) = child.stderr.take() {
        pipe.read_to_end(&mut stderr).unwrap();
    }
    Output {
        status,
        stdout,
        stderr,
    }
}

/// Wait for `child`, killing its whole process group at `timeout`.
fn finish(mut child: Child, timeout: Duration) -> Output {
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            kill_group(&child, libc::SIGKILL);
            let _ = child.wait();
            let output = collect(child, ExitStatus::default());
            panic!(
                "still running after {timeout:?}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    collect(child, status)
}

fn run(command: Command) -> Output {
    finish(spawn(command), Duration::from_secs(60))
}

/// Wait until `ready()` holds, failing if `child` exits first or a minute
/// passes.
fn wait_until(child: &mut Child, what: &str, ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ready() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the launcher exited before {what}"
        );
        if Instant::now() >= deadline {
            kill_group(child, libc::SIGKILL);
            panic!("{what} never happened");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_for_file(path: &Path, child: &mut Child) {
    wait_until(child, &path.display().to_string(), || path.exists());
}

fn entries(dir: &Path) -> usize {
    fs::read_dir(dir).map_or(0, Iterator::count)
}

/// Wait until some request is queued behind the held slots.
fn wait_until_queued(cache: &Path, other: &mut Child) {
    let queue = cache.join("scheduler/queue");
    wait_until(other, "a request queued", || entries(&queue) > 0);
}

/// How many permit files in `range` another process holds.
fn held_permits(cache: &Path, range: std::ops::Range<u32>) -> usize {
    range
        .filter(|index| {
            let path = cache.join("scheduler/permits").join(index.to_string());
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .is_ok_and(|file| matches!(file.try_lock(), Err(fs::TryLockError::WouldBlock)))
        })
        .count()
}

fn assert_success(output: &Output) {
    assert_eq!(output.status.code(), Some(0), "{output:?}");
}

/// Run a compile that holds until told to go, and report how many permits it
/// held meanwhile.
fn permits_held_by_a_compile(fixture: &Fixture, configure: impl FnOnce(&mut Command)) -> usize {
    let tool = fixture.holding_compile();
    let mut command = fixture.toolexec(&tool, &["-o", "x"]);
    configure(&mut command);
    let mut child = spawn(command);
    wait_for_file(&fixture.path().join("ready"), &mut child);
    let held = held_permits(&fixture.cache(), 0..pool());
    fixture.go();
    assert_success(&finish(child, Duration::from_secs(30)));
    held
}

fn config_file(fixture: &Fixture, text: &str) -> PathBuf {
    let path = fixture.path().join("kache.toml");
    fs::write(&path, text).unwrap();
    path
}

#[test]
fn an_unknown_tool_runs_unchanged_with_its_exit_code() {
    let fixture = Fixture::new();
    let script = "printf '%s|' \"$@\"\nexit 7\n";
    let in_tool_dir = fixture.tool("cgo", script);
    let bare = fixture.path().join("link");
    kache_fs::testutil::write_executable(&bare, format!("#!/bin/sh\n{script}"));
    for tool in [in_tool_dir, bare] {
        let output = run(fixture.toolexec(&tool, &["a", "b c"]));
        assert_eq!(output.status.code(), Some(7), "{output:?}");
        assert_eq!(output.stdout, b"a|b c|", "{}", tool.display());
    }
}

#[test]
fn a_config_error_runs_a_paced_tool_unchanged() {
    let fixture = Fixture::new();
    // Valid TOML that configuration loading rejects, so the launcher fails open.
    let config = config_file(&fixture, "[cache]\nbuild_script_image = \"x\"\n");
    let held = permits_held_by_a_compile(&fixture, |command| {
        command.env("KACHE_CONFIG", config);
    });
    assert_eq!(held, 0);
}

#[test]
fn a_disabled_scheduler_runs_a_paced_tool_unchanged() {
    let fixture = Fixture::new();
    let config = config_file(&fixture, "[cache]\nscheduler = false\n");
    let held = permits_held_by_a_compile(&fixture, |command| {
        command.env("KACHE_CONFIG", config);
    });
    assert_eq!(held, 0);
}

#[test]
fn a_disabled_kache_runs_a_paced_tool_unchanged() {
    let fixture = Fixture::new();
    let held = permits_held_by_a_compile(&fixture, |command| {
        command.env("KACHE_DISABLED", "1");
    });
    assert_eq!(held, 0);
}

#[test]
fn a_paced_step_holds_a_permit_a_second_process_sees() {
    let fixture = Fixture::new();
    let held = permits_held_by_a_compile(&fixture, |_| {});
    assert_eq!(held, 1);
}

#[test]
fn parallel_steps_never_exceed_the_free_slots() {
    let fixture = Fixture::new();
    let _held = lock_slots(&fixture.cache(), 1..pool());
    let tool = fixture.tool(
        "compile",
        "mkdir \"$D/run.$$\"
ls -d \"$D\"/run.* | wc -l >> \"$D/seen\"
sleep 0.2
rmdir \"$D/run.$$\"
",
    );
    let children: Vec<Child> = (0..4)
        .map(|_| spawn(fixture.toolexec(&tool, &["-o", "x"])))
        .collect();
    for child in children {
        assert_success(&finish(child, Duration::from_secs(60)));
    }
    let seen = fs::read_to_string(fixture.path().join("seen")).unwrap();
    let counts: Vec<&str> = seen.lines().map(str::trim).collect();
    assert_eq!(counts, ["1"; 4], "{seen:?}");
}

#[test]
fn a_sigkilled_holder_frees_its_slot() {
    let fixture = Fixture::new();
    let _held = lock_slots(&fixture.cache(), 1..pool());
    let holder_tool = fixture.holding_compile();
    let mut holder = spawn(fixture.toolexec(&holder_tool, &["-o", "x"]));
    wait_for_file(&fixture.path().join("ready"), &mut holder);
    let waiting_tool = fixture.tool("asm", "touch \"$D/waiter-ran\"\n");
    let mut waiter = spawn(fixture.toolexec(&waiting_tool, &["-o", "x"]));
    wait_until_queued(&fixture.cache(), &mut waiter);
    assert!(!fixture.path().join("waiter-ran").exists());
    kill_group(&holder, libc::SIGKILL);
    let _ = holder.wait();
    assert_success(&finish(waiter, Duration::from_secs(10)));
    assert!(fixture.path().join("waiter-ran").exists());
}

#[test]
fn a_terminated_waiter_leaves_no_live_ticket() {
    let fixture = Fixture::new();
    let held = lock_slots(&fixture.cache(), 0..pool());
    let tool = fixture.tool("asm", "touch \"$D/ran\"\n");
    let mut waiter = spawn(fixture.toolexec(&tool, &["-o", "x"]));
    wait_until_queued(&fixture.cache(), &mut waiter);
    // SAFETY: signals the one launcher process.
    unsafe { libc::kill(waiter.id() as libc::pid_t, libc::SIGTERM) };
    let ended = finish(waiter, Duration::from_secs(10));
    assert!(!ended.status.success(), "{ended:?}");
    assert!(!fixture.path().join("ran").exists());
    drop(held);
    // A dead ticket must not hold the queue: the next step runs promptly.
    assert_success(&finish(
        spawn(fixture.toolexec(&tool, &["-o", "x"])),
        Duration::from_secs(5),
    ));
    // A killed waiter's files may stay for the next planner to clean, but its
    // lock is gone with it.
    let waiters = fixture.cache().join("scheduler/waiters");
    for entry in fs::read_dir(&waiters).into_iter().flatten() {
        let file = fs::File::open(entry.unwrap().path()).unwrap();
        assert!(file.try_lock_shared().is_ok(), "a live ticket is left");
    }
}

#[test]
fn a_waited_step_logs_one_event_named_by_its_import_path() {
    let fixture = Fixture::new();
    let held = lock_slots(&fixture.cache(), 0..pool());
    let tool = fixture.tool("compile", "exit 5\n");
    let waited = || {
        let mut command = toolexec_in(&fixture.cache(), Some(fixture.path()), &tool, &["-o", "x"]);
        command.env("TOOLEXEC_IMPORTPATH", "example.com/kacheprobe");
        command
    };
    let mut child = spawn(waited());
    wait_until_queued(&fixture.cache(), &mut child);
    drop(held);
    let output = finish(child, Duration::from_secs(30));
    assert_eq!(output.status.code(), Some(5), "{output:?}");
    let events = fixture.events();
    assert_eq!(events.len(), 1, "{events:#?}");
    assert_eq!(events[0]["crate_name"], "example.com/kacheprobe");
    assert_eq!(events[0]["root"], fixture.path().to_str().unwrap());
    assert_eq!(events[0]["passthrough_reason"], REASON);
    assert_eq!(events[0]["exit_code"], 5);
    assert_eq!(run(waited()).status.code(), Some(5));
    assert_eq!(fixture.events().len(), 1, "an unwaited step logs nothing");
}

/// A copy of the frontend beside a stand-in engine that touches
/// `$D/engine-ran` and exits 42.
fn frontend_with_a_marking_engine(fixture: &Fixture) -> PathBuf {
    let dir = fixture.path().join("install");
    fs::create_dir(&dir).unwrap();
    let frontend = dir.join("kache");
    // A child copies the binary, so a concurrent fork of this test process
    // cannot inherit a writable executable and fail with ETXTBSY.
    let copied = Command::new("cp")
        .arg("-p")
        .arg(kache_binary())
        .arg(&frontend)
        .status()
        .unwrap();
    assert!(copied.success(), "{copied}");
    kache_fs::testutil::write_executable(
        &dir.join("kache-engine"),
        "#!/bin/sh\ntouch \"$D/engine-ran\"\nexit 42\n",
    );
    frontend
}

#[test]
fn the_frontend_runs_a_step_kache_leaves_alone_without_the_engine() {
    let fixture = Fixture::new();
    let frontend = frontend_with_a_marking_engine(&fixture);
    let engine_ran = fixture.path().join("engine-ran");
    let tool = fixture.tool("compile", "printf 'compile version go1.99 X:abc\\n'\n");
    let step = |args: &[&str]| run(toolexec_via(&frontend, &fixture.cache(), None, &tool, args));
    let output = step(&["-V=full"]);
    assert_success(&output);
    assert_eq!(output.stdout, b"compile version go1.99 X:abc\n");
    assert!(!engine_ran.exists(), "a version query started the engine");
    // A paced step goes to the engine, and so does a step the frontend
    // cannot start, so the engine reports it in its own words.
    assert_eq!(step(&["-o", "x"]).status.code(), Some(42));
    assert!(engine_ran.exists());
    fs::remove_file(&engine_ran).unwrap();
    fs::set_permissions(&tool, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    assert_eq!(step(&["-V=full"]).status.code(), Some(42));
    assert!(engine_ran.exists());
}

#[test]
fn a_tool_that_cannot_be_run_is_named_with_the_launcher_prefix() {
    let fixture = Fixture::new();
    let tool = fixture.tool("compile", "exit 0\n");
    fs::set_permissions(&tool, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    let output = run(toolexec_in(
        &fixture.cache(),
        Some(fixture.path()),
        &tool,
        &["-o", "x"],
    ));
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let text = String::from_utf8_lossy(&output.stderr);
    assert!(
        text.contains(&format!("kache toolexec: cannot run {}", tool.display())),
        "{text}"
    );
}

/// Weight files recorded so far.
fn weights(cache: &Path) -> Vec<String> {
    fs::read_dir(cache.join("scheduler/weights"))
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

#[test]
fn rss_is_recorded_under_the_import_path_key() {
    let fixture = Fixture::new();
    let tool = fixture.tool("compile", "exit 0\n");
    let mut command = fixture.toolexec(&tool, &["-o", "x"]);
    command.env("TOOLEXEC_IMPORTPATH", "example.com/kacheprobe");
    assert_success(&run(command));
    let key = blake3::hash(b"go:compile:example.com/kacheprobe")
        .to_hex()
        .to_string();
    assert_eq!(weights(&fixture.cache()), [key]);
    assert_success(&run(fixture.toolexec(&tool, &["-o", "x"])));
    assert_eq!(weights(&fixture.cache()).len(), 1, "no key, no weight");
}

#[test]
fn a_step_under_a_held_lease_takes_no_permit() {
    let fixture = Fixture::new();
    let _held = lock_slots(&fixture.cache(), 0..pool());
    let tests = fixture.cache().join("scheduler/tests");
    fs::create_dir_all(&tests).unwrap();
    let marker = tests.join((pool() - 1).to_string());
    let lease = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&marker)
        .unwrap();
    lease.try_lock().unwrap();
    let tool = fixture.tool("compile", "exit 0\n");
    let mut command = fixture.toolexec(&tool, &["-o", "x"]);
    command.env("KACHE_TEST_LEASE", &marker);
    assert_success(&finish(spawn(command), Duration::from_secs(5)));
}

#[test]
fn a_link_child_runs_kache_cc_directly() {
    if !std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .any(|dir| dir.join("cc").is_file())
    {
        eprintln!("skipping a_link_child_runs_kache_cc_directly: no cc on PATH");
        return;
    }
    if pool() < 2 {
        eprintln!("skipping a_link_child_runs_kache_cc_directly: a one-slot pool");
        return;
    }
    let fixture = Fixture::new();
    // An unmeasured link weighs 2, so with the rest held a link takes slots 0 and 1.
    let _held = lock_slots(&fixture.cache(), 2..pool());
    let shims = fixture.path().join("shims");
    fs::create_dir_all(&shims).unwrap();
    std::os::unix::fs::symlink(kache_binary(), shims.join("cc")).unwrap();
    fs::write(
        fixture.path().join("probe.c"),
        "int probe(void) { return 0; }\n",
    )
    .unwrap();
    let tool = fixture.tool(
        "link",
        &format!(
            "printf '%s' \"$KACHE_ACTIVE\" > \"$D/active\"
touch \"$D/ready\"
{WAIT_FOR_GO}exec \"$D/shims/cc\" -c \"$D/probe.c\" -o \"$D/probe.o\"
"
        ),
    );
    let mut child = spawn(fixture.toolexec(&tool, &["-o", "x"]));
    wait_for_file(&fixture.path().join("ready"), &mut child);
    assert_eq!(held_permits(&fixture.cache(), 0..2), 2);
    fixture.go();
    // Every slot is held, so a `kache cc` that waited for a permit could not finish.
    assert_success(&finish(child, Duration::from_secs(10)));
    assert!(fixture.path().join("probe.o").exists());
    assert_eq!(
        fs::read_to_string(fixture.path().join("active")).unwrap(),
        "1"
    );
}

/// Skip a real-Go test on a machine without Go.
fn real_go(test: &str) -> Option<PathBuf> {
    let go = go_on_path();
    if go.is_none() {
        eprintln!("skipping {test}: no go on PATH");
    }
    go
}

fn go_output(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn version_queries_match_the_real_tools_byte_for_byte() {
    let Some(go) = real_go("version_queries_match_the_real_tools_byte_for_byte") else {
        return;
    };
    let fixture = Fixture::new();
    let go_env = |args: &[&str]| {
        let mut command = go_command(&go, &fixture.cache(), fixture.path());
        command.args(args);
        command
    };
    let tool_dir = PathBuf::from(go_output(&mut go_env(&["env", "GOTOOLDIR"])).trim());
    for name in ["compile", "asm", "link", "vet"] {
        let tool = tool_dir.join(name);
        let own = Command::new(&tool).arg("-V=full").output().unwrap();
        assert!(own.status.success(), "{name}: {own:?}");
        let through = run(fixture.toolexec(&tool, &["-V=full"]));
        assert_success(&through);
        assert_eq!(through.stdout, own.stdout, "{name}");
    }
}

#[test]
fn a_hand_set_toolexec_build_is_a_no_op_the_second_time() {
    let Some(go) = real_go("a_hand_set_toolexec_build_is_a_no_op_the_second_time") else {
        return;
    };
    let fixture = Fixture::new();
    let module = fixture.path().join("module");
    write_probe_module(&module, 2, false);
    let toolexec_flag = format!("-toolexec={} toolexec", kache_binary());
    let go_in_module = |args: &[&str]| {
        let mut command = go_command(&go, &fixture.cache(), fixture.path());
        command.current_dir(&module).args(args);
        command
    };
    let tool_dir = go_output(&mut go_in_module(&["env", "GOTOOLDIR"]));
    let tool_dir = tool_dir.trim();
    let out = module.join("out");
    let out = out.to_str().unwrap();
    let build = |extra: &[&str]| {
        let mut args = vec!["build", toolexec_flag.as_str(), "-o", out];
        args.extend_from_slice(extra);
        args.push(".");
        run(go_in_module(&args))
    };
    assert_success(&build(&[]));
    let second = build(&["-x"]);
    assert_success(&second);
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        !stderr.lines().any(|line| line.contains(tool_dir)),
        "the second build ran a tool:\n{stderr}"
    );
    let test = || run(go_in_module(&["test", toolexec_flag.as_str(), "./..."]));
    assert_success(&test());
    let again = test();
    assert_success(&again);
    let stdout = String::from_utf8_lossy(&again.stdout);
    assert!(stdout.contains("(cached)"), "{stdout}");
}
