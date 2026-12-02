//! Child-process helpers for tests that spawn a kache process in its own
//! process group and wait for it with a deadline.

use std::io::Read;
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};
#[cfg(unix)]
use std::path::Path;
#[cfg(target_os = "macos")]
use std::path::PathBuf;
use std::process::{Child, ExitStatus, Output};
#[cfg(unix)]
use std::process::{Command, Stdio};
#[cfg(unix)]
use std::time::{Duration, Instant};

/// A line of a fake tool's script that waits for `$D/release`, a minute at most.
#[allow(dead_code)]
pub const WAIT_FOR_RELEASE: &str = "i=0
while [ ! -e \"$D/release\" ] && [ \"$i\" -lt 1200 ]; do sleep 0.05; i=$((i + 1)); done
[ -e \"$D/release\" ] || exit 3
";

/// Copy a binary in a child process, so a concurrent fork of this test process
/// cannot inherit a writable executable and fail with ETXTBSY.
#[cfg(unix)]
#[allow(dead_code)]
pub fn copy_binary(from: &Path, to: &Path) {
    let copied = Command::new("cp")
        .arg("-p")
        .arg(from)
        .arg(to)
        .status()
        .unwrap();
    assert!(copied.success(), "{copied}");
}

/// Copy the client `kache` and the engine beside it into `dir` and sign both
/// with the hardened runtime, as the released binaries are, but without a
/// certificate. Dyld removes every `DYLD_*` variable from the environment of
/// such a binary. Returns the copied client.
#[cfg(target_os = "macos")]
#[allow(dead_code)]
pub fn hardened_kache(kache: &Path, dir: &Path) -> PathBuf {
    std::fs::create_dir_all(dir).unwrap();
    let client = dir.join("kache");
    let engine = dir.join("kache-engine");
    copy_binary(kache, &client);
    copy_binary(&kache.with_file_name("kache-engine"), &engine);
    let signed = Command::new("codesign")
        .args(["--force", "--sign", "-", "--options", "runtime"])
        .arg(&client)
        .arg(&engine)
        .output()
        .unwrap();
    assert!(signed.status.success(), "{signed:?}");
    client
}

/// Build a tool at `path` that prints the `DYLD_LIBRARY_PATH` it sees. It is a
/// binary because `/bin/sh` drops the variable itself.
#[cfg(target_os = "macos")]
#[allow(dead_code)]
pub fn build_dyld_probe(path: &Path) {
    let source = path.with_extension("rs");
    std::fs::write(
        &source,
        r#"fn main() { println!("{}", std::env::var("DYLD_LIBRARY_PATH").unwrap_or_default()); }"#,
    )
    .unwrap();
    let built = Command::new("rustc")
        .arg("-o")
        .arg(path)
        .arg(&source)
        .env_remove("RUSTC_WRAPPER")
        .output()
        .unwrap();
    assert!(built.status.success(), "{built:?}");
}

/// Start `command` in its own process group, with its output piped.
#[cfg(unix)]
#[allow(dead_code)]
pub fn spawn(mut command: Command) -> Child {
    command
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("{command:?}: {error}"))
}

/// Run `command` to its end, a minute at most.
#[cfg(unix)]
#[allow(dead_code)]
pub fn run(command: Command) -> Output {
    finish(spawn(command), Duration::from_secs(60))
}

/// [`run`] a command that must succeed.
#[cfg(unix)]
#[allow(dead_code)]
pub fn succeed(command: Command) -> Output {
    let output = run(command);
    assert!(
        output.status.success(),
        "{:?}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

/// Wait for `child`, killing its whole process group at `timeout`.
#[cfg(unix)]
#[allow(dead_code)]
pub fn finish(mut child: Child, timeout: Duration) -> Output {
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            kill_group(&child);
            let _ = child.wait();
            let output = collect(child, ExitStatus::from_raw(0));
            panic!(
                "the child still runs after {timeout:?}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    collect(child, status)
}

/// What `output` holds of the standard output, as text.
#[allow(dead_code)]
pub fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// What `output` holds of the standard error, as text.
#[allow(dead_code)]
pub fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// The output of `child`, which exited with `status`, read from its pipes.
#[allow(dead_code)]
pub fn collect(mut child: Child, status: ExitStatus) -> Output {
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

/// Kill the process group `child` leads.
#[cfg(unix)]
#[allow(dead_code)]
pub fn kill_group(child: &Child) {
    // SAFETY: signals the process group the child leads.
    unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
}

/// Wait up to 30 seconds for `ready` to hold while `child` runs, killing its
/// process group if it never does.
#[cfg(unix)]
#[allow(dead_code)]
pub fn wait_until(child: &mut Child, what: &str, ready: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the child exited before this happened: {what}"
        );
        if Instant::now() >= deadline {
            kill_group(child);
            panic!("this never happened: {what}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Wait up to 30 seconds for `path` to appear while `child` runs, killing
/// its process group if it never does.
#[cfg(unix)]
#[allow(dead_code)]
pub fn wait_for_file(path: &Path, child: &mut Child) {
    wait_until(child, &format!("{} appeared", path.display()), || {
        path.exists()
    });
}
