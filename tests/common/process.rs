//! Child-process helpers for tests that spawn a kache process in its own
//! process group and wait for it with a deadline.

use std::io::Read;
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};
#[cfg(unix)]
use std::path::Path;
use std::process::{Child, ExitStatus, Output};
#[cfg(unix)]
use std::process::{Command, Stdio};
#[cfg(unix)]
use std::time::{Duration, Instant};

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
