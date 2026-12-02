//! The lifecycle of a child process that kache runs in its stead: exit
//! codes, signal forwarding and the line for a program that cannot start.

use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;

/// Exit code for a child that reported neither a code nor a signal.
const RUN_FAILED: i32 = 101;

/// How this process ends once its child has exited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Exit with this code.
    Exit(i32),
    /// Die of `signal` as the binary did, or exit with `fallback` when
    /// raising it returns.
    Signal { signal: i32, fallback: i32 },
}

/// Map the child's exit code or terminating signal to this process's end.
pub(crate) fn exit_disposition(code: Option<i32>, signal: Option<i32>) -> Disposition {
    match (code, signal) {
        (Some(code), _) => Disposition::Exit(code),
        (None, Some(signal)) => Disposition::Signal {
            signal,
            fallback: 128 + signal,
        },
        (None, None) => Disposition::Exit(RUN_FAILED),
    }
}

/// This process's exit code. A signal death re-raises the signal first.
pub(crate) fn finish(disposition: Disposition) -> i32 {
    match disposition {
        Disposition::Exit(code) => code,
        Disposition::Signal { signal, fallback } => {
            signals::raise(signal);
            fallback
        }
    }
}

#[cfg(unix)]
pub(crate) mod signals {
    use std::sync::atomic::{AtomicI32, Ordering};

    static CHILD: AtomicI32 = AtomicI32::new(0);

    extern "C" fn forward(signal: libc::c_int) {
        // SAFETY: `kill` is async-signal-safe, and `forward_to` stores the
        // pid before it installs this handler.
        unsafe { libc::kill(CHILD.load(Ordering::SeqCst), signal) };
    }

    /// Leave terminal interrupts to the child, which shares the process
    /// group and receives them itself, and pass termination on to it. This
    /// process then exits the way the child does.
    pub(crate) fn forward_to(child: u32) {
        CHILD.store(child as libc::pid_t, Ordering::SeqCst);
        let handler = forward as extern "C" fn(libc::c_int) as libc::sighandler_t;
        for (signal, action) in [
            (libc::SIGINT, libc::SIG_IGN),
            (libc::SIGQUIT, libc::SIG_IGN),
            (libc::SIGTERM, handler),
            (libc::SIGHUP, handler),
        ] {
            // SAFETY: a zeroed `sigaction` is a valid empty action; the
            // handler only calls `kill`.
            unsafe {
                let mut sa: libc::sigaction = std::mem::zeroed();
                sa.sa_sigaction = action;
                sa.sa_flags = libc::SA_RESTART;
                libc::sigemptyset(&mut sa.sa_mask);
                libc::sigaction(signal, &sa, std::ptr::null_mut());
            }
        }
    }

    pub(crate) fn of(status: &std::process::ExitStatus) -> Option<i32> {
        use std::os::unix::process::ExitStatusExt;
        status.signal()
    }

    /// Die of `signal` without dumping core: the child already did.
    pub(crate) fn raise(signal: i32) {
        // SAFETY: plain libc calls on values owned here.
        unsafe {
            let no_core = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            libc::setrlimit(libc::RLIMIT_CORE, &no_core);
            libc::signal(signal, libc::SIG_DFL);
            let mut set: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut set);
            libc::sigaddset(&mut set, signal);
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
            libc::raise(signal);
        }
    }
}

// Named apart from the Unix module so the Linux mutation lane, which never
// compiles it, can exclude it by name.
#[cfg(windows)]
pub(crate) use windows_signals as signals;

#[cfg(windows)]
pub(crate) mod windows_signals {
    /// Leave Ctrl-C to the child, which shares the console and receives it
    /// itself. This process then exits the way the child does.
    pub(crate) fn forward_to(_child: u32) {
        // SAFETY: a null handler with TRUE makes this process ignore Ctrl-C.
        unsafe {
            windows_sys::Win32::System::Console::SetConsoleCtrlHandler(None, 1);
        }
    }

    pub(crate) fn of(_status: &std::process::ExitStatus) -> Option<i32> {
        None
    }

    pub(super) fn raise(_signal: i32) {}
}

/// The line printed when `program` cannot start, after `label`.
pub(crate) fn cannot_run_line(
    label: &str,
    program: &OsStr,
    error: &dyn std::fmt::Display,
) -> String {
    format!(
        "{label}cannot run {}: {error}",
        Path::new(program).display()
    )
}

/// Run `command` as it is, in place of this process on Unix (see
/// [`kache_client::replace::exec_or_wait`]). When it cannot start, print
/// [`cannot_run_line`] and return `failed_exit`.
pub(crate) fn exec_unchanged(mut command: Command, label: &str, failed_exit: i32) -> i32 {
    let program = command.get_program().to_owned();
    match kache_client::replace::exec_or_wait(&mut command) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{}", cannot_run_line(label, &program, &error));
            failed_exit
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_disposition_keeps_codes_and_signals() {
        assert_eq!(exit_disposition(Some(7), None), Disposition::Exit(7));
        assert_eq!(exit_disposition(Some(0), Some(9)), Disposition::Exit(0));
        assert_eq!(
            exit_disposition(None, Some(6)),
            Disposition::Signal {
                signal: 6,
                fallback: 134,
            }
        );
        assert_eq!(exit_disposition(None, None), Disposition::Exit(101));
    }

    #[test]
    fn finish_returns_the_exit_code() {
        assert_eq!(finish(Disposition::Exit(7)), 7);
        assert_eq!(finish(Disposition::Exit(0)), 0);
    }

    #[test]
    fn cannot_run_line_names_label_program_and_error() {
        assert_eq!(
            cannot_run_line("kache fake: ", OsStr::new("/t/probe"), &"denied"),
            "kache fake: cannot run /t/probe: denied"
        );
    }

    // Subprocess fixture. A failed `exec` leaves the signal settings of the
    // program it could not start, a default SIGPIPE among them, which would end
    // the whole test process at its next write to a closed pipe.
    #[test]
    #[ignore = "subprocess fixture for the exec that cannot start"]
    fn exec_fixture() {
        std::process::exit(exec_unchanged(
            Command::new("/nonexistent/kache-probe"),
            "kache x: ",
            77,
        ));
    }

    #[test]
    fn exec_unchanged_returns_the_callers_code_when_the_program_cannot_start() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "process::tests::exec_fixture",
                "--ignored",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(77));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("kache x: cannot run /nonexistent/kache-probe: "),
            "{stderr}"
        );
    }
}
