//! A test command run under a test lease, for every toolchain's test runner.
//! Architecture: `src/toolchain/README.md`.

use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use crate::process::{self, exit_disposition, finish, signals};
use crate::scheduler::{self, LeaseAsk, TestLease, TestWant};

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod usage;

/// Wait budget under a test harness, which counts the wait toward the time it
/// allows each test.
const HARNESS_WAIT: Duration = Duration::from_secs(120);

/// One test command run under a test lease.
pub(crate) struct LeasedRun<'a> {
    pub(crate) cache_dir: &'a Path,
    /// The weight key its peak RSS is recorded under.
    pub(crate) key: &'a str,
    pub(crate) ask: LeaseAsk,
    /// The exit code when the command cannot be run.
    pub(crate) failed_exit: i32,
}

/// The slots a test command asks for: a declared thread count, never below
/// `floor`, or `floor` and any other free test slots.
pub(crate) fn want_for(declared: Option<u32>, floor: u32) -> TestWant {
    match declared {
        Some(threads) => TestWant::Fixed(threads.max(floor)),
        None => TestWant::Elastic(floor),
    }
}

/// How long to wait for a lease before running without one.
pub(crate) fn wait_budget(under_harness: bool) -> Duration {
    if under_harness {
        HARNESS_WAIT
    } else {
        scheduler::WAIT_TIMEOUT
    }
}

/// Take the lease `run` asks for, run the command `build` makes from it with
/// the lease marker in [`scheduler::TEST_LEASE_ENV`], then record its peak
/// RSS under `run.key`. While it runs, the lease shrinks to the slots it uses
/// (see [`usage`]), never below the slots its memory takes. Returns the exit
/// code to report.
pub(crate) fn run_leased(
    run: LeasedRun<'_>,
    build: impl FnOnce(Option<&TestLease>) -> Command,
) -> i32 {
    let (cache_dir, key) = (run.cache_dir, run.key);
    let lease = scheduler::acquire_test_lease(cache_dir, scheduler::default_pool_size(), run.ask);
    let mut command = build(lease.as_ref());
    if let Some(lease) = &lease {
        command.env(scheduler::TEST_LEASE_ENV, lease.marker_path());
    }
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return cannot_run(&run, command.get_program(), &error),
    };
    signals::forward_to(child.id());
    let status = match lease {
        Some(mut lease) => {
            lease.name_holder(&command.get_program().to_string_lossy());
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                usage::wait(&mut child, lease, run.ask.want)
            }
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            {
                child.wait()
            }
        }
        None => child.wait(),
    };
    scheduler::record_test_rss(cache_dir, key);
    match status {
        Ok(status) => finish(exit_disposition(status.code(), signals::of(&status))),
        Err(error) => cannot_run(&run, command.get_program(), &error),
    }
}

/// Print that `program` cannot run, after the run's label, and return its
/// failed exit code.
fn cannot_run(run: &LeasedRun<'_>, program: &OsStr, error: &std::io::Error) -> i32 {
    eprintln!(
        "{}",
        process::cannot_run_line(run.ask.label, program, error)
    );
    run.failed_exit
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{wait_budget, want_for};
    use crate::scheduler::{self, TestWant};

    #[test]
    fn a_declared_want_is_fixed_and_never_below_the_floor() {
        assert_eq!(want_for(Some(2), 3), TestWant::Fixed(3));
        assert_eq!(want_for(Some(5), 3), TestWant::Fixed(5));
        assert_eq!(want_for(None, 3), TestWant::Elastic(3));
    }

    #[test]
    fn the_wait_is_shorter_under_a_harness() {
        assert_eq!(wait_budget(true), Duration::from_secs(120));
        assert_eq!(wait_budget(false), scheduler::WAIT_TIMEOUT);
        assert_ne!(wait_budget(true), wait_budget(false));
    }
}
