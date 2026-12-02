//! A test command run under a test lease, for every toolchain's test runner.
//! Architecture: `src/toolchain/README.md`.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use super::driver::{self, DriverCall};
use super::{step, under_test_harness};
use crate::config::Config;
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
    /// Whether the lease shrinks to the slots the command uses.
    // Read only where usage sampling exists.
    #[cfg_attr(not(any(target_os = "linux", target_os = "macos")), allow(dead_code))]
    pub(crate) shrink: bool,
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

/// The weight key of a test command: its toolchain and what tells its runs
/// apart.
pub(crate) fn weight_key(id: &str, parts: &[&str]) -> String {
    format!("test:{id}:{}", parts.join(":"))
}

/// The slots of a pool of `pool` slots that tests can take.
pub(crate) fn test_slots(pool: u32) -> u32 {
    scheduler::test_need(u32::MAX, pool)
}

/// Take the lease `run` asks for, run the command `build` makes from it with
/// the lease marker in [`scheduler::TEST_LEASE_ENV`], then record its peak
/// RSS under `run.key`. With `run.shrink`, the lease shrinks while the command
/// runs to the slots it uses (see [`usage`]), never below the slots its memory
/// takes. Without it, the lease stays whole until the command exits. Returns
/// the exit code to report.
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
                if run.shrink {
                    usage::wait(&mut child, lease, run.ask.want)
                } else {
                    child.wait()
                }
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

/// The lease a driver's test command runs under.
pub(crate) struct Held {
    /// The slots it holds.
    pub(crate) slots: u32,
    /// The slots one process takes, at least one.
    pub(crate) floor: u32,
}

/// The leased run of a driver's test command. The driver sizes its work from
/// the slots held, so the lease stays whole until the command exits.
fn driver_run<'a>(cache_dir: &'a Path, key: &'a str, ask: LeaseAsk) -> LeasedRun<'a> {
    LeasedRun {
        cache_dir,
        key,
        ask,
        shrink: false,
        failed_exit: driver::FAILED_EXIT,
    }
}

/// Whether a driver's test command takes a lease: an `eligible` one that does
/// not run inside a test that already holds slots, under a scheduler.
fn takes_a_lease(eligible: bool, covered: bool, scheduler_on: bool) -> bool {
    eligible && !covered && scheduler_on
}

/// Run a driver's test command under a test lease and return its exit code.
///
/// `ask` gets the fewest slots the command takes and the size of the pool, and
/// returns what to ask for and the cap on its spare slots. `args` makes the
/// arguments from the lease, or from `None` when the command runs without one.
/// A command that takes no lease runs unchanged. So does one whose
/// configuration cannot be loaded, so the scheduler never makes a test fail.
pub(crate) fn run_driver_test(
    call: &DriverCall,
    label: &'static str,
    eligible: bool,
    key: &str,
    ask: impl FnOnce(u32, u32) -> (TestWant, Option<u32>),
    args: impl FnOnce(Option<Held>) -> Vec<OsString>,
) -> i32 {
    let mut command = match call.command() {
        Ok(command) => command,
        Err(error) => {
            let program = call.real.as_os_str();
            eprintln!("{}", process::cannot_run_line(label, program, &error));
            return driver::FAILED_EXIT;
        }
    };
    let config = Config::load_for(&call.env).ok();
    let scheduler_on = config.as_ref().is_some_and(step::paces);
    let covered = config.as_ref().is_some_and(|config| {
        let root = scheduler::scheduler_root(&config.cache_dir);
        scheduler::lease_covers(config.test_lease.as_deref(), &root)
    });
    let Some(config) = config.filter(|_| takes_a_lease(eligible, covered, scheduler_on)) else {
        command.args(args(None));
        return process::exec_unchanged(command, label, driver::FAILED_EXIT);
    };
    let floor = scheduler::test_floor(&config.cache_dir, key).max(1);
    let (want, spare_cap) = ask(floor, scheduler::default_pool_size());
    let under_harness = under_test_harness(|name| call.env.var_os(name));
    let ask = LeaseAsk {
        want,
        wait: wait_budget(under_harness),
        spare_cap,
        label,
    };
    run_leased(driver_run(&config.cache_dir, key, ask), |lease| {
        let slots = lease.map(TestLease::held);
        command.args(args(slots.map(|slots| Held { slots, floor })));
        command
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use super::{driver_run, takes_a_lease, test_slots, wait_budget, want_for, weight_key};
    use crate::scheduler::{self, LeaseAsk, TestWant};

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

    #[test]
    fn the_test_key_carries_the_toolchain_id() {
        assert_eq!(weight_key("fake", &["/w", "ab12"]), "test:fake:/w:ab12");
    }

    #[test]
    fn tests_take_the_slots_above_the_compile_reserve() {
        assert_eq!(test_slots(8), 6);
        assert_eq!(test_slots(1), 0);
    }

    #[test]
    fn a_driver_test_keeps_its_whole_lease_and_fails_with_exit_one() {
        let ask = LeaseAsk {
            want: TestWant::Elastic(2),
            wait: Duration::from_secs(7),
            spare_cap: Some(3),
            label: "kache fake: ",
        };
        let run = driver_run(Path::new("/cache"), "test:fake:/w:ab12", ask);
        assert!(!run.shrink);
        assert_eq!(run.failed_exit, 1);
        assert_eq!(run.cache_dir, Path::new("/cache"));
        assert_eq!(run.key, "test:fake:/w:ab12");
        assert_eq!(run.ask.want, TestWant::Elastic(2));
        assert_eq!(run.ask.wait, Duration::from_secs(7));
        assert_eq!(run.ask.spare_cap, Some(3));
        assert_eq!(run.ask.label, "kache fake: ");
    }

    #[test]
    fn a_lease_is_taken_only_when_eligible_uncovered_and_scheduled() {
        assert!(takes_a_lease(true, false, true));
        assert!(!takes_a_lease(false, false, true));
        assert!(!takes_a_lease(true, true, true));
        assert!(!takes_a_lease(true, false, false));
    }
}
