//! Wait out an installer that replaces the frontend and the engine one after
//! the other.
//!
//! While the two files are swapped, a frontend can find its engine missing or
//! from another release. The frontend then starts the engine again, resolving
//! its path each time, and waits up to 2 s in total between starts. A
//! mismatch that outlasts the bound fails with the usual message.
//!
//! The frontend sets [`crate::SWAP_ENV`] on every engine it starts, carrying
//! its wait so far. An engine of another release that sees it hands the
//! invocation back before any work: it runs the program at the frontend path
//! with the original argv and environment, in place of itself on Unix and as a
//! child whose exit code it returns elsewhere. That frontend resumes the wait.
//! An engine of the same release removes the variable before any other work.

use anyhow::{Result, anyhow};
use std::ffi::OsString;
use std::fmt;
use std::process::Command;
use std::time::Duration;

pub(crate) const RELEASES_DIFFER: &str =
    "Kache frontend and engine releases differ; reinstall both binaries together";

const BUDGET: Duration = Duration::from_secs(2);
const FIRST_STEP: Duration = Duration::from_millis(10);
const LONGEST_STEP: Duration = Duration::from_millis(250);

/// The time spent waiting so far, out of a budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Wait {
    waited: Duration,
    budget: Duration,
}

impl Default for Wait {
    fn default() -> Self {
        Self::within(BUDGET)
    }
}

impl Wait {
    pub(crate) fn within(budget: Duration) -> Self {
        Self {
            waited: Duration::ZERO,
            budget,
        }
    }

    /// The wait an engine of another release handed back with this invocation.
    pub(crate) fn resumed() -> Option<Self> {
        Self::parse(&std::env::var(crate::SWAP_ENV).ok()?)
    }

    fn parse(value: &str) -> Option<Self> {
        let (waited, budget) = value.split_once('/')?;
        Some(Self {
            waited: Duration::from_millis(waited.parse().ok()?),
            budget: Duration::from_millis(budget.parse().ok()?).min(BUDGET),
        })
    }

    fn next_step(&self) -> Option<Duration> {
        let left = self.budget.saturating_sub(self.waited);
        (!left.is_zero()).then(|| self.waited.clamp(FIRST_STEP, LONGEST_STEP).min(left))
    }
}

impl fmt::Display for Wait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.waited.as_millis(), self.budget.as_millis())
    }
}

/// Start the engine until it runs or `wait` runs out. `start` fails when the
/// engine cannot be located or started. A resumed wait follows a mismatch an
/// engine of another release handed back.
pub(crate) fn run(
    mut wait: Wait,
    resumed: bool,
    mut start: impl FnMut(Wait) -> Result<i32>,
) -> Result<i32> {
    let mut failure = resumed.then(|| anyhow!(RELEASES_DIFFER));
    loop {
        if let Some(error) = failure.take() {
            let step = wait.next_step().ok_or(error)?;
            std::thread::sleep(step);
            wait.waited += step;
        }
        match start(wait) {
            Ok(code) => return Ok(code),
            Err(error) => failure = Some(error),
        }
    }
}

/// Engine side of a release mismatch: the error to report, unless a frontend
/// waiting out a swap takes the invocation back.
pub(crate) fn releases_differ(args: &[OsString], wait: Option<Wait>) -> anyhow::Error {
    if wait.is_none() {
        return anyhow!(RELEASES_DIFFER);
    }
    let (Some(frontend), Some(argv)) = (args.get(4), args.get(6..)) else {
        return anyhow!(RELEASES_DIFFER);
    };
    // Match the normal engine entry check before resolving any program.
    if !std::path::Path::new(frontend).is_absolute() {
        return anyhow!(RELEASES_DIFFER);
    }
    let argv = match crate::argv_file::expand(argv.to_vec()) {
        Ok(argv) => argv,
        Err(error) => return error.context(RELEASES_DIFFER),
    };
    let Some((arg0, rest)) = argv.split_first() else {
        return anyhow!(RELEASES_DIFFER);
    };
    let mut command = Command::new(frontend);
    command.args(rest);
    #[cfg(target_os = "macos")]
    crate::restore_dyld_env(&mut command);
    hand_back(command, arg0).context(RELEASES_DIFFER)
}

fn hand_back(mut command: Command, arg0: &OsString) -> anyhow::Error {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.arg0(arg0).exec().into()
    }
    #[cfg(not(unix))]
    {
        let _ = arg0;
        match command.status() {
            Ok(status) => std::process::exit(status.code().unwrap_or(1)),
            Err(error) => error.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn only_a_waiting_absolute_frontend_is_started_on_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().canonicalize().unwrap().join("missing-frontend");
        let mut args = [
            "engine",
            crate::FORWARDED_ARGV_FLAG,
            "old",
            "0",
            "",
            "-",
            "cc",
        ]
        .map(OsString::from);
        args[4] = missing.into_os_string();
        let wait = Some(Wait::default());

        // A missing binary proves that startup was attempted without ever
        // replacing this test process or relying on a global environment edit.
        let error = releases_differ(&args, wait);
        assert_eq!(error.to_string(), RELEASES_DIFFER);
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::NotFound
        );
        for invalid in [
            releases_differ(&args, None),
            releases_differ(&args[..6], wait),
        ] {
            assert_eq!(invalid.to_string(), RELEASES_DIFFER);
            assert!(invalid.downcast_ref::<std::io::Error>().is_none());
        }
        args[4] = "./missing-frontend".into();
        let error = releases_differ(&args, wait);
        assert_eq!(error.to_string(), RELEASES_DIFFER);
        assert!(error.downcast_ref::<std::io::Error>().is_none());
    }

    #[test]
    fn the_wait_round_trips_and_keeps_its_budget_bounded() {
        let wait = Wait {
            waited: 30 * MS,
            budget: 400 * MS,
        };
        assert_eq!(wait.to_string(), "30/400");
        assert_eq!(Wait::parse("30/400"), Some(wait));
        assert_eq!(Wait::default().to_string(), "0/2000");
        assert_eq!(Wait::parse("0/90000"), Some(Wait::default()));
        for invalid in ["", "1", "1/x", "-1/2", "1/2/3"] {
            assert_eq!(Wait::parse(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn steps_start_small_double_and_stop_at_the_budget() {
        let mut wait = Wait::default();
        for millis in [10, 10, 20, 40, 80, 160, 250, 250, 250, 250, 250, 250, 180] {
            let step = Duration::from_millis(millis);
            assert_eq!(wait.next_step(), Some(step));
            wait.waited += step;
        }
        assert_eq!(wait.next_step(), None);
        assert_eq!(wait.waited, Duration::from_secs(2));
    }

    #[test]
    fn a_missing_engine_that_appears_within_the_bound_runs() {
        let mut waits = Vec::new();
        let code = run(Wait::within(500 * MS), false, |wait| {
            waits.push(wait.waited);
            if waits.len() < 3 {
                anyhow::bail!("locating kache-engine");
            }
            Ok(7)
        })
        .unwrap();
        assert_eq!((code, waits), (7, vec![Duration::ZERO, 10 * MS, 20 * MS]));
    }

    #[test]
    fn an_engine_that_stays_missing_fails_with_its_error_after_the_bound() {
        let started = Instant::now();
        let mut last = Wait::default();
        let mut attempts = 0;
        let error = run(Wait::within(45 * MS), false, |wait| {
            assert!(attempts == 0 || wait.waited > last.waited);
            attempts += 1;
            assert!(attempts <= 5, "the retry loop exceeded its bound");
            last = wait;
            anyhow::bail!("locating kache-engine")
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "locating kache-engine");
        assert_eq!(last.waited, 45 * MS);
        assert!(started.elapsed() >= 45 * MS);
    }

    #[test]
    fn a_resumed_wait_steps_before_its_start_and_fails_once_spent() {
        let mut waits = Vec::new();
        let code = run(Wait::within(500 * MS), true, |wait| {
            waits.push(wait.waited);
            Ok(3)
        })
        .unwrap();
        assert_eq!((code, waits), (3, vec![10 * MS]));
        let spent = Wait {
            waited: 15 * MS,
            budget: 15 * MS,
        };
        let error = run(spent, true, |_| Ok(0)).unwrap_err();
        assert_eq!(error.to_string(), RELEASES_DIFFER);
    }
}
