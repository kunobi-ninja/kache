//! The scheduler state a wrapped step enters, and the permit a step kache
//! does not cache holds while it runs.

use std::path::Path;

use kache_protocol::{SchedulerDecision, SchedulerPhase};

use super::pressure::InvocationPressureScope;
use super::{InvocationPriorityScope, InvocationWaitScope, Priority, begin_keyless_compile};
use crate::config::Config;

/// The scheduler state one wrapped compiler invocation holds while it runs.
/// Fields drop in declaration order (priority, wait, then pressure), the
/// reverse of the order [`Scopes::enter`] enters them in, which follows its
/// struct literal.
pub(crate) struct Scopes {
    _priority: InvocationPriorityScope,
    _wait: Option<InvocationWaitScope>,
    _pressure: InvocationPressureScope,
}

impl Scopes {
    /// Enter the pressure, wait and priority scopes of a compiler invocation.
    /// The wait scope applies only while the scheduler is on.
    pub(crate) fn enter(config: &Config, priority: Option<Priority>) -> Self {
        Self {
            _pressure: InvocationPressureScope::enter(config.scheduler_memory_pressure),
            _wait: config.scheduler.then(InvocationWaitScope::enter),
            _priority: InvocationPriorityScope::enter(priority),
        }
    }
}

/// Run a step kache does not cache under a keyless permit from the pool.
///
/// The permit is held while `run` runs and released before this returns.
/// With a `weight_key`, a step that succeeds records the peak RSS of the
/// children it waited for under that key. A failed step records nothing.
/// `enabled` false takes no permit; `lease` is the inherited test lease
/// marker, as for [`begin_keyless_compile`].
pub(crate) fn with_keyless_permit<T>(
    cache_dir: &Path,
    enabled: bool,
    weight_key: Option<&str>,
    is_link: bool,
    lease: Option<&Path>,
    run: impl FnOnce() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let permit = begin_keyless_compile(
        cache_dir,
        enabled,
        weight_key.unwrap_or_default(),
        is_link,
        lease,
    );
    let output = run()?;
    if let Some(key) = weight_key {
        permit.record_compile_rss(key);
    }
    drop(permit);
    Ok(output)
}

/// Whether a step waited for its permit: a capacity decision that queued, or
/// that saw fewer free slots than it asked for (a wait while the queue was
/// unusable). `permit_wait_ms` cannot tell, because it times the whole
/// acquire, which takes a millisecond or more on a free pool too.
pub(crate) fn waited_for_a_permit(decisions: &[SchedulerDecision]) -> bool {
    decisions.iter().any(|decision| {
        decision.phase == SchedulerPhase::Capacity
            && (decision.queued_ms.is_some()
                || decision
                    .available_slots
                    .zip(decision.requested_slots)
                    .is_some_and(|(free, asked)| free < asked))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::pressure::{self, Level};
    use crate::scheduler::{BudgetWait, permits_in_use};
    use std::time::Duration;

    /// Pin this thread's pressure answer, so a fresh pool weighs a step at
    /// one slot whatever the machine's memory does.
    fn calm() {
        pressure::force(Some(Level::Calm));
    }

    #[test]
    fn a_keyless_permit_is_held_while_the_step_runs() {
        calm();
        let dir = tempfile::tempdir().unwrap();
        let value = with_keyless_permit(dir.path(), true, None, false, None, || {
            assert_eq!(permits_in_use(dir.path()), Some(1));
            Ok(7)
        })
        .unwrap();
        assert_eq!(value, 7);
        assert_eq!(permits_in_use(dir.path()), Some(0));
    }

    #[test]
    fn a_disabled_scheduler_takes_no_permit() {
        calm();
        let dir = tempfile::tempdir().unwrap();
        with_keyless_permit(
            dir.path(),
            false,
            Some("fake:compile:unit"),
            false,
            None,
            || {
                assert_eq!(permits_in_use(dir.path()), Some(0));
                Ok(())
            },
        )
        .unwrap();
        assert!(!dir.path().join("scheduler").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rss_is_recorded_only_under_a_key() {
        calm();
        let dir = tempfile::tempdir().unwrap();
        let weights = dir.path().join("scheduler").join("weights");
        // The sample comes from RUSAGE_CHILDREN, so the step waits for a child.
        let spawn = || {
            assert!(std::process::Command::new("true").status()?.success());
            Ok(())
        };
        with_keyless_permit(dir.path(), true, None, false, None, spawn).unwrap();
        let count = || std::fs::read_dir(&weights).map_or(0, Iterator::count);
        assert_eq!(count(), 0);
        with_keyless_permit(
            dir.path(),
            true,
            Some("fake:compile:unit"),
            false,
            None,
            spawn,
        )
        .unwrap();
        let named = blake3::hash(b"fake:compile:unit").to_hex().to_string();
        assert!(weights.join(named).is_file());
        assert_eq!(count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_step_records_nothing_and_returns_the_error() {
        calm();
        let dir = tempfile::tempdir().unwrap();
        let weights = dir.path().join("scheduler").join("weights");
        let result: anyhow::Result<()> = with_keyless_permit(
            dir.path(),
            true,
            Some("fake:compile:unit"),
            false,
            None,
            || {
                assert!(std::process::Command::new("true").status()?.success());
                Err(anyhow::anyhow!("boom"))
            },
        );
        assert_eq!(result.unwrap_err().to_string(), "boom");
        assert_eq!(std::fs::read_dir(&weights).map_or(0, Iterator::count), 0);
        assert_eq!(permits_in_use(dir.path()), Some(0));
    }

    #[test]
    fn a_step_waited_only_if_it_queued_or_found_too_few_free_slots() {
        use kache_protocol::{SchedulerDecision, SchedulerOutcome, SchedulerPhase};
        let capacity = |queued_ms, available_slots| SchedulerDecision {
            phase: SchedulerPhase::Capacity,
            outcome: SchedulerOutcome::Admitted,
            // An uncontended acquire takes milliseconds too.
            elapsed_ms: 4,
            requested_slots: Some(2),
            available_slots,
            queued_ms,
            ..Default::default()
        };
        assert!(!waited_for_a_permit(&[]));
        assert!(!waited_for_a_permit(&[capacity(None, Some(2))]));
        assert!(!waited_for_a_permit(&[capacity(None, Some(3))]));
        assert!(waited_for_a_permit(&[capacity(Some(0), Some(2))]));
        assert!(waited_for_a_permit(&[capacity(None, Some(1))]));
        assert!(waited_for_a_permit(&[
            capacity(None, Some(2)),
            capacity(None, Some(1))
        ]));
        let covered = SchedulerDecision {
            phase: SchedulerPhase::Capacity,
            outcome: SchedulerOutcome::LeaseCovered,
            ..Default::default()
        };
        assert!(!waited_for_a_permit(&[covered]));
        let flight = SchedulerDecision {
            phase: SchedulerPhase::Flight,
            ..capacity(Some(9), Some(0))
        };
        assert!(!waited_for_a_permit(&[flight]));
    }

    #[test]
    fn scopes_scope_the_wait_only_when_the_scheduler_is_on() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().to_path_buf());
        config.scheduler = true;
        {
            let _scopes = Scopes::enter(&config, None);
            assert!(BudgetWait::start(Duration::from_secs(5)).scoped());
        }
        assert!(!BudgetWait::start(Duration::from_secs(5)).scoped());
        config.scheduler = false;
        let _scopes = Scopes::enter(&config, None);
        assert!(!BudgetWait::start(Duration::from_secs(5)).scoped());
    }
}
