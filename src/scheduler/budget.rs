//! One allowance for ordinary coordination waits in a compiler invocation,
//! with the wait limit and recovery flag the invocation was configured with.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::{Duration, Instant};

const CAPACITY_WAIT: Duration = Duration::from_secs(30);

/// The invocation's wait policy and what is left of its allowance.
struct Allowance {
    /// Time left to wait; `Duration::MAX` when the scope has no limit.
    left: Cell<Duration>,
    /// The configured wait limit; `None` waits without one.
    limit: Option<Duration>,
    /// Whether a spent capacity wait may fall back to recovery capacity.
    recovery: bool,
}

thread_local! {
    static CURRENT: RefCell<Option<Rc<Allowance>>> = const { RefCell::new(None) };
}

/// Carries the configured wait limit and recovery flag. Reused daemon threads
/// start a fresh allowance; nested invocations restore their caller's
/// allowance when they finish.
pub(crate) struct InvocationWaitScope {
    previous: Option<Rc<Allowance>>,
}

impl InvocationWaitScope {
    /// Enter a scope that allows `limit` of coordination waiting (`None` for
    /// no limit) and, when `recovery` is on, recovery capacity after a
    /// capacity wait is spent.
    pub(crate) fn enter(limit: Option<Duration>, recovery: bool) -> Self {
        let allowance = Allowance {
            left: Cell::new(limit.unwrap_or(Duration::MAX)),
            limit,
            recovery,
        };
        Self {
            previous: CURRENT.with(|slot| slot.replace(Some(Rc::new(allowance)))),
        }
    }

    #[cfg(test)]
    pub(super) fn with_budget(allowance: Duration) -> Self {
        Self::enter(Some(allowance), true)
    }
}

impl Drop for InvocationWaitScope {
    fn drop(&mut self) {
        CURRENT.with(|slot| slot.replace(self.previous.take()));
    }
}

/// The active scope's limit (`Duration::MAX` when it has none); outside any
/// scope, the default coordination allowance.
pub(super) fn limit() -> Duration {
    CURRENT.with(|slot| {
        slot.borrow()
            .as_ref()
            .map_or(super::WAIT_TIMEOUT, |allowance| {
                allowance.limit.unwrap_or(Duration::MAX)
            })
    })
}

/// Debit only time spent coordinating, rather than key computation or the
/// compiler's own runtime. Keep the captured owner across nested scopes.
pub(crate) struct BudgetWait {
    pub(crate) timeout: Duration,
    budget: Option<Rc<Allowance>>,
    started: Instant,
}

impl BudgetWait {
    pub(super) fn capacity(fallback: Duration) -> Self {
        let mut wait = Self::start(fallback);
        if wait.may_overcommit() {
            wait.timeout = wait.timeout.min(CAPACITY_WAIT);
        }
        wait
    }

    /// The one wait start for discovery and recovery coordination.
    pub(super) fn coordination() -> Self {
        Self::start(limit())
    }

    pub(crate) fn start(fallback: Duration) -> Self {
        let budget = CURRENT.with(|slot| slot.borrow().clone());
        Self {
            timeout: budget
                .as_ref()
                .map_or(fallback, |allowance| allowance.left.get().min(fallback)),
            budget,
            started: Instant::now(),
        }
    }

    pub(crate) fn scoped(&self) -> bool {
        self.budget.is_some()
    }

    /// Whether a spent capacity wait may fall back to recovery capacity:
    /// scoped, with recovery on.
    pub(crate) fn may_overcommit(&self) -> bool {
        self.budget
            .as_ref()
            .is_some_and(|allowance| allowance.recovery)
    }
}

impl Drop for BudgetWait {
    fn drop(&mut self) {
        if let Some(allowance) = &self.budget
            && allowance.limit.is_some()
        {
            let left = allowance.left.get();
            allowance
                .left
                .set(left.saturating_sub(self.started.elapsed()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_waits_are_capped_within_the_shared_coordination_allowance() {
        assert_eq!(
            BudgetWait::capacity(Duration::from_secs(1800)).timeout,
            Duration::from_secs(1800)
        );
        let _scope = InvocationWaitScope::enter(Some(Duration::from_secs(1800)), true);
        assert_eq!(
            BudgetWait::capacity(Duration::from_secs(1800)).timeout,
            Duration::from_secs(30)
        );
        assert_eq!(
            BudgetWait::capacity(Duration::from_secs(7)).timeout,
            Duration::from_secs(7)
        );
        let _short = InvocationWaitScope::with_budget(Duration::from_millis(50));
        assert_eq!(
            BudgetWait::capacity(Duration::from_secs(1800)).timeout,
            Duration::from_millis(50)
        );
    }

    #[test]
    fn shorter_explicit_limits_and_unscoped_waits_are_preserved() {
        let wait = BudgetWait::start(Duration::from_secs(17));
        assert!(!wait.scoped());
        assert_eq!(wait.timeout, Duration::from_secs(17));
        let _scope = InvocationWaitScope::with_budget(Duration::from_secs(30));
        assert_eq!(
            BudgetWait::start(Duration::from_secs(7)).timeout,
            Duration::from_secs(7)
        );
    }

    #[test]
    fn stages_share_the_allowance_and_nested_scopes_restore_their_owner() {
        let _scope = InvocationWaitScope::with_budget(Duration::from_secs(19));
        let mut wait = BudgetWait::start(Duration::from_secs(1800));
        wait.started = Instant::now() - Duration::from_secs(11);
        {
            let _nested = InvocationWaitScope::with_budget(Duration::from_secs(3));
            assert_eq!(
                BudgetWait::start(Duration::from_secs(1800)).timeout,
                Duration::from_secs(3)
            );
            drop(wait);
        }
        let remaining = BudgetWait::start(Duration::from_secs(1800));
        assert!(remaining.timeout <= Duration::from_secs(8));
        assert!(remaining.timeout > Duration::from_secs(6));
    }

    #[test]
    fn exhaustion_saturates_and_reused_threads_start_fresh() {
        {
            let _scope = InvocationWaitScope::with_budget(Duration::from_secs(1));
            let mut wait = BudgetWait::start(Duration::from_secs(1800));
            wait.started = Instant::now() - Duration::from_secs(2);
            drop(wait);
            assert_eq!(
                BudgetWait::start(Duration::from_secs(1800)).timeout,
                Duration::ZERO
            );
        }
        assert!(!BudgetWait::start(Duration::from_secs(1800)).scoped());
        let _scope = InvocationWaitScope::enter(Some(Duration::from_secs(1800)), true);
        assert_eq!(
            BudgetWait::start(Duration::from_secs(1800)).timeout,
            Duration::from_secs(1800)
        );
    }

    #[test]
    fn limit_is_the_scope_policy_or_the_thirty_minute_default() {
        assert_eq!(limit(), Duration::from_secs(1800));
        let unscoped = BudgetWait::coordination();
        assert!(!unscoped.scoped());
        assert_eq!(unscoped.timeout, Duration::from_secs(1800));
        let _finite = InvocationWaitScope::enter(Some(Duration::from_secs(600)), true);
        assert_eq!(limit(), Duration::from_secs(600));
        assert_eq!(BudgetWait::coordination().timeout, Duration::from_secs(600));
        {
            let _open = InvocationWaitScope::enter(None, false);
            assert_eq!(limit(), Duration::MAX);
            assert_eq!(BudgetWait::coordination().timeout, Duration::MAX);
            assert!(!BudgetWait::start(Duration::from_secs(1800)).may_overcommit());
        }
        assert_eq!(limit(), Duration::from_secs(600));
        assert!(BudgetWait::start(Duration::from_secs(1800)).may_overcommit());
    }

    #[test]
    fn may_overcommit_needs_a_scope_with_recovery() {
        assert!(!BudgetWait::start(Duration::from_secs(1800)).may_overcommit());
        for (limit, recovery, expected) in [
            (Some(Duration::from_secs(1800)), true, true),
            (None, true, true),
            (Some(Duration::from_secs(1800)), false, false),
            (None, false, false),
        ] {
            let _scope = InvocationWaitScope::enter(limit, recovery);
            assert_eq!(
                BudgetWait::start(Duration::from_secs(1800)).may_overcommit(),
                expected,
                "{limit:?} {recovery}"
            );
        }
    }

    #[test]
    fn recovery_off_removes_the_capacity_cap() {
        {
            let _scope = InvocationWaitScope::enter(Some(Duration::from_secs(1800)), false);
            assert_eq!(
                BudgetWait::capacity(Duration::from_secs(1800)).timeout,
                Duration::from_secs(1800)
            );
        }
        {
            let _scope = InvocationWaitScope::enter(None, false);
            assert_eq!(BudgetWait::capacity(Duration::MAX).timeout, Duration::MAX);
        }
        {
            let _scope = InvocationWaitScope::enter(None, true);
            assert_eq!(
                BudgetWait::capacity(Duration::MAX).timeout,
                Duration::from_secs(30)
            );
        }
    }

    #[test]
    fn an_unlimited_allowance_is_never_debited() {
        let _scope = InvocationWaitScope::enter(None, true);
        let mut wait = BudgetWait::start(Duration::MAX);
        assert!(wait.scoped());
        wait.started = Instant::now() - Duration::from_secs(11);
        drop(wait);
        assert_eq!(BudgetWait::start(Duration::MAX).timeout, Duration::MAX);
        assert_eq!(
            BudgetWait::start(Duration::from_secs(7)).timeout,
            Duration::from_secs(7)
        );
    }
}
