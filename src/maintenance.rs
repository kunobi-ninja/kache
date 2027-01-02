//! Store maintenance the daemon runs when the machine looks quiet.
//!
//! Each check first heals drift in the blob index ([`crate::blob_heal`]) and
//! then compacts `index.db` ([`crate::index_compact`]): a heal frees rows, and
//! the compaction after it returns their pages to the disk. Both hold the
//! index write lock while they work, so both wait for a moment with no build.
//! Then, at most hourly, [`crate::worktree_discovery`] records the targets in
//! the Git worktrees of known repositories, and [`crate::target_cleanup`]
//! removes target directories the configuration no longer wants kept. When
//! neither walked targets, and the index was not repaired or compacted,
//! [`crate::target_dedup`] may clone a stored blob over an old target file
//! that holds a full copy of it.

use crate::config::Config;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// No wrapper request for this long counts as quiet. Permits cover only the
/// miss path; a build made of hits holds none but still sends requests.
pub(crate) const QUIET_AFTER: Duration = Duration::from_secs(60);
/// Delay before the first check, short enough that a daemon living for one
/// CI job still gets one.
const FIRST_CHECK_AFTER: Duration = Duration::from_secs(60);
const CHECK_INTERVAL: Duration = Duration::from_secs(300);

/// Monotonic record of the last wrapper request the daemon accepted.
#[derive(Debug)]
pub(crate) struct RequestClock {
    origin: Instant,
    last_ms: AtomicU64,
    active: AtomicU64,
}

impl RequestClock {
    /// Daemon start counts as a request.
    pub(crate) fn new() -> Self {
        Self {
            origin: Instant::now(),
            last_ms: AtomicU64::new(0),
            active: AtomicU64::new(0),
        }
    }

    /// A clock whose last request is long past.
    #[cfg(test)]
    pub(crate) fn idle() -> Self {
        Self {
            origin: Instant::now() - 2 * QUIET_AFTER,
            last_ms: AtomicU64::new(0),
            active: AtomicU64::new(0),
        }
    }

    fn ms_at(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.origin).as_millis() as u64
    }

    pub(crate) fn touch(&self, at: Instant) {
        self.last_ms.fetch_max(self.ms_at(at), Ordering::Relaxed);
    }

    fn idle_at(&self, now: Instant) -> Duration {
        let last = self.last_ms.load(Ordering::Relaxed);
        Duration::from_millis(self.ms_at(now).saturating_sub(last))
    }

    /// When the last request came, in milliseconds since the clock started.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub(crate) fn last_request_ms(&self) -> u64 {
        self.last_ms.load(Ordering::Relaxed)
    }

    pub(crate) fn idle_for(&self) -> Duration {
        if self.active.load(Ordering::Acquire) != 0 {
            return Duration::ZERO;
        }
        self.idle_at(Instant::now())
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn begin_activity(self: &Arc<Self>) -> BuildActivity {
        self.active.fetch_add(1, Ordering::AcqRel);
        self.touch(Instant::now());
        BuildActivity(self.clone())
    }
}

/// Keeps maintenance busy for accepted work, including queued or silent work.
#[cfg(any(unix, windows, test))]
pub(crate) struct BuildActivity(Arc<RequestClock>);

#[cfg(any(unix, windows, test))]
impl Drop for BuildActivity {
    fn drop(&mut self) {
        self.0.touch(Instant::now());
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Quiet means no compile or leased test binary holds a permit and no
/// wrapper request arrived for [`QUIET_AFTER`]. Unreadable permit slots are
/// not quiet.
pub(crate) fn is_quiet(permits: Option<u32>, since_last_request: Duration) -> bool {
    permits == Some(0) && since_last_request >= QUIET_AFTER
}

/// The time of the last build request once the builds have stopped, which
/// names the quiet spell, and `None` while they run: no request or accepted
/// work for [`QUIET_AFTER`], no hinted sweep pending and no permit held. The
/// cheap checks come first; `permits` is a walk of the slot files.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub(crate) fn quiet_since(
    clock: &RequestClock,
    sweep_pending: bool,
    permits: impl FnOnce() -> Option<u32>,
) -> Option<u64> {
    let since = clock.last_request_ms();
    let idle = clock.idle_for();
    let quiet = idle >= QUIET_AFTER && !sweep_pending && is_quiet(permits(), idle);
    quiet.then_some(since)
}

/// What asked for the maintenance.
#[derive(Clone, Copy)]
pub(crate) enum Trigger<'a> {
    Periodic(&'a RequestClock),
    Shutdown,
}

impl Trigger<'_> {
    /// Time since the last request. The shutdown request itself just arrived,
    /// so its age is waived.
    pub(crate) fn idle_for(self) -> Duration {
        match self {
            Trigger::Periodic(clock) => clock.idle_for(),
            Trigger::Shutdown => Duration::MAX,
        }
    }
}

pub(crate) fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// One maintenance pass. Blocking: call from `spawn_blocking`. The steps log
/// their own failures; one failing does not stop the other. The dedup slice
/// runs only when the earlier steps left the gap free.
pub(crate) fn run(config: &Config, trigger: Trigger<'_>) {
    let heal = crate::blob_heal::run(config, trigger);
    let compact = crate::index_compact::run(config, trigger);
    let discovered = crate::worktree_discovery::run(config, trigger);
    let cleaned = crate::target_cleanup::run(config, trigger);
    if gap_still_free(heal.as_ref(), compact.as_ref(), discovered, cleaned) {
        crate::target_dedup::idle_slice(config, trigger);
    }
}

/// The clone slice waits for a check that did not already rewrite the index,
/// discover targets or clean them. A skipped or busy index still counts as
/// free: those returns are a few queries. An error does not.
fn gap_still_free(
    heal: Option<&crate::blob_heal::Outcome>,
    compact: Option<&crate::index_compact::Outcome>,
    discovered: bool,
    cleaned: bool,
) -> bool {
    !discovered
        && !cleaned
        && heal.is_some_and(heal_left_the_gap)
        && compact.is_some_and(compact_left_the_gap)
}

fn heal_left_the_gap(outcome: &crate::blob_heal::Outcome) -> bool {
    matches!(
        outcome,
        crate::blob_heal::Outcome::NotNeeded
            | crate::blob_heal::Outcome::Skipped(_)
            | crate::blob_heal::Outcome::IndexBusy
    )
}

fn compact_left_the_gap(outcome: &crate::index_compact::Outcome) -> bool {
    matches!(
        outcome,
        crate::index_compact::Outcome::NotNeeded | crate::index_compact::Outcome::Skipped(_)
    )
}

/// Check shortly after daemon start, then every few minutes. A check that
/// finds nothing to do costs two index opens, one aggregate query over the
/// blob tables and three PRAGMAs. With `auto_share_target_files` on, a quiet
/// check also runs one short clone slice over the tracked targets.
pub(crate) fn spawn_periodic(
    config: Config,
    clock: Arc<RequestClock>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        tokio::time::sleep(FIRST_CHECK_AFTER).await;
        let mut interval = tokio::time::interval(CHECK_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let config = config.clone();
            let clock = clock.clone();
            let task = tokio::task::spawn_blocking(move || run(&config, Trigger::Periodic(&clock)));
            if let Err(error) = task.await {
                tracing::warn!("store maintenance task panicked: {error}");
            }
        }
    })
}

/// The shutdown pass: quiet rules only, so a contended index yields at once.
/// Target cleanup runs with its own shutdown time limit.
pub(crate) async fn run_at_shutdown(config: Config) {
    let before = config.clone();
    let gap_free = match tokio::task::spawn_blocking(move || {
        let heal = crate::blob_heal::run(&before, Trigger::Shutdown);
        let compact = crate::index_compact::run(&before, Trigger::Shutdown);
        let discovered = crate::worktree_discovery::run(&before, Trigger::Shutdown);
        gap_still_free(heal.as_ref(), compact.as_ref(), discovered, false)
    })
    .await
    {
        Ok(free) => free,
        Err(error) => {
            tracing::warn!("store maintenance task panicked: {error}");
            return;
        }
    };
    let cleaned = crate::target_cleanup::run_at_shutdown(config.clone()).await;
    if gap_free && cleaned == Some(false) {
        let task = tokio::task::spawn_blocking(move || {
            crate::target_dedup::idle_slice(&config, Trigger::Shutdown);
        });
        if let Err(error) = task.await {
            tracing::warn!("store maintenance task panicked: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: Duration = Duration::from_secs(1);

    #[test]
    fn active_invocations_keep_maintenance_busy_until_every_owner_finishes() {
        let clock = Arc::new(RequestClock::idle());
        let first = clock.begin_activity();
        let second = clock.begin_activity();
        // Simulate a long compile without heartbeats, then another quiet window.
        clock.last_ms.store(0, Ordering::Relaxed);
        assert_eq!(clock.idle_for(), Duration::ZERO);
        std::thread::spawn(move || drop(first)).join().unwrap();
        clock.last_ms.store(0, Ordering::Relaxed);
        assert_eq!(clock.idle_for(), Duration::ZERO);
        drop(second);
        assert!(clock.idle_for() < Duration::from_secs(1));
        clock.last_ms.store(0, Ordering::Relaxed);
        assert!(clock.idle_for() >= QUIET_AFTER);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_quiet_spell_is_named_by_the_last_request_and_needs_every_check() {
        let no_permits = || Some(0);
        let clock = RequestClock::idle();
        clock.last_ms.store(1_234, Ordering::Relaxed);
        // `idle()` puts the clock's origin two quiet windows back.
        assert_eq!(quiet_since(&clock, false, no_permits), Some(1_234));
        assert_eq!(quiet_since(&clock, true, no_permits), None);
        assert_eq!(quiet_since(&clock, false, || Some(1)), None);
        assert_eq!(quiet_since(&clock, false, || None), None);
        // Busy clocks never walk the permit slots.
        let clock = RequestClock::new();
        assert_eq!(
            quiet_since(&clock, false, || panic!(
                "walked the permits of a busy clock"
            )),
            None
        );
        let clock = Arc::new(RequestClock::idle());
        let _activity = clock.begin_activity();
        clock.last_ms.store(0, Ordering::Relaxed);
        assert_eq!(quiet_since(&clock, false, no_permits), None);
    }

    #[test]
    fn schedule_is_the_documented_one() {
        assert_eq!(QUIET_AFTER, Duration::from_secs(60));
        assert_eq!(FIRST_CHECK_AFTER, Duration::from_secs(60));
        assert_eq!(CHECK_INTERVAL, Duration::from_secs(300));
        // 2026-01-01: a clock stuck at 0 would make every record look fresh.
        assert!(unix_now_secs() > 1_767_225_600);
    }

    #[test]
    fn quiet_needs_zero_permits_and_a_minute_without_requests() {
        assert!(is_quiet(Some(0), QUIET_AFTER));
        assert!(is_quiet(Some(0), Duration::MAX));
        assert!(!is_quiet(Some(0), QUIET_AFTER - SEC));
        assert!(!is_quiet(Some(1), QUIET_AFTER));
        assert!(!is_quiet(None, Duration::MAX));
    }

    #[test]
    fn request_clock_measures_time_since_the_latest_request() {
        let clock = RequestClock::new();
        let t0 = clock.origin;
        assert_eq!(clock.idle_at(t0), Duration::ZERO);
        assert_eq!(clock.idle_at(t0 + 90 * SEC), 90 * SEC);

        clock.touch(t0 + 30 * SEC);
        assert_eq!(clock.idle_at(t0 + 90 * SEC), 60 * SEC);
        // An older request must not move the mark back.
        clock.touch(t0 + 10 * SEC);
        assert_eq!(clock.idle_at(t0 + 90 * SEC), 60 * SEC);
        // A reading from before the last request is zero, not a wraparound.
        assert_eq!(clock.idle_at(t0 + 20 * SEC), Duration::ZERO);
        assert!(clock.idle_for() < 30 * SEC);
    }

    /// Both steps run in one pass, the heal first.
    #[test]
    #[cfg(unix)]
    fn one_pass_heals_the_blob_index_and_compacts_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().to_path_buf());
        let store = crate::store::Store::open(&config).unwrap();
        store
            .file_hash_cache()
            .db()
            .execute_batch(
                "INSERT INTO blobs (hash, size, refcount) VALUES ('unowned', 4096, 1);
                 CREATE TABLE legacy(payload BLOB);
                 INSERT INTO legacy VALUES (zeroblob(83886080));
                 DROP TABLE legacy;",
            )
            .unwrap();
        assert_eq!(store.blob_refcount_drift().unwrap().unowned, 1);
        let index = config.cache_dir.join("index.db");
        assert!(std::fs::metadata(&index).unwrap().len() >= 80 << 20);

        run(&config, Trigger::Shutdown);
        assert!(store.blob_refcount_drift().unwrap().is_clean());
        assert!(std::fs::metadata(&index).unwrap().len() < 8 << 20);
    }

    #[test]
    fn trigger_reports_request_age() {
        let fresh = RequestClock::new();
        assert!(Trigger::Periodic(&fresh).idle_for() < QUIET_AFTER);
        let idle = RequestClock::idle();
        let age = Trigger::Periodic(&idle).idle_for();
        assert!(age >= 2 * QUIET_AFTER && age < 3 * QUIET_AFTER, "{age:?}");
        assert_eq!(Trigger::Shutdown.idle_for(), Duration::MAX);
    }

    #[test]
    fn dedup_waits_for_a_check_that_did_not_already_work() {
        let idle_heal = crate::blob_heal::Outcome::NotNeeded;
        let idle_compact = crate::index_compact::Outcome::NotNeeded;
        assert!(gap_still_free(
            Some(&idle_heal),
            Some(&idle_compact),
            false,
            false
        ));
        assert!(!gap_still_free(None, Some(&idle_compact), false, false));
        assert!(!gap_still_free(Some(&idle_heal), None, false, false));
        assert!(!gap_still_free(
            Some(&idle_heal),
            Some(&idle_compact),
            false,
            true
        ));
        assert!(!gap_still_free(
            Some(&idle_heal),
            Some(&idle_compact),
            true,
            false
        ));

        let healed = crate::blob_heal::Outcome::Healed {
            probe: crate::store::BlobRefcountDrift::default(),
            removed: 0,
            repaired: crate::store::BlobIndexDrift::default(),
            swept: None,
            elapsed: Duration::ZERO,
        };
        assert!(!gap_still_free(
            Some(&healed),
            Some(&idle_compact),
            false,
            false
        ));
        let failed = crate::blob_heal::Outcome::Failed {
            reason: "unreadable".to_string(),
        };
        assert!(!gap_still_free(
            Some(&failed),
            Some(&idle_compact),
            false,
            false
        ));
        let compacted = crate::index_compact::Outcome::Attempted {
            mode: crate::index_compact::Mode::Quiet,
            result: crate::cache_key::IndexCompaction::NotNeeded,
            elapsed: Duration::ZERO,
        };
        assert!(!gap_still_free(
            Some(&idle_heal),
            Some(&compacted),
            false,
            false
        ));

        let skipped_heal = crate::blob_heal::Outcome::Skipped(crate::blob_heal::SkipReason::Busy);
        let skipped_compact =
            crate::index_compact::Outcome::Skipped(crate::index_compact::SkipReason::Busy);
        assert!(gap_still_free(
            Some(&skipped_heal),
            Some(&skipped_compact),
            false,
            false
        ));
        assert!(gap_still_free(
            Some(&crate::blob_heal::Outcome::IndexBusy),
            Some(&idle_compact),
            false,
            false
        ));
    }
}
