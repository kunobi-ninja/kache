//! Target directories the daemon removes without being asked.
//!
//! Builds through kache record the target directories they use. On a quiet
//! machine, or at daemon shutdown when overdue and no build holds a permit,
//! at most once an hour, the daemon removes the ones whose
//! workspace has been deleted (`[cache] auto_clean_orphaned_targets`, on by
//! default) and, when `[cache] auto_clean_idle_targets_days` is set, the ones
//! no build has used for that many days. A directory goes only after the
//! checks `kache clean --tracked --yes` makes: it is still the derived target
//! directory that was recorded, and no running build holds its lock. It is
//! first renamed aside and checked again, so a build that starts meanwhile
//! gets a fresh directory instead of one being deleted under it.
//!
//! A target directory that stays loses the build units no build used for
//! `[cache] auto_clean_unused_units_days` (30 by default; see
//! [`crate::unit_prune`]).
//!
//! A target found only through Git, which no build through kache has used,
//! is watched instead while the idle rule or the free-space floor is on: on a
//! local filesystem that shows reads, each check arms its units'
//! fingerprints, and it counts as idle from then until a build reads or
//! writes one (see [`idle_secs`]). It then goes by those rules as a whole;
//! its units are not pruned, and the deleted-workspace rule is for recorded
//! targets. With both rules off, the default, this cleanup leaves it alone
//! and its idle time is unknown. Target-file sharing
//! ([`crate::target_dedup`]) still replaces copies of stored blobs in it.
//!
//! With `[cache] auto_recover_targets` on, a volume below the free-space floor
//! (`auto_recover_min_free_bytes`)
//! first loses the units no build used for a day, from every target on it;
//! only then do whole targets idle for a day go, largest first, until the
//! volume is back above the floor. [`plan`] reports what the next pass would
//! do to one target, from the same checks.

pub(crate) mod pending;

use crate::config::Config;
use crate::maintenance::{Trigger, is_quiet, unix_now_secs};
use crate::store::{Store, TrackedTargetRoot};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

/// How often a quiet machine is checked.
const INTERVAL: Duration = Duration::from_secs(3600);
const DAY_SECS: u64 = 86_400;
/// Under disk pressure, a unit no build used for this long goes before any
/// whole target does.
const PRESSURE_UNIT_WINDOW: Duration = Duration::from_secs(DAY_SECS);
/// How long an orphaned target must also have gone unused, so a worktree
/// that is moved or recreated keeps its target.
const ORPHAN_GRACE_SECS: u64 = DAY_SECS;

/// Holds the Unix time of the last check, so a restarted daemon keeps the
/// hourly pace.
const LAST_CHECK_FILE: &str = "target-cleanup.last";

/// The last check recorded in `cache_dir`, `0` when there is none.
fn last_check(cache_dir: &Path) -> u64 {
    std::fs::read_to_string(cache_dir.join(LAST_CHECK_FILE))
        .ok()
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or(0)
}

/// When this process last checked each cache dir whose record it could not
/// write. On a full volume every write of the record fails; this keeps the
/// process to the same hourly pace.
static UNRECORDED: Mutex<BTreeMap<PathBuf, u64>> = Mutex::new(BTreeMap::new());

fn unrecorded() -> MutexGuard<'static, BTreeMap<PathBuf, u64>> {
    UNRECORDED.lock().unwrap_or_else(PoisonError::into_inner)
}

/// This process's last check of `cache_dir` without a record, `0` when
/// there is none.
fn last_unrecorded(cache_dir: &Path) -> u64 {
    unrecorded().get(cache_dir).copied().unwrap_or(0)
}

/// Why a target directory was removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Reason {
    /// Its workspace has been deleted.
    Orphaned,
    /// No build has used it for the configured number of days.
    Idle,
    /// The volume fell below its configured free-space floor.
    Pressure,
}

impl Reason {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            Reason::Orphaned => "its workspace was deleted",
            Reason::Idle => "no build used it within auto_clean_idle_targets_days",
            Reason::Pressure => "its volume fell below auto_recover_min_free_bytes",
        }
    }
}

/// Why `config` removes a target, if it does: `orphaned` when its workspace
/// is gone, `idle_secs` since a build last used it.
pub(crate) fn reason(config: &Config, orphaned: bool, idle_secs: i64) -> Option<Reason> {
    let idle = u64::try_from(idle_secs).unwrap_or(0);
    if orphaned && config.auto_clean_orphaned_targets && idle >= ORPHAN_GRACE_SECS {
        return Some(Reason::Orphaned);
    }
    let days = config.auto_clean_idle_targets_days;
    (days > 0 && idle >= days.saturating_mul(DAY_SECS)).then_some(Reason::Idle)
}

/// Seconds since a build last used `tracked` at `now`: since the build that
/// recorded it, or for a target found only through Git, since kache began
/// watching it with no build using it (see [`crate::unit_prune::unused_since`]).
/// A program it built that ran since counts as a use
/// ([`crate::target_runs`]).
/// A watch counts only on a local filesystem, when it began after this
/// directory was found, so a replaced directory starts over, and while a rule
/// watches discovered targets, so a record left from an earlier watch does
/// not. `None` when that is unknown, which keeps it from every time-based
/// rule.
pub(crate) fn idle_secs(config: &Config, tracked: &TrackedTargetRoot, now: i64) -> Option<i64> {
    if tracked.discovered {
        if !watches_discovered(config)
            || !watch_counts(crate::cache_fs::probe(&tracked.path).is_local)
        {
            return None;
        }
        let unused = crate::unit_prune::unused_since(&config.cache_dir, &tracked.path);
        return watched_idle(tracked, now, unused).map(|idle| since_run(tracked, idle, now));
    }
    Some(since_run(
        tracked,
        now.saturating_sub(tracked.last_seen).max(0),
        now,
    ))
}

/// `idle`, shortened when a program `tracked` built ran more recently.
fn since_run(tracked: &TrackedTargetRoot, idle: i64, now: i64) -> i64 {
    crate::target_runs::idle_since_run(idle, crate::target_runs::last_run(&tracked.path), now)
}

/// Whether any automatic target cleanup rule or free-space recovery is on.
pub(crate) fn enabled(config: &Config) -> bool {
    config.auto_clean_orphaned_targets
        || config.auto_clean_idle_targets_days > 0
        || config.auto_clean_unused_units_days > 0
        || config.auto_clean_superseded_executables > 0
        || config.auto_clean_outdated_units
        || recovers_free_space(config)
}

/// Whether a check at `now` should run: cleanup is on, an hour has passed
/// since `last`, and the machine is quiet. Shutdown waives request age but
/// still requires no active permits and the hourly record.
pub(crate) fn due(
    config: &Config,
    trigger: Trigger<'_>,
    permits: Option<u32>,
    last: u64,
    now: u64,
) -> bool {
    enabled(config) && waited(last, now) && is_quiet(permits, trigger.idle_for())
}

/// Maximum time daemon shutdown waits for target cleanup before continuing.
/// Fits inside the 35 s daemon restart wait alongside handler, prefetch,
/// upload, and runtime shutdown budgets.
pub(crate) const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn past_deadline(deadline: Option<std::time::Instant>) -> bool {
    deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline)
}

/// The shutdown target-cleanup pass for short-lived daemons: runs only when
/// overdue and no active compile or test lease holds a permit, bounded by
/// [`SHUTDOWN_TIMEOUT`]. Returns `Some(walked)` when it finished in time, or
/// `None` when it timed out or panicked.
pub(crate) async fn run_at_shutdown(config: Config) -> Option<bool> {
    run_at_shutdown_within(SHUTDOWN_TIMEOUT, move |deadline| {
        run_until(&config, Trigger::Shutdown, Some(deadline))
    })
    .await
}

async fn run_at_shutdown_within(
    timeout: Duration,
    work: impl FnOnce(std::time::Instant) -> bool + Send + 'static,
) -> Option<bool> {
    let deadline = std::time::Instant::now() + timeout;
    let task = tokio::task::spawn_blocking(move || work(deadline));
    match tokio::time::timeout(timeout, task).await {
        Ok(Ok(walked)) => Some(walked),
        Ok(Err(error)) => {
            tracing::warn!("target cleanup task panicked: {error}");
            None
        }
        Err(_) => {
            tracing::warn!("shutdown target cleanup reached its time limit; continuing shutdown");
            None
        }
    }
}

/// Whether an hour has passed since a check at `last`, `0` for none. A clock
/// set back behind it does not stop the checks.
fn waited(last: u64, now: u64) -> bool {
    last == 0 || now < last || now - last >= INTERVAL.as_secs()
}

/// The maintenance step. Logs what it removed.
///
/// `true` when this call walked targets. The dedup slice stays out of that
/// gap.
pub(crate) fn run(config: &Config, trigger: Trigger<'_>) -> bool {
    run_until(config, trigger, None)
}

fn run_until(config: &Config, trigger: Trigger<'_>, deadline: Option<std::time::Instant>) -> bool {
    let now = unix_now_secs();
    let permits = crate::scheduler::permits_in_use(&config.cache_dir);
    if !due(config, trigger, permits, last_check(&config.cache_dir), now)
        || !waited(last_unrecorded(&config.cache_dir), now)
    {
        return false;
    }
    let record = config.cache_dir.join(LAST_CHECK_FILE);
    // A full volume refuses the record just when cleanup is needed most:
    // clean anyway, and keep this process hourly from memory instead.
    if let Err(error) = crate::atomic::atomic_replace(&record, now.to_string().as_bytes()) {
        tracing::warn!(
            "cannot record the target directory cleanup time, cleaning anyway: {error:#}"
        );
        unrecorded().insert(config.cache_dir.clone(), now);
    }
    match sweep_until(config, now, deadline) {
        Ok(swept) => {
            for (path, reason) in swept.removed {
                tracing::info!(
                    "removed target directory {} because {}",
                    path.display(),
                    reason.describe()
                );
            }
            for (path, pruned) in swept.pruned {
                tracing::info!(
                    "removed {} unused build units ({}) from {}",
                    pruned.units,
                    bytesize::ByteSize(pruned.bytes),
                    path.display()
                );
            }
            for (path, bytes) in swept.reclaimed {
                tracing::info!(
                    "target recovery returned about {} of free space from {}",
                    bytesize::ByteSize(bytes),
                    path.display()
                );
            }
        }
        Err(error) => tracing::warn!("target directory cleanup failed: {error:#}"),
    }
    true
}

/// What one sweep did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Swept {
    /// Target directories removed, and why.
    pub(crate) removed: Vec<(PathBuf, Reason)>,
    /// Target directories that stayed and lost unused units.
    pub(crate) pruned: Vec<(PathBuf, crate::unit_prune::Pruned)>,
    /// Observed free-space increase after each pressure-driven prune or removal.
    pub(crate) reclaimed: Vec<(PathBuf, u64)>,
}

/// Builds kept per executable by superseded-executable cleanup, `0` when off.
fn superseded_keep(config: &Config) -> usize {
    usize::try_from(config.auto_clean_superseded_executables).unwrap_or(usize::MAX)
}

/// How long a unit may go unused before it is removed, `None` when
/// unused-unit cleanup is off or the window cannot be expressed.
pub(crate) fn unit_window(days: u64) -> Option<Duration> {
    (days > 0)
        .then(|| days.checked_mul(DAY_SECS))
        .flatten()
        .map(Duration::from_secs)
}

/// Remove every tracked target directory `config` selects at `now`, and the
/// unused units of those that stay. A registry row whose directory is gone,
/// moved or no longer a derived target directory is forgotten; a directory a
/// running build holds is kept for the next check. A row is forgotten only
/// while it records the directory it was judged by: one a build wrote during
/// the sweep stays.
#[cfg(test)]
pub(crate) fn sweep(config: &Config, now: u64) -> anyhow::Result<Swept> {
    sweep_until(config, now, None)
}

fn sweep_until(
    config: &Config,
    now: u64,
    deadline: Option<std::time::Instant>,
) -> anyhow::Result<Swept> {
    let store = Store::open(config)?;
    pending::finish_until(&config.cache_dir, false, deadline);
    let programs = crate::target_processes::ActivePrograms::default();
    let window = unit_window(config.auto_clean_unused_units_days);
    let at = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(now);
    let now = i64::try_from(now).unwrap_or(i64::MAX);
    let mut swept = Swept::default();
    for tracked in store.tracked_target_roots(0)? {
        if past_deadline(deadline) {
            return Ok(swept);
        }
        // A directory that is gone has nothing left to clean. A build, or Git
        // discovery, records it again if it comes back.
        if std::fs::symlink_metadata(&tracked.path)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            forget(&store, &tracked.path, tracked.identity);
            continue;
        }
        if programs.uses(&tracked.path) {
            continue;
        }
        if tracked.discovered {
            let replaced = crate::machine::directory_identity(&tracked.path)
                .is_some_and(|identity| identity != tracked.identity);
            if replaced {
                forget(&store, &tracked.path, tracked.identity);
                continue;
            }
            // No rule could remove it: leave its fingerprints and Cargo
            // locks alone.
            if !watches_discovered(config) {
                continue;
            }
            if should_watch(intact(&tracked), crate::cli::target_in_use(&tracked.path)) {
                let found = found_at(tracked.first_seen);
                crate::unit_prune::watch(&config.cache_dir, &tracked.path, at, found);
            }
        }
        let Some(idle) = idle_secs(config, &tracked, now) else {
            continue;
        };
        let orphaned = orphaned(
            &tracked,
            crate::cli::workspace_is_gone(&tracked.workspace_root),
        );
        let intact = intact(&tracked);
        let Some(reason) = reason(config, orphaned, idle) else {
            if intact && !tracked.discovered {
                let mut pruned = outdated_units(config, &tracked)
                    + crate::unit_prune::prune_superseded(
                        &config.cache_dir,
                        &tracked.path,
                        superseded_keep(config),
                    );
                if let Some(window) = window {
                    pruned = pruned + prune_units(config, &tracked, window, at);
                }
                if pruned.units > 0 {
                    swept.pruned.push((tracked.path, pruned));
                }
            }
            continue;
        };
        if !intact {
            forget(&store, &tracked.path, tracked.identity);
            continue;
        }
        if crate::cli::target_in_use(&tracked.path) {
            continue;
        }
        let recorded = || recorded_since(&store, &tracked.path, tracked.last_seen);
        match remove_unless(
            &tracked.path,
            tracked.identity,
            now,
            &config.cache_dir,
            recorded,
        ) {
            Ok(true) => {
                forget(&store, &tracked.path, tracked.identity);
                swept.removed.push((tracked.path, reason));
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(
                "could not remove target directory {}: {error}",
                tracked.path.display()
            ),
        }
    }
    // Pruning re-arms what it keeps, which would hide how long a target went
    // unused; note that first. Only the free-space floor reads it, and the
    // walk reads every armed target's fingerprints.
    if past_deadline(deadline) {
        return Ok(swept);
    }
    let mut unused = std::collections::HashMap::<PathBuf, Option<SystemTime>>::new();
    if recovers_free_space(config) {
        for tracked in store.tracked_target_roots(0)? {
            if past_deadline(deadline) {
                return Ok(swept);
            }
            let since = crate::unit_prune::unused_since(&config.cache_dir, &tracked.path);
            unused.insert(tracked.path, since);
        }
    }
    let used = prune_under_pressure(config, &store, at, &mut swept, &programs, deadline)?;
    recover_under_pressure(
        config, &store, now, &unused, &used, &mut swept, &programs, deadline,
    )?;
    crate::target_use::prune_locks(&config.cache_dir);
    Ok(swept)
}

/// Whether a build or Git discovery recorded `path` after the sweep read its
/// row. The sweep reads its rows once, so a build that ran while it deleted
/// an earlier target can leave one stale, and a directory that build
/// recreated can get the old inode back. A row that cannot be read counts as
/// recorded.
fn recorded_since(store: &Store, path: &Path, last_seen: i64) -> bool {
    !matches!(store.target_root_last_seen(path), Ok(Some(seen)) if seen <= last_seen)
}

/// Drop `path` from the target registry while its row still records
/// `identity`, so a directory a build recorded since the sweep read the row
/// stays tracked. A full volume can refuse the write; the stale row that
/// leaves is no reason to end the pass.
fn forget(store: &Store, path: &Path, identity: crate::machine::PathIdentity) {
    if let Err(error) = store.forget_target_root_with_identity(path, identity) {
        tracing::warn!(
            "could not forget target directory {}: {error:#}",
            path.display()
        );
    }
}

/// Still the recorded, derived target directory, and not a source tree.
fn intact(tracked: &TrackedTargetRoot) -> bool {
    crate::machine::target_root_is_safe(&tracked.path, &tracked.workspace_root)
        && crate::machine::directory_identity(&tracked.path) == Some(tracked.identity)
        && !looks_like_a_source_root(&tracked.path)
}

/// What the daemon's next quiet pass would do to one tracked target.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(crate) struct Plan {
    /// Why the whole target would go. Under pressure it goes only if its
    /// volume is still below the floor once unused units are pruned.
    pub(crate) remove: Option<Reason>,
    /// Unused build units that would go while the target stays.
    pub(crate) units: crate::unit_prune::Pruned,
}

/// What [`sweep`] would do to `tracked` at `now`, from the same checks,
/// without changing anything.
pub(crate) fn plan(config: &Config, tracked: &TrackedTargetRoot, now: u64) -> Plan {
    if crate::target_processes::ActivePrograms::default().uses(&tracked.path) {
        return Plan::default();
    }
    let at = SystemTime::UNIX_EPOCH + Duration::from_secs(now);
    let now = i64::try_from(now).unwrap_or(i64::MAX);
    let Some(idle) = idle_secs(config, tracked, now) else {
        return Plan::default();
    };
    let intact = intact(tracked);
    let orphaned = orphaned(
        tracked,
        crate::cli::workspace_is_gone(&tracked.workspace_root),
    );
    let reason = reason(config, orphaned, idle);
    if let Some(reason) = reason.filter(|_| intact && !crate::cli::target_in_use(&tracked.path)) {
        return Plan {
            remove: Some(reason),
            ..Plan::default()
        };
    }
    if !intact {
        return Plan::default();
    }
    let pressured = under_pressure(config, tracked);
    let window = unit_plan_window(
        pressured,
        reason.is_some(),
        unit_window(config.auto_clean_unused_units_days),
    );
    Plan {
        remove: (pressured
            && pressure_eligible(config, tracked, now)
            && crate::cli::target_reclaimable_bytes(&tracked.path) > 0)
            .then_some(Reason::Pressure),
        units: if tracked.discovered {
            Default::default()
        } else {
            // A target selected for removal but kept for now is not pruned.
            let keep = if reason.is_some() {
                0
            } else {
                superseded_keep(config)
            };
            let outdated = if reason.is_some() || !config.auto_clean_outdated_units {
                Default::default()
            } else {
                crate::unit_outdated::preview(&tracked.path, &tracked.workspace_root)
            };
            outdated
                + crate::unit_prune::preview_superseded(&tracked.path, keep)
                + window.map_or_else(Default::default, |window| {
                    preview_units(config, tracked, window, at)
                })
        },
    }
}

/// Remove the outdated units of a target that stays, when that cleanup is on.
fn outdated_units(config: &Config, tracked: &TrackedTargetRoot) -> crate::unit_prune::Pruned {
    if !config.auto_clean_outdated_units {
        return Default::default();
    }
    crate::unit_outdated::prune(&config.cache_dir, &tracked.path, &tracked.workspace_root)
}

fn prune_units(
    config: &Config,
    tracked: &TrackedTargetRoot,
    window: Duration,
    at: SystemTime,
) -> crate::unit_prune::Pruned {
    let incremental =
        crate::incremental_policy::prune_stale(&config.cache_dir, &tracked.path, window, at);
    let mut pruned = if config.target_liveness {
        crate::target_liveness::prune(
            config,
            &tracked.path,
            &tracked.workspace_root,
            Some(window),
            at,
        )
        .unwrap_or_default()
    } else {
        crate::unit_prune::prune(&config.cache_dir, &tracked.path, window, at)
    };
    pruned.units += incremental.units;
    pruned.bytes += incremental.bytes;
    pruned
}

fn preview_units(
    config: &Config,
    tracked: &TrackedTargetRoot,
    window: Duration,
    at: SystemTime,
) -> crate::unit_prune::Pruned {
    let incremental = crate::incremental_policy::preview_stale(&tracked.path, window, at);
    let mut pruned = if config.target_liveness {
        let plan = crate::target_liveness::preview_window(
            config,
            &tracked.path,
            &tracked.workspace_root,
            Some(window),
            at,
        );
        crate::unit_prune::Pruned {
            units: plan.units,
            bytes: plan.bytes,
            used: plan.protected,
        }
    } else {
        crate::unit_prune::preview(&config.cache_dir, &tracked.path, window, at)
    };
    pruned.units += incremental.units;
    pruned.bytes += incremental.bytes;
    pruned
}

/// The unit window a pass judges a staying target by: a day under pressure,
/// otherwise the configured one, and none for a target it would have removed
/// but a build held.
fn unit_plan_window(
    pressured: bool,
    selected: bool,
    configured: Option<Duration>,
) -> Option<Duration> {
    if pressured {
        Some(PRESSURE_UNIT_WINDOW)
    } else if selected {
        None
    } else {
        configured
    }
}

/// Whether `tracked` is a recorded target on a local volume below the
/// configured free-space floor.
fn under_pressure(config: &Config, tracked: &TrackedTargetRoot) -> bool {
    if !recovers_free_space(config) {
        return false;
    }
    let floor = config.auto_recover_min_free_bytes;
    let Some(true) = crate::cache_fs::probe(&tracked.path).is_local else {
        return false;
    };
    kache_fs::volume_usage(&tracked.path)
        .is_some_and(|usage| floor <= usage.total && volume_below_floor(usage.free, floor))
}

/// On a volume below the floor, remove the units no build used for a day
/// from each target on it, until the volume is back above the floor.
/// Returns the targets in which pruning found a unit a build had used since
/// the last arming: whatever the earlier snapshot said, those are in use.
fn prune_under_pressure(
    config: &Config,
    store: &Store,
    at: SystemTime,
    swept: &mut Swept,
    programs: &crate::target_processes::ActivePrograms,
    deadline: Option<std::time::Instant>,
) -> anyhow::Result<std::collections::HashSet<PathBuf>> {
    let mut used = std::collections::HashSet::new();
    for tracked in store.tracked_target_roots(0)? {
        if past_deadline(deadline) {
            break;
        }
        // A discovered target goes whole: pruning would re-arm it and reset
        // the watch that decides whether it may go.
        if tracked.discovered
            || !under_pressure(config, &tracked)
            || !intact(&tracked)
            || programs.uses(&tracked.path)
        {
            continue;
        }
        let Some(before) = kache_fs::volume_usage(&tracked.path) else {
            continue;
        };
        let pruned = prune_units(config, &tracked, PRESSURE_UNIT_WINDOW, at);
        if kept_used(&pruned) {
            used.insert(tracked.path.clone());
        }
        if pruned.units == 0 {
            continue;
        }
        let freed = kache_fs::volume_usage(&tracked.path)
            .map_or(0, |after| after.free.saturating_sub(before.free));
        swept.reclaimed.push((tracked.path.clone(), freed));
        swept.pruned.push((tracked.path, pruned));
    }
    Ok(used)
}

struct PressureCandidate {
    path: PathBuf,
    workspace_root: PathBuf,
    identity: crate::machine::PathIdentity,
    last_seen: i64,
    reclaimable: u64,
    idle: i64,
}

/// How long `tracked` has gone unused as kache has observed it, for the
/// free-space rule. A build that compiles nothing leaves `last_seen` alone but
/// still reads the units' fingerprints, so a target holding units must also
/// have gone unused since they were last armed (`unused`, from
/// [`crate::unit_prune::unused_since`]); one never armed, or read since, does
/// not qualify. A recorded target holding no unit cannot be used without
/// compiling, which records it again, so it goes by the last build through
/// kache alone; a discovered one holding none has nothing to observe and
/// never qualifies.
fn observed_idle(
    tracked: &TrackedTargetRoot,
    now: i64,
    unused: Option<SystemTime>,
    local: bool,
    has_units: bool,
) -> Option<i64> {
    if tracked.discovered {
        return local.then(|| watched_idle(tracked, now, unused)).flatten();
    }
    let recorded = now.saturating_sub(tracked.last_seen).max(0);
    if !has_units {
        return Some(recorded);
    }
    Some(watched_idle(tracked, now, unused)?.min(recorded))
}

/// The filesystem facts [`observed_idle`] judges `tracked` by: whether a
/// watch counts there, and whether it holds any unit.
fn observed_idle_at(
    tracked: &TrackedTargetRoot,
    now: i64,
    unused: Option<SystemTime>,
) -> Option<i64> {
    let local = watch_counts(crate::cache_fs::probe(&tracked.path).is_local);
    let has_units = !crate::unit_prune::profiles(&tracked.path).is_empty();
    observed_idle(tracked, now, unused, local, has_units).map(|idle| since_run(tracked, idle, now))
}

/// Seconds since `unused`, the arming no build has used `tracked` since; for
/// a discovered target only when that arming came after it was found.
fn watched_idle(tracked: &TrackedTargetRoot, now: i64, unused: Option<SystemTime>) -> Option<i64> {
    let since = unused?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    let since = i64::try_from(since).ok()?;
    if tracked.discovered && since < tracked.first_seen {
        return None;
    }
    Some(now.saturating_sub(since).max(0))
}

/// Whether a watch counts on a filesystem whose locality probe said
/// `is_local`: only on one known to be local, where Cargo locks its build
/// directories.
fn watch_counts(is_local: Option<bool>) -> bool {
    is_local == Some(true)
}

/// Whether discovered targets are watched at all: only the idle rule and
/// target recovery read the watch, and both are off by default.
fn watches_discovered(config: &Config) -> bool {
    config.auto_clean_idle_targets_days > 0 || recovers_free_space(config)
}

/// Whether free-space recovery may remove targets: a floor is set and
/// `auto_recover_targets` is on. The floor alone only evicts cache entries.
fn recovers_free_space(config: &Config) -> bool {
    config.auto_recover_targets && config.auto_recover_min_free_bytes > 0
}

/// Whether to watch a discovered target: it is still the recorded target
/// directory, and no build holds it, which could keep a fingerprint unarmed.
fn should_watch(intact: bool, in_use: bool) -> bool {
    intact && !in_use
}

/// When a target first seen at `first_seen` (Unix seconds) was found.
fn found_at(first_seen: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(u64::try_from(first_seen).unwrap_or(0))
}

/// Whether a target whose workspace `gone` counts as orphaned: only a recorded
/// one, since Git discovery saw no build there.
fn orphaned(tracked: &TrackedTargetRoot, gone: bool) -> bool {
    !tracked.discovered && gone
}

/// Whether pressure pruning kept a unit because a build used it.
fn kept_used(pruned: &crate::unit_prune::Pruned) -> bool {
    pruned.used > 0
}

/// The daemon's whole-target pressure policy, also used by `kache targets`
/// to preview which paths it may remove on its next quiet pass.
pub(crate) fn pressure_eligible(config: &Config, tracked: &TrackedTargetRoot, now: i64) -> bool {
    let unused = crate::unit_prune::unused_since(&config.cache_dir, &tracked.path);
    pressure_eligible_with(config, tracked, now, unused)
}

fn pressure_eligible_with(
    config: &Config,
    tracked: &TrackedTargetRoot,
    now: i64,
    unused: Option<SystemTime>,
) -> bool {
    observed_idle_at(tracked, now, unused).is_some_and(|idle| idle >= DAY_SECS as i64)
        && under_pressure(config, tracked)
        && intact(tracked)
        && !crate::cli::target_in_use(&tracked.path)
}

fn volume_below_floor(free: u64, floor: u64) -> bool {
    free < floor
}

/// Remove older build targets on volumes below the explicitly configured
/// free-space floor. Every candidate is rescanned and revalidated at removal.
fn recover_under_pressure(
    config: &Config,
    store: &Store,
    now: i64,
    unused: &std::collections::HashMap<PathBuf, Option<SystemTime>>,
    used: &std::collections::HashSet<PathBuf>,
    swept: &mut Swept,
    programs: &crate::target_processes::ActivePrograms,
    deadline: Option<std::time::Instant>,
) -> anyhow::Result<()> {
    if !recovers_free_space(config) {
        return Ok(());
    }
    let floor = config.auto_recover_min_free_bytes;
    let mut candidates = Vec::new();
    for tracked in store.tracked_target_roots(0)? {
        if past_deadline(deadline) {
            return Ok(());
        }
        let since = unused.get(&tracked.path).copied().flatten();
        if used.iter().any(|path| path.starts_with(&tracked.path))
            || !pressure_eligible_with(config, &tracked, now, since)
            || programs.uses(&tracked.path)
        {
            continue;
        }
        let reclaimable = crate::cli::target_reclaimable_bytes(&tracked.path);
        if reclaimable == 0 {
            continue;
        }
        let idle = observed_idle_at(&tracked, now, since).unwrap_or(0);
        candidates.push(PressureCandidate {
            path: tracked.path,
            workspace_root: tracked.workspace_root,
            identity: tracked.identity,
            last_seen: tracked.last_seen,
            reclaimable,
            idle,
        });
    }
    candidates.sort_by_key(|candidate| {
        (
            std::cmp::Reverse(candidate.reclaimable),
            std::cmp::Reverse(candidate.idle),
        )
    });
    let mut stalled_volumes = std::collections::HashSet::new();
    for candidate in candidates {
        if past_deadline(deadline) {
            break;
        }
        if stalled_volumes.contains(&candidate.identity.device) {
            continue;
        }
        let Some(parent) = candidate.path.parent() else {
            continue;
        };
        let Some(before) = kache_fs::volume_usage(parent) else {
            continue;
        };
        if !volume_below_floor(before.free, floor) {
            continue;
        }
        if !crate::machine::target_root_is_safe(&candidate.path, &candidate.workspace_root) {
            continue;
        }
        if looks_like_a_source_root(&candidate.path) {
            continue;
        }
        if crate::cli::target_in_use(&candidate.path) {
            continue;
        }
        let recorded = || recorded_since(store, &candidate.path, candidate.last_seen);
        match remove_unless(
            &candidate.path,
            candidate.identity,
            now,
            &config.cache_dir,
            recorded,
        ) {
            Ok(true) => {
                forget(store, &candidate.path, candidate.identity);
                let freed = kache_fs::volume_usage(parent)
                    .map_or(0, |after| after.free.saturating_sub(before.free));
                record_stalled_volume(&mut stalled_volumes, candidate.identity.device, freed);
                swept.reclaimed.push((candidate.path.clone(), freed));
                swept.removed.push((candidate.path, Reason::Pressure));
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(
                "could not recover target directory {}: {error}",
                candidate.path.display()
            ),
        }
    }
    Ok(())
}

fn record_stalled_volume(stalled: &mut std::collections::HashSet<u64>, device: u64, freed: u64) {
    if freed == 0 {
        stalled.insert(device);
    }
}

/// A directory holding a manifest or a repository is a source tree, never
/// a target directory, however it is spelled.
fn looks_like_a_source_root(path: &Path) -> bool {
    ["Cargo.toml", ".git"]
        .iter()
        .any(|name| std::fs::symlink_metadata(path.join(name)).is_ok())
}

/// [`remove_unless`] for a row no build records again.
#[cfg(test)]
fn remove(
    target: &Path,
    expected: crate::machine::PathIdentity,
    now: i64,
    cache_dir: &Path,
) -> std::io::Result<bool> {
    remove_unless(target, expected, now, cache_dir, || false)
}

/// Rename `target` aside, check no build holds it, then delete it. A build
/// that took its lock before the rename is found, and the directory is
/// renamed back; one that starts after the rename creates a new directory
/// and may record it before the deletion ends, so callers forget the row
/// only while it still records `expected`. Nothing is removed when
/// `recorded` says a build recorded `target` since the caller read its row;
/// it is asked once builds are held off.
/// `Ok(false)` when a build holds it, before or after the rename.
fn remove_unless(
    target: &Path,
    expected: crate::machine::PathIdentity,
    now: i64,
    cache_dir: &Path,
    recorded: impl FnOnce() -> bool,
) -> std::io::Result<bool> {
    remove_after_rename(
        target,
        expected,
        now,
        cache_dir,
        recorded,
        |_| {},
        |aside| {
            #[cfg(test)]
            tests::while_deleting();
            std::fs::remove_dir_all(aside)
        },
    )
}

fn remove_after_rename(
    target: &Path,
    expected: crate::machine::PathIdentity,
    now: i64,
    cache_dir: &Path,
    recorded: impl FnOnce() -> bool,
    after_rename: impl FnOnce(&Path),
    delete: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<bool> {
    let Some(reservation) = crate::target_use::try_exclusive(cache_dir, target)? else {
        return Ok(false);
    };
    if crate::machine::directory_identity(target) != Some(expected) || recorded() {
        return Ok(false);
    }
    let removal = pending::Pending::begin(cache_dir, target, expected, now);
    let aside = removal.aside.as_path();
    if let Err(error) = std::fs::rename(target, aside) {
        removal.forget();
        return refused(error, crate::cli::target_in_use(target));
    }
    after_rename(aside);
    let unchanged = crate::machine::directory_identity(aside) == Some(expected)
        && std::fs::symlink_metadata(aside).is_ok_and(|meta| meta.file_type().is_dir());
    if !unchanged || keep_renamed_target(aside) {
        if std::fs::symlink_metadata(target).is_err() {
            std::fs::rename(aside, target)?;
            removal.forget();
        }
        return Ok(false);
    }
    // A build that starts now gets a new directory and never sees this one,
    // so it need not wait for the deletion.
    drop(reservation);
    delete(aside)?;
    removal.forget();
    Ok(true)
}

fn keep_renamed_target(aside: &Path) -> bool {
    looks_like_a_source_root(aside)
        || crate::cli::target_in_use(aside)
        || crate::target_processes::ActivePrograms::default().uses(aside)
}

/// A rename that fails while a build holds the directory means it is in
/// use: Windows refuses to rename a directory a build has files open in.
fn refused(error: std::io::Error, held: bool) -> std::io::Result<bool> {
    if held { Ok(false) } else { Err(error) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maintenance::RequestClock;
    use std::path::Path;

    fn config(cache: &Path, orphans: bool, days: u64) -> Config {
        let mut config = crate::test_support::test_config(cache.to_path_buf());
        config.auto_clean_orphaned_targets = orphans;
        config.auto_clean_idle_targets_days = days;
        config
    }

    thread_local! {
        /// What runs on this thread while [`remove`] deletes a renamed
        /// target, after it has let builds through.
        static WHILE_DELETING: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::Cell::new(None) };
    }

    pub(super) fn while_deleting() {
        if let Some(run) = WHILE_DELETING.take() {
            run();
        }
    }

    #[test]
    #[cfg(unix)]
    fn precise_cleanup_keeps_units_without_receipts_instead_of_falling_back_to_atime() {
        let dir = tempfile::tempdir().unwrap();
        if !crate::unit_prune::reads_visible(dir.path()) {
            return;
        }
        let mut policy = config(&dir.path().join("cache"), false, 0);
        let store = Store::open(&policy).unwrap();
        let (_, target) = tracked_target(&store, dir.path(), "live");
        let unit = old_unit(&target, "0123456789abcdef");
        let tracked = root_of(&store, &target);
        let now = unix_now_secs();
        let window = Duration::from_secs(30 * DAY_SECS);
        let armed = SystemTime::UNIX_EPOCH + Duration::from_secs(now - 40 * DAY_SECS);
        assert_eq!(prune_units(&policy, &tracked, window, armed).units, 0);
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(now);
        assert_eq!(preview_units(&policy, &tracked, window, at).units, 1);
        policy.target_liveness = true;
        assert_eq!(
            preview_units(&policy, &tracked, window, at),
            Default::default()
        );
        assert_eq!(
            prune_units(&policy, &tracked, window, at),
            Default::default()
        );
        assert!(unit.exists());
        policy.target_liveness = false;
        assert_eq!(prune_units(&policy, &tracked, window, at).units, 1);
        assert!(!unit.exists());
    }

    /// A workspace under `root` with a Cargo target directory kache tracks.
    fn tracked_target(store: &Store, root: &Path, name: &str) -> (PathBuf, PathBuf) {
        let workspace = root.join(name);
        let target = workspace.join("target");
        std::fs::create_dir_all(target.join("debug")).unwrap();
        std::fs::write(
            target.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        store.remember_target_root(&target, &workspace).unwrap();
        (workspace, target)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_program_started_directly_keeps_an_idle_target_and_its_plan() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let config = config(cache.path(), false, 1);
        let store = Store::open(&config).unwrap();
        let (_, target) = tracked_target(&store, root.path(), "project");
        age_target(&store, &target, 2 * 86_400);
        let child = crate::target_processes::tests::RunningProgram::start(&target);
        let now = unix_now_secs();
        let tracked = root_of(&store, &target);
        assert_eq!(plan(&config, &tracked, now), Plan::default());
        assert_eq!(sweep(&config, now).unwrap(), Swept::default());
        assert!(target.exists());
        drop(child);
        assert_eq!(plan(&config, &tracked, now).remove, Some(Reason::Idle));
        assert_eq!(
            sweep(&config, now).unwrap().removed,
            vec![(target.clone(), Reason::Idle)]
        );
        assert!(!target.exists());
    }

    #[test]
    fn a_program_run_since_the_last_build_keeps_an_idle_target() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let config = config(cache.path(), false, 1);
        let store = Store::open(&config).unwrap();
        let (_, target) = tracked_target(&store, root.path(), "project");
        age_target(&store, &target, 3 * 86_400);
        let app = target
            .join("debug")
            .join(if cfg!(windows) { "app.exe" } else { "app" });
        std::fs::write(&app, b"program").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&app, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let now = unix_now_secs();
        let at = |secs_ago: u64| filetime::FileTime::from_unix_time((now - secs_ago) as i64, 0);
        filetime::set_file_times(&app, at(3_600), at(3 * 86_400)).unwrap();
        let tracked = root_of(&store, &target);
        assert_eq!(idle_secs(&config, &tracked, now as i64), Some(0));
        assert_eq!(plan(&config, &tracked, now).remove, None);
        assert!(sweep(&config, now).unwrap().removed.is_empty());

        // A run shows up to a day late, so it keeps the target a day longer.
        filetime::set_file_times(&app, at(2 * 86_400 - 60), at(3 * 86_400)).unwrap();
        assert!(sweep(&config, now).unwrap().removed.is_empty());
        filetime::set_file_times(&app, at(2 * 86_400 + 60), at(3 * 86_400)).unwrap();
        assert_eq!(
            sweep(&config, now).unwrap().removed,
            vec![(target.clone(), Reason::Idle)]
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn a_program_started_during_the_rename_keeps_its_target() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        std::fs::create_dir(&target).unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        let mut child = None;
        let removed = remove_after_rename(
            &target,
            identity,
            0,
            cache.path(),
            || false,
            |aside| child = Some(crate::target_processes::tests::RunningProgram::start(aside)),
            |_| panic!("must not delete a running program's target"),
        )
        .unwrap();
        assert!(!removed);
        assert!(
            target.join("fixture").exists(),
            "the rename must be rolled back"
        );
        drop(child);
    }

    /// Move `target` out of `workspace` and delete the workspace, the way a
    /// removed worktree with a shared `CARGO_TARGET_DIR` leaves it.
    fn orphan(store: &Store, root: &Path, name: &str) -> PathBuf {
        let workspace = root.join(name);
        let target = root.join(format!("{name}-target"));
        std::fs::create_dir_all(target.join("debug")).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(
            target.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        store.remember_target_root(&target, &workspace).unwrap();
        std::fs::remove_dir(&workspace).unwrap();
        target
    }

    /// A build in `workspace` that creates `target` and records it, as Cargo
    /// and the wrapper do.
    fn rebuild(config: &Config, workspace: &Path, target: &Path) -> Box<dyn FnOnce()> {
        let config = config.clone();
        let (workspace, target) = (workspace.to_path_buf(), target.to_path_buf());
        Box::new(move || {
            std::fs::create_dir_all(target.join("debug")).unwrap();
            std::fs::write(
                target.join("CACHEDIR.TAG"),
                "Signature: 8a477f597d28d172789f06886806bc55\n",
            )
            .unwrap();
            let store = Store::open(&config).unwrap();
            store.remember_target_root(&target, &workspace).unwrap();
        })
    }

    fn tracked(store: &Store) -> Vec<PathBuf> {
        let mut paths: Vec<_> = store
            .tracked_target_roots(0)
            .unwrap()
            .into_iter()
            .map(|t| t.path)
            .collect();
        paths.sort();
        paths
    }

    /// Move every tracked target's last use `secs` into the past.
    fn age(store: &Store, secs: u64) {
        store
            .file_hash_cache()
            .db()
            .execute(
                "UPDATE target_roots SET last_seen = last_seen - ?1",
                [secs as i64],
            )
            .unwrap();
    }

    #[test]
    fn reasons_follow_the_configuration() {
        let dir = tempfile::tempdir().unwrap();
        let day = DAY_SECS as i64;
        let both = config(dir.path(), true, 30);
        // An orphan also waits out a day of disuse.
        assert_eq!(reason(&both, true, day), Some(Reason::Orphaned));
        assert_eq!(reason(&both, true, day - 1), None);
        assert_eq!(reason(&both, true, 0), None);
        assert_eq!(reason(&both, false, 30 * day), Some(Reason::Idle));
        assert_eq!(reason(&both, false, 30 * day - 1), None);
        assert_eq!(reason(&both, false, -1), None);
        let orphans_only = config(dir.path(), true, 0);
        assert_eq!(reason(&orphans_only, false, 10_000 * day), None);
        let idle_only = config(dir.path(), false, 1);
        assert_eq!(reason(&idle_only, true, 0), None);
        assert_eq!(reason(&idle_only, true, day), Some(Reason::Idle));
        assert_eq!(DAY_SECS, 86_400);
        assert_eq!(ORPHAN_GRACE_SECS, 86_400);
        assert_eq!(INTERVAL, Duration::from_secs(3_600));
    }

    #[test]
    fn unit_cleanup_turns_the_check_on() {
        let dir = tempfile::tempdir().unwrap();
        let mut units_only = config(dir.path(), false, 0);
        units_only.auto_clean_unused_units_days = 30;
        let quiet = RequestClock::idle();
        assert!(due(
            &units_only,
            Trigger::Periodic(&quiet),
            Some(0),
            0,
            10_000
        ));
        assert_eq!(unit_window(0), None);
        assert_eq!(unit_window(30), Some(Duration::from_secs(30 * 86_400)));
        assert_eq!(unit_window(u64::MAX), None);
    }

    #[test]
    fn target_unit_cleanup_includes_idle_managed_incremental_graphs() {
        for receipts in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let cache = tempfile::tempdir().unwrap();
            let mut policy = config(cache.path(), false, 0);
            policy.target_liveness = receipts;
            let store = Store::open(&policy).unwrap();
            let (_, target) = tracked_target(&store, root.path(), "live");
            let profile = target.join("debug");
            let deps = profile.join("deps");
            std::fs::create_dir(&deps).unwrap();
            let argv = vec![
                "/toolchain/bin/rustc".into(),
                "--crate-name".into(),
                "sample".into(),
                "src/lib.rs".into(),
                "--out-dir".into(),
                deps.to_string_lossy().into_owned(),
                format!("-Cincremental={}", profile.join("incremental").display()),
                "-Cextra-filename=-1234abcd".into(),
            ];
            let args = crate::args::RustcArgs::parse(&argv).unwrap();
            let unit = crate::incremental_policy::AdaptiveUnit::eligible(&args, b"").unwrap();
            let lease = unit.try_immediate().unwrap();
            let mut rewritten = vec![args.rustc.to_string_lossy().into_owned()];
            rewritten.extend(lease.compiler_args(&args));
            let graph = crate::args::RustcArgs::parse(&rewritten)
                .unwrap()
                .incremental
                .unwrap();
            std::fs::write(graph.join("graph.bin"), b"payload").unwrap();
            assert!(lease.finish(crate::incremental_policy::CompileOutcome::Success));
            filetime::set_file_mtime(
                graph.parent().unwrap(),
                filetime::FileTime::from_unix_time(100, 0),
            )
            .unwrap();
            let tracked = store.tracked_target_roots(0).unwrap().remove(0);
            let window = Duration::from_secs(10);
            let at = std::time::UNIX_EPOCH + Duration::from_secs(110);
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                policy.auto_recover_targets = true;
                policy.auto_recover_min_free_bytes =
                    kache_fs::volume_usage(&target).unwrap().total - 1;
                assert!(under_pressure(&policy, &tracked));
                let child = crate::target_processes::tests::RunningProgram::start(&target);
                let mut swept = Swept::default();
                assert!(
                    prune_under_pressure(
                        &policy,
                        &store,
                        at + Duration::from_secs(DAY_SECS),
                        &mut swept,
                        &crate::target_processes::ActivePrograms::default(),
                        None,
                    )
                    .unwrap()
                    .is_empty()
                );
                assert!(swept.pruned.is_empty());
                assert!(
                    graph.exists(),
                    "a running target keeps its incremental state under pressure"
                );
                drop(child);
            }
            let preview = preview_units(&policy, &tracked, window, at);
            assert_eq!(preview.units, 1, "receipts={receipts}");
            assert_eq!(preview.bytes, 7, "receipts={receipts}");
            assert!(graph.exists(), "preview preserves graph data");
            let removed = prune_units(&policy, &tracked, window, at);
            assert_eq!(removed.units, preview.units);
            assert_eq!(removed.bytes, preview.bytes);
            assert!(!graph.exists());
        }
    }

    #[test]
    fn superseded_executable_cleanup_turns_the_check_on() {
        let dir = tempfile::tempdir().unwrap();
        let mut keep = config(dir.path(), false, 0);
        let quiet = RequestClock::idle();
        assert!(!due(&keep, Trigger::Periodic(&quiet), Some(0), 0, 10_000));
        keep.auto_clean_superseded_executables = 1;
        assert!(due(&keep, Trigger::Periodic(&quiet), Some(0), 0, 10_000));
        assert_eq!(superseded_keep(&keep), 1);
    }

    #[test]
    fn a_target_that_stays_loses_superseded_test_binaries() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), false, 0);
        policy.auto_clean_superseded_executables = 2;
        let store = Store::open(&policy).unwrap();
        let (_, live) = tracked_target(&store, root.path(), "live");
        std::fs::write(
            live.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n\
             # This file is a cache directory tag created by cargo.\n",
        )
        .unwrap();
        let now = unix_now_secs();
        let build = |hash: &str, days: u64| {
            let fingerprint = live.join(format!("debug/.fingerprint/app-{hash}"));
            std::fs::create_dir_all(&fingerprint).unwrap();
            std::fs::create_dir_all(live.join("debug/deps")).unwrap();
            std::fs::write(fingerprint.join("test-lib-app.json"), "{}").unwrap();
            std::fs::write(live.join(format!("debug/deps/app-{hash}")), "exe").unwrap();
            let at = filetime::FileTime::from_unix_time((now - days * DAY_SECS) as i64, 0);
            filetime::set_file_times(fingerprint.join("test-lib-app.json"), at, at).unwrap();
            live.join(format!("debug/deps/app-{hash}"))
        };
        let oldest = build("1111111111111111", 3);
        let kept = [build("2222222222222222", 2), build("3333333333333333", 1)];
        let tracked = store
            .tracked_target_roots(0)
            .unwrap()
            .into_iter()
            .find(|tracked| tracked.path == live)
            .unwrap();
        assert_eq!(plan(&policy, &tracked, now).units.units, 1);

        let swept = sweep(&policy, now).unwrap();

        assert!(swept.removed.is_empty());
        assert_eq!(swept.pruned.len(), 1);
        assert_eq!(swept.pruned[0].1.units, 1);
        assert!(!oldest.exists());
        assert!(kept.iter().all(|path| path.exists()));
        assert_eq!(plan(&policy, &tracked, now).units.units, 0);
    }

    #[test]
    fn a_target_that_stays_loses_outdated_dependency_units_when_that_is_on() {
        use crate::unit_outdated::tests::{Layout, bumped_workspace};
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), false, 0);
        let (dir, gone, stay) = bumped_workspace(Layout::Shared);
        let target = dir.path().join("target");
        std::fs::write(
            target.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        let store = Store::open(&policy).unwrap();
        store.remember_target_root(&target, dir.path()).unwrap();
        let tracked = store.tracked_target_roots(0).unwrap().pop().unwrap();
        let now = unix_now_secs();
        assert!(!policy.auto_clean_outdated_units);
        assert_eq!(plan(&policy, &tracked, now).units.units, 0);
        assert!(sweep(&policy, now).unwrap().pruned.is_empty());
        assert!(gone.iter().all(|fingerprint| fingerprint.exists()));

        policy.auto_clean_outdated_units = true;
        let quiet = RequestClock::idle();
        assert!(due(&policy, Trigger::Periodic(&quiet), Some(0), 0, 10_000));
        assert_eq!(plan(&policy, &tracked, now).units.units, 2);
        let swept = sweep(&policy, now).unwrap();
        assert_eq!(swept.pruned.len(), 1);
        assert_eq!(swept.pruned[0].1.units, 2);
        assert!(gone.iter().all(|fingerprint| !fingerprint.exists()));
        assert!(stay.iter().all(|fingerprint| fingerprint.exists()));
    }

    #[test]
    fn pruned_counts_add_up() {
        let one = crate::unit_prune::Pruned {
            units: 1,
            bytes: 10,
            used: 2,
        };
        let two = crate::unit_prune::Pruned {
            units: 3,
            bytes: 30,
            used: 4,
        };
        assert_eq!(
            one + two,
            crate::unit_prune::Pruned {
                units: 4,
                bytes: 40,
                used: 6,
            }
        );
    }

    #[test]
    fn a_target_that_stays_loses_its_unused_units() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut units = config(cache.path(), true, 0);
        units.auto_clean_unused_units_days = 30;
        let store = Store::open(&units).unwrap();
        let (_, live) = tracked_target(&store, root.path(), "live");
        let long_ago =
            filetime::FileTime::from_unix_time((unix_now_secs() - 80 * DAY_SECS) as i64, 0);
        let unit = |hash: &str| {
            let dir = live.join("debug/build/dep").join(hash);
            std::fs::create_dir_all(dir.join("fingerprint")).unwrap();
            std::fs::write(dir.join("fingerprint/lib-dep"), "fp").unwrap();
            filetime::set_file_times(dir.join("fingerprint/lib-dep"), long_ago, long_ago).unwrap();
            dir
        };
        let stale = unit("0123456789abcdef");
        let current = unit("fedcba9876543210");
        let now = unix_now_secs();
        // The first check arms the target and removes nothing.
        assert_eq!(
            sweep(&units, now - 40 * DAY_SECS).unwrap(),
            Swept::default()
        );
        // A build used `current` since.
        let read = filetime::FileTime::from_unix_time(now as i64, 0);
        filetime::set_file_atime(current.join("fingerprint/lib-dep"), read).unwrap();
        let swept = sweep(&units, now).unwrap();
        if !crate::unit_prune::reads_visible(root.path()) {
            // Where reads do not show, nothing is ever removed.
            assert_eq!(swept, Swept::default());
            assert!(stale.exists());
            return;
        }
        assert!(swept.removed.is_empty());
        assert_eq!(swept.pruned.len(), 1);
        assert_eq!(swept.pruned[0].0, live);
        assert_eq!(swept.pruned[0].1.units, 1);
        assert!(!stale.exists());
        assert!(
            current.exists() && live.exists(),
            "the target and its used unit stay"
        );
        // Off: nothing is pruned, however long it waits.
        let stale = unit("0123456789abcdef");
        units.auto_clean_unused_units_days = 0;
        assert_eq!(
            sweep(&units, now + 400 * DAY_SECS).unwrap(),
            Swept::default()
        );
        assert!(stale.exists());
        // A target that is no longer the recorded one is not pruned.
        units.auto_clean_unused_units_days = 30;
        std::fs::remove_file(live.join("CACHEDIR.TAG")).unwrap();
        assert!(
            sweep(&units, now + 400 * DAY_SECS)
                .unwrap()
                .pruned
                .is_empty()
        );
        assert!(stale.exists());
    }

    /// A unit under `target`'s debug profile, last touched long ago.
    #[cfg(unix)]
    fn old_unit(target: &Path, hash: &str) -> PathBuf {
        let long_ago =
            filetime::FileTime::from_unix_time((unix_now_secs() - 80 * DAY_SECS) as i64, 0);
        let dir = target.join("debug/build/dep").join(hash);
        std::fs::create_dir_all(dir.join("fingerprint")).unwrap();
        std::fs::write(dir.join("fingerprint/lib-dep"), "fp").unwrap();
        filetime::set_file_times(dir.join("fingerprint/lib-dep"), long_ago, long_ago).unwrap();
        dir
    }

    fn root_of(store: &Store, path: &Path) -> TrackedTargetRoot {
        store
            .tracked_target_roots(0)
            .unwrap()
            .into_iter()
            .find(|tracked| tracked.path == path)
            .unwrap()
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn pressure_recovery_does_not_rename_a_running_target() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), false, 0);
        policy.auto_recover_targets = true;
        let store = Store::open(&policy).unwrap();
        let (workspace, target) = tracked_target(&store, root.path(), "busy");
        policy.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        age_target(&store, &target, 2 * 86_400);
        let child = crate::target_processes::tests::RunningProgram::start(&target);
        let before = filetime::FileTime::from_unix_time(10, 0);
        filetime::set_file_mtime(&workspace, before).unwrap();
        let now = unix_now_secs() as i64;
        assert!(pressure_eligible(&policy, &root_of(&store, &target), now));
        assert!(crate::cli::target_reclaimable_bytes(&target) > 0);
        let mut swept = Swept::default();
        recover_under_pressure(
            &policy,
            &store,
            now,
            &Default::default(),
            &Default::default(),
            &mut swept,
            &crate::target_processes::ActivePrograms::default(),
            None,
        )
        .unwrap();
        assert_eq!(swept, Swept::default());
        assert_eq!(
            filetime::FileTime::from_last_modification_time(
                &std::fs::metadata(&workspace).unwrap()
            ),
            before,
            "a running program must keep access through the original target path"
        );
        drop(child);
        recover_under_pressure(
            &policy,
            &store,
            now,
            &Default::default(),
            &Default::default(),
            &mut swept,
            &crate::target_processes::ActivePrograms::default(),
            None,
        )
        .unwrap();
        assert_eq!(swept.removed, vec![(target.clone(), Reason::Pressure)]);
        assert!(!target.exists());
    }

    #[cfg(unix)]
    #[test]
    fn pressure_prunes_units_unused_for_a_day_from_a_target_still_in_use() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut pressure = config(cache.path(), false, 0);
        let store = Store::open(&pressure).unwrap();
        let (_, live) = tracked_target(&store, root.path(), "live");
        let stale = old_unit(&live, "0123456789abcdef");
        let current = old_unit(&live, "fedcba9876543210");
        let now = unix_now_secs();
        pressure.auto_recover_min_free_bytes = kache_fs::volume_usage(&live).unwrap().total - 1;
        pressure.auto_recover_targets = true;
        // The first pass arms the target and prunes nothing.
        assert_eq!(
            sweep(&pressure, now - 2 * DAY_SECS).unwrap(),
            Swept::default()
        );
        let read = filetime::FileTime::from_unix_time(now as i64, 0);
        filetime::set_file_atime(current.join("fingerprint/lib-dep"), read).unwrap();
        let planned = plan(&pressure, &root_of(&store, &live), now);
        let swept = sweep(&pressure, now).unwrap();
        if !crate::unit_prune::reads_visible(root.path()) {
            assert_eq!(swept, Swept::default());
            assert!(stale.exists());
            return;
        }
        // A build used the target within the day, so it stays.
        assert!(swept.removed.is_empty(), "{swept:?}");
        assert_eq!(swept.pruned.len(), 1);
        assert_eq!(swept.pruned[0].0, live);
        assert_eq!(swept.pruned[0].1.units, 1);
        assert_eq!(
            planned.units, swept.pruned[0].1,
            "the plan matched the pass"
        );
        assert_eq!(planned.remove, None);
        assert_eq!(swept.reclaimed.len(), 1);
        assert_eq!(swept.reclaimed[0].0, live);
        assert!(!stale.exists());
        assert!(current.exists() && live.exists());

        // Above the floor, nothing is pruned.
        let stale = old_unit(&live, "0123456789abcdef");
        pressure.auto_recover_min_free_bytes = 1;
        pressure.auto_recover_targets = true;
        assert_eq!(
            sweep(&pressure, now + 2 * DAY_SECS).unwrap(),
            Swept::default()
        );
        assert!(stale.exists());
        // Nor from a directory that is no longer the recorded target.
        pressure.auto_recover_min_free_bytes = kache_fs::volume_usage(&live).unwrap().total - 1;
        pressure.auto_recover_targets = true;
        let tracked = root_of(&store, &live);
        // `current` was armed again by the last prune and not read since.
        assert_eq!(plan(&pressure, &tracked, now + 2 * DAY_SECS).units.units, 2);
        std::fs::remove_file(live.join("CACHEDIR.TAG")).unwrap();
        assert_eq!(
            plan(&pressure, &tracked, now + 2 * DAY_SECS),
            Plan::default()
        );
        assert!(
            sweep(&pressure, now + 2 * DAY_SECS)
                .unwrap()
                .pruned
                .is_empty()
        );
        assert!(stale.exists());
    }

    #[cfg(unix)]
    #[test]
    fn the_plan_says_what_the_next_pass_does_without_doing_it() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), false, 3);
        let store = Store::open(&policy).unwrap();
        let (workspace, live) = tracked_target(&store, root.path(), "live");
        std::fs::write(live.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        let now = unix_now_secs();
        let tracked = root_of(&store, &live);
        assert_eq!(plan(&policy, &tracked, now), Plan::default());
        assert_eq!(
            plan(&policy, &tracked, now + 3 * DAY_SECS).remove,
            Some(Reason::Idle)
        );
        let lock = std::fs::File::create(live.join("debug/.cargo-lock")).unwrap();
        lock.lock().unwrap();
        assert_eq!(plan(&policy, &tracked, now + 3 * DAY_SECS), Plan::default());
        // A fork elsewhere in the suite can hold a duplicate past the drop.
        lock.unlock().unwrap();
        drop(lock);

        policy.auto_clean_idle_targets_days = 0;
        policy.auto_recover_min_free_bytes = kache_fs::volume_usage(&live).unwrap().total - 1;
        policy.auto_recover_targets = true;
        assert_eq!(plan(&policy, &tracked, now).remove, None, "used today");
        assert_eq!(
            plan(&policy, &tracked, now + 2 * DAY_SECS).remove,
            Some(Reason::Pressure)
        );
        std::fs::remove_file(live.join("CACHEDIR.TAG")).unwrap();
        assert_eq!(plan(&policy, &tracked, now + 2 * DAY_SECS), Plan::default());
        std::fs::write(
            live.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();

        policy.auto_clean_idle_targets_days = 3;
        std::fs::remove_file(live.join("CACHEDIR.TAG")).unwrap();
        assert_eq!(
            plan(&policy, &tracked, now + 3 * DAY_SECS),
            Plan::default(),
            "not the recorded target"
        );
        std::fs::write(
            live.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        store.forget_target_root(&live).unwrap();
        store
            .remember_discovered_target_root(&live, &workspace)
            .unwrap();
        let discovered = root_of(&store, &live);
        assert_eq!(
            plan(&policy, &discovered, now + 3 * DAY_SECS),
            Plan::default()
        );
        assert!(live.join("debug/artifact").exists());
    }

    #[test]
    fn a_staying_target_is_judged_by_a_day_under_pressure() {
        let configured = Some(Duration::from_secs(30 * DAY_SECS));
        let day = Some(Duration::from_secs(DAY_SECS));
        assert_eq!(unit_plan_window(true, false, configured), day);
        assert_eq!(unit_plan_window(true, true, None), day);
        assert_eq!(unit_plan_window(false, true, configured), None);
        assert_eq!(unit_plan_window(false, false, configured), configured);
        assert_eq!(unit_plan_window(false, false, None), None);
    }

    #[test]
    fn checks_hourly_when_on_and_quiet() {
        let dir = tempfile::tempdir().unwrap();
        let on = config(dir.path(), true, 0);
        let idle_only = config(dir.path(), false, 5);
        let off = config(dir.path(), false, 0);
        let quiet = RequestClock::idle();
        let busy = RequestClock::new();
        let periodic = Trigger::Periodic(&quiet);
        let now = 10_000;
        assert!(due(&on, periodic, Some(0), 0, now));
        assert!(due(&idle_only, periodic, Some(0), 0, now));
        let mut pressure_only = off.clone();
        pressure_only.auto_recover_min_free_bytes = 1;
        pressure_only.auto_recover_targets = true;
        assert!(due(&pressure_only, periodic, Some(0), 0, now));
        assert!(!due(&off, periodic, Some(0), 0, now));
        assert!(due(&on, Trigger::Shutdown, Some(0), 0, now));
        assert!(due(&on, Trigger::Shutdown, Some(0), now - 3_600, now));
        assert!(!due(&on, Trigger::Shutdown, Some(0), now - 3_599, now));
        assert!(!due(&on, Trigger::Shutdown, Some(1), 0, now));
        assert!(!due(&on, Trigger::Shutdown, None, 0, now));
        assert!(!due(&off, Trigger::Shutdown, Some(0), 0, now));
        assert!(!due(&on, Trigger::Periodic(&busy), Some(0), 0, now));
        assert!(!due(&on, periodic, Some(1), 0, now));
        assert!(!due(&on, periodic, None, 0, now));
        assert!(!due(&on, periodic, Some(0), now - 3_599, now));
        assert!(due(&on, periodic, Some(0), now - 3_600, now));
        assert!(!due(&on, periodic, Some(0), now, now));
        // The clock went back behind the record.
        assert!(due(&on, periodic, Some(0), now + 1, now));
    }

    #[test]
    fn enabled_reports_each_rule_independently() {
        let dir = tempfile::tempdir().unwrap();
        let mut base = config(dir.path(), false, 0);
        base.auto_clean_unused_units_days = 0;
        base.auto_clean_superseded_executables = 0;
        base.auto_clean_outdated_units = false;
        base.auto_recover_targets = false;
        base.auto_recover_min_free_bytes = 0;
        assert!(!enabled(&base));

        let mut c = base.clone();
        c.auto_clean_orphaned_targets = true;
        assert!(enabled(&c));

        let mut c = base.clone();
        c.auto_clean_idle_targets_days = 1;
        assert!(enabled(&c));

        let mut c = base.clone();
        c.auto_clean_unused_units_days = 1;
        assert!(enabled(&c));

        let mut c = base.clone();
        c.auto_clean_superseded_executables = 1;
        assert!(enabled(&c));

        let mut c = base.clone();
        c.auto_clean_outdated_units = true;
        assert!(enabled(&c));

        let mut c = base;
        c.auto_recover_targets = true;
        c.auto_recover_min_free_bytes = 1;
        assert!(enabled(&c));
    }

    #[tokio::test]
    async fn run_at_shutdown_runs_overdue_check_and_records_timestamp() {
        let cache = tempfile::tempdir().unwrap();
        let cfg = config(cache.path(), true, 0);
        let record = cache.path().join(LAST_CHECK_FILE);
        assert!(!record.exists());
        let before = unix_now_secs();
        assert_eq!(run_at_shutdown(cfg).await, Some(true));
        let recorded: u64 = std::fs::read_to_string(&record)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(recorded >= before);
    }

    #[test]
    fn past_deadline_reports_only_elapsed_deadlines() {
        assert!(!past_deadline(None));
        assert!(!past_deadline(Some(
            std::time::Instant::now() + Duration::from_secs(60)
        )));
        assert!(past_deadline(Some(
            std::time::Instant::now() - Duration::from_secs(1)
        )));
    }

    #[test]
    fn sweep_until_stops_at_an_elapsed_deadline() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let cfg = config(cache.path(), true, 0);
        let store = Store::open(&cfg).unwrap();
        let gone = orphan(&store, root.path(), "gone");
        let tomorrow = unix_now_secs() + DAY_SECS;
        let expired = std::time::Instant::now() - Duration::from_secs(1);
        let swept = sweep_until(&cfg, tomorrow, Some(expired)).unwrap();
        assert!(swept.removed.is_empty());
        assert!(gone.exists(), "elapsed deadline must leave the target");
    }

    #[tokio::test]
    async fn run_at_shutdown_within_stops_waiting_on_timeout() {
        let timed_out = run_at_shutdown_within(Duration::from_millis(20), |_| {
            std::thread::sleep(Duration::from_millis(200));
            true
        })
        .await;
        assert_eq!(timed_out, None);

        let finished = run_at_shutdown_within(Duration::from_secs(1), |_| false).await;
        assert_eq!(finished, Some(false));
    }

    #[test]
    fn removes_what_the_configuration_selects() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let both = config(cache.path(), true, 30);
        let store = Store::open(&both).unwrap();
        let (_, fresh) = tracked_target(&store, root.path(), "fresh");
        let gone = orphan(&store, root.path(), "gone");
        let now = unix_now_secs();

        // Just orphaned: kept for a day in case the worktree comes back.
        assert!(sweep(&both, now).unwrap().removed.is_empty());
        let tomorrow = now + DAY_SECS;
        let removed = sweep(&both, tomorrow).unwrap().removed;
        assert_eq!(removed, vec![(gone.clone(), Reason::Orphaned)]);
        assert!(!gone.exists());
        assert!(fresh.exists());
        assert_eq!(tracked(&store), vec![fresh.clone()]);

        // 31 days on, the fresh one is idle.
        let later = now + 31 * DAY_SECS;
        let orphans_only = config(cache.path(), true, 0);
        assert!(sweep(&orphans_only, later).unwrap().removed.is_empty());
        assert_eq!(
            sweep(&both, later).unwrap().removed,
            vec![(fresh.clone(), Reason::Idle)]
        );
        assert!(!fresh.exists());
        assert!(tracked(&store).is_empty());
        // Nothing is left beside it.
        let left: Vec<_> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("fresh")]);
    }

    #[test]
    fn a_deleted_target_is_forgotten_while_its_worktree_stays() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        // The defaults: no idle or free-space rule, only orphans.
        let defaults = config(cache.path(), true, 0);
        let store = Store::open(&defaults).unwrap();
        let (workspace, target) = tracked_target(&store, root.path(), "main");
        sweep(&defaults, unix_now_secs()).unwrap();
        assert_eq!(store.tracked_target_roots(0).unwrap().len(), 1);

        // `rm -rf target` (or `cargo clean`) in a worktree that stays.
        std::fs::remove_dir_all(&target).unwrap();
        assert!(workspace.is_dir());
        sweep(&defaults, unix_now_secs()).unwrap();
        assert!(store.tracked_target_roots(0).unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_discovered_target_is_forgotten_once_its_worktree_is_deleted() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        // The defaults: no rule watches discovered targets.
        let defaults = config(cache.path(), true, 0);
        let store = Store::open(&defaults).unwrap();
        let (workspace, target) = tracked_target(&store, root.path(), "agent");
        store.forget_target_root(&target).unwrap();
        store
            .remember_discovered_target_root(&target, &workspace)
            .unwrap();
        sweep(&defaults, unix_now_secs()).unwrap();
        assert_eq!(store.tracked_target_roots(0).unwrap().len(), 1);

        // `rm -rf` of the worktree takes the target's parent with it.
        std::fs::remove_dir_all(&workspace).unwrap();
        sweep(&defaults, unix_now_secs()).unwrap();
        assert!(store.tracked_target_roots(0).unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn git_discovery_does_not_count_as_a_build_for_automatic_cleanup() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut idle = config(cache.path(), false, 1);
        let store = Store::open(&idle).unwrap();
        let (workspace, target) = tracked_target(&store, root.path(), "discovered");
        std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        store.forget_target_root(&target).unwrap();
        store
            .remember_discovered_target_root(&target, &workspace)
            .unwrap();
        let later = unix_now_secs() + 2 * DAY_SECS;
        idle.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        idle.auto_recover_targets = true;
        assert!(sweep(&idle, later).unwrap().removed.is_empty());
        assert!(target.exists());
        assert!(store.tracked_target_roots(0).unwrap()[0].discovered);
        std::fs::remove_dir_all(&target).unwrap();
        assert!(sweep(&idle, later).unwrap().removed.is_empty());
        assert!(store.tracked_target_roots(0).unwrap().is_empty());

        let (workspace, replaced) = tracked_target(&store, root.path(), "replaced");
        store.forget_target_root(&replaced).unwrap();
        assert!(
            store
                .remember_discovered_target_root(&replaced, &workspace)
                .unwrap()
        );
        std::fs::rename(&replaced, workspace.join("old-target")).unwrap();
        std::fs::create_dir_all(replaced.join("debug")).unwrap();
        std::fs::write(
            replaced.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55",
        )
        .unwrap();
        assert!(sweep(&idle, later).unwrap().removed.is_empty());
        assert!(store.tracked_target_roots(0).unwrap().is_empty());
    }

    fn row(discovered: bool, first_seen: i64, last_seen: i64) -> TrackedTargetRoot {
        TrackedTargetRoot {
            path: PathBuf::from("/w/target"),
            workspace_root: PathBuf::from("/w"),
            first_seen,
            last_seen,
            identity: crate::machine::PathIdentity {
                device: 1,
                inode: 2,
            },
            rustc: None,
            discovered,
        }
    }

    fn at(secs: i64) -> Option<SystemTime> {
        Some(SystemTime::UNIX_EPOCH + Duration::from_secs(secs as u64))
    }

    #[test]
    fn the_watch_decisions() {
        assert!(watch_counts(Some(true)));
        assert!(!watch_counts(Some(false)));
        assert!(!watch_counts(None), "an unknown filesystem does not count");

        assert!(should_watch(true, false));
        assert!(!should_watch(false, false), "not the recorded target");
        assert!(!should_watch(true, true), "a build holds it");

        let dir = tempfile::tempdir().unwrap();
        let mut policy = config(dir.path(), true, 0);
        policy.auto_clean_unused_units_days = 30;
        assert!(!watches_discovered(&policy), "off by default");
        assert!(!recovers_free_space(&policy));
        // The default floor only evicts cache entries: no watch, no removal.
        policy.auto_recover_min_free_bytes = crate::config::DEFAULT_RECOVERY_FLOOR;
        assert!(!watches_discovered(&policy), "the floor alone");
        assert!(!recovers_free_space(&policy));
        policy.auto_recover_min_free_bytes = 0;
        policy.auto_recover_targets = true;
        assert!(!recovers_free_space(&policy), "targets on, no floor");
        policy.auto_recover_min_free_bytes = 1;
        assert!(watches_discovered(&policy), "the free-space floor");
        assert!(recovers_free_space(&policy));
        assert!(watches_discovered(&config(dir.path(), false, 1)), "idle");

        assert_eq!(
            found_at(100),
            SystemTime::UNIX_EPOCH + Duration::from_secs(100)
        );
        assert_eq!(found_at(-5), SystemTime::UNIX_EPOCH);

        assert!(orphaned(&row(false, 0, 0), true));
        assert!(!orphaned(&row(false, 0, 0), false));
        assert!(!orphaned(&row(true, 0, 0), true), "discovery saw no build");

        let mut pruned = crate::unit_prune::Pruned::default();
        assert!(!kept_used(&pruned));
        pruned.used = 1;
        assert!(kept_used(&pruned));
    }

    #[test]
    fn a_watch_counts_from_when_it_began_after_the_target_was_found() {
        let now = 10_000;
        // Discovered: an arming before the directory was found is someone
        // else's; at or after, idle runs from the arming.
        assert_eq!(watched_idle(&row(true, 5_000, 0), now, at(4_999)), None);
        assert_eq!(
            watched_idle(&row(true, 5_000, 0), now, at(5_000)),
            Some(5_000)
        );
        assert_eq!(watched_idle(&row(true, 5_000, 0), now, None), None);
        // Recorded targets are not judged by when they were found.
        assert_eq!(
            watched_idle(&row(false, 5_000, 0), now, at(4_000)),
            Some(6_000)
        );
    }

    #[test]
    fn observed_idle_needs_evidence_for_every_target_holding_units() {
        let now = 10_000;
        let discovered = row(true, 1_000, 1_000);
        assert_eq!(
            observed_idle(&discovered, now, at(2_000), true, true),
            Some(8_000)
        );
        assert_eq!(
            observed_idle(&discovered, now, at(2_000), false, true),
            None,
            "not local"
        );
        assert_eq!(
            observed_idle(&discovered, now, None, true, false),
            None,
            "nothing observed"
        );

        let recorded = row(false, 1_000, 7_000);
        assert_eq!(
            observed_idle(&recorded, now, None, true, false),
            Some(3_000),
            "no units"
        );
        assert_eq!(
            observed_idle(&recorded, now, None, true, true),
            None,
            "units, never armed"
        );
        assert_eq!(
            observed_idle(&recorded, now, at(2_000), true, true),
            Some(3_000),
            "the later of both"
        );
        assert_eq!(
            observed_idle(&recorded, now, at(8_000), true, true),
            Some(2_000)
        );
    }

    /// A target under `root` known only through Git discovery, holding one
    /// unit Cargo built long ago.
    #[cfg(unix)]
    fn discovered_with_unit(store: &Store, root: &Path, name: &str) -> PathBuf {
        let (workspace, target) = tracked_target(store, root, name);
        store.forget_target_root(&target).unwrap();
        store
            .remember_discovered_target_root(&target, &workspace)
            .unwrap();
        let fingerprint = target.join("debug/.fingerprint/serde-0123456789abcdef");
        std::fs::create_dir_all(&fingerprint).unwrap();
        std::fs::write(fingerprint.join("lib-serde"), "fp").unwrap();
        let old = filetime::FileTime::from_unix_time((unix_now_secs() - 100 * DAY_SECS) as i64, 0);
        filetime::set_file_times(fingerprint.join("lib-serde"), old, old).unwrap();
        filetime::set_file_mtime(&fingerprint, old).unwrap();
        target
    }

    /// Whether this machine's temp filesystem shows reads, which watching needs.
    #[cfg(unix)]
    fn reads_show(dir: &Path) -> bool {
        crate::unit_prune::reads_visible(dir)
    }

    #[cfg(unix)]
    #[test]
    fn a_target_found_only_through_git_is_left_alone_by_default() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        // The defaults: the deleted-workspace rule and unit pruning on, the
        // idle rule and the free-space floor off.
        let mut policy = config(cache.path(), true, 0);
        policy.auto_clean_unused_units_days = 30;
        let store = Store::open(&policy).unwrap();
        let target = discovered_with_unit(&store, root.path(), "sibling");
        let profile = target.join("debug");
        let fingerprint = profile.join(".fingerprint/serde-0123456789abcdef/lib-serde");
        let state = || {
            let mut names: Vec<_> = std::fs::read_dir(&profile)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            let accessed = std::fs::metadata(&fingerprint).unwrap().accessed().unwrap();
            (names, accessed)
        };
        let before = state();
        let now = unix_now_secs();
        for at in [now, now + 40 * DAY_SECS] {
            assert_eq!(sweep(&policy, at).unwrap(), Swept::default());
        }
        assert_eq!(state(), before, "no Cargo lock created, nothing armed");
        let tracked = root_of(&store, &target);
        assert_eq!(idle_secs(&policy, &tracked, now as i64), None);

        // A rule that can remove it starts the watch.
        if !reads_show(root.path()) {
            return;
        }
        policy.auto_recover_min_free_bytes = 1;
        policy.auto_recover_targets = true;
        assert!(sweep(&policy, now).unwrap().removed.is_empty());
        assert!(profile.join(".cargo-lock").exists());
        assert_eq!(idle_secs(&policy, &tracked, now as i64), Some(0));

        // The watch's record stays when the rule is turned off again, but no
        // longer counts.
        policy.auto_recover_min_free_bytes = 0;
        assert_eq!(idle_secs(&policy, &tracked, now as i64), None);
    }

    #[cfg(unix)]
    #[test]
    fn a_target_found_only_through_git_is_removed_after_a_watched_idle_window() {
        let root = tempfile::tempdir().unwrap();
        if !reads_show(root.path()) {
            return;
        }
        let cache = tempfile::tempdir().unwrap();
        let policy = config(cache.path(), true, 30);
        let store = Store::open(&policy).unwrap();
        let unused = discovered_with_unit(&store, root.path(), "unused");
        let used = discovered_with_unit(&store, root.path(), "used");
        let now = unix_now_secs();
        assert_eq!(
            idle_secs(&policy, &root_of(&store, &unused), now as i64),
            None
        );

        // The first check only starts watching, however old the units are.
        assert!(sweep(&policy, now).unwrap().removed.is_empty());
        assert_eq!(
            idle_secs(&policy, &root_of(&store, &unused), now as i64),
            Some(0)
        );

        // A build that compiles nothing still reads the fingerprint.
        let read = filetime::FileTime::from_unix_time(now as i64 + 60, 0);
        let fingerprint = used.join("debug/.fingerprint/serde-0123456789abcdef/lib-serde");
        filetime::set_file_atime(&fingerprint, read).unwrap();

        let later = now + 31 * DAY_SECS;
        assert_eq!(
            plan(&policy, &root_of(&store, &unused), later).remove,
            Some(Reason::Idle)
        );
        assert_eq!(plan(&policy, &root_of(&store, &used), later).remove, None);
        let swept = sweep(&policy, later).unwrap();
        assert_eq!(swept.removed, vec![(unused.clone(), Reason::Idle)]);
        assert!(!unused.exists());
        assert!(used.join("debug").exists());
        assert_eq!(tracked(&store), vec![used.clone()]);
    }

    #[cfg(unix)]
    #[test]
    fn a_target_found_only_through_git_goes_whole_under_disk_pressure() {
        let root = tempfile::tempdir().unwrap();
        if !reads_show(root.path()) {
            return;
        }
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), true, 0);
        let store = Store::open(&policy).unwrap();
        let target = discovered_with_unit(&store, root.path(), "pressed");
        std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        policy.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        policy.auto_recover_targets = true;
        let now = unix_now_secs();

        // Watched first; its units are never pruned on their own.
        let first = sweep(&policy, now).unwrap();
        assert!(
            first.removed.is_empty() && first.pruned.is_empty(),
            "{first:?}"
        );
        let later = now + 2 * DAY_SECS;
        assert_eq!(
            plan(&policy, &root_of(&store, &target), later).remove,
            Some(Reason::Pressure)
        );
        let swept = sweep(&policy, later).unwrap();
        assert_eq!(swept.removed, vec![(target.clone(), Reason::Pressure)]);
        assert!(swept.pruned.is_empty(), "{swept:?}");
        assert!(!target.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_recorded_target_used_without_compiling_survives_disk_pressure() {
        let root = tempfile::tempdir().unwrap();
        if !reads_show(root.path()) {
            return;
        }
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), true, 0);
        let store = Store::open(&policy).unwrap();
        let mut targets = Vec::new();
        for name in ["unused", "used"] {
            let target = discovered_with_unit(&store, root.path(), name);
            let workspace = root.path().join(name);
            store.forget_target_root(&target).unwrap();
            store.remember_target_root(&target, &workspace).unwrap();
            std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
            targets.push(target);
        }
        let [unused, used] = [&targets[0], &targets[1]];
        age(&store, 2 * DAY_SECS);
        policy.auto_recover_min_free_bytes = kache_fs::volume_usage(unused).unwrap().total - 1;
        policy.auto_recover_targets = true;
        let now = unix_now_secs();

        // Never armed: `last_seen` alone does not show the target went unused.
        assert!(sweep(&policy, now).unwrap().removed.is_empty());

        // A build that compiles nothing reads the fingerprint, without
        // refreshing `last_seen`.
        let read = filetime::FileTime::from_unix_time(now as i64 + 60, 0);
        let fingerprint = used.join("debug/.fingerprint/serde-0123456789abcdef/lib-serde");
        filetime::set_file_atime(&fingerprint, read).unwrap();

        let swept = sweep(&policy, now + 2 * DAY_SECS).unwrap();
        let removed: Vec<_> = swept.removed.iter().map(|(path, _)| path.clone()).collect();
        assert_eq!(removed, vec![unused.clone()], "{swept:?}");
        assert!(used.join("debug").exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_target_survives_disk_pressure_while_one_inside_it_is_used() {
        let root = tempfile::tempdir().unwrap();
        if !reads_show(root.path()) {
            return;
        }
        let cache = tempfile::tempdir().unwrap();
        let mut policy = config(cache.path(), false, 0);
        let store = Store::open(&policy).unwrap();
        let (workspace, target) = tracked_target(&store, root.path(), "live");
        let wasm = target.join("wasm");
        std::fs::create_dir_all(wasm.join("debug")).unwrap();
        std::fs::copy(target.join("CACHEDIR.TAG"), wasm.join("CACHEDIR.TAG")).unwrap();
        store.remember_target_root(&wasm, &workspace).unwrap();
        old_unit(&target, "0123456789abcdef");
        let used = old_unit(&wasm, "fedcba9876543210");
        std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        age(&store, 2 * DAY_SECS);
        policy.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        policy.auto_recover_targets = true;
        let now = unix_now_secs();
        assert_eq!(
            sweep(&policy, now - 2 * DAY_SECS).unwrap(),
            Swept::default()
        );
        let read = filetime::FileTime::from_unix_time(now as i64, 0);
        filetime::set_file_atime(used.join("fingerprint/lib-dep"), read).unwrap();
        let swept = sweep(&policy, now).unwrap();
        assert!(swept.removed.is_empty(), "{swept:?}");
        assert!(used.exists() && target.exists());

        // The same when only pruning the inner target saw the use.
        let long_ago = SystemTime::now() - Duration::from_secs(9 * DAY_SECS);
        old_unit(&target, "0123456789abcdef");
        let unused = [&target, &wasm].map(|path| (path.clone(), Some(long_ago)));
        let mut swept = Swept::default();
        recover_under_pressure(
            &policy,
            &store,
            now as i64,
            &unused.into(),
            &[wasm.clone()].into(),
            &mut swept,
            &crate::target_processes::ActivePrograms::default(),
            None,
        )
        .unwrap();
        assert_eq!(swept, Swept::default());
        assert!(used.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_target_found_only_through_git_is_never_orphaned() {
        // Discovery found it in a worktree; the deleted-workspace rule needs a
        // recorded build, so only the idle rule can take it.
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let policy = config(cache.path(), true, 0);
        let store = Store::open(&policy).unwrap();
        let target = discovered_with_unit(&store, root.path(), "gone");
        std::fs::rename(
            root.path().join("gone/target"),
            root.path().join("gone-target"),
        )
        .unwrap();
        let moved = root.path().join("gone-target");
        store.forget_target_root(&target).unwrap();
        store
            .remember_discovered_target_root(&moved, &root.path().join("gone"))
            .unwrap();
        std::fs::remove_dir_all(root.path().join("gone")).unwrap();
        let now = unix_now_secs();
        assert!(sweep(&policy, now).unwrap().removed.is_empty());
        assert!(
            sweep(&policy, now + 2 * DAY_SECS)
                .unwrap()
                .removed
                .is_empty()
        );
        assert!(moved.exists());
    }

    #[cfg(unix)]
    #[test]
    fn pressure_recovery_waits_for_a_build_lock_then_removes_an_idle_target() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut pressure = config(cache.path(), false, 0);
        let store = Store::open(&pressure).unwrap();
        let (_, target) = tracked_target(&store, root.path(), "idle");
        std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        assert!(crate::cli::target_reclaimable_bytes(&target) > 0);
        pressure.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        pressure.auto_recover_targets = true;
        let later = unix_now_secs() + 2 * DAY_SECS;
        let lock = std::fs::File::create(target.join("debug/.cargo-lock")).unwrap();
        lock.lock().unwrap();
        let tracked = store.tracked_target_roots(0).unwrap().remove(0);
        assert!(!pressure_eligible(&pressure, &tracked, later as i64));
        assert!(sweep(&pressure, later).unwrap().removed.is_empty());
        assert!(target.exists());
        // A fork elsewhere in the suite can hold a duplicate past the drop.
        lock.unlock().unwrap();
        drop(lock);
        for _ in 0..200 {
            if pressure_eligible(&pressure, &tracked, later as i64) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(pressure_eligible(&pressure, &tracked, later as i64));
        let exact_day = tracked.last_seen + DAY_SECS as i64;
        assert!(!pressure_eligible(&pressure, &tracked, exact_day - 1));
        assert!(pressure_eligible(&pressure, &tracked, exact_day));
        let total = kache_fs::volume_usage(&target).unwrap().total;
        pressure.auto_recover_min_free_bytes = total + 1;
        pressure.auto_recover_targets = true;
        assert!(!pressure_eligible(&pressure, &tracked, later as i64));
        pressure.auto_recover_min_free_bytes = total;
        pressure.auto_recover_targets = true;
        assert!(pressure_eligible(&pressure, &tracked, later as i64));
        pressure.auto_recover_min_free_bytes = total - 1;
        pressure.auto_recover_targets = true;
        let mut swept = Swept::default();
        for _ in 0..200 {
            swept = sweep(&pressure, later).unwrap();
            if !swept.removed.is_empty() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(swept.removed, vec![(target.clone(), Reason::Pressure)]);
        assert!(!target.exists());
    }

    /// Make every insert into and delete from the target registry fail, as a
    /// full volume refuses them.
    #[cfg(unix)]
    fn refuse_registry_writes(store: &Store) {
        store
            .file_hash_cache()
            .db()
            .execute_batch(
                "CREATE TRIGGER full_insert BEFORE INSERT ON target_roots
                 BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;
                 CREATE TRIGGER full_delete BEFORE DELETE ON target_roots
                 BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
            )
            .unwrap();
    }

    /// A workspace in a Git repository whose target a build recorded, and a
    /// sibling worktree holding a target for discovery to record. `false`
    /// without Git.
    #[cfg(unix)]
    fn sibling_worktree_target(store: &Store, root: &Path) -> bool {
        let repo = root.join("repo");
        let sibling = root.join("sibling");
        std::fs::create_dir_all(&repo).unwrap();
        let git = |args: &[&str]| {
            std::process::Command::new("git")
                .arg("-C")
                .arg(&repo)
                .args(args)
                .output()
        };
        let Ok(init) = git(&["init", "-q"]) else {
            return false;
        };
        let commit = [
            "-c",
            "user.name=Kache Test",
            "-c",
            "user.email=kache@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "base",
        ];
        let add = [
            "worktree",
            "add",
            "-q",
            "--detach",
            sibling.to_str().unwrap(),
        ];
        for output in [init, git(&commit).unwrap(), git(&add).unwrap()] {
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        for workspace in [&repo, &sibling] {
            std::fs::write(workspace.join("Cargo.toml"), "[workspace]\n").unwrap();
            std::fs::create_dir_all(workspace.join("target/debug")).unwrap();
            std::fs::write(
                workspace.join("target/CACHEDIR.TAG"),
                "Signature: 8a477f597d28d172789f06886806bc55\n",
            )
            .unwrap();
        }
        store
            .remember_target_root(&repo.join("target"), &repo)
            .unwrap();
        true
    }

    #[cfg(unix)]
    #[test]
    fn a_registry_that_refuses_writes_does_not_end_the_pass() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let orphans = config(cache.path(), true, 0);
        let store = Store::open(&orphans).unwrap();
        // Discovery fails to record the sibling's target.
        sibling_worktree_target(&store, root.path());
        // Each of these rows is forgotten: a discovered target gone with its
        // parent left, a target that is no longer one, and the removed ones.
        let gone = discovered_with_unit(&store, root.path(), "gone");
        std::fs::remove_dir_all(&gone).unwrap();
        let untagged = orphan(&store, root.path(), "untagged");
        std::fs::remove_file(untagged.join("CACHEDIR.TAG")).unwrap();
        let first = orphan(&store, root.path(), "first");
        let second = orphan(&store, root.path(), "second");
        age(&store, DAY_SECS);
        let rows = tracked(&store);
        refuse_registry_writes(&store);

        let swept = sweep(&orphans, unix_now_secs()).unwrap();
        let mut removed: Vec<_> = swept.removed.into_iter().map(|(path, _)| path).collect();
        removed.sort();
        assert_eq!(removed, vec![first.clone(), second.clone()]);
        assert!(!first.exists() && !second.exists());
        assert_eq!(tracked(&store), rows, "no row was written");
    }

    #[cfg(unix)]
    #[test]
    fn pressure_recovery_goes_on_when_the_registry_refuses_writes() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut pressure = config(cache.path(), false, 0);
        let store = Store::open(&pressure).unwrap();
        let (_, target) = tracked_target(&store, root.path(), "idle");
        std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        pressure.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        pressure.auto_recover_targets = true;
        refuse_registry_writes(&store);
        let swept = sweep(&pressure, unix_now_secs() + 2 * DAY_SECS).unwrap();
        assert_eq!(swept.removed, vec![(target.clone(), Reason::Pressure)]);
        assert!(!target.exists());
        assert_eq!(tracked(&store), vec![target], "the row stays");
    }

    #[test]
    fn pressure_stops_at_the_free_space_floor() {
        assert!(volume_below_floor(99, 100));
        assert!(!volume_below_floor(100, 100));
        assert!(!volume_below_floor(101, 100));
    }

    #[test]
    fn a_volume_stalls_only_when_removal_frees_no_space() {
        let mut stalled = std::collections::HashSet::new();
        record_stalled_volume(&mut stalled, 3, 1);
        assert!(!stalled.contains(&3));
        record_stalled_volume(&mut stalled, 4, 0);
        assert!(stalled.contains(&4));
    }

    #[test]
    fn guarded_remove_keeps_a_source_root() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("Cargo.toml"), "[workspace]\n").unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        let cache = tempfile::tempdir().unwrap();
        assert!(!remove(&target, identity, 7, cache.path()).unwrap());
        assert!(target.join("Cargo.toml").exists());
    }

    #[test]
    fn interrupted_removal_record_goes_when_a_removal_completes() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let target = root.path().join("target");
        std::fs::create_dir(&target).unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        assert!(remove(&target, identity, 7, &cache).unwrap());
        let mut records = std::fs::read_dir(cache.join("pending-target-removals")).unwrap();
        assert!(records.next().is_none());
    }

    #[test]
    fn removal_succeeds_without_a_receipt() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        std::fs::create_dir(&cache).unwrap();
        std::fs::write(cache.join("pending-target-removals"), "").unwrap();
        let target = root.path().join("target");
        std::fs::create_dir(&target).unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        assert!(remove_unless(&target, identity, 7, &cache, || false).unwrap());
        assert!(!target.exists());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    }

    #[test]
    fn interrupted_removal_ignores_an_invalid_receipt_name() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let aside = interrupt(&cache, &root.path().join("target"));
        let records = cache.join("pending-target-removals");
        let receipt = std::fs::read_dir(&records)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let copy = records.join("invalid");
        std::fs::copy(receipt.path(), &copy).unwrap();
        assert_eq!(pending::finish(&cache, false), [aside]);
        assert!(copy.is_file());
    }

    #[test]
    fn interrupted_removal_survives_a_confirmed_scan() {
        use crate::cli::{CleanScope, clean};
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let aside = interrupt(&cache, &root.path().join("target"));
        let scope = CleanScope::Scan(root.path().to_owned());
        clean(&config(&cache, true, 0), false, true, false, scope).unwrap();
        assert!(aside.is_dir());
    }

    fn interrupt(cache: &Path, target: &Path) -> PathBuf {
        std::fs::create_dir_all(target.join("debug")).unwrap();
        let identity = crate::machine::directory_identity(target).unwrap();
        let mut renamed = PathBuf::new();
        let error = remove_after_rename(
            target,
            identity,
            7,
            cache,
            || false,
            |aside| renamed = aside.to_owned(),
            |aside| {
                assert!(
                    !pending::finish(cache, false)
                        .iter()
                        .any(|path| path == aside)
                );
                std::fs::remove_dir(aside.join("debug"))?;
                Err(std::io::ErrorKind::Interrupted.into())
            },
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Interrupted);
        renamed
    }

    #[test]
    fn interrupted_removal_survives_a_rebuild_and_finishes_on_sweep() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let target = root.path().join("target");
        let aside = interrupt(&cache, &target);
        assert!(aside.exists());
        let other = interrupt(&cache, &target);
        assert!(!aside.exists());
        assert!(other.exists());
        std::fs::create_dir(&target).unwrap();
        let fake = root
            .path()
            .join(".target.kache-removing-7-0123456789abcdef0123456789abcdef");
        std::fs::create_dir(&fake).unwrap();
        std::fs::write(
            fake.join("CACHEDIR.TAG"),
            "Signature: 8a477f597d28d172789f06886806bc55",
        )
        .unwrap();
        sweep(&config(&cache, true, 0), unix_now_secs()).unwrap();
        assert!(!aside.exists());
        assert!(!other.exists());
        assert!(target.is_dir());
        assert!(fake.join("CACHEDIR.TAG").exists());
        assert_eq!(
            std::fs::read_dir(cache.join("pending-target-removals"))
                .unwrap()
                .count(),
            0
        );
    }

    #[test]
    fn interrupted_removal_checks_identity_source_and_cargo_lock() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let aside = interrupt(&cache, &root.path().join("target"));
        let saved = root.path().join("saved");
        std::fs::rename(&aside, &saved).unwrap();
        std::fs::create_dir(&aside).unwrap();
        assert!(pending::finish(&cache, false).is_empty());
        std::fs::remove_dir(&aside).unwrap();
        std::fs::rename(saved, &aside).unwrap();
        let manifest = aside.join("Cargo.toml");
        std::fs::write(&manifest, "").unwrap();
        assert!(pending::finish(&cache, false).is_empty());
        std::fs::remove_file(manifest).unwrap();
        std::fs::create_dir(aside.join("debug")).unwrap();
        let lock = std::fs::File::create(aside.join("debug/.cargo-lock")).unwrap();
        lock.lock().unwrap();
        assert!(pending::finish(&cache, false).is_empty());
        lock.unlock().unwrap();
        drop(lock);
        assert_eq!(pending::finish(&cache, false), [aside]);
    }

    #[test]
    #[cfg(unix)]
    fn interrupted_removal_keeps_a_symlink_and_never_follows_children() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let target = root.path().join("target");
        let aside = interrupt(&cache, &target);
        std::fs::rename(&aside, &target).unwrap();
        symlink(&target, &aside).unwrap();
        assert!(pending::finish(&cache, false).is_empty());
        assert!(aside.is_symlink());
        std::fs::remove_file(&aside).unwrap();
        std::fs::rename(&target, &aside).unwrap();
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("keep"), "").unwrap();
        symlink(&target, aside.join("link")).unwrap();
        assert_eq!(pending::finish(&cache, false), [aside]);
        assert!(target.join("keep").exists());
    }

    #[test]
    fn interrupted_removal_forgets_a_missing_directory_only_after_preview() {
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let aside = interrupt(&cache, &root.path().join("target"));
        let records = cache.join("pending-target-removals");
        std::fs::remove_dir(&aside).unwrap();
        assert!(pending::finish(&cache, true).is_empty());
        assert_eq!(std::fs::read_dir(&records).unwrap().count(), 1);
        assert!(pending::finish(&cache, false).is_empty());
        assert_eq!(std::fs::read_dir(&records).unwrap().count(), 0);
    }

    #[test]
    fn interrupted_removal_preview_and_confirmed_clean() {
        use crate::cli::{CleanScope, TrackedSelection, clean};
        let root = tempfile::tempdir().unwrap();
        let cache = root.path().join("cache");
        let config = config(&cache, true, 0);
        let aside = interrupt(&cache, &root.path().join("target"));
        let scope = || CleanScope::Tracked(TrackedSelection::StaleOrOrphaned(0));
        assert_eq!(pending::finish(&cache, true), std::slice::from_ref(&aside));
        clean(&config, true, true, false, scope()).unwrap();
        clean(&config, false, false, true, scope()).unwrap();
        assert!(aside.is_dir());
        clean(&config, false, true, false, scope()).unwrap();
        assert!(!aside.exists());
    }

    #[test]
    fn guarded_remove_rechecks_directory_identity_after_rename() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        let saved = root.path().join("saved");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("artifact"), b"original").unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        let cache = tempfile::tempdir().unwrap();
        let removed = remove_after_rename(
            &target,
            identity,
            7,
            cache.path(),
            || false,
            |aside| {
                std::fs::rename(aside, &saved).unwrap();
                std::fs::create_dir(aside).unwrap();
            },
            |aside| std::fs::remove_dir_all(aside),
        )
        .unwrap();
        assert!(!removed);
        assert_eq!(std::fs::read(saved.join("artifact")).unwrap(), b"original");
        assert!(target.is_dir());
    }

    #[test]
    fn builds_need_not_wait_while_a_renamed_target_is_deleted() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        std::fs::create_dir_all(target.join("debug")).unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut deleted_unlocked = false;
        let removed = remove_after_rename(
            &target,
            identity,
            7,
            cache.path(),
            || false,
            |_| {},
            |aside| {
                deleted_unlocked =
                    crate::target_use::try_exclusive(cache.path(), &target)?.is_some();
                std::fs::remove_dir_all(aside)
            },
        )
        .unwrap();
        assert!(removed);
        assert!(deleted_unlocked, "the deletion held builds back");
        assert!(!target.exists());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    /// Each tracked target's row records the directory now at its path.
    fn assert_tracked_as_on_disk(store: &Store, targets: &[&Path]) {
        let mut expected: Vec<PathBuf> =
            targets.iter().map(|target| target.to_path_buf()).collect();
        expected.sort();
        assert_eq!(tracked(store), expected);
        for target in targets {
            assert_eq!(
                Some(root_of(store, target).identity),
                crate::machine::directory_identity(target),
                "{}",
                target.display()
            );
        }
    }

    #[test]
    fn builds_during_a_deletion_keep_the_targets_they_record() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let idle = config(cache.path(), false, 1);
        let store = Store::open(&idle).unwrap();
        let (removed_at, removed) = tracked_target(&store, root.path(), "removed");
        // Judged after that deletion, from rows read before it: a target
        // deleted by hand, and one found through Git and deleted by hand.
        let (cleaned_at, cleaned) = tracked_target(&store, root.path(), "cleaned");
        let (sibling_at, sibling) = tracked_target(&store, root.path(), "sibling");
        store.forget_target_root(&sibling).unwrap();
        store
            .remember_discovered_target_root(&sibling, &sibling_at)
            .unwrap();
        std::fs::remove_dir_all(&cleaned).unwrap();
        std::fs::remove_dir_all(&sibling).unwrap();
        // Old enough that a build records each again; the oldest goes first.
        age_target(&store, &removed, 600);
        age_target(&store, &cleaned, 400);
        age_target(&store, &sibling, 400);
        let builds = [
            rebuild(&idle, &removed_at, &removed),
            rebuild(&idle, &cleaned_at, &cleaned),
            rebuild(&idle, &sibling_at, &sibling),
        ];
        WHILE_DELETING.set(Some(Box::new(move || {
            for build in builds {
                build();
            }
        })));
        let swept = sweep(&idle, unix_now_secs() + 2 * DAY_SECS).unwrap();
        assert_eq!(swept.removed, vec![(removed.clone(), Reason::Idle)]);
        assert_tracked_as_on_disk(&store, &[&removed, &cleaned, &sibling]);
    }

    /// Make `target`'s row `secs` older. A build refreshes a row only once it
    /// is five minutes old.
    fn age_target(store: &Store, target: &Path, secs: i64) {
        store
            .file_hash_cache()
            .db()
            .execute(
                "UPDATE target_roots SET last_seen = last_seen - ?2 WHERE path = ?1",
                rusqlite::params![target.to_string_lossy().into_owned(), secs],
            )
            .unwrap();
    }

    /// The sweep reads its rows once. A build that records an idle target
    /// while an earlier one is deleted keeps it, even though the directory,
    /// and so its identity, did not change.
    #[test]
    fn a_build_during_a_sweep_keeps_an_idle_target_it_records() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let idle = config(cache.path(), false, 1);
        let store = Store::open(&idle).unwrap();
        let (_, removed) = tracked_target(&store, root.path(), "removed");
        let (kept_at, kept) = tracked_target(&store, root.path(), "kept");
        age_target(&store, &removed, 600);
        age_target(&store, &kept, 400);
        WHILE_DELETING.set(Some(rebuild(&idle, &kept_at, &kept)));
        let swept = sweep(&idle, unix_now_secs() + 2 * DAY_SECS).unwrap();
        assert_eq!(swept.removed, vec![(removed, Reason::Idle)]);
        assert_tracked_as_on_disk(&store, &[&kept]);
    }

    #[cfg(unix)]
    #[test]
    fn a_build_during_a_pressure_deletion_keeps_the_target_it_records() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let mut pressure = config(cache.path(), false, 0);
        let store = Store::open(&pressure).unwrap();
        let (workspace, target) = tracked_target(&store, root.path(), "pressed");
        std::fs::write(target.join("debug/artifact"), vec![7; 64 * 1024]).unwrap();
        pressure.auto_recover_min_free_bytes = kache_fs::volume_usage(&target).unwrap().total - 1;
        pressure.auto_recover_targets = true;
        WHILE_DELETING.set(Some(rebuild(&pressure, &workspace, &target)));
        let swept = sweep(&pressure, unix_now_secs() + 2 * DAY_SECS).unwrap();
        assert_eq!(swept.removed, vec![(target.clone(), Reason::Pressure)]);
        assert_tracked_as_on_disk(&store, &[&target]);
    }

    #[cfg(unix)]
    #[test]
    fn guarded_remove_keeps_a_symlink() {
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real");
        let link = root.path().join("target");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let identity = crate::machine::directory_identity(&real).unwrap();
        let cache = tempfile::tempdir().unwrap();
        assert!(!remove(&link, identity, 7, cache.path()).unwrap());
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink());
        assert!(real.exists());
    }

    #[test]
    fn keeps_directories_that_are_not_safe_to_remove() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let orphans = config(cache.path(), true, 0);
        let store = Store::open(&orphans).unwrap();
        let tag = "Signature: 8a477f597d28d172789f06886806bc55\n";

        // Replaced after it was recorded: forgotten, not removed.
        let replaced = orphan(&store, root.path(), "replaced");
        std::fs::rename(&replaced, root.path().join("moved")).unwrap();
        std::fs::create_dir_all(replaced.join("debug")).unwrap();
        std::fs::write(replaced.join("CACHEDIR.TAG"), tag).unwrap();
        // No longer a Cargo target directory: forgotten, not removed.
        let untagged = orphan(&store, root.path(), "untagged");
        std::fs::remove_file(untagged.join("CACHEDIR.TAG")).unwrap();
        // Holds a manifest or a repository: a source tree.
        let manifest = orphan(&store, root.path(), "manifest");
        std::fs::write(manifest.join("Cargo.toml"), "").unwrap();
        let repo = orphan(&store, root.path(), "repo");
        std::fs::create_dir(repo.join(".git")).unwrap();
        // A running build holds it: kept and still tracked.
        let busy = orphan(&store, root.path(), "busy");
        let lock = std::fs::File::create(busy.join("debug/.cargo-lock")).unwrap();
        lock.lock().unwrap();

        let later = unix_now_secs() + DAY_SECS;
        assert!(sweep(&orphans, later).unwrap().removed.is_empty());
        for kept in [&replaced, &untagged, &manifest, &repo, &busy] {
            assert!(kept.exists(), "{}", kept.display());
        }
        assert_eq!(tracked(&store), vec![busy.clone()]);

        // A fork elsewhere in the suite can hold a duplicate past the drop.
        lock.unlock().unwrap();
        drop(lock);
        // A process another test forks in this instant shares the lock until
        // it execs, so the release can take a moment to show.
        let mut removed = Vec::new();
        for _ in 0..200 {
            removed = sweep(&orphans, later).unwrap().removed;
            if !removed.is_empty() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(removed, vec![(busy.clone(), Reason::Orphaned)]);
    }

    #[test]
    fn a_refused_rename_of_a_held_directory_is_in_use() {
        let denied = || std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        assert!(!refused(denied(), true).unwrap());
        assert_eq!(
            refused(denied(), false).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn a_build_that_holds_the_directory_gets_it_back() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        std::fs::create_dir_all(target.join("debug")).unwrap();
        let lock = std::fs::File::create(target.join("debug/.cargo-lock")).unwrap();
        lock.lock().unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        let cache = tempfile::tempdir().unwrap();
        assert!(!remove(&target, identity, 7, cache.path()).unwrap());
        assert!(target.join("debug/.cargo-lock").exists());
        assert!(target.exists());
        // A fork elsewhere in the suite can hold a duplicate past the drop.
        lock.unlock().unwrap();
        drop(lock);
        assert!(remove(&target, identity, 7, cache.path()).unwrap());
        assert!(!target.exists());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        assert!(!remove(&target, identity, 7, cache.path()).unwrap());
    }

    #[test]
    fn a_running_cargo_command_keeps_its_target_until_exit() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        std::fs::create_dir_all(target.join("debug")).unwrap();
        let identity = crate::machine::directory_identity(&target).unwrap();
        let command =
            crate::target_use::shared(root.path(), "cargo build", &mut std::io::sink()).unwrap();
        assert!(!remove(&target, identity, 7, root.path()).unwrap());
        assert!(target.exists());
        drop(command);
        assert!(remove(&target, identity, 7, root.path()).unwrap());
    }

    #[test]
    fn the_maintenance_step_removes_orphans_once_an_hour() {
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let orphans = config(cache.path(), true, 0);
        let store = Store::open(&orphans).unwrap();
        let quiet = RequestClock::idle();
        let gone = orphan(&store, root.path(), "gone");
        age(&store, DAY_SECS);
        run(&orphans, Trigger::Periodic(&quiet));
        assert!(!gone.exists());
        // Checked a moment ago: the next orphan waits for the next hour.
        let next = orphan(&store, root.path(), "next");
        age(&store, DAY_SECS);
        run(&orphans, Trigger::Periodic(&quiet));
        assert!(next.exists());
        let recorded = last_check(cache.path());
        assert!(recorded + 60 >= unix_now_secs(), "{recorded}");
        std::fs::write(cache.path().join(LAST_CHECK_FILE), "garbage").unwrap();
        assert_eq!(last_check(cache.path()), 0);
        run(&orphans, Trigger::Periodic(&quiet));
        assert!(!next.exists());
        assert_eq!(Reason::Orphaned.describe(), "its workspace was deleted");
        assert!(
            Reason::Idle
                .describe()
                .contains("auto_clean_idle_targets_days")
        );
    }

    #[cfg(unix)]
    #[test]
    fn cleans_hourly_when_the_time_cannot_be_recorded() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let cache = tempfile::tempdir().unwrap();
        let orphans = config(cache.path(), true, 0);
        let store = Store::open(&orphans).unwrap();
        let quiet = RequestClock::idle();
        let gone = orphan(&store, root.path(), "gone");
        age(&store, DAY_SECS);
        // The record's path is taken by a directory, so every write of the
        // record fails, as on a full volume.
        std::fs::create_dir(cache.path().join(LAST_CHECK_FILE)).unwrap();
        std::fs::set_permissions(
            cache.path().join(LAST_CHECK_FILE),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        assert!(run(&orphans, Trigger::Periodic(&quiet)));
        assert!(!gone.exists(), "cleaned without a record");

        // This process keeps the hour without the record.
        let next = orphan(&store, root.path(), "next");
        age(&store, DAY_SECS);
        assert!(!run(&orphans, Trigger::Periodic(&quiet)));
        assert!(next.exists());
        let hour_ago = unix_now_secs() - INTERVAL.as_secs();
        unrecorded().insert(orphans.cache_dir.clone(), hour_ago);
        assert!(run(&orphans, Trigger::Periodic(&quiet)));
        assert!(!next.exists(), "the next hour cleans");
    }
}
