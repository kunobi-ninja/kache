use crate::transport::prelude::*;
use crate::transport::{TokioListener, TokioStream};
use anyhow::{Context, Result};
use kache_core::timeline::{
    PackedEntryTransfer, PrefetchAccounting, PrefetchOperation, PrefetchOrigin,
};
use kache_core::{PrefetchDisposition, PrefetchPlan};
pub use kache_protocol::{
    BatchRemoteCheckRequest, BuildStartedRequest, CompileFinishedRequest, CompileStartedRequest,
    DaemonHealth, EffectiveConfig, EventStatsResponse, GcPolicyOutcome, HashFileRequest,
    HashFileResult, HashFilesRequest, InFlightEntry, PredictionFetchRequest, PrefetchRequest,
    PrefetchStatsSnapshot, PrestageRequest, RemoteCheckRequest, SeedTargetRequest, StatsEntry,
    StatsRequest, TransferDirection, TransferEvent, UploadJob,
};
pub use kache_protocol::{
    GcBreakdown, GcRequest, GcRequestMode, PredictionPublishRequest, Request, Response,
    StatsResponse,
};
use kunobi_daemon::Lifecycle;
#[path = "daemon_lifecycle.rs"]
mod lifecycle_client;
pub(crate) use lifecycle_client::Ensured;
#[cfg(unix)]
#[path = "daemon_execution.rs"]
mod execution;
#[cfg(windows)]
#[path = "daemon_execution_windows.rs"]
mod execution;
#[cfg(any(unix, windows))]
#[path = "daemon_execution_policy.rs"]
mod execution_policy;
#[cfg(any(windows, test))]
#[path = "daemon_image.rs"]
mod image;
#[path = "daemon_control.rs"]
mod lifecycle_control;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Notify, RwLock};

use crate::cache_remote::V3Prefetch;
use crate::config::{Config, RemoteBackendConfig, UPLOAD_SPOOL_MAX_JOBS};
use crate::events;
use crate::remote_resilience::{
    BreakerPermit, KeyedSingleflight, NegativeKeyCache, RemoteBreaker, RemoteDeadline,
    RemoteErrorClass, RemoteOperation, SingleflightClaim, classify_remote_error,
};
use crate::store::Store;

#[derive(Debug)]
pub(crate) enum SpeculativeManifestOutcome {
    Completed(Option<crate::remote::BuildManifest>),
    NotAdmitted,
}

const KEY_CACHE_AUTHORITATIVE_MULTIPLIER: u64 = 5;
// A slower LIST cadence must not let stale negative entries suppress exact
// remote HEAD checks longer than the original 60s × 5 trust window.
const KEY_CACHE_AUTHORITATIVE_MAX_AGE: Duration = Duration::from_secs(300);
const REMOTE_CHECK_WARMING_GRACE: Duration = Duration::from_millis(750);
const REMOTE_CHECK_SINGLEFLIGHT_MAX_KEYS: usize = 4096;
// Legacy clients do not send a deadline; their historical wait stays bounded.
const REMOTE_CHECK_LEGACY_BUDGET_MS: u64 = 3_000;
const UPLOAD_SPOOL_MAX_BYTES: u64 = 65_536;
const UPLOAD_RETRY_DELAY: Duration = Duration::from_secs(5);
#[path = "daemon_capacity.rs"]
mod capacity;
use capacity::DaemonCapacity;

fn wrapper_remote_check_budget_ms(operation_secs: u64, demand_secs: u64) -> NonZeroU64 {
    let demand_ms = crate::config::checked_demand_timeout_secs(demand_secs)
        .unwrap_or(crate::config::DEFAULT_DEMAND_TIMEOUT_SECS)
        * 1_000;
    let budget = if operation_secs == 0 {
        demand_ms
    } else {
        demand_ms.min(operation_secs.saturating_mul(1_000))
    };
    NonZeroU64::new(budget).expect("the synchronous demand budget is positive and finite")
}

fn remote_check_budget_ms(
    operation_secs: u64,
    demand_secs: u64,
    client_ms: Option<u64>,
) -> NonZeroU64 {
    let configured = wrapper_remote_check_budget_ms(operation_secs, demand_secs);
    let client = client_ms
        .filter(|milliseconds| *milliseconds != 0)
        .unwrap_or(REMOTE_CHECK_LEGACY_BUDGET_MS);
    NonZeroU64::new(configured.get().min(client))
        .expect("both synchronous demand budgets are positive")
}

fn key_cache_miss_is_authoritative(refresh_secs: u64, age: Option<Duration>) -> bool {
    if refresh_secs == 0 {
        return false;
    }
    let refresh_window =
        Duration::from_secs(refresh_secs.saturating_mul(KEY_CACHE_AUTHORITATIVE_MULTIPLIER));
    let authoritative_for = refresh_window.min(KEY_CACHE_AUTHORITATIVE_MAX_AGE);
    matches!(age, Some(age) if age <= authoritative_for)
}

fn speculative_prefetch_disabled(prefetch_enabled: bool) -> bool {
    !prefetch_enabled
}

fn should_start_speculative_prefetch(remote_configured: bool, prefetch_enabled: bool) -> bool {
    remote_configured && prefetch_enabled
}

/// Whether the daemon lists the remote's keys: only when asked to
/// (`remote_key_listing`), because listing needs `s3:ListBucket`.
fn should_list_remote_keys(
    remote_configured: bool,
    prefetch_enabled: bool,
    key_listing: bool,
) -> bool {
    should_start_speculative_prefetch(remote_configured, prefetch_enabled) && key_listing
}

/// Whether an S3 LIST was refused for lack of `s3:ListBucket`, which will not
/// change until the policy does. Credentials S3 rejected outright (an expired
/// token, say) may recover, and a filesystem permission error is something
/// else entirely, so neither counts.
fn listing_was_refused(
    error: &anyhow::Error,
    remote: Option<&crate::config::RemoteConfig>,
) -> bool {
    let s3 = matches!(
        remote.map(|remote| &remote.backend),
        Some(crate::config::RemoteBackendConfig::S3(_))
    );
    s3 && error.chain().any(|cause| {
        cause.downcast_ref::<opendal::Error>().is_some_and(|error| {
            error.kind() == opendal::ErrorKind::PermissionDenied
                && !crate::remote_backend::credentials_rejected(error)
        })
    })
}

const LISTING_REFUSED: &str = "the remote refused to list its keys, so the daemon \
    stops listing. Grant s3:ListBucket, or set `remote_key_listing = false`; exact \
    lookups and uploads do not need it";

/// The periodic refresh interval, or `None` when refresh is off.
fn key_cache_refresh_period(refresh_secs: u64) -> Option<std::time::Duration> {
    (!key_cache_periodic_refresh_disabled(refresh_secs))
        .then(|| std::time::Duration::from_secs(refresh_secs))
}

/// Why the remote key-cache refresher stopped.
#[derive(Debug, PartialEq, Eq)]
enum RefresherExit {
    PeriodicRefreshDisabled,
    ListingRefused,
}

/// Fill the remote key cache (five tries, backing off 1, 2, 4 and 8 s), then
/// refill it every `refresh` until the remote refuses to list. `None` stops
/// after the first fill. Kept out of `server_main` so tests can drive it.
async fn run_key_cache_refresher<P, PF, B, BF>(
    mut populate: P,
    refused: impl Fn(&anyhow::Error) -> bool,
    refresh: Option<std::time::Duration>,
    mut backoff: B,
) -> RefresherExit
where
    P: FnMut() -> PF,
    PF: std::future::Future<Output = Result<usize>>,
    B: FnMut(std::time::Duration) -> BF,
    BF: std::future::Future<Output = ()>,
{
    let mut delay = std::time::Duration::from_secs(1);
    for attempt in 1..=5 {
        match populate().await {
            Ok(count) => {
                tracing::info!("remote key cache populated: {count} keys");
                break;
            }
            Err(e) if refused(&e) => {
                tracing::warn!("{LISTING_REFUSED}: {e}");
                return RefresherExit::ListingRefused;
            }
            Err(e) => {
                tracing::warn!("remote key cache population attempt {attempt}/5 failed: {e}");
                if attempt < 5 {
                    backoff(delay).await;
                    delay *= 2;
                }
            }
        }
    }

    let Some(refresh) = refresh else {
        tracing::info!("remote key cache periodic refresh disabled");
        return RefresherExit::PeriodicRefreshDisabled;
    };
    let mut interval = tokio::time::interval(refresh);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await; // skip immediate tick
    let mut consecutive_refresh_failures = 0u32;
    loop {
        interval.tick().await;
        match populate().await {
            Ok(count) => {
                if consecutive_refresh_failures > 0 {
                    tracing::info!(
                        "remote key cache refresh recovered after {consecutive_refresh_failures} failed attempt(s)"
                    );
                    consecutive_refresh_failures = 0;
                }
                tracing::debug!("remote key cache refreshed: {count} keys");
            }
            Err(e) if refused(&e) => {
                tracing::warn!("{LISTING_REFUSED}: {e}");
                return RefresherExit::ListingRefused;
            }
            Err(e) => {
                consecutive_refresh_failures += 1;
                if should_warn_key_cache_refresh_failure(consecutive_refresh_failures) {
                    tracing::warn!(
                        "remote key cache refresh failed (attempt {consecutive_refresh_failures}): {e}"
                    );
                } else {
                    tracing::debug!(
                        "remote key cache refresh failed (attempt {consecutive_refresh_failures}): {e}"
                    );
                }
            }
        }
    }
}

fn key_cache_periodic_refresh_disabled(refresh_secs: u64) -> bool {
    refresh_secs == 0
}
const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(8);

/// Read timeout for a stats round trip. Generous: a busy daemon may be holding
/// the index lock when the request lands.
const STATS_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// How long `Stats` waits for the shared store before it reads through a
/// private connection. Well inside [`STATS_READ_TIMEOUT`].
const STATS_STORE_WAIT: Duration = Duration::from_millis(500);
/// Read timeout for the stats refetch after a stale daemon was replaced. The
/// replacement has just bound its socket and has nothing queued, so a slow
/// answer here means something is wrong rather than busy.
const STATS_REFETCH_TIMEOUT: Duration = Duration::from_secs(3);
const DAEMON_COORD_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
/// How long shutdown waits for a heartbeat beat in progress (its state write
/// can wait on a saturated disk) before it goes on without it.
const HEARTBEAT_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the daemon re-checks its config file for changes. On a change it
/// schedules a graceful restart so the new config (e.g. `local_max_size`) takes
/// effect — no manual `kache daemon stop`. Cheap (one small-file read); rare to
/// fire, so a coarse interval is fine.
const DAEMON_CONFIG_WATCH_INTERVAL: Duration = Duration::from_secs(15);
/// How often the daemon checks that its socket, control socket and run lock
/// are still the files it created. A `stat` per path, so a short interval.
const DAEMON_ENDPOINT_WATCH_INTERVAL: Duration = Duration::from_secs(5);
const DAEMON_COORD_STALE_AFTER: Duration = Duration::from_secs(15);
const VERSION: &str = crate::VERSION;
const FILE_HASH_MEMORY_CACHE_CAP: usize = 4096;
/// Age a blob file with no `blobs` row must reach before a daemon sweep
/// unlinks it. A put renames its blobs into place before it inserts their
/// rows, and an hour outlasts any put still in flight.
pub(crate) const ORPHAN_BLOB_GRACE: Duration = Duration::from_secs(3600);

/// Executable mtime. Coordinator records use it to tell daemons apart. The
/// legacy epoch fields carry it because 1.0.x and earlier decide replacement
/// by it; this release decides on the release version alone.
pub fn build_epoch() -> u64 {
    static BUILD_EPOCH: OnceLock<u64> = OnceLock::new();

    *BUILD_EPOCH.get_or_init(|| {
        std::env::current_exe()
            .and_then(std::fs::metadata)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0)
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum DaemonPhase {
    Starting,
    Ready,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct DaemonCoordState {
    pid: u32,
    build_epoch: u64,
    phase: DaemonPhase,
    updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control_version: Option<u32>,
}

impl DaemonCoordState {
    fn belongs_to(&self, pid: u32, build_epoch: u64) -> bool {
        self.pid == pid && self.build_epoch == build_epoch
    }
}

#[derive(Debug, Clone)]
struct DaemonCoordFile {
    control_version: Option<u32>,
    path: PathBuf,
    pid: u32,
    build_epoch: u64,
}

impl DaemonCoordFile {
    fn for_socket(socket_path: &Path) -> Self {
        Self {
            path: daemon_state_path(socket_path),
            control_version: None,
            pid: std::process::id(),
            build_epoch: build_epoch(),
        }
    }

    fn state(&self, phase: DaemonPhase) -> DaemonCoordState {
        DaemonCoordState {
            pid: self.pid,
            build_epoch: self.build_epoch,
            phase,
            updated_at_ms: unix_time_ms(),
            control_version: self.control_version,
        }
    }

    fn write_phase(&self, phase: DaemonPhase) -> Result<()> {
        write_json_atomically(&self.path, &self.state(phase))
    }

    fn refresh_ready(&self) -> Result<()> {
        let bytes = serde_json::to_vec(&self.state(DaemonPhase::Ready))?;
        // A blocking beat can start after the shutdown wait expires. Check
        // ownership under the same lock as cleanup and successor publication.
        kunobi_daemon::RecordSlot::new(&self.path).replace_if(&bytes, |current| {
            current
                .and_then(|record| serde_json::from_slice::<DaemonCoordState>(record).ok())
                .is_some_and(|state| {
                    state.belongs_to(self.pid, self.build_epoch)
                        && state.phase == DaemonPhase::Ready
                })
        })?;
        Ok(())
    }
}

struct DaemonCoordGuard {
    path: PathBuf,
}

/// Platform adapter for shared, inode-checked socket cleanup.
struct SocketCleanupGuard {
    #[cfg(unix)]
    _guard: kunobi_daemon::local::unix_socket::SocketGuard,
}
impl SocketCleanupGuard {
    fn new(path: &Path) -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self {
                _guard: kunobi_daemon::local::unix_socket::SocketGuard::capture(path)?,
            })
        }
        #[cfg(windows)]
        {
            let _ = path;
            Ok(Self {})
        }
    }
}

impl DaemonCoordGuard {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl Drop for DaemonCoordGuard {
    fn drop(&mut self) {
        let _ = kunobi_daemon::RecordSlot::new(&self.path).remove_if(|bytes| {
            serde_json::from_slice::<DaemonCoordState>(bytes)
                .is_ok_and(|state| state.belongs_to(std::process::id(), build_epoch()))
        });
    }
}

/// Create a missing socket parent privately before opening daemon locks. The
/// transport also verifies the owner and binds the socket with mode 0600.
pub(crate) fn prepare_daemon_socket_dir(config: &Config, socket: &Path) -> Result<()> {
    let dir = socket.parent().context("daemon socket has no parent")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        if dir.parent() == Some(config.cache_dir.as_path()) {
            // Readers may traverse the store, but may not replace an IPC
            // directory or an ancestor. A sticky temp parent protects its
            // children when they belong to root or this user.
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&config.cache_dir)?;
            anyhow::ensure!(
                std::fs::symlink_metadata(&config.cache_dir)?.is_dir(),
                "daemon IPC needs a real cache directory; set KACHE_RUNTIME_DIR to a private directory"
            );
            kache_config::config::unix_ipc::check_store_ancestry(&config.cache_dir, uid)?;
        }
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        let meta = std::fs::symlink_metadata(dir)?;
        let is_store = std::fs::metadata(&config.cache_dir)
            .is_ok_and(|store| store.dev() == meta.dev() && store.ino() == meta.ino());
        if is_store {
            anyhow::ensure!(
                meta.mode() & 0o7777 == 0o700,
                "daemon socket shares a cache directory with non-private permissions; set KACHE_RUNTIME_DIR to a private directory"
            );
        } else {
            anyhow::ensure!(
                meta.mode() & 0o022 == 0,
                "daemon socket directory {} is writable by other users; set KACHE_RUNTIME_DIR or KACHE_SOCKET_PATH to a private location",
                dir.display()
            );
        }
        // The library checks the directory owner and rejects symlinks.
        // It also secures a separate socket parent created with an ordinary mkdir.
        kunobi_daemon::ensure_private_dir(dir)?;
    }
    #[cfg(not(unix))]
    {
        let _ = config;
        std::fs::create_dir_all(dir)?;
    }
    Ok(())
}

fn daemon_state_path(socket_path: &Path) -> PathBuf {
    socket_path.with_extension("state.json")
}

fn write_json_atomically<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    kunobi_daemon::RecordSlot::new(path).replace(&serde_json::to_vec(value)?)?;
    Ok(())
}

/// The daemon's heartbeat: every `period`, runs `beat` until `stop` is
/// notified. A beat in progress finishes before a stop takes effect.
///
/// `beat` runs on the blocking pool, never on a runtime worker. The state
/// write fsyncs its temporary file, and on a saturated disk an fsync can wait
/// seconds for the filesystem's journal. A worker held that long, when it is
/// the one polling the I/O and timer driver, holds up every task of the
/// daemon (accepts, replies, timers) until the fsync returns.
async fn run_heartbeat(
    period: Duration,
    stop: Arc<Notify>,
    beat: impl Fn() -> Result<()> + Clone + Send + 'static,
) {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = stop.notified() => return,
            _ = interval.tick() => {}
        }
        match tokio::task::spawn_blocking(beat.clone()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::debug!("daemon coordinator heartbeat failed: {e}"),
            Err(e) => tracing::warn!("daemon coordinator heartbeat beat failed: {e}"),
        }
    }
}

fn read_daemon_state(socket_path: &Path) -> Option<DaemonCoordState> {
    let path = daemon_state_path(socket_path);
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Build epoch of a daemon that holds the run lock but has not bound its socket
/// yet, if one is coming up right now.
///
/// Read-only and instant: it inspects the coordinator state file rather than the
/// socket, which is what makes it usable from `doctor` during the window where a
/// stats request would only report "not reachable" (kunobi-ninja/kache#720).
///
/// A coordinator file outlives an unclean exit, so its mere existence proves
/// nothing, and neither does its PID: PIDs are recycled, and a fresh record whose
/// PID has been reused by an unrelated process would otherwise read as a live
/// starter. The run lock is what actually distinguishes them — a daemon takes it
/// before writing `Starting` and holds it for its whole life, so only a real
/// starter can be holding it. The lock is probed but never created here: `doctor`
/// reports on lock files, and a diagnostic that manufactures one would then flag
/// its own leftovers.
pub fn starting_daemon_epoch(config: &Config) -> Option<u64> {
    let socket_path = config.socket_path();
    let state = read_daemon_state(&socket_path)?;
    if state.phase != DaemonPhase::Starting
        || !daemon_state_is_recent(&state)
        || !process_is_alive(state.pid)
    {
        return None;
    }
    existing_daemon_run_lock_is_held(&socket_path)
        .ok()?
        .then_some(state.build_epoch)
}

fn daemon_state_is_recent(state: &DaemonCoordState) -> bool {
    // A timestamp in the future is not a fresh heartbeat, it is a clock that
    // moved: saturating to an age of zero would read a long-dead record as live
    // until the wall clock caught back up.
    unix_time_ms()
        .checked_sub(state.updated_at_ms)
        .is_some_and(|age_ms| age_ms <= DAEMON_COORD_STALE_AFTER.as_millis() as u64)
}

/// Compare release precedence, ignoring build metadata. Missing or malformed
/// versions are unknown and cannot authorize an automatic replacement.
pub(crate) fn compare_daemon_version(client: &str, daemon: &str) -> Option<std::cmp::Ordering> {
    let client = semver::Version::parse(client).ok()?;
    let daemon = semver::Version::parse(daemon).ok()?;
    Some(client.cmp_precedence(&daemon))
}

pub(crate) fn client_version_is_newer(client: &str, daemon: &str) -> bool {
    compare_daemon_version(client, daemon) == Some(std::cmp::Ordering::Greater)
}

/// Whether `pid` may still be running (see [`alive_from_state`]).
pub(crate) fn process_is_alive(pid: u32) -> bool {
    alive_from_state(pid, || {
        kunobi_daemon::local::process_state(
            kunobi_daemon::ProcessId::new(pid).expect("alive_from_state rejects PID zero"),
        )
    })
}

/// Whether a process the OS reports as `state` may still be running. A state
/// the OS could not establish (access denied on Windows, say) counts as
/// running: both callers wait or report rather than act on it, and waiting
/// is the safe error. PIDs 0 and 1 and values past `i32::MAX` never name a
/// daemon (the first is the kernel's, the second init's, the last read as
/// broadcasts), so a corrupt record naming one is not waited on.
fn alive_from_state(pid: u32, state: impl FnOnce() -> kunobi_daemon::local::ProcessState) -> bool {
    use kunobi_daemon::local::ProcessState;
    if pid <= 1 || i32::try_from(pid).is_err() {
        return false;
    }
    !matches!(state(), ProcessState::Exited)
}

fn wait_for_run_lock_release(socket_path: &Path, timeout: Duration) -> Result<bool> {
    Ok(
        kunobi_daemon::readiness::wait_until(Instant::now() + timeout, |_| {
            daemon_run_lock_is_held(socket_path).map(|held| (!held).then_some(()))
        })?
        .is_some(),
    )
}

// ── Protocol types ───────────────────────────────────────────────

/// How long the daemon spends fetching one prediction row. A row saves one
/// pre-pass, so waiting longer than a pre-pass takes would be a loss.
const PREDICTION_FETCH_BUDGET: Duration = Duration::from_secs(2);

/// Prediction lookup is optional work with a short cap, even when the
/// configured daemon deadline is disabled or longer than the row budget.
fn prediction_fetch_deadline(started_at: Instant, restore_timeout_secs: u64) -> RemoteDeadline {
    RemoteDeadline::from_instant(started_at.checked_add(PREDICTION_FETCH_BUDGET)).min(
        RemoteDeadline::from_secs_at(started_at, restore_timeout_secs),
    )
}

/// How long a wrapper waits for a prediction row: the daemon's own budget
/// plus the socket round trip.
fn prediction_fetch_wait() -> Duration {
    PREDICTION_FETCH_BUDGET + Duration::from_millis(500)
}

/// Rows go to the remote only when there is one and it is writable: the gate
/// artifact uploads use.
fn publishes_predictions(config: &Config) -> bool {
    config.remote.is_some() && !config.remote_readonly
}

/// Longest identity accepted over the socket: a prefix and a 64-hex hash.
const PREDICTION_IDENTITY_MAX_LEN: usize = 128;

/// Is `identity` one a shared row may answer, and short enough to be one?
fn prediction_identity_is_acceptable(identity: &str) -> bool {
    identity.len() <= PREDICTION_IDENTITY_MAX_LEN
        && (crate::cache_key::is_portable_identity(identity)
            || crate::cache_key::is_shared_target_identity(identity))
}

fn upload_spool_path(config: &Config, key: &str) -> PathBuf {
    config.upload_spool_dir().join(format!("{key}.json"))
}

fn upload_spool_error_is_not_found(error: &std::io::Error) -> bool {
    matches!(error.kind(), std::io::ErrorKind::NotFound)
}

fn upload_spool_error_is_already_exists(error: &std::io::Error) -> bool {
    matches!(error.kind(), std::io::ErrorKind::AlreadyExists)
}

fn upload_intent_size_is_valid(size: u64) -> bool {
    size <= UPLOAD_SPOOL_MAX_BYTES
}

fn upload_spool_has_capacity(existing_count: usize) -> bool {
    existing_count < UPLOAD_SPOOL_MAX_JOBS
}

fn count_upload_spool_entries<I, T>(entries: I) -> Result<usize>
where
    I: IntoIterator<Item = std::io::Result<T>>,
{
    let mut count = 0usize;
    for entry in entries.into_iter().take(UPLOAD_SPOOL_MAX_JOBS) {
        entry.context("reading upload spool entry")?;
        count = count.saturating_add(1);
    }
    Ok(count)
}

fn normalize_upload_job(config: &Config, job: &UploadJob) -> Result<UploadJob> {
    if !crate::cache_key::is_valid_cache_key(&job.key) {
        anyhow::bail!("invalid upload cache key");
    }
    if !crate::cache_key::is_valid_crate_name(&job.crate_name) {
        anyhow::bail!("invalid upload crate name");
    }
    Ok(UploadJob {
        key: job.key.clone(),
        entry_dir: config.store_dir().join(&job.key).display().to_string(),
        crate_name: job.crate_name.clone(),
        client_epoch: job.client_epoch,
        client_version: job.client_version.clone(),
    })
}

/// Read and validate an already-published intent. Existing intents are never
/// replaced: the first durable publisher wins, and later wrapper/daemon calls
/// reuse its normalized job on every platform.
fn existing_upload_job(config: &Config, key: &str) -> Result<Option<UploadJob>> {
    let path = upload_spool_path(config, key);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) => {
            if upload_spool_error_is_not_found(&error) {
                return Ok(None);
            }
            return Err(error).with_context(|| format!("reading {}", path.display()));
        }
    };
    if !metadata.file_type().is_file() {
        anyhow::bail!("upload intent is not a regular file: {}", path.display());
    }
    if !upload_intent_size_is_valid(metadata.len()) {
        anyhow::bail!("upload intent exceeds {UPLOAD_SPOOL_MAX_BYTES} bytes");
    }
    let bytes = std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
    let job: UploadJob = serde_json::from_slice(&bytes)
        .with_context(|| format!("parsing upload intent {}", path.display()))?;
    if job.key != key {
        anyhow::bail!("upload intent key does not match file name");
    }
    let normalized = normalize_upload_job(config, &job)?;
    // A prior publisher may have renamed successfully and then failed its
    // directory fsync. Every idempotent reuse retries that durability step
    // before acknowledging the existing winner.
    let parent = path
        .parent()
        .context("upload intent path has no parent directory")?;
    crate::atomic::fsync_dir(parent).context("flushing existing upload intent directory")?;
    Ok(Some(normalized))
}

/// Atomically publish without replacing an existing winner. The temp contents
/// and destination directory are flushed before success is acknowledged.
fn publish_upload_job_create_only(path: &Path, bytes: &[u8]) -> Result<bool> {
    use std::io::Write as _;

    let parent = path
        .parent()
        .context("upload intent path has no parent directory")?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)
        .with_context(|| format!("creating upload intent temp in {}", parent.display()))?;
    temp.write_all(bytes).context("writing upload intent")?;
    temp.as_file()
        .sync_all()
        .context("flushing upload intent")?;
    match temp.persist_noclobber(path) {
        Ok(_) => {
            crate::atomic::fsync_dir(parent).context("flushing upload intent directory")?;
            Ok(true)
        }
        Err(error) => {
            if upload_spool_error_is_already_exists(&error.error) {
                drop(error.file);
                // The winner's bytes were flushed before its exclusive publish;
                // flushing the directory here also makes a concurrent winner's
                // directory entry durable before we reuse it.
                crate::atomic::fsync_dir(parent).context("flushing upload intent directory")?;
                Ok(false)
            } else {
                Err(error.error).context("publishing upload intent")
            }
        }
    }
}

fn ensure_upload_spool_dir_with<C, S>(dir: &Path, create_dir_all: C, sync_dir: S) -> Result<()>
where
    C: FnOnce(&Path) -> std::io::Result<()>,
    S: FnOnce(&Path) -> std::io::Result<()>,
{
    create_dir_all(dir).with_context(|| format!("creating upload spool {}", dir.display()))?;
    let parent = dir
        .parent()
        .context("upload spool path has no parent directory")?;
    // `create_dir_all` can return before the new `upload-queue` entry is
    // durable. Flush its parent on every caller: if an earlier first-create
    // attempt created the directory but its fsync failed, the next attempt must
    // retry that fsync instead of mistaking `is_dir()` for proof of durability.
    sync_dir(parent).with_context(|| format!("flushing upload spool parent {}", parent.display()))
}

/// Persist an upload intent before acknowledging/sending it. The file name is
/// the already-validated content key, and the entry directory is re-derived
/// from daemon/client config rather than trusting serialized path text.
fn persist_upload_job(config: &Config, job: &UploadJob) -> Result<UploadJob> {
    let normalized = normalize_upload_job(config, job)?;
    let dir = config.upload_spool_dir();
    ensure_upload_spool_dir_with(
        &dir,
        |path| std::fs::create_dir_all(path),
        crate::atomic::fsync_dir,
    )?;
    if let Some(mut existing) = existing_upload_job(config, &normalized.key)? {
        // The durable first winner stays unchanged; the live request carries
        // this caller's release so a newer wrapper can request replacement.
        existing.client_epoch = normalized.client_epoch;
        existing.client_version = normalized.client_version.clone();
        return Ok(existing);
    }

    let store = Store::open(config).context("opening store for upload intent publication")?;
    let _gc_lock = store
        .acquire_gc_lock()
        .context("locking GC for upload intent publication")?;
    // Another publisher may have won while this process waited for GC.
    if let Some(mut existing) = existing_upload_job(config, &normalized.key)? {
        existing.client_epoch = normalized.client_epoch;
        existing.client_version = normalized.client_version.clone();
        return Ok(existing);
    }
    // This check and the first durable publication are one critical section
    // with every production GC sweep. A GC that won first may have removed the
    // entry; never leave behind an unreplayable intent in that case.
    if !store.contains(&normalized.key) {
        anyhow::bail!("local cache entry missing before upload intent publication");
    }

    let entries = std::fs::read_dir(&dir)
        .with_context(|| format!("reading upload spool {}", dir.display()))?;
    let existing_count = count_upload_spool_entries(entries)
        .with_context(|| format!("reading upload spool {}", dir.display()))?;
    if !upload_spool_has_capacity(existing_count) {
        anyhow::bail!("upload spool is full ({UPLOAD_SPOOL_MAX_JOBS} jobs)");
    }
    let bytes = serde_json::to_vec(&normalized).context("serializing upload intent")?;
    if !upload_intent_size_is_valid(bytes.len() as u64) {
        anyhow::bail!("upload intent exceeds {UPLOAD_SPOOL_MAX_BYTES} bytes");
    }
    let path = upload_spool_path(config, &normalized.key);
    if publish_upload_job_create_only(&path, &bytes)? {
        Ok(normalized)
    } else {
        let mut existing = existing_upload_job(config, &normalized.key)?
            .context("upload intent winner disappeared")?;
        existing.client_epoch = normalized.client_epoch;
        existing.client_version = normalized.client_version.clone();
        Ok(existing)
    }
}

async fn persist_upload_job_async(config: &Config, job: &UploadJob) -> Result<UploadJob> {
    let config = config.clone();
    let job = job.clone();
    tokio::task::spawn_blocking(move || persist_upload_job(&config, &job))
        .await
        .context("upload intent publication task failed")?
}

fn unlink_upload_job(config: &Config, key: &str) -> Result<Option<PathBuf>> {
    let path = upload_spool_path(config, key);
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(path.parent().map(Path::to_path_buf)),
        Err(error) => {
            if upload_spool_error_is_not_found(&error) {
                Ok(None)
            } else {
                Err(error).with_context(|| format!("removing {}", path.display()))
            }
        }
    }
}

fn remove_upload_job(config: &Config, key: &str) -> Result<()> {
    if let Some(parent) = unlink_upload_job(config, key)? {
        crate::atomic::fsync_dir(&parent).context("flushing upload spool removal")?;
    }
    Ok(())
}

fn load_upload_jobs(config: &Config) -> Result<Vec<UploadJob>> {
    let dir = config.upload_spool_dir();
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) => {
            if upload_spool_error_is_not_found(&error) {
                return Ok(Vec::new());
            }
            return Err(error).with_context(|| format!("reading {}", dir.display()));
        }
    };
    let mut jobs = Vec::new();
    for entry in entries.take(UPLOAD_SPOOL_MAX_JOBS) {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        if !upload_intent_size_is_valid(entry.metadata()?.len()) {
            continue;
        }
        let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Some(key) = file_name.strip_suffix(".json") else {
            continue;
        };
        if !crate::cache_key::is_valid_cache_key(key) {
            continue;
        }
        let bytes = std::fs::read(entry.path())?;
        let Ok(job) = serde_json::from_slice::<UploadJob>(&bytes) else {
            tracing::warn!(path = %entry.path().display(), "ignoring malformed upload intent");
            continue;
        };
        if job.key != key {
            tracing::warn!(path = %entry.path().display(), "ignoring invalid upload intent");
            continue;
        }
        if !crate::cache_key::is_valid_crate_name(&job.crate_name) {
            tracing::warn!(path = %entry.path().display(), "ignoring invalid upload intent");
            continue;
        }
        jobs.push(UploadJob {
            entry_dir: config.store_dir().join(key).display().to_string(),
            ..job
        });
    }
    Ok(jobs)
}

/// Who started a daemon sweep. A requested `kache gc` waits for the lock
/// and runs its size pass; the timer skips a busy lock and follows the
/// shared trigger and backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GcDriver {
    Requested,
    Periodic,
}

impl GcDriver {
    /// A sweep the user asked for may evict fresh imports; the timer keeps
    /// them (#1008).
    fn sweep_origin(self) -> crate::store::SweepOrigin {
        match self {
            GcDriver::Requested => crate::store::SweepOrigin::Requested,
            GcDriver::Periodic => crate::store::SweepOrigin::Automatic,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum GcPolicy {
    Automatic { max_age_hours: u64 },
    ExplicitAge { hours: u64 },
}

impl GcPolicy {
    fn mode(self) -> GcRequestMode {
        match self {
            Self::Automatic { .. } => GcRequestMode::Automatic,
            Self::ExplicitAge { .. } => GcRequestMode::ExplicitAge,
        }
    }
}

/// A GC policy can select the same protected entry in several sweeps. The
/// wire format carries counts rather than keys, so an exact set union is not
/// available here. Report the largest single-sweep count as a non-duplicating
/// lower bound; explicit-age requests have no size sweep and use their sole
/// policy count directly.
fn gc_entries_pinned_lower_bound(
    policy: GcPolicy,
    duplicate: usize,
    age: usize,
    size: usize,
) -> usize {
    match policy {
        GcPolicy::ExplicitAge { .. } => age,
        GcPolicy::Automatic { .. } => duplicate.max(age).max(size),
    }
}

fn resolve_gc_request(request: &GcRequest, daemon_max_age_hours: u64) -> Result<GcPolicy> {
    Ok(match request.mode {
        GcRequestMode::Automatic => GcPolicy::Automatic {
            max_age_hours: request.effective_max_age_hours.ok_or_else(|| {
                anyhow::anyhow!("automatic GC request is missing effective_max_age_hours")
            })?,
        },
        GcRequestMode::ExplicitAge => GcPolicy::ExplicitAge {
            hours: request.max_age_hours.ok_or_else(|| {
                anyhow::anyhow!("explicit_age GC request is missing max_age_hours")
            })?,
        },
        GcRequestMode::Legacy => match request.max_age_hours {
            Some(hours) => GcPolicy::ExplicitAge { hours },
            None => GcPolicy::Automatic {
                max_age_hours: daemon_max_age_hours,
            },
        },
    })
}

/// Cache dir a RemoteCheck should import into.
///
/// `None` / blank keeps the main store. A path is admitted only when it is
/// the main cache dir or a configured volume shard.
fn remote_check_cache_dir<'a>(
    main_cache_dir: &'a Path,
    volume_stores: &'a [crate::config::VolumeStore],
    shard_dir: Option<&str>,
) -> Result<&'a Path, &'static str> {
    let Some(raw) = shard_dir.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(main_cache_dir);
    };
    let requested = Path::new(raw);
    if requested == main_cache_dir {
        return Ok(main_cache_dir);
    }
    for shard in volume_stores {
        if requested == shard.store.as_path() {
            return Ok(shard.store.as_path());
        }
    }
    Err("remote-check shard_dir is not a configured volume store")
}

fn remote_check_entry_dir(cache_dir: &Path, key: &str) -> PathBuf {
    cache_dir.join("store").join(key)
}

fn remote_check_blobs_dir(cache_dir: &Path) -> PathBuf {
    cache_dir.join("store").join("blobs")
}

fn remote_check_uses_main_store(cache_dir: &Path, main_cache_dir: &Path) -> bool {
    cache_dir == main_cache_dir
}

/// `Some` only when the wrapper opened a volume shard rather than the main
/// store. Older daemons ignore the field.
pub(crate) fn remote_check_shard_dir_arg(
    main_cache_dir: &Path,
    store_cache_dir: &Path,
) -> Option<String> {
    if remote_check_uses_main_store(store_cache_dir, main_cache_dir) {
        None
    } else {
        Some(store_cache_dir.to_string_lossy().into_owned())
    }
}

/// The event window this request asks for: `event_secs` from a current
/// client, else `event_hours` from an older one, else the 24h default.
fn stats_window(request: &StatsRequest) -> crate::since::SinceWindow {
    use crate::since::SinceWindow;
    match (request.event_secs, request.event_hours) {
        (Some(secs), _) => SinceWindow::from_secs(secs),
        (None, Some(hours)) => SinceWindow::from_hours(hours).unwrap_or(SinceWindow::DEFAULT),
        (None, None) => SinceWindow::DEFAULT,
    }
}

fn prefetch_from_plan(plan: PrefetchPlan) -> PrefetchRequest {
    let mut candidate_sources = HashMap::new();
    let keys = plan
        .candidates
        .into_iter()
        // The planner is an untrusted boundary (a distinct endpoint
        // from S3). cache_key/crate_name flow into local path joins and
        // S3 object keys, so drop any candidate that isn't a well-formed
        // key + safe crate name before it can become a traversal /
        // prefix-escape primitive. Reject, don't sanitize.
        .filter_map(|candidate| {
            if !crate::cache_key::is_valid_cache_key(&candidate.cache_key)
                || !crate::cache_key::is_valid_crate_name(&candidate.crate_name)
            {
                tracing::warn!(
                    cache_key = key_prefix(&candidate.cache_key),
                    cache_key_len = candidate.cache_key.len(),
                    "prefetch: dropping planner candidate with invalid cache_key/crate_name"
                );
                return None;
            }
            candidate_sources
                .entry(candidate.cache_key.clone())
                .or_insert(candidate.source);
            Some((candidate.cache_key, candidate.crate_name))
        })
        .collect();
    PrefetchRequest {
        warm_all: false,
        origin: None,
        candidate_sources,
        keys,
    }
}

#[derive(Debug, Clone)]
struct PackPrefetchContext {
    manifest_key: String,
    namespace: String,
    shard_hashes: Vec<String>,
    selector: String,
}

impl PackPrefetchContext {
    fn from_deps(manifest_key: String, namespace: &str, deps: &[(String, String)]) -> Result<Self> {
        if deps.is_empty() {
            anyhow::bail!("packed-prefetch requires Cargo.lock dependencies");
        }
        let mut shard_hashes = crate::shards::compute_shards(deps)
            .shards
            .into_iter()
            .map(|(hash, _)| hash)
            .collect::<Vec<_>>();
        shard_hashes.sort();
        let selector = crate::remote_pack::selector_hash(
            &manifest_key,
            namespace,
            &shard_hashes,
            crate::cache_key::CACHE_KEY_VERSION,
        )?;
        Ok(Self {
            manifest_key,
            namespace: namespace.to_string(),
            shard_hashes,
            selector,
        })
    }

    fn from_intent(intent: &kache_core::BuildIntent) -> Option<Self> {
        let namespace = intent.namespace.as_deref()?;
        let manifest_key = crate::identity::manifest_lookup_keys(intent.identity_key.as_deref())
            .into_iter()
            .next()
            .unwrap_or_else(crate::identity::host_target_triple);
        Self::from_deps(manifest_key, namespace, &intent.cargo_lock_deps).ok()
    }
}

/// Snapshot the reportable view of `config` plus the exact path/content
/// provenance parsed by [`Config::load_with_provenance`]. The watcher uses
/// the same fingerprint as its baseline, so an edit between load and
/// watcher startup is detected on the first poll.
fn effective_config(
    config: &Config,
    provenance: &crate::config::ConfigFileProvenance,
) -> EffectiveConfig {
    EffectiveConfig {
        process: Some(crate::platform::process_context()),
        max_size: config.max_size,
        cache_dir: config.cache_dir.display().to_string(),
        runtime_dir: config.runtime_dir.display().to_string(),
        config_path: provenance.path.display().to_string(),
        config_fingerprint: Some(provenance.fingerprint.clone()),
        prefetch_enabled: config.prefetch_enabled,
        remote_key_listing: config.remote_key_listing,
        remote_description: config.remote.as_ref().map(|remote| remote.describe()),
        local_only: config.local_only,
        remote_readonly: Some(config.remote_readonly),
        remote_error: config.remote_error.clone(),
        remote_key_cache_refresh_secs: config.remote_key_cache_refresh_secs,
        socket_path: config.socket_path().display().to_string(),
        started_at_ms: unix_time_ms(),
        auto_recover_min_free_bytes: Some(config.auto_recover_min_free_bytes),
        restore_max_size: Some(config.restore_max_size),
        auto_recover_targets: Some(config.auto_recover_targets),
    }
}

fn gc_policy_outcome(stats: &crate::store::GcStats) -> GcPolicyOutcome {
    GcPolicyOutcome {
        entries_evicted: stats.entries_evicted,
        bytes_freed: stats.bytes_freed,
        disk_bytes_reclaimed: stats.disk_bytes_reclaimed,
        entries_pinned: stats.entries_pinned,
        entries_unreclaimable: stats.entries_unreclaimable,
        entries_failed: stats.entries_failed,
        entries_locked: stats.entries_locked,
        evict_write_ms: stats.evict_write_ms,
        bytes_held: stats.bytes_held,
    }
}

// ── Transfer tracking ────────────────────────────────────────────

/// Ms since the Unix epoch (0 on a pre-epoch clock).
fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

const MAX_PREFETCH_RECEIPT_BYTES: usize = 2 * 1024 * 1024;
const MAX_PREFETCH_RECEIPT_ENTRIES: usize = 4096;

#[derive(Default)]
struct PrefetchReceiptQueue {
    events: Vec<TransferEvent>,
    active_receipts: usize,
    retained_bytes: usize,
    entries: usize,
    overflowed: bool,
    writing: bool,
}

impl PrefetchReceiptQueue {
    fn push(&mut self, event: TransferEvent) {
        fn origin_bytes(origin: &PrefetchOrigin) -> usize {
            origin.session_id.capacity() + origin.plan_id.capacity() + origin.source.capacity()
        }
        let mut bytes = std::mem::size_of::<TransferEvent>()
            + event.crate_name.capacity()
            + event.format.capacity()
            + event.cache_key.capacity()
            + event.object_key.capacity()
            + event.outcome.capacity()
            + event.prefetch.as_ref().map_or(0, origin_bytes);
        let mut entries = 0;
        if let Some(accounting) = &event.accounting {
            entries = accounting.entries.len();
            bytes += accounting.entries.capacity() * std::mem::size_of::<PackedEntryTransfer>();
            for entry in &accounting.entries {
                bytes += entry.cache_key.capacity()
                    + entry.crate_name.capacity()
                    + entry.outcome.capacity()
                    + origin_bytes(&entry.prefetch);
            }
        }
        if bytes > MAX_PREFETCH_RECEIPT_BYTES.saturating_sub(self.retained_bytes)
            || entries > MAX_PREFETCH_RECEIPT_ENTRIES.saturating_sub(self.entries)
        {
            self.overflowed = true;
            return;
        }
        self.retained_bytes += bytes;
        self.entries += entries;
        self.events.push(event);
    }

    fn drain(&mut self) -> Vec<TransferEvent> {
        self.retained_bytes = 0;
        self.entries = 0;
        std::mem::take(&mut self.events)
    }
}

/// A panic must release writer admission and make missing coverage visible.
struct PrefetchReceiptWriter {
    queue: Arc<Mutex<PrefetchReceiptQueue>>,
    failed: Arc<AtomicBool>,
    armed: bool,
}

impl Drop for PrefetchReceiptWriter {
    fn drop(&mut self) {
        if self.armed {
            self.failed.store(true, Ordering::Release);
            self.queue.lock().unwrap_or_else(|p| p.into_inner()).writing = false;
        }
    }
}

/// A receipt remains owned across decode/import awaits. Cancellation only
/// queues it in memory; log I/O runs separately on the blocking pool.
struct PrefetchReceipt {
    event: TransferEvent,
    started: Instant,
    queue: Arc<Mutex<PrefetchReceiptQueue>>,
}

impl PrefetchReceipt {
    fn new(
        queue: Arc<Mutex<PrefetchReceiptQueue>>,
        origin: PrefetchOrigin,
        object_key: &str,
        format: &str,
        operation: PrefetchOperation,
    ) -> Self {
        let receipt = Self {
            event: TransferEvent {
                schema: kache_protocol::TRANSFER_SCHEMA,
                prefetch: Some(origin),
                object_key: object_key.to_owned(),
                crate_name: format.to_owned(),
                format: format.to_owned(),
                outcome: "cancelled".to_owned(),
                started_at_unix_ms: unix_time_ms(),
                accounting: Some(PrefetchAccounting {
                    operation,
                    requests_complete: true,
                    bytes_complete: operation == PrefetchOperation::Get,
                    ..Default::default()
                }),
                ..Default::default()
            },
            started: Instant::now(),
            queue,
        };
        receipt
            .queue
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .active_receipts += 1;
        receipt
    }

    fn accounting(&mut self) -> &mut PrefetchAccounting {
        self.event.accounting.as_mut().expect("receipt accounting")
    }

    fn received(&mut self, object: &crate::remote_backend::GetObject) {
        self.event.compressed_bytes = object.body.len() as u64;
        self.event.request_ms = object.request_ms;
        self.event.body_ms = object.body_ms;
        self.accounting().bytes_complete = true;
    }

    fn finish(&mut self, outcome: &str) {
        self.event.outcome = outcome.to_owned();
        self.event.ok = outcome == "completed";
        self.event.finished_at_unix_ms = unix_time_ms();
        self.event.elapsed_ms = self.started.elapsed().as_millis() as u64;
    }
}

fn finish_open_prefetch_receipt(receipt: &mut PrefetchReceipt, ok: bool) {
    if receipt.event.finished_at_unix_ms == 0 {
        receipt.finish(if ok { "completed" } else { "error" });
    }
}

impl Drop for PrefetchReceipt {
    fn drop(&mut self) {
        if self.event.finished_at_unix_ms == 0 {
            self.event.finished_at_unix_ms = unix_time_ms();
            self.event.elapsed_ms = self.started.elapsed().as_millis() as u64;
        }
        self.event.timestamp = self.event.finished_at_unix_ms / 1_000;
        let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        queue.active_receipts -= 1;
        queue.push(std::mem::take(&mut self.event));
    }
}

struct PrefetchBackendObserver<'a> {
    receipt: &'a mut PrefetchReceipt,
    stats: &'a PrefetchStats,
    transfers: &'a TransferCounters,
    network_started: Option<Instant>,
}

impl crate::remote_layout::DownloadObserver for PrefetchBackendObserver<'_> {
    fn started(&mut self, object_key: &str) {
        self.receipt.event.object_key = object_key.to_owned();
        self.receipt.event.request_count = 1;
        self.receipt.accounting().bytes_complete = false;
        self.stats.v3_requests_total.fetch_add(1, Ordering::Relaxed);
    }

    fn received(&mut self, transfer: Option<&crate::remote_backend::GetTransfer>) {
        self.receipt.accounting().bytes_complete = true;
        if let Some(transfer) = transfer {
            self.receipt.event.compressed_bytes = transfer.bytes;
            self.receipt.event.request_ms = transfer.request_ms;
            self.receipt.event.body_ms = transfer.body_ms;
            self.receipt.event.network_ms = transfer.request_ms + transfer.body_ms;
            self.stats
                .v3_bytes_downloaded
                .fetch_add(transfer.bytes, Ordering::Relaxed);
            self.stats
                .bytes_downloaded
                .fetch_add(transfer.bytes, Ordering::Relaxed);
            self.transfers
                .bytes_downloaded
                .fetch_add(transfer.bytes, Ordering::Relaxed);
        }
    }
}

impl crate::remote_layout::ListObserver for PrefetchBackendObserver<'_> {
    fn started(&mut self, prefix: &str) {
        self.network_started = Some(Instant::now());
        self.receipt.event.object_key = prefix.to_owned();
        self.receipt.event.request_count += 1;
        self.receipt.accounting().list_result_count = None;
        self.stats
            .list_requests_total
            .fetch_add(1, Ordering::Relaxed);
    }

    fn completed(&mut self, result_count: usize) {
        self.receipt.accounting().list_result_count = Some(result_count as u64);
        self.receipt.event.network_ms = self
            .network_started
            .expect("LIST start precedes completion")
            .elapsed()
            .as_millis() as u64;
        self.receipt.finish("completed");
    }
}

fn charge_packed_import(event: &mut TransferEvent, original_bytes: u64, extract_ms: u64) {
    event.original_bytes += original_bytes;
    event.extract_ms += extract_ms;
}

struct PackedAttribution<'a> {
    origin: &'a PrefetchOrigin,
    ranks: &'a HashMap<String, u64>,
    sources: &'a HashMap<String, kache_core::CandidateSource>,
}

impl PackedAttribution<'_> {
    fn for_key(&self, key: &str) -> PrefetchOrigin {
        PrefetchOrigin {
            candidate_rank: self.ranks.get(key).copied(),
            candidate_source: self.sources.get(key).copied().unwrap_or_default(),
            ..self.origin.clone()
        }
    }
}

pub(crate) struct TransferCounters {
    pub uploads_completed: std::sync::atomic::AtomicU64,
    pub uploads_failed: std::sync::atomic::AtomicU64,
    pub uploads_skipped: std::sync::atomic::AtomicU64,
    /// Upload attempts deferred without touching S3 because the remote write
    /// breaker was degraded (kunobi-ninja/kache#327). Durable intents remain queued.
    pub uploads_suppressed: std::sync::atomic::AtomicU64,
    pub downloads_completed: std::sync::atomic::AtomicU64,
    pub downloads_failed: std::sync::atomic::AtomicU64,
    /// Restores answered "miss" without touching S3 because the remote
    /// breaker was degraded (kunobi-ninja/kache#327).
    pub downloads_suppressed: std::sync::atomic::AtomicU64,
    /// RemoteCheck requests that actually reached the remote (HEAD probes and
    /// GETs; one transport attempt per admitted operation). The denominator for judging the negative cache
    /// (kunobi-ninja/kache#564).
    pub remote_check_roundtrips: std::sync::atomic::AtomicU64,
    pub bytes_uploaded: std::sync::atomic::AtomicU64,
    pub bytes_downloaded: std::sync::atomic::AtomicU64,
}

impl TransferCounters {
    fn new() -> Self {
        Self {
            uploads_completed: 0.into(),
            uploads_failed: 0.into(),
            uploads_skipped: 0.into(),
            uploads_suppressed: 0.into(),
            downloads_completed: 0.into(),
            downloads_failed: 0.into(),
            downloads_suppressed: 0.into(),
            remote_check_roundtrips: 0.into(),
            bytes_uploaded: 0.into(),
            bytes_downloaded: 0.into(),
        }
    }
}

/// Max concurrent speculative prefetch downloads for an S3 permit pool of
/// `s3_concurrency` (#485 Phase 0): total minus a reserve of 1/4 of the pool
/// (at least 1, at most 4), never below 1. Because every prefetch task holds
/// at most one permit and at most this many run at once, at least `reserve`
/// permits stay available to interactive RemoteCheck and uploads — prefetch
/// can slow them but never starve them. A 1-permit pool degrades to no
/// reservation rather than disabling prefetch.
fn prefetch_concurrency_cap(s3_concurrency: u32) -> usize {
    let total = s3_concurrency.max(1) as usize;
    let reserve = (total / 4).clamp(1, 4).min(total.saturating_sub(1));
    (total - reserve).max(1)
}

/// Daemon-lifetime prefetch/planning observability counters (#485 Phase 0).
///
/// Telemetry only — nothing here feeds a decision. Adaptive cancellation is
/// driven by the per-plan [`ActivePlan`] counters (#581); these exist so
/// `kache stats` can show planner source, plan size, downloaded-vs-used
/// prefetch volume, cancellation, dedup join-waits, and LIST cost — the
/// numbers the prefetch-coordination work is judged against.
pub(crate) struct PrefetchStats {
    /// Downloads completed by the speculative prefetch pipeline (a subset of
    /// `TransferCounters::downloads_completed`, which also counts on-demand).
    pub downloads_completed: std::sync::atomic::AtomicU64,
    /// Compressed bytes downloaded by prefetch (subset of `bytes_downloaded`).
    pub bytes_downloaded: std::sync::atomic::AtomicU64,
    /// Distinct prefetched keys later requested by a wrapper THROUGH the
    /// daemon (RemoteCheck). A LOWER BOUND on real usage: a completed
    /// prefetch is normally consumed via the wrapper's local store path,
    /// which never reaches the daemon (cross-family review, #485). Full
    /// per-build attribution lives in the events log (`kache report`,
    /// PrefetchHit); this counter mainly captures joins on in-flight
    /// prefetch downloads.
    pub keys_used: std::sync::atomic::AtomicU64,
    /// Known candidates dropped before GET by adaptive cancellation or shutdown.
    pub keys_cancelled: std::sync::atomic::AtomicU64,
    /// Keys dropped un-downloaded because a plan budget was exhausted (#616).
    pub keys_over_budget: std::sync::atomic::AtomicU64,
    /// BuildStarted sessions planned by the advisory service vs locally.
    pub plans_advisory: std::sync::atomic::AtomicU64,
    pub plans_fallback: std::sync::atomic::AtomicU64,
    /// Candidate count of the most recent plan (either source).
    pub last_plan_candidates: std::sync::atomic::AtomicU64,
    /// RemoteCheck handlers that waited on another task's in-flight download
    /// of the same key (the dedup join-wait), and their cumulative wait.
    pub dedup_join_waits: std::sync::atomic::AtomicU64,
    pub dedup_join_wait_ms: std::sync::atomic::AtomicU64,
    /// Most recent key-cache LIST refresh: wall time and key count.
    pub last_list_duration_ms: std::sync::atomic::AtomicU64,
    pub last_list_key_count: std::sync::atomic::AtomicU64,
    /// Cumulative key-cache LIST telemetry (#583 P0.5). The "last" gauges
    /// above show current behavior; deciding whether LIST replacement (plan
    /// P3) is worth building needs totals — count, failures, total wall time,
    /// total keys returned — and per-session deltas of these.
    pub list_requests_total: std::sync::atomic::AtomicU64,
    pub list_failures_total: std::sync::atomic::AtomicU64,
    pub list_duration_ms_total: std::sync::atomic::AtomicU64,
    pub list_keys_total: std::sync::atomic::AtomicU64,
    pub pack_requests_total: std::sync::atomic::AtomicU64,
    pub pack_bytes_downloaded: std::sync::atomic::AtomicU64,
    pub v3_requests_total: std::sync::atomic::AtomicU64,
    pub v3_bytes_downloaded: std::sync::atomic::AtomicU64,
    pub pack_validation_failures: std::sync::atomic::AtomicU64,
    pub pack_fallback_entries: std::sync::atomic::AtomicU64,
    pub last_plan_wall_ms: std::sync::atomic::AtomicU64,
    pub plan_wall_ms_total: std::sync::atomic::AtomicU64,
}

impl PrefetchStats {
    fn new() -> Self {
        Self {
            downloads_completed: 0.into(),
            bytes_downloaded: 0.into(),
            keys_used: 0.into(),
            keys_cancelled: 0.into(),
            keys_over_budget: 0.into(),
            plans_advisory: 0.into(),
            plans_fallback: 0.into(),
            last_plan_candidates: 0.into(),
            dedup_join_waits: 0.into(),
            dedup_join_wait_ms: 0.into(),
            last_list_duration_ms: 0.into(),
            last_list_key_count: 0.into(),
            list_requests_total: 0.into(),
            list_failures_total: 0.into(),
            list_duration_ms_total: 0.into(),
            list_keys_total: 0.into(),
            pack_requests_total: 0.into(),
            pack_bytes_downloaded: 0.into(),
            v3_requests_total: 0.into(),
            v3_bytes_downloaded: 0.into(),
            pack_validation_failures: 0.into(),
            pack_fallback_entries: 0.into(),
            last_plan_wall_ms: 0.into(),
            plan_wall_ms_total: 0.into(),
        }
    }
}

const RECENT_TRANSFERS_CAP: usize = 50;

const PREFETCH_CANCELLATION_CAP: usize = 128;

#[derive(Default)]
struct PrefetchCancellations {
    origins: Vec<PrefetchOrigin>,
    overflowed: bool,
}

// Drop never performs file I/O. Shutdown consumes these bounded records only
// after every owned task has exited, before writing the final summary.
struct PrefetchTaskGuard {
    origin: Option<PrefetchOrigin>,
    cancellations: Arc<Mutex<PrefetchCancellations>>,
}

impl PrefetchTaskGuard {
    fn complete(mut self) {
        self.origin = None;
    }
}

impl Drop for PrefetchTaskGuard {
    fn drop(&mut self) {
        if let Some(origin) = self.origin.take() {
            let mut queue = self.cancellations.lock().unwrap_or_else(|p| p.into_inner());
            if queue.origins.len() == PREFETCH_CANCELLATION_CAP {
                queue.overflowed = true;
            } else {
                queue.origins.push(origin);
            }
        }
    }
}

// ── Active prefetch plan (per-session attribution, #583 P0.5) ───────────────

/// Per-plan prefetch bookkeeping. One plan is active at a time (the daemon
/// serves one build session per cache dir); a new BuildStarted supersedes and
/// finalizes the previous plan, and an inactivity sweep finalizes an
/// abandoned one. Fixes #581: the adaptive-cancel counters live HERE, reset
/// per plan, instead of daemon-lifetime atomics whose ratio was 100% by
/// construction.
///
/// KNOWN LIMITS (P0.5 scope, accepted in cross-family review): concurrent
/// builds from different roots share this single slot — their demands are
/// coalesced because RemoteCheck carries no session id yet (a P2a feedback
/// concern); and a superseded plan's still-in-flight downloads record into
/// the superseding plan (brief window, inflates its potential-hit upper
/// bound, i.e. errs toward NOT cancelling — the safe direction).
#[derive(Debug)]
pub(crate) struct ActivePlan {
    pub session_id: String,
    pub plan_id: String,
    /// `none` while only tracking a session, then `advisory` or `fallback`.
    pub plan_source: &'static str,
    pub candidates: HashSet<String>,
    /// Identity-manifest eligibility, including entries skipped as cheap.
    /// Retained when the planner replaces its candidates in this session.
    manifest_candidates: HashSet<String>,
    /// Distinct keys demanded via RemoteCheck while this plan was active —
    /// candidate or not. The denominator of the adaptive-cancel ratio.
    pub demanded: HashSet<String>,
    /// Demanded ∩ candidates: the numerator.
    pub demanded_candidates: HashSet<String>,
    /// Prefetch downloads completed under this plan: key → compressed bytes.
    pub downloaded: HashMap<String, u64>,
    /// Demanded ∩ downloaded — daemon-visible use (lower bound; a completed
    /// prefetch consumed via the wrapper's local store path never gets here).
    pub used: HashSet<String>,
    pub cancelled: bool,
    pub started_at_ms: u64,
    pub last_activity_ms: u64,
    /// Cumulative LIST counters at install time, for per-session deltas.
    pub list_requests_at_install: u64,
    pub list_duration_ms_at_install: u64,
    /// Rank-0 identity key for this session, if the wrapper sent one.
    pub identity_key: Option<String>,
}

impl ActivePlan {
    fn new(
        session_id: String,
        plan_id: String,
        plan_source: &'static str,
        candidates: HashSet<String>,
        list_requests_at_install: u64,
        list_duration_ms_at_install: u64,
    ) -> Self {
        let now = unix_time_ms();
        Self {
            session_id,
            plan_id,
            plan_source,
            candidates,
            manifest_candidates: HashSet::new(),
            demanded: HashSet::new(),
            demanded_candidates: HashSet::new(),
            downloaded: HashMap::new(),
            used: HashSet::new(),
            cancelled: false,
            started_at_ms: now,
            last_activity_ms: now,
            list_requests_at_install,
            list_duration_ms_at_install,
            identity_key: None,
        }
    }

    /// Record a demanded key; returns true when adaptive cancellation should
    /// fire NOW (single false→true transition of the latch).
    fn record_demand(&mut self, key: &str) -> bool {
        self.last_activity_ms = unix_time_ms();
        if self.demanded.insert(key.to_string()) {
            if self.candidates.contains(key) {
                self.demanded_candidates.insert(key.to_string());
            }
            if self.downloaded.contains_key(key) {
                self.used.insert(key.to_string());
            }
        }
        // `none` is the placeholder installed before candidates exist. Keep the
        // demand, but do not treat that empty plan as a reason to cancel.
        if self.cancelled || self.plan_source == "none" {
            return false;
        }
        if self.should_cancel() {
            self.cancelled = true;
            return true;
        }
        false
    }

    fn should_cancel(&self) -> bool {
        let downloaded_not_demanded = self
            .downloaded
            .keys()
            .filter(|k| !self.demanded.contains(*k))
            .count() as u64;
        should_cancel_prefetch(
            self.demanded.len() as u64,
            self.demanded_candidates.len() as u64,
            downloaded_not_demanded,
        )
    }

    fn record_download(&mut self, key: &str, compressed_bytes: u64) {
        self.last_activity_ms = unix_time_ms();
        self.downloaded.insert(key.to_string(), compressed_bytes);
        if self.demanded.contains(key) {
            self.used.insert(key.to_string());
        }
    }

    fn record_download_from(&mut self, origin: &PrefetchOrigin, key: &str, compressed_bytes: u64) {
        if self.session_id == origin.session_id
            && self.plan_id == origin.plan_id
            && self.plan_source == origin.source
        {
            self.record_download(key, compressed_bytes);
        }
    }

    fn used_bytes(&self) -> u64 {
        self.used
            .iter()
            .filter_map(|k| self.downloaded.get(k))
            .sum()
    }
}

struct ManifestPrefetchCandidates {
    manifest_key: String,
    keys: HashSet<String>,
    explicitly_selected: bool,
}

impl ManifestPrefetchCandidates {
    fn matches(&self, plan: &ActivePlan) -> bool {
        self.explicitly_selected
            || self.manifest_key == crate::identity::host_target_triple()
            || plan.identity_key.as_deref() == Some(self.manifest_key.as_str())
    }
}

/// Should adaptive prefetch cancellation fire? (#581)
///
/// `demanded` = distinct keys the build has asked for while the plan is
/// active (candidate or not); `demanded_candidates` = the subset that were
/// plan candidates; `downloaded_not_demanded` = completed prefetch downloads
/// the daemon has NOT seen demanded — these may already have been consumed
/// through the wrapper's local store path without reaching the daemon, so
/// they count as potential hits (conservative upper bound, cross-family
/// review). Cancel only when even the upper-bound hit rate is below 30%
/// after 10+ distinct demands: wasting a plan is cheaper than cancelling a
/// good one on biased evidence.
/// How many of `offered` candidates a key budget of `max_keys` drops
/// (kunobi-ninja/kache#616). `0` disables the budget.
pub(crate) fn prefetch_key_budget_overflow(offered: usize, max_keys: u64) -> usize {
    if max_keys == 0 {
        return 0;
    }
    offered.saturating_sub(max_keys as usize)
}

/// Has this plan spent its byte budget? `0` disables the budget.
///
/// Compared with `>=` so a budget already met stops the next download rather
/// than allowing one more. The budget is soft either way: it gates what may
/// still START, and whatever is in flight is left to finish.
pub(crate) fn prefetch_byte_budget_exhausted(max_bytes: u64, spent: u64) -> bool {
    max_bytes > 0 && spent >= max_bytes
}

pub(crate) fn should_cancel_prefetch(
    demanded: u64,
    demanded_candidates: u64,
    downloaded_not_demanded: u64,
) -> bool {
    if demanded < 10 {
        return false;
    }
    let upper_bound_hits = demanded_candidates + downloaded_not_demanded;
    (upper_bound_hits as f64 / demanded as f64) < 0.3
}

// ── S3 Key Cache ─────────────────────────────────────────────────

/// The forward key set and its reverse crate→keys index, held together so they
/// are always swapped/mutated as one unit (kunobi-ninja/kache#213).
#[derive(Default)]
struct S3Index {
    /// Every cache key present in the S3 listing.
    keys: HashSet<String>,
    /// Reverse index: crate_name → [cache_key, ...].
    /// Built from the S3 listing so the daemon can resolve crate names to cache
    /// keys without needing the local SQLite store (critical for cold CI runners).
    by_crate: HashMap<String, Vec<String>>,
}

pub(crate) struct S3KeyCache {
    /// Forward set + reverse index under ONE lock. They were previously two
    /// independent `RwLock`s that `populate` swapped in two steps, so a
    /// concurrent `insert` landing between the swaps could be lost or leave the
    /// two views inconsistent. A single-lock swap of both maps closes that
    /// window (kunobi-ninja/kache#213). `None` until the first populate.
    index: RwLock<Option<S3Index>>,
    populated: AtomicBool,
    last_populated: RwLock<Option<Instant>>,
    /// Incremented for every point insert/remove. A LIST captures this before
    /// I/O and may swap its snapshot only if no newer point knowledge landed
    /// meanwhile; otherwise the stale listing is discarded rather than
    /// erasing a successful upload or resurrecting a stale positive.
    revision: AtomicU64,
}

impl S3KeyCache {
    fn new() -> Self {
        Self {
            index: RwLock::new(None),
            populated: AtomicBool::new(false),
            last_populated: RwLock::new(None),
            revision: AtomicU64::new(0),
        }
    }

    /// How long since the cache was last populated. Returns `None` if never populated.
    pub async fn age(&self) -> Option<Duration> {
        let guard = self.last_populated.read().await;
        guard.map(|t| t.elapsed())
    }

    /// Check if a key exists. Returns `None` if cache is not yet populated.
    pub async fn check(&self, key: &str) -> Option<bool> {
        if !self.populated.load(Ordering::Acquire) {
            return None;
        }
        let guard = self.index.read().await;
        guard.as_ref().map(|i| i.keys.contains(key))
    }

    /// Look up cache keys for a crate name from the S3 listing.
    /// Returns empty vec if the cache is not yet populated.
    pub async fn keys_for_crate(&self, crate_name: &str) -> Vec<String> {
        if !self.populated.load(Ordering::Acquire) {
            return vec![];
        }
        let guard = self.index.read().await;
        guard
            .as_ref()
            .and_then(|i| i.by_crate.get(crate_name))
            .cloned()
            .unwrap_or_default()
    }

    /// Replace the entire key set (called after list_keys).
    /// Accepts the full cache_key → crate_name mapping from S3 and builds
    /// both a forward set (for `check`) and a reverse index (for `keys_for_crate`).
    ///
    /// The forward set and reverse index are swapped together under a single
    /// write lock, so a concurrent [`insert`](Self::insert) is ordered strictly
    /// before or after this refresh — never interleaved between two separate
    /// swaps (kunobi-ninja/kache#213).
    fn refresh_revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub async fn populate(&self, keys: HashMap<String, String>) {
        let revision = self.refresh_revision();
        let _ = self.populate_if_unchanged(keys, revision).await;
    }

    /// Swap a LIST snapshot only if no point update completed since the LIST
    /// began. Returning false is conservative: existing knowledge stays live
    /// and the periodic refresher will try again.
    pub async fn populate_if_unchanged(
        &self,
        keys: HashMap<String, String>,
        start_revision: u64,
    ) -> bool {
        let mut by_crate: HashMap<String, Vec<String>> = HashMap::new();
        for (cache_key, crate_name) in &keys {
            by_crate
                .entry(crate_name.clone())
                .or_default()
                .push(cache_key.clone());
        }
        let new_index = S3Index {
            keys: keys.into_keys().collect(),
            by_crate,
        };

        let mut guard = self.index.write().await;
        if self.revision.load(Ordering::Acquire) != start_revision {
            tracing::debug!(
                "discarding stale key-cache LIST snapshot after a concurrent point update"
            );
            return false;
        }
        *guard = Some(new_index);
        drop(guard);

        self.populated.store(true, Ordering::Release);
        let mut ts = self.last_populated.write().await;
        *ts = Some(Instant::now());
        true
    }

    /// Insert a single key (called after successful upload).
    ///
    /// Updates the forward set and reverse index under one lock so the two views
    /// stay consistent with each other (kunobi-ninja/kache#213).
    pub async fn insert(&self, key: String, crate_name: Option<&str>) {
        let mut guard = self.index.write().await;
        if let Some(index) = guard.as_mut() {
            index.keys.insert(key.clone());
            if let Some(name) = crate_name {
                index
                    .by_crate
                    .entry(name.to_string())
                    .or_default()
                    .push(key);
            }
        }
        self.revision.fetch_add(1, Ordering::AcqRel);
    }

    /// Remove a key whose positive turned out stale (a GET returned 404, so
    /// the object is gone from the remote). Forward set and reverse index are
    /// updated under one lock, mirroring [`Self::insert`] (#485 Phase 0).
    pub async fn remove(&self, key: &str) {
        let mut guard = self.index.write().await;
        if let Some(index) = guard.as_mut() {
            index.keys.remove(key);
            for keys in index.by_crate.values_mut() {
                keys.retain(|k| k != key);
            }
        }
        self.revision.fetch_add(1, Ordering::AcqRel);
    }
}

// ── Daemon (the "lib" — all business logic, no I/O) ─────────────

pub(crate) struct Daemon {
    config: Config,
    store: OnceLock<Arc<Mutex<Store>>>,
    /// Stores opened for `[cache.volumes]` shards. Main stays in `store`.
    shard_stores: Mutex<HashMap<PathBuf, Arc<Mutex<Store>>>>,
    remote_backend: tokio::sync::OnceCell<Arc<dyn crate::remote_backend::RemoteBackend>>,
    v3_remote: tokio::sync::OnceCell<Arc<crate::cache_remote::V3Remote>>,
    key_cache: Arc<S3KeyCache>,
    /// Degradation breaker consulted (and fed) by every remote op: HEAD
    /// probes, restores, uploads, and key-cache LISTs (kunobi-ninja/kache#327).
    remote_breaker: Arc<RemoteBreaker>,
    /// Definitive remote misses remembered for a short TTL so parallel
    /// wrappers don't stampede S3 for the same absent key
    /// (kunobi-ninja/kache#564).
    negative_keys: NegativeKeyCache,
    /// Complete demand-check singleflight, claimed before any negative-cache,
    /// key-cache or HEAD work. This closes the first-miss stampede rather than
    /// deduplicating only the later GET/extraction phase.
    remote_checks: KeyedSingleflight<Response>,
    s3_semaphore: Arc<tokio::sync::Semaphore>,
    upload_tx: Mutex<Option<tokio::sync::mpsc::UnboundedSender<UploadJob>>>,
    upload_queue_closed: AtomicBool,
    /// Keys currently queued or in-flight for upload (dedup guard).
    pending_uploads: Arc<RwLock<HashSet<String>>>,
    /// Finished cc compiles handed off by wrappers, waiting to be stored.
    publish_queue: crate::daemon_publish::PublishQueue,
    /// Keys with an in-flight download, each mapped to the per-key [`Notify`]
    /// that wakes waiters when the leader's [`DownloadingGuard`] drops.
    /// Claiming is an atomic insert-if-absent (see [`claim_download`]).
    downloading: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    /// Signals when manifest prefetch completes (or is skipped).
    /// `handle_remote_check` waits on this to avoid racing the batch prefetch.
    warming_tx: tokio::sync::watch::Sender<bool>,
    /// Keys downloaded during manifest/shard prefetch. Used to distinguish
    /// PrefetchHit from LocalHit in wrapper event logging.
    prefetched_keys: Arc<RwLock<HashSet<String>>>,
    /// Signals remaining prefetch downloads to stop when hit rate is too low.
    /// Reset to `false` on every plan install; the per-plan counters that
    /// drive it live in [`ActivePlan`] (#581).
    prefetch_cancel: tokio::sync::watch::Sender<bool>,
    prefetch_stopping: AtomicBool,
    /// Set when the remote refused to list: packed-prefetch catalog discovery
    /// stops listing too.
    listing_refused: AtomicBool,
    /// Own both coordinators and their independently scheduled download tasks.
    prefetch_tasks: Mutex<tokio::task::JoinSet<()>>,
    /// Blocking imports outlive a cancelled async caller, including its claims.
    import_tasks: Arc<ImportTasks>,
    prefetch_cancellations: Arc<Mutex<PrefetchCancellations>>,
    prefetch_receipts: Arc<Mutex<PrefetchReceiptQueue>>,
    prefetch_receipt_writers: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    prefetch_receipt_failed: Arc<AtomicBool>,
    /// Phase-0 observability counters (#485). Telemetry only.
    prefetch_stats: PrefetchStats,
    /// DAEMON-WIDE cap on concurrent speculative prefetch downloads, sized by
    /// [`prefetch_concurrency_cap`]. Each prefetch task holds one gate permit
    /// for its whole S3-permit tenure, so across ALL coordinators (startup
    /// manifest/shard prefetch overlapping a BuildStarted plan) prefetch can
    /// never occupy more than `cap` of the `s3_concurrency` pool — the reserve
    /// stays available to interactive RemoteCheck. Gate is always acquired
    /// BEFORE the S3 permit and only by prefetch tasks, so no lock-order cycle
    /// with interactive paths exists (cross-family review finding, #485).
    prefetch_gate: Arc<tokio::sync::Semaphore>,
    /// Prefetched keys that a wrapper later requested — the distinct-"used"
    /// side of `PrefetchStats::keys_used`. Separate from `prefetched_keys`
    /// (which must keep every key for PrefetchHit labeling) so counting a use
    /// doesn't disturb labels. Bounded alongside `prefetched_keys`.
    prefetch_used_keys: Arc<RwLock<HashSet<String>>>,
    /// The active per-session prefetch plan (#583 P0.5). Std mutex: every
    /// critical section is a short map/set operation, never held across await.
    active_plan: Arc<std::sync::Mutex<Option<ActivePlan>>>,
    /// Startup metadata can arrive before BuildStarted. One manifest waits
    /// here until its matching session claims it; it never spans sessions.
    pending_manifest_candidates: Mutex<Option<ManifestPrefetchCandidates>>,
    /// In-flight miss compiles keyed by child PID (kunobi-ninja/kache#131).
    /// Upserted by CompileStarted, removed by CompileFinished, and pruned by
    /// liveness/age on both read (stats) and write (register) paths — a
    /// crashed wrapper must not leave a ghost entry forever.
    in_flight_compiles: std::sync::Mutex<HashMap<u32, InFlightCompile>>,
    version: String,
    /// What this daemon actually loaded, reported in every stats response so
    /// daemon-backed CLI reads can render the daemon's view and name a
    /// CLI/daemon config divergence (kunobi-ninja/kache#689).
    effective_config: EffectiveConfig,
    transfer_counters: TransferCounters,
    recent_transfers: std::sync::Mutex<std::collections::VecDeque<TransferEvent>>,
    file_hash_cache: Arc<Mutex<HashMap<FileHashCacheKey, String>>>,
    file_hash_warmup: Arc<FileHashWarmup>,
    /// When the last build request arrived. Index compaction waits for a
    /// gap here, because a build made of cache hits holds no compile permit.
    request_clock: Arc<crate::maintenance::RequestClock>,
    /// Set while a hinted sweep is queued or running; further hints coalesce.
    gc_hint_pending: AtomicBool,
    /// When this read-only daemon last warned that it skipped a writable
    /// build's upload.
    readonly_skip_warned: Mutex<Option<Instant>>,
    /// Bound pipeline requests, leaving RPC capacity for their remote checks
    /// and publication requests. Compiler scheduling has its own permits.
    #[cfg(any(unix, windows))]
    execution_workers: Arc<tokio::sync::Semaphore>,
    capacity: DaemonCapacity,
}

#[derive(Default)]
struct ImportTasks {
    active: AtomicUsize,
    changed: Notify,
}

struct ImportTaskGuard(Arc<ImportTasks>);

impl ImportTasks {
    fn start(self: &Arc<Self>) -> ImportTaskGuard {
        self.active.fetch_add(1, Ordering::AcqRel);
        ImportTaskGuard(Arc::clone(self))
    }

    /// Call after async producers have stopped so no new import can race idle.
    async fn wait(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            changed.await;
        }
    }
}

impl Drop for ImportTaskGuard {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.changed.notify_waiters();
        }
    }
}

/// Whether a rate-limited warning may fire at `now`. Records `now` when it may.
fn warn_window_open(last: &mut Option<Instant>, now: Instant, every: Duration) -> bool {
    if last.is_some_and(|at| now.saturating_duration_since(at) < every) {
        return false;
    }
    *last = Some(now);
    true
}

/// What a read-only daemon logs when a writable build's upload reaches it.
/// The daemon keeps the read-only setting of the build that started it, so
/// on a shared runner a pull request job can leave one behind.
fn readonly_upload_skip_message() -> String {
    let reason = crate::policy::forced_remote_readonly().map_or_else(
        || "KACHE_REMOTE_READONLY or cache.remote_readonly".to_string(),
        |forced| forced.reason,
    );
    format!(
        "skipping uploads from writable builds: this daemon started read-only ({reason}) and \
         stays read-only until it restarts. Run `kache daemon restart` from a writable \
         environment; an installed service takes the setting from its own environment and config"
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileHashCacheKey {
    path: String,
    size: i64,
    mtime_ns: i64,
    ctime_ns: i64,
    inode: i64,
    refs_id: Option<[u8; 24]>,
}

const HASH_WARMUP_REQUEST_LIMIT: usize = 64;
const HASH_WARMUP_PENDING_LIMIT: usize = 128;
const HASH_WARMUP_TIMEOUT: Duration = Duration::from_millis(100);

impl From<&HashFileRequest> for FileHashCacheKey {
    fn from(file: &HashFileRequest) -> Self {
        Self {
            path: file.path.clone(),
            size: file.size,
            mtime_ns: file.mtime_ns,
            ctime_ns: file.ctime_ns,
            inode: file.inode,
            refs_id: file.refs_id,
        }
    }
}

impl FileHashCacheKey {
    fn fingerprint(&self) -> crate::cache_key::FileFingerprint {
        crate::cache_key::FileFingerprint {
            path: self.path.clone(),
            size: self.size,
            mtime_ns: self.mtime_ns,
            ctime_ns: self.ctime_ns,
            inode: self.inode,
            refs_id: self.refs_id,
        }
    }

    fn result(&self, hash: Option<String>) -> HashFileResult {
        HashFileResult {
            path: self.path.clone(),
            size: self.size,
            mtime_ns: self.mtime_ns,
            ctime_ns: self.ctime_ns,
            inode: self.inode,
            refs_id: self.refs_id,
            cache_hit: hash.is_some(),
            hash,
            bytes_hashed: 0,
            error: None,
        }
    }
}

fn hash_warmup_keys(files: &[HashFileRequest]) -> Result<Vec<FileHashCacheKey>> {
    anyhow::ensure!(
        files.len() <= HASH_WARMUP_REQUEST_LIMIT,
        "file hash warmup exceeds 64 files"
    );
    files
        .iter()
        .map(|file| {
            anyhow::ensure!(
                Path::new(&file.path).is_absolute()
                    && file.size > 0
                    && (file.inode != 0 || file.refs_id.is_some())
                    && file.mtime_ns >= 0
                    && file.ctime_ns > 0,
                "file hash warmup requires a strong absolute fingerprint"
            );
            Ok(FileHashCacheKey::from(file))
        })
        .collect()
}

#[derive(Default)]
struct FileHashWarmupState {
    queue: std::collections::VecDeque<FileHashCacheKey>,
    pending: HashSet<FileHashCacheKey>,
    failed: HashSet<FileHashCacheKey>,
    active: Option<FileHashCacheKey>,
    running: bool,
    stopping: bool,
}

#[derive(Default)]
struct FileHashWarmup {
    state: Mutex<FileHashWarmupState>,
    changed: Condvar,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

struct FileHashWarmupWorker {
    warmup: Arc<FileHashWarmup>,
    failed: bool,
}

impl Drop for FileHashWarmupWorker {
    fn drop(&mut self) {
        self.warmup.reset_worker(self.failed);
    }
}

impl FileHashWarmup {
    fn respond(
        self: &Arc<Self>,
        files: &[HashFileRequest],
        cache: &Arc<Mutex<HashMap<FileHashCacheKey, String>>>,
        operation: impl FnMut(&FileHashCacheKey) -> Result<Option<String>> + Send + 'static,
    ) -> Result<Vec<HashFileResult>> {
        let keys = hash_warmup_keys(files)?;
        let (results, start) = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            anyhow::ensure!(!state.stopping, "file hash warmup is stopping");
            let mut failed = false;
            for key in &keys {
                failed = state.failed.remove(key) || failed;
            }
            anyhow::ensure!(
                !failed,
                "file hash warmup failed; retry with blocking hashing"
            );
            let cache = cache
                .lock()
                .map_err(|_| anyhow::anyhow!("file hash memory cache poisoned"))?;
            let mut results = Vec::with_capacity(keys.len());
            for key in keys {
                let ready = cache
                    .get(&key)
                    .filter(|hash| crate::cache_key::is_valid_cache_key(hash))
                    .cloned();
                if ready.is_none()
                    && state.pending.len() < HASH_WARMUP_PENDING_LIMIT
                    && state.pending.insert(key.clone())
                {
                    state.queue.push_back(key.clone());
                }
                results.push(key.result(ready));
            }
            let start = !state.running && !state.queue.is_empty();
            if start {
                state.running = true;
            }
            (results, start)
        };
        if start {
            self.start_worker(Arc::clone(cache), operation)?;
        }
        self.changed.notify_all();
        Ok(results)
    }

    fn start_worker(
        self: &Arc<Self>,
        cache: Arc<Mutex<HashMap<FileHashCacheKey, String>>>,
        operation: impl FnMut(&FileHashCacheKey) -> Result<Option<String>> + Send + 'static,
    ) -> Result<()> {
        let mut handle = self.worker.lock().unwrap_or_else(|p| p.into_inner());
        let stopping = self
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .stopping;
        if stopping {
            self.reset_worker(false);
            anyhow::bail!("file hash warmup is stopping");
        }
        let warmup = Arc::clone(self);
        match std::thread::Builder::new()
            .name("kache-hash-warmup".into())
            .spawn(move || {
                let mut guard = FileHashWarmupWorker {
                    warmup: Arc::clone(&warmup),
                    failed: true,
                };
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    warmup.run_worker(&cache, operation)
                }));
                match outcome {
                    Ok(Ok(())) => guard.failed = false,
                    Ok(Err(error)) => tracing::debug!("file hash warmup failed: {error:#}"),
                    Err(_) => tracing::warn!("file hash warmup worker panicked"),
                }
            }) {
            Ok(worker) => {
                *handle = Some(worker);
                Ok(())
            }
            Err(error) => {
                self.reset_worker(false);
                Err(error.into())
            }
        }
    }

    fn run_worker(
        &self,
        cache: &Mutex<HashMap<FileHashCacheKey, String>>,
        mut operation: impl FnMut(&FileHashCacheKey) -> Result<Option<String>>,
    ) -> Result<()> {
        loop {
            let key = {
                let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                while state.queue.is_empty() && !state.stopping {
                    state = self.changed.wait(state).unwrap_or_else(|p| p.into_inner());
                }
                if state.stopping {
                    return Ok(());
                }
                let key = state.queue.pop_front().expect("warmup queue is nonempty");
                state.active = Some(key.clone());
                key
            };
            // No queue/cache lock or connection handler owns this read.
            if let Some(hash) = operation(&key)? {
                let mut cache = cache
                    .lock()
                    .map_err(|_| anyhow::anyhow!("file hash memory cache poisoned"))?;
                if cache.len() >= FILE_HASH_MEMORY_CACHE_CAP {
                    cache.clear();
                }
                cache.insert(key.clone(), hash);
            }
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.pending.remove(&key);
            state.active = None;
            self.changed.notify_all();
        }
    }

    fn reset_worker(&self, failed: bool) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if failed
            && !state.stopping
            && let Some(key) = state.active.clone()
        {
            if state.failed.len() >= HASH_WARMUP_PENDING_LIMIT
                && let Some(evicted) = state.failed.iter().next().cloned()
            {
                state.failed.remove(&evicted);
            }
            state.failed.insert(key);
        }
        state.queue.clear();
        state.pending.clear();
        state.active = None;
        state.running = false;
        self.changed.notify_all();
    }

    fn stop(&self) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.stopping = true;
        state.queue.clear();
        state.pending.clear();
        state.failed.clear();
        if let Some(active) = state.active.clone() {
            state.pending.insert(active);
        }
        self.changed.notify_all();
    }
}

fn prepare_hash_warmup_with(
    key: &FileHashCacheKey,
    observe: impl Fn(&Path) -> Result<crate::cache_key::ObservedFingerprint>,
    lookup: impl FnOnce(&Path) -> Result<crate::cache_key::FileHashLookup>,
    read: impl FnOnce(&Path) -> Result<String>,
    record: impl FnOnce(&crate::cache_key::FileFingerprint, &str) -> Result<()>,
) -> Result<Option<String>> {
    let path = Path::new(&key.path);
    let before = observe(path)?;
    if before.fingerprint != key.fingerprint()
        || (before.fingerprint.inode == 0 && before.fingerprint.refs_id.is_none())
        || !before.settled()
    {
        return Ok(None);
    }
    let (hash, needs_record) = match lookup(path)? {
        crate::cache_key::FileHashLookup::Hit(hash) => (hash, false),
        crate::cache_key::FileHashLookup::NeedsHash(fingerprint)
            if fingerprint == before.fingerprint =>
        {
            (read(path)?, true)
        }
        crate::cache_key::FileHashLookup::NeedsHash(_) => return Ok(None),
        crate::cache_key::FileHashLookup::Uncacheable => (read(path)?, false),
    };
    anyhow::ensure!(
        crate::cache_key::is_valid_cache_key(&hash),
        "invalid file hash warmup digest"
    );
    let after = observe(path)?;
    if after.fingerprint != before.fingerprint || !after.settled() {
        return Ok(None);
    }
    if needs_record {
        record(&before.fingerprint, &hash)?;
    }
    Ok(Some(hash))
}

fn prepare_hash_warmup(
    config: &Config,
    store: &mut Option<Store>,
    key: &FileHashCacheKey,
    env: &crate::invocation::InvocationEnv,
) -> Result<Option<String>> {
    let _invocation = crate::phase_trace::start_for("native-runtime-warmup", &[], env);
    let _trace = crate::phase_trace::phase("native_msvc_runtime_warmup");
    if store.is_none() {
        *store = Some(Store::open(config)?);
    }
    let store = store.as_ref().expect("warmup store initialized");
    prepare_hash_warmup_with(
        key,
        crate::cache_key::ObservedFingerprint::from_path,
        |path| Ok(store.file_hash_lookup(path)),
        crate::cache_key::hash_file,
        |fingerprint, hash| {
            store.file_hash_record(fingerprint, hash);
            Ok(())
        },
    )
}

fn remember_ready_file_hash(
    cache: &Mutex<HashMap<FileHashCacheKey, String>>,
    key: &FileHashCacheKey,
    hash: &str,
    settled: bool,
    observe: impl FnOnce(&Path) -> Result<crate::cache_key::FileFingerprint>,
) {
    if settled
        && observe(Path::new(&key.path)).is_ok_and(|current| current == key.fingerprint())
        && let Ok(mut cache) = cache.lock()
    {
        if cache.len() >= FILE_HASH_MEMORY_CACHE_CAP {
            cache.clear();
        }
        cache.insert(key.clone(), hash.to_owned());
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.file_hash_warmup.stop();
    }
}

#[derive(Debug, Clone)]
struct GcRunReport {
    mode: GcRequestMode,
    duplicate: crate::store::GcStats,
    age: crate::store::GcStats,
    size: crate::store::GcStats,
    total: crate::store::GcStats,
}

impl GcRunReport {
    fn skipped(mode: GcRequestMode) -> Self {
        Self {
            mode,
            duplicate: crate::store::GcStats::default(),
            age: crate::store::GcStats::default(),
            size: crate::store::GcStats::default(),
            total: crate::store::GcStats {
                skipped: true,
                ..Default::default()
            },
        }
    }

    fn breakdown(&self) -> GcBreakdown {
        GcBreakdown {
            mode: self.mode,
            duplicate: gc_policy_outcome(&self.duplicate),
            age: gc_policy_outcome(&self.age),
            size: gc_policy_outcome(&self.size),
        }
    }
}

/// How long a periodic sweep that found a store's `gc.lock` held waits
/// before it asks again. Size-pressure sweeps take the same lock.
const PERIODIC_GC_RETRY: Duration = Duration::from_secs(600);

/// How many times a periodic sweep asks again for the stores it found held,
/// [`PERIODIC_GC_RETRY`] apart: an hour, well inside the six-hour interval.
const PERIODIC_GC_RETRIES: u32 = 6;
/// How often the daemon reads its resident memory to see whether a heap
/// trim is due (`HeapTrimGate`): one small `/proc` read.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const HEAP_TRIM_CHECK_INTERVAL: Duration = Duration::from_secs(30);

/// One periodic sweep: `sweep(None)` sweeps every store and returns those
/// another GC held; while any are left, `pause(retry)`, then
/// `sweep(Some(left))` sweeps just those, at most `retries` more times.
/// Returns how many sweeps it started.
async fn run_periodic_gc<S, SF, P, PF>(
    mut sweep: S,
    mut pause: P,
    retry: Duration,
    retries: u32,
) -> u32
where
    S: FnMut(Option<Vec<PathBuf>>) -> SF,
    SF: std::future::Future<Output = Vec<PathBuf>>,
    P: FnMut(Duration) -> PF,
    PF: std::future::Future<Output = ()>,
{
    let mut started = 1;
    let mut held = sweep(None).await;
    while !held.is_empty() {
        if started > retries {
            tracing::info!(
                stores = held.len(),
                "periodic GC: gc.lock still held after {retries} more tries; the next sweep is on the timer"
            );
            break;
        }
        tracing::info!(
            stores = held.len(),
            "periodic GC: gc.lock held; trying again in {retry:?} ({started}/{retries})"
        );
        pause(retry).await;
        held = sweep(Some(held)).await;
        started += 1;
    }
    started
}

fn identity_publish_context(
    identity_key: Option<&str>,
    session_id: &str,
    remote_configured: bool,
    remote_readonly: bool,
) -> Option<(String, String)> {
    if !remote_configured || remote_readonly {
        return None;
    }
    let identity_key = identity_key?.trim();
    let session_id = session_id.trim();
    if identity_key.is_empty() || session_id.is_empty() {
        return None;
    }
    Some((identity_key.to_string(), session_id.to_string()))
}

impl Daemon {
    #[cfg(test)]
    pub fn new(config: Config) -> Self {
        let provenance = crate::config::ConfigFileProvenance::current();
        let capacity = DaemonCapacity::discover(config.daemon_execution_concurrency);
        Self::new_with_provenance(config, &provenance, capacity)
    }

    fn new_with_provenance(
        config: Config,
        provenance: &crate::config::ConfigFileProvenance,
        capacity: DaemonCapacity,
    ) -> Self {
        let permits = config.s3_concurrency.max(1) as usize;
        let (warming_tx, _) = tokio::sync::watch::channel(false);
        let (prefetch_cancel, _) = tokio::sync::watch::channel(false);
        Self {
            store: OnceLock::new(),
            shard_stores: Mutex::new(HashMap::new()),
            s3_semaphore: Arc::new(tokio::sync::Semaphore::new(permits)),
            remote_backend: tokio::sync::OnceCell::new(),
            v3_remote: tokio::sync::OnceCell::new(),
            key_cache: Arc::new(S3KeyCache::new()),
            remote_breaker: Arc::new(RemoteBreaker::new()),
            negative_keys: NegativeKeyCache::new(config.remote_negative_ttl_secs),
            remote_checks: KeyedSingleflight::new(REMOTE_CHECK_SINGLEFLIGHT_MAX_KEYS),
            upload_tx: Mutex::new(None),
            upload_queue_closed: AtomicBool::new(false),
            pending_uploads: Arc::new(RwLock::new(HashSet::new())),
            publish_queue: crate::daemon_publish::PublishQueue::new(),
            downloading: Arc::new(RwLock::new(HashMap::new())),
            warming_tx,
            prefetched_keys: Arc::new(RwLock::new(HashSet::new())),
            prefetch_cancel,
            prefetch_stopping: AtomicBool::new(false),
            listing_refused: AtomicBool::new(false),
            prefetch_tasks: Mutex::new(tokio::task::JoinSet::new()),
            import_tasks: Arc::new(ImportTasks::default()),
            prefetch_cancellations: Arc::new(Mutex::new(PrefetchCancellations::default())),
            prefetch_receipts: Arc::new(Mutex::new(PrefetchReceiptQueue::default())),
            prefetch_receipt_writers: Mutex::new(Vec::new()),
            prefetch_receipt_failed: Arc::new(AtomicBool::new(false)),
            prefetch_stats: PrefetchStats::new(),
            prefetch_gate: Arc::new(tokio::sync::Semaphore::new(prefetch_concurrency_cap(
                config.s3_concurrency,
            ))),
            prefetch_used_keys: Arc::new(RwLock::new(HashSet::new())),
            active_plan: Arc::new(std::sync::Mutex::new(None)),
            pending_manifest_candidates: Mutex::new(None),
            in_flight_compiles: std::sync::Mutex::new(HashMap::new()),
            version: VERSION.to_string(),
            effective_config: effective_config(&config, provenance),
            transfer_counters: TransferCounters::new(),
            recent_transfers: std::sync::Mutex::new(std::collections::VecDeque::new()),
            file_hash_cache: Arc::new(Mutex::new(HashMap::new())),
            file_hash_warmup: Arc::new(FileHashWarmup::default()),
            request_clock: Arc::new(crate::maintenance::RequestClock::new()),
            gc_hint_pending: AtomicBool::new(false),
            readonly_skip_warned: Mutex::new(None),
            #[cfg(any(unix, windows))]
            execution_workers: Arc::new(tokio::sync::Semaphore::new(capacity.executions)),
            capacity,
            config,
        }
    }

    fn store_lock(&self) -> Result<&Arc<Mutex<Store>>> {
        if let Some(store) = self.store.get() {
            return Ok(store);
        }

        let store = Store::open(&self.config)?;
        let _ = self.store.set(Arc::new(Mutex::new(store)));

        self.store
            .get()
            .ok_or_else(|| anyhow::anyhow!("daemon store failed to initialize"))
    }

    /// Run `f` on the shared store, or on a private connection to the same
    /// index once another holder has kept the shared one for `wait` (a GC
    /// sweep, an import on a slow disk, a wedged worker). Status readers use
    /// this so a stuck holder can never make `kache stats` hang with it; the
    /// index is WAL-mode, so a second reader sees every committed row.
    pub(crate) fn with_store_or_private<T>(
        &self,
        wait: Duration,
        f: impl FnOnce(&Store) -> Result<T>,
    ) -> Result<T> {
        let shared = self.store_lock()?;
        let deadline = Instant::now() + wait;
        loop {
            match shared.try_lock() {
                Ok(guard) => return f(&guard),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    anyhow::bail!("daemon store mutex poisoned")
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    std::thread::sleep(remaining.min(Duration::from_millis(5)));
                }
            }
        }
        tracing::debug!("shared store busy for {wait:?}; reading through a private connection");
        f(&Store::open_live_read_only(&self.config)?)
    }

    pub(crate) fn with_store<T>(&self, f: impl FnOnce(&Store) -> Result<T>) -> Result<T> {
        let guard = self
            .store_lock()?
            .lock()
            .map_err(|_| anyhow::anyhow!("daemon store mutex poisoned"))?;
        f(&guard)
    }

    fn shard_store_lock(&self, cache_dir: &Path) -> Result<Arc<Mutex<Store>>> {
        {
            let map = self
                .shard_stores
                .lock()
                .map_err(|_| anyhow::anyhow!("daemon shard store map poisoned"))?;
            if let Some(existing) = map.get(cache_dir) {
                return Ok(Arc::clone(existing));
            }
        }
        let mut cfg = self.config.clone();
        cfg.cache_dir = cache_dir.to_path_buf();
        let store = Store::open(&cfg)?;
        let lock = Arc::new(Mutex::new(store));
        let mut map = self
            .shard_stores
            .lock()
            .map_err(|_| anyhow::anyhow!("daemon shard store map poisoned"))?;
        Ok(Arc::clone(
            map.entry(cache_dir.to_path_buf()).or_insert(lock),
        ))
    }

    /// The store a restored entry for `cache_dir` is imported into: the main
    /// store, or the volume shard the wrapper opened.
    fn import_store_lock(&self, cache_dir: &Path) -> Result<Arc<Mutex<Store>>> {
        if remote_check_uses_main_store(cache_dir, &self.config.cache_dir) {
            return self.store_lock().map(Arc::clone);
        }
        self.shard_store_lock(cache_dir)
    }

    /// Whether the import store for `cache_dir` holds a committed row for
    /// `key`. A store that cannot be opened or locked does not hold it.
    async fn import_store_contains(&self, cache_dir: &Path, key: &str) -> bool {
        let key = key.to_owned();
        self.with_import_store_timed(cache_dir, move |store| Ok(store.contains(&key)))
            .await
            .0
            .unwrap_or(false)
    }

    /// Run `f` on the import store from tokio's blocking pool. Returns its
    /// result, the milliseconds spent waiting for the store mutex, and the
    /// milliseconds `f` took.
    ///
    /// Imports, stats, file hashing and garbage collection take this mutex. An
    /// import also keeps it while SQLite waits, up to its busy timeout, for a
    /// write lock that another connection holds: the publish worker or a
    /// wrapper process. An async worker that waits for the mutex runs no other
    /// task, so downloads scheduled on that worker can overrun their deadlines
    /// and count as remote failures.
    async fn with_import_store_timed<T: Send + 'static>(
        &self,
        cache_dir: &Path,
        f: impl FnOnce(&Store) -> Result<T> + Send + 'static,
    ) -> (Result<T>, u64, u64) {
        let lock = match self.import_store_lock(cache_dir) {
            Ok(lock) => lock,
            Err(error) => return (Err(error), 0, 0),
        };
        // Register before spawning, including work still queued in the pool.
        // Cancelling this future must not hide a running import from shutdown.
        let pending = self.import_tasks.start();
        let timed = tokio::task::spawn_blocking(move || {
            let _pending = pending;
            // Drop captured claims before the tracker even on lock failure.
            let operation = f;
            let wait_started = Instant::now();
            let Ok(guard) = lock.lock() else {
                return (
                    Err(anyhow::anyhow!("daemon store mutex poisoned")),
                    wait_started.elapsed().as_millis() as u64,
                    0,
                );
            };
            let lock_wait_ms = wait_started.elapsed().as_millis() as u64;
            let import_started = Instant::now();
            let result = operation(&guard);
            let import_ms = import_started.elapsed().as_millis() as u64;
            (result, lock_wait_ms, import_ms)
        })
        .await;
        match timed {
            Ok(timed) => timed,
            Err(error) => (
                Err(anyhow::anyhow!("daemon store task failed: {error}")),
                0,
                0,
            ),
        }
    }

    async fn import_packed_batch(
        &self,
        entries: Arc<[crate::store::VerifiedRestoredEntry]>,
        claims: Vec<DownloadingGuard>,
    ) -> Result<usize> {
        self.with_import_store_timed(&self.config.cache_dir, move |store| {
            let _claims = claims;
            Self::import_packed_entries(store, &entries)
        })
        .await
        .0
    }

    fn import_packed_entries(
        store: &Store,
        entries: &[crate::store::VerifiedRestoredEntry],
    ) -> Result<usize> {
        let result = store.import_verified_restored_entries(entries);
        if result.is_err() {
            // Strict flushing can fail after registration commits. Cleanup
            // shares the import's lock and claims, and preserves committed rows.
            if let Err(error) = Self::discard_uncommitted_packed_entries(store, entries) {
                tracing::warn!("packed-prefetch residue cleanup failed: {error:#}");
            }
        }
        result
    }

    fn discard_uncommitted_packed_entries(
        store: &Store,
        entries: &[crate::store::VerifiedRestoredEntry],
    ) -> Result<()> {
        for entry in entries {
            store.discard_uncommitted_restored_entry(&entry.cache_key)?;
        }
        Ok(())
    }

    pub(crate) fn entry_dir_for(&self, cache_key: &str) -> PathBuf {
        // Defense-in-depth: every caller must validate untrusted keys before
        // reaching here (see `is_valid_cache_key`), so a malformed key getting
        // this far is a programming error. A 64-char hex key can never contain
        // a path separator or `..`, so the join stays inside the store.
        debug_assert!(
            crate::cache_key::is_valid_cache_key(cache_key),
            "entry_dir_for called with unvalidated cache_key"
        );
        self.config.store_dir().join(cache_key)
    }

    pub(crate) fn remote_config(&self) -> Option<&crate::config::RemoteConfig> {
        self.config.remote.as_ref()
    }

    pub(crate) async fn key_cache_keys_for_crate(&self, crate_name: &str) -> Vec<String> {
        self.key_cache.keys_for_crate(crate_name).await
    }

    /// Breaker/deadline/semaphore-aware shard fetch used by the fallback
    /// planner. Keeping it on the daemon prevents planner reads from bypassing
    /// the same controls as demand and startup prefetch.
    pub(crate) async fn download_planner_shard(
        &self,
        namespace: &str,
        shard_hash: &str,
    ) -> Result<Option<crate::remote::Shard>> {
        self.config
            .remote
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("no remote configured"))?;
        let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
        let breaker = self
            .remote_breaker
            .try_acquire(RemoteOperation::ShardGet)
            .ok_or_else(|| anyhow::anyhow!("remote read breaker open"))?;
        let v3 = match deadline
            .run("planner backend initialization", self.v3_remote())
            .await
        {
            Ok(v3) => v3,
            Err(error) => {
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{error:#}"));
                return Err(error);
            }
        };
        let semaphore = match deadline
            .run("planner shard queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{error:#}"));
                return Err(error);
            }
        };
        let result = deadline
            .run("planner shard GET", v3.get_shard(namespace, shard_hash))
            .await;
        drop(semaphore);
        match &result {
            Ok(_) => breaker.success(),
            Err(error) => {
                let class = classify_remote_error(error);
                breaker.failure(class, &format!("{error:#}"));
            }
        }
        result
    }

    /// Breaker/deadline/semaphore-aware identity-manifest fetch for the
    /// fallback planner. Missing objects are `Ok(None)`.
    pub(crate) async fn download_planner_manifest(
        &self,
        manifest_key: &str,
    ) -> Result<Option<crate::remote::BuildManifest>> {
        if self.config.remote.is_none() {
            return Err(anyhow::anyhow!("no remote configured"));
        }
        let breaker = self
            .remote_breaker
            .try_acquire(RemoteOperation::ManifestGet)
            .ok_or_else(|| anyhow::anyhow!("remote read breaker open"))?;
        self.download_planner_manifest_with_permit(manifest_key, breaker)
            .await
    }

    /// Attempt a speculative identity-manifest fetch without taking the read
    /// breaker's half-open recovery probe. A typed `NotAdmitted` result lets
    /// fallback planning perform the ordinary lookup without conflating it
    /// with a completed remote miss.
    pub(crate) async fn download_planner_manifest_speculative(
        &self,
        manifest_key: &str,
    ) -> Result<SpeculativeManifestOutcome> {
        self.config
            .remote
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("no remote configured"))?;
        if !self
            .remote_breaker
            .can_attempt_speculative(RemoteOperation::ManifestGet)
        {
            return Ok(SpeculativeManifestOutcome::NotAdmitted);
        }

        let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
        let v3 = deadline
            .run("planner backend initialization", self.v3_remote())
            .await?;

        // Identity lookahead is speculative work. Put it behind the same
        // daemon-wide gate as artifact prefetch so the S3 pool's demand
        // reserve remains available even across concurrent BuildStarted hints.
        let gate = deadline
            .run("planner speculative gate", async {
                self.prefetch_gate
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("prefetch gate closed"))
            })
            .await?;
        let semaphore = deadline
            .run("planner manifest queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await?;

        // Revalidate only after every awaitable admission step. A permit
        // acquired before either queue could outlive an open transition and
        // dispatch stale speculative work against a degraded remote.
        let Some(breaker) = self
            .remote_breaker
            .try_acquire_speculative(RemoteOperation::ManifestGet)
        else {
            drop(semaphore);
            drop(gate);
            return Ok(SpeculativeManifestOutcome::NotAdmitted);
        };
        let result = deadline
            .run("planner manifest GET", v3.get_build_manifest(manifest_key))
            .await;
        drop(semaphore);
        drop(gate);
        match result {
            Ok(manifest) => {
                breaker.success();
                Ok(SpeculativeManifestOutcome::Completed(manifest))
            }
            Err(error) => {
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{error:#}"));
                Err(error)
            }
        }
    }

    async fn download_planner_manifest_with_permit(
        &self,
        manifest_key: &str,
        breaker: BreakerPermit,
    ) -> Result<Option<crate::remote::BuildManifest>> {
        self.config
            .remote
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("no remote configured"))?;
        let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
        let v3 = match deadline
            .run("planner backend initialization", self.v3_remote())
            .await
        {
            Ok(v3) => v3,
            Err(error) => {
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{error:#}"));
                return Err(error);
            }
        };
        let semaphore = match deadline
            .run("planner manifest queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{error:#}"));
                return Err(error);
            }
        };
        let result = deadline
            .run("planner manifest GET", v3.get_build_manifest(manifest_key))
            .await;
        drop(semaphore);
        match &result {
            Ok(_) => breaker.success(),
            Err(error) => {
                let class = classify_remote_error(error);
                breaker.failure(class, &format!("{error:#}"));
            }
        }
        result
    }

    /// Wait for the manifest prefetch to complete (or timeout).
    /// Returns immediately if warming already finished or no remote is configured.
    async fn wait_for_warming(&self, timeout: Duration) -> bool {
        let mut rx = self.warming_tx.subscribe();
        if *rx.borrow() {
            return true;
        }
        matches!(
            tokio::time::timeout(timeout, rx.changed()).await,
            Ok(Ok(()))
        ) || *rx.borrow()
    }

    /// Mark warming as complete. Called after manifest prefetch finishes.
    fn signal_warming_complete(&self) {
        self.warming_tx.send_replace(true);
    }

    async fn push_transfer_event(&self, event: TransferEvent) {
        // Persist to JSONL — warn on failure but never fail the transfer.
        // The append takes a cross-process file lock on the sidecar log,
        // so it runs on the blocking pool: every caller is an async
        // upload/download path, and a contended or stalled log must not
        // park an async worker thread (#281).
        let path = self.config.transfer_log_path();
        let event = match tokio::task::spawn_blocking(move || {
            let logged = events::log_transfer(&path, &event);
            (event, logged)
        })
        .await
        {
            Ok((event, logged)) => {
                if let Err(e) = logged {
                    tracing::warn!("failed to log transfer event: {e}");
                }
                event
            }
            Err(e) => {
                tracing::warn!("transfer log task failed: {e}");
                return;
            }
        };
        if let Ok(mut q) = self.recent_transfers.lock() {
            if q.len() >= RECENT_TRANSFERS_CAP {
                q.pop_front();
            }
            q.push_back(event);
        }
    }

    /// Transfer ownership to a tracked writer before any await. Aborting a
    /// coordinator cannot discard a body receipt already queued by its guard.
    fn flush_prefetch_receipts(self: &Arc<Self>) {
        let mut queue = self
            .prefetch_receipts
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if queue.writing || queue.events.is_empty() {
            return;
        }
        queue.writing = true;
        let mut pending = queue.drain();
        if !queue.events.is_empty() {
            // drain() takes the queue. A dummy return would spin the writer.
            queue.writing = false;
            self.prefetch_receipt_failed.store(true, Ordering::Release);
            return;
        }
        let guard = PrefetchReceiptWriter {
            queue: self.prefetch_receipts.clone(),
            failed: self.prefetch_receipt_failed.clone(),
            armed: true,
        };
        // Admission and registration stay synchronous; shutdown first joins
        // every producer, then takes the writer handles.
        drop(queue);
        let daemon = self.clone();
        let writer = tokio::task::spawn_blocking(move || {
            let mut guard = guard;
            let path = daemon.config.transfer_log_path();
            loop {
                for event in pending {
                    if let Err(error) = events::log_transfer(&path, &event) {
                        daemon
                            .prefetch_receipt_failed
                            .store(true, Ordering::Release);
                        tracing::warn!("failed to log prefetch receipt: {error}");
                    }
                    if let Ok(mut recent) = daemon.recent_transfers.lock() {
                        if recent.len() >= RECENT_TRANSFERS_CAP {
                            recent.pop_front();
                        }
                        recent.push_back(event);
                    }
                }
                let mut queue = daemon
                    .prefetch_receipts
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if queue.events.is_empty() {
                    queue.writing = false;
                    guard.armed = false;
                    break;
                }
                pending = queue.drain();
                if !queue.events.is_empty() {
                    daemon
                        .prefetch_receipt_failed
                        .store(true, Ordering::Release);
                    queue.writing = false;
                    guard.armed = false;
                    break;
                }
            }
        });
        let mut writers = self
            .prefetch_receipt_writers
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        use futures::FutureExt as _;
        writers.retain_mut(|writer| match std::pin::Pin::new(writer).now_or_never() {
            None => true,
            Some(result) => {
                if result.is_err() {
                    self.prefetch_receipt_failed.store(true, Ordering::Release);
                }
                false
            }
        });
        writers.push(writer);
    }

    async fn finish_prefetch_receipts(self: &Arc<Self>) -> bool {
        self.flush_prefetch_receipts();
        let writers = std::mem::take(
            &mut *self
                .prefetch_receipt_writers
                .lock()
                .unwrap_or_else(|p| p.into_inner()),
        );
        let finished = tokio::time::timeout(Duration::from_secs(5), async {
            let mut complete = true;
            for writer in writers {
                complete &= writer.await.is_ok();
            }
            complete
        })
        .await
        .unwrap_or(false);
        let queue = self
            .prefetch_receipts
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        finished
            && !self.prefetch_receipt_failed.load(Ordering::Acquire)
            && !queue.overflowed
            && !queue.writing
            && queue.events.is_empty()
            && queue.active_receipts == 0
    }

    fn background_prefetch_origin(&self) -> PrefetchOrigin {
        let plan = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
        plan.as_ref().map_or_else(
            || PrefetchOrigin {
                source: "unscoped".into(),
                ..Default::default()
            },
            |plan| PrefetchOrigin {
                session_id: plan.session_id.clone(),
                plan_id: plan.plan_id.clone(),
                source: if plan.plan_id.is_empty() {
                    "unscoped"
                } else {
                    plan.plan_source
                }
                .into(),
                ..Default::default()
            },
        )
    }

    async fn list_warm_all_keys(
        self: &Arc<Self>,
        remote_cache: &dyn crate::cache_remote::CacheRemote,
        origin: PrefetchOrigin,
        deadline: RemoteDeadline,
    ) -> Result<HashMap<String, String>> {
        let mut receipt = PrefetchReceipt::new(
            self.prefetch_receipts.clone(),
            origin,
            "",
            "v3",
            PrefetchOperation::List,
        );
        let result = async {
            let semaphore = deadline
                .run("warm-all LIST queue", async {
                    self.s3_semaphore
                        .acquire()
                        .await
                        .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
                })
                .await?;
            anyhow::ensure!(
                !self.prefetch_stopping.load(Ordering::Acquire),
                "daemon stopping before warm-all LIST"
            );
            receipt.event.semaphore_wait_ms = receipt.started.elapsed().as_millis() as u64;
            let result = deadline
                .run(
                    "warm-all LIST",
                    remote_cache.list_keys_observed(&mut PrefetchBackendObserver {
                        receipt: &mut receipt,
                        stats: &self.prefetch_stats,
                        transfers: &self.transfer_counters,
                        network_started: None,
                    }),
                )
                .await;
            drop(semaphore);
            result
        }
        .await;
        finish_open_prefetch_receipt(&mut receipt, result.is_ok());
        self.prefetch_stats.list_duration_ms_total.fetch_add(
            receipt.started.elapsed().as_millis() as u64,
            Ordering::Relaxed,
        );
        if result.is_err() {
            self.prefetch_stats
                .list_failures_total
                .fetch_add(1, Ordering::Relaxed);
        }
        drop(receipt);
        self.flush_prefetch_receipts();
        result
    }

    /// Set the upload buffer sender (called during server setup).
    pub(crate) fn config(&self) -> &Config {
        &self.config
    }

    pub(crate) fn publish_queue(&self) -> &crate::daemon_publish::PublishQueue {
        &self.publish_queue
    }

    pub fn set_upload_tx(&self, tx: tokio::sync::mpsc::UnboundedSender<UploadJob>) {
        *self.upload_tx.lock().expect("upload queue mutex poisoned") = Some(tx);
        self.upload_queue_closed.store(false, Ordering::Relaxed);
    }

    fn upload_tx(&self) -> Option<tokio::sync::mpsc::UnboundedSender<UploadJob>> {
        self.upload_tx
            .lock()
            .expect("upload queue mutex poisoned")
            .clone()
    }

    fn close_upload_queue(&self) {
        self.upload_queue_closed.store(true, Ordering::Relaxed);
        self.upload_tx
            .lock()
            .expect("upload queue mutex poisoned")
            .take();
    }

    /// Lazy-init the remote backend (requires remote config).
    pub(crate) async fn get_remote_backend(
        &self,
    ) -> Result<&Arc<dyn crate::remote_backend::RemoteBackend>> {
        self.remote_backend
            .get_or_try_init(|| async {
                let remote = self
                    .config
                    .remote
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("no remote configured"))?;
                crate::remote_backend::create_backend_for(
                    remote,
                    self.config.pull_request_prefix.as_deref(),
                    self.config.s3_pool_idle_secs,
                    self.config.remote_upload_timeout_secs,
                )
                .await
            })
            .await
    }

    /// The configured remote in the v3 layout, built once from the same
    /// backend `get_remote_backend` returns, so test injection still applies.
    pub(crate) async fn v3_remote(&self) -> Result<&Arc<crate::cache_remote::V3Remote>> {
        self.v3_remote
            .get_or_try_init(|| async {
                let backend = Arc::clone(self.get_remote_backend().await?);
                let remote = self
                    .config
                    .remote
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("no remote configured"))?
                    .clone();
                Ok::<_, anyhow::Error>(Arc::new(
                    crate::cache_remote::V3Remote::new(backend, remote)
                        .with_upload_memory(self.config.remote_upload_memory_bytes)
                        .with_upload_semaphore(Arc::clone(&self.s3_semaphore)),
                ))
            })
            .await
    }

    /// Entry-level view of the configured remote.
    pub(crate) async fn cache_remote(&self) -> Result<Arc<dyn crate::cache_remote::CacheRemote>> {
        Ok(Arc::clone(self.v3_remote().await?) as Arc<dyn crate::cache_remote::CacheRemote>)
    }

    #[cfg(test)]
    pub(crate) fn set_remote_backend_for_test(
        &self,
        backend: Arc<dyn crate::remote_backend::RemoteBackend>,
    ) {
        assert!(
            self.remote_backend.set(backend).is_ok(),
            "test remote backend must be set only once"
        );
    }

    /// Dispatch a parsed request to the appropriate handler (sync-only requests).
    #[cfg(test)]
    pub fn handle_request_sync(&self, req: &Request) -> Response {
        match req {
            Request::Gc(gc) | Request::GcV2(gc) => self.handle_gc(gc),
            Request::GcHint => {
                if self.claim_gc_hint() {
                    self.run_hinted_sweep();
                }
                Response::ok()
            }
            Request::Stats(sr) => self.handle_stats(sr),
            Request::Health => self.handle_health(),
            Request::HashFiles(req) => self.handle_hash_files(req),
            Request::CompileStarted(req) => self.handle_compile_started(req.clone()),
            Request::CompileFinished(req) => self.handle_compile_finished(req),
            Request::Upload(_)
            | Request::ExecuteV1(_)
            | Request::ExecutionStatus { .. }
            | Request::RemoteCheck(_)
            | Request::BatchRemoteCheck(_)
            | Request::HashFilesWarmup(_)
            | Request::Prefetch(_)
            | Request::PublishCc(_)
            | Request::PredictionFetch(_)
            | Request::PredictionPublish(_)
            | Request::Prestage(_)
            | Request::SeedTarget(_)
            | Request::BuildStarted(_) => {
                // These require async — caller must use their async handlers
                Response::err(
                    "upload/remote_check/batch/prefetch/build_started must be handled async",
                )
            }
            Request::Shutdown => Response::ok(),
        }
    }

    fn handle_health(&self) -> Response {
        Response {
            health: Some(DaemonHealth {
                version: self.version.clone(),
                build_epoch: build_epoch(),
                remote_readonly: Some(self.config.remote_readonly),
                // The memoized backend, when this daemon has built one; the
                // handler stays sync and cheap either way.
                remote_anonymous: self
                    .remote_backend
                    .get()
                    .map(|backend| backend.is_anonymous()),
            }),
            ..Response::ok()
        }
    }

    /// Handle a stats request — reads store and event log.
    pub fn handle_stats(&self, req: &StatsRequest) -> Response {
        let inventory = match self.with_store_or_private(STATS_STORE_WAIT, |store| {
            crate::store_view::read_with_main(
                &self.config,
                store,
                req.include_entries,
                req.sort_by.as_deref().unwrap_or("size"),
            )
        }) {
            Ok(inventory) => inventory,
            Err(error) => return Response::err(format!("store open failed: {error}")),
        };

        let since = stats_window(req).cutoff(jiff::Timestamp::now());
        let es =
            events::event_stats_since(&self.config.event_log_path(), since).unwrap_or_default();
        let recent_summaries = if req.include_summaries {
            let mut summaries =
                events::read_summaries(&self.config.summary_log_path()).unwrap_or_default();
            let keep_from = summaries.len().saturating_sub(5);
            summaries.drain(..keep_from);
            summaries
        } else {
            Vec::new()
        };

        let pending_uploads = self
            .pending_uploads
            .try_read()
            .map(|g| g.len())
            .unwrap_or(0);
        let active_downloads = self.downloading.try_read().map(|g| g.len()).unwrap_or(0);

        let tc = &self.transfer_counters;
        let ps = &self.prefetch_stats;
        let s3_total = self.config.s3_concurrency.max(1) as usize;
        let s3_used = s3_total - self.s3_semaphore.available_permits();

        let recent_transfers = self
            .recent_transfers
            .try_lock()
            .map(|q| q.iter().cloned().collect())
            .unwrap_or_default();

        let in_flight = self.in_flight_snapshot();

        Response::ok_stats(StatsResponse {
            total_size: inventory.total_size,
            max_size: inventory.max_size,
            entry_count: inventory.entry_count,
            entries: req.include_entries.then_some(inventory.entries),
            stores: inventory.stores,
            events: EventStatsResponse {
                local_hits: es.local_hits,
                readonly_hits: es.readonly_hits,
                prefetch_hits: es.prefetch_hits,
                remote_hits: es.remote_hits,
                dups: es.dups,
                misses: es.misses,
                errors: es.errors,
                total_elapsed_ms: es.total_elapsed_ms,
                total_flight_wait_ms: es.total_flight_wait_ms,
                total_permit_wait_ms: es.total_permit_wait_ms,
                longest_scheduler_wait: es.longest_scheduler_wait.clone(),
                hit_elapsed_ms: es.hit_elapsed_ms,
                miss_elapsed_ms: es.miss_elapsed_ms,
                hit_compile_time_ms: es.hit_compile_time_ms,
                miss_compile_time_ms: es.miss_compile_time_ms,
                store_output_blobs: es.store_output_blobs,
                store_duplicate_blobs: es.store_duplicate_blobs,
                store_new_blobs: es.store_new_blobs,
            },
            blob_stats: Some(inventory.blob_stats),
            recent_summaries,
            version: self.version.clone(),
            build_epoch: build_epoch(),
            gc_policy_version: GC_POLICY_PROTOCOL_VERSION,
            pending_uploads,
            active_downloads,
            s3_concurrency_total: s3_total,
            s3_concurrency_used: s3_used,
            upload_queue_capacity: 0,
            uploads_completed: tc.uploads_completed.load(Ordering::Relaxed),
            uploads_failed: tc.uploads_failed.load(Ordering::Relaxed),
            uploads_skipped: tc.uploads_skipped.load(Ordering::Relaxed),
            uploads_suppressed: tc.uploads_suppressed.load(Ordering::Relaxed),
            downloads_completed: tc.downloads_completed.load(Ordering::Relaxed),
            downloads_failed: tc.downloads_failed.load(Ordering::Relaxed),
            downloads_suppressed: tc.downloads_suppressed.load(Ordering::Relaxed),
            remote_check_roundtrips: tc.remote_check_roundtrips.load(Ordering::Relaxed),
            negative_hits: self.negative_keys.hits(),
            negative_entries: self.negative_keys.len() as u64,
            remote_degraded: self.remote_breaker.is_degraded(),
            bytes_uploaded: tc.bytes_uploaded.load(Ordering::Relaxed),
            bytes_downloaded: tc.bytes_downloaded.load(Ordering::Relaxed),
            recent_transfers,
            prefetch: PrefetchStatsSnapshot {
                downloads_completed: ps.downloads_completed.load(Ordering::Relaxed),
                bytes_downloaded: ps.bytes_downloaded.load(Ordering::Relaxed),
                keys_used: ps.keys_used.load(Ordering::Relaxed),
                keys_cancelled: ps.keys_cancelled.load(Ordering::Relaxed),
                keys_over_budget: ps.keys_over_budget.load(Ordering::Relaxed),
                cancelled: *self.prefetch_cancel.borrow(),
                plans_advisory: ps.plans_advisory.load(Ordering::Relaxed),
                plans_fallback: ps.plans_fallback.load(Ordering::Relaxed),
                last_plan_candidates: ps.last_plan_candidates.load(Ordering::Relaxed),
                dedup_join_waits: ps.dedup_join_waits.load(Ordering::Relaxed),
                dedup_join_wait_ms: ps.dedup_join_wait_ms.load(Ordering::Relaxed),
                last_list_duration_ms: ps.last_list_duration_ms.load(Ordering::Relaxed),
                last_list_key_count: ps.last_list_key_count.load(Ordering::Relaxed),
                list_requests_total: ps.list_requests_total.load(Ordering::Relaxed),
                list_failures_total: ps.list_failures_total.load(Ordering::Relaxed),
                list_duration_ms_total: ps.list_duration_ms_total.load(Ordering::Relaxed),
                list_keys_total: ps.list_keys_total.load(Ordering::Relaxed),
                pack_requests_total: ps.pack_requests_total.load(Ordering::Relaxed),
                pack_bytes_downloaded: ps.pack_bytes_downloaded.load(Ordering::Relaxed),
                v3_requests_total: ps.v3_requests_total.load(Ordering::Relaxed),
                v3_bytes_downloaded: ps.v3_bytes_downloaded.load(Ordering::Relaxed),
                pack_validation_failures: ps.pack_validation_failures.load(Ordering::Relaxed),
                pack_fallback_entries: ps.pack_fallback_entries.load(Ordering::Relaxed),
                last_plan_wall_ms: ps.last_plan_wall_ms.load(Ordering::Relaxed),
                plan_wall_ms_total: ps.plan_wall_ms_total.load(Ordering::Relaxed),
            },
            in_flight,
            effective_config: Some(self.effective_config.clone()),
        })
    }

    /// Upsert an in-flight compile (kunobi-ninja/kache#131). Sync and tiny —
    /// no offload needed. Prunes on the way in so the map can't accumulate
    /// ghosts even if nobody ever asks for stats.
    pub fn handle_compile_started(&self, req: CompileStartedRequest) -> Response {
        if let Ok(mut map) = self.in_flight_compiles.lock() {
            prune_in_flight(&mut map);
            // The first-tick refresh keeps the process the first register saw.
            let process = match map.get(&req.pid) {
                Some(entry) if entry.compile.started_at_ms == req.started_at_ms => entry.process,
                _ => crate::process_identity::ProcessIdentity::of(req.pid),
            };
            map.insert(
                req.pid,
                InFlightCompile {
                    compile: req,
                    process,
                },
            );
        }
        Response::ok()
    }

    /// Flush a batch of entries stored without an fsync, in the main store and
    /// in each `[cache.volumes]` shard. Uses its own store connections, as GC
    /// does, so a sweep of slow writes never holds the mutex a lookup needs.
    fn flush_pending_durability(&self) {
        Self::flush_store_durability(&self.config);
        for shard in &self.config.volume_stores {
            // Opening a shard without an index would create it on a volume
            // that may not be mounted.
            if crate::volume_gc::shard_has_index(&shard.store) {
                Self::flush_store_durability(&self.config.for_volume_store(shard, |_| None));
            }
        }
    }

    fn flush_store_durability(config: &Config) {
        let flushed = (|| -> Result<usize> {
            let store = Store::open(config)?;
            if store.pending_durability()? == 0 {
                return Ok(0);
            }
            let Some(_lock) = store.try_durability_flush_lock()? else {
                return Ok(0);
            };
            store.flush_durability(crate::cli::DURABILITY_FLUSH_BATCH)
        })();
        match flushed {
            Ok(0) => {}
            Ok(n) => tracing::debug!("flushed {n} entries to disk"),
            Err(error) => tracing::debug!("durability flush failed: {error:#}"),
        }
    }

    pub fn handle_compile_finished(&self, req: &CompileFinishedRequest) -> Response {
        if let Ok(mut map) = self.in_flight_compiles.lock()
            && let Some(entry) = map.get(&req.pid)
            && (req.started_at_ms == 0 || entry.compile.started_at_ms == req.started_at_ms)
        {
            map.remove(&req.pid);
        }
        Response::ok()
    }

    /// Snapshot the in-flight registry for stats consumers, computing
    /// elapsed/ETA from wall-clock and pruning dead entries first.
    fn in_flight_snapshot(&self) -> Vec<InFlightEntry> {
        let Ok(mut map) = self.in_flight_compiles.lock() else {
            return Vec::new();
        };
        prune_in_flight(&mut map);
        let now_ms = unix_time_ms();
        let mut entries: Vec<InFlightEntry> = map
            .values()
            .map(|InFlightCompile { compile: c, .. }| {
                let elapsed_s = now_ms.saturating_sub(c.started_at_ms) / 1000;
                let typical_s = c.typical_ms.map(|ms| ms.div_ceil(1000));
                InFlightEntry {
                    crate_name: c.crate_name.clone(),
                    root: c.root.clone(),
                    pid: c.pid,
                    elapsed_s,
                    typical_s,
                    eta_s: typical_s.map(|t| t.saturating_sub(elapsed_s)),
                }
            })
            .collect();
        // Oldest first — the entry a user is most likely waiting on.
        entries.sort_by_key(|e| std::cmp::Reverse(e.elapsed_s));
        entries
    }

    pub fn handle_hash_files(&self, req: &HashFilesRequest) -> Response {
        self.handle_hash_files_at(req, crate::cache_key::wall_clock_ns)
    }

    fn handle_hash_files_warmup(&self, req: &HashFilesRequest) -> Response {
        let config = self.config.clone();
        let env = crate::invocation::InvocationEnv::capture();
        let mut store = None;
        match self
            .file_hash_warmup
            .respond(&req.files, &self.file_hash_cache, move |key| {
                prepare_hash_warmup(&config, &mut store, key, &env)
            }) {
            Ok(results) => Response::ok_hash_results(results),
            Err(error) => Response::err(format!("file hash warmup rejected: {error:#}")),
        }
    }

    /// [`Self::handle_hash_files`] with the wall clock supplied.
    fn handle_hash_files_at(&self, req: &HashFilesRequest, clock: impl Fn() -> i64) -> Response {
        let mut results = Vec::with_capacity(req.files.len());

        for file in &req.files {
            let key = FileHashCacheKey {
                path: file.path.clone(),
                size: file.size,
                mtime_ns: file.mtime_ns,
                ctime_ns: file.ctime_ns,
                inode: file.inode,
                refs_id: file.refs_id,
            };

            if let Ok(cache) = self.file_hash_cache.lock()
                && crate::cache_key::file_stamp_memo_eligible(
                    file.inode,
                    file.refs_id,
                    cfg!(windows),
                )
                && let Some(hash) = cache.get(&key).cloned()
            {
                results.push(HashFileResult {
                    path: file.path.clone(),
                    size: file.size,
                    mtime_ns: file.mtime_ns,
                    ctime_ns: file.ctime_ns,
                    inode: file.inode,
                    refs_id: file.refs_id,
                    hash: Some(hash),
                    cache_hit: true,
                    bytes_hashed: 0,
                    error: None,
                });
                continue;
            }

            // Read before the stats below, so it is no later than the moment
            // either of them saw the stamp.
            let observed_ns = clock();
            match crate::cache_key::FileFingerprint::from_path(Path::new(&file.path)) {
                Ok(fingerprint)
                    if fingerprint.size == file.size
                        && fingerprint.mtime_ns == file.mtime_ns
                        && fingerprint.ctime_ns == file.ctime_ns
                        && fingerprint.inode == file.inode
                        && fingerprint.refs_id == file.refs_id => {}
                Ok(_) => {
                    results.push(HashFileResult {
                        path: file.path.clone(),
                        size: file.size,
                        mtime_ns: file.mtime_ns,
                        ctime_ns: file.ctime_ns,
                        inode: file.inode,
                        refs_id: file.refs_id,
                        hash: None,
                        cache_hit: false,
                        bytes_hashed: 0,
                        error: Some("file metadata changed before hashing".into()),
                    });
                    continue;
                }
                Err(e) => {
                    results.push(HashFileResult {
                        path: file.path.clone(),
                        size: file.size,
                        mtime_ns: file.mtime_ns,
                        ctime_ns: file.ctime_ns,
                        inode: file.inode,
                        refs_id: file.refs_id,
                        hash: None,
                        cache_hit: false,
                        bytes_hashed: 0,
                        error: Some(e.to_string()),
                    });
                    continue;
                }
            }

            // A stamp that had changed within the settle window when it was
            // observed can be kept by a second write in the same tick, so
            // its hash goes back to this caller and is remembered nowhere.
            let settled =
                crate::cache_key::file_stamp_memo_eligible(file.inode, file.refs_id, cfg!(windows))
                    && crate::cache_key::stamp_is_settled(
                        &crate::cache_key::FileFingerprint {
                            path: file.path.clone(),
                            size: file.size,
                            mtime_ns: file.mtime_ns,
                            ctime_ns: file.ctime_ns,
                            inode: file.inode,
                            refs_id: file.refs_id,
                        },
                        observed_ns,
                    );

            // #281: hold the store mutex only for the cheap cache lookup and
            // record; run the blake3 read of the whole file OUTSIDE the lock so
            // it can't stall a concurrent RemoteCheck's `import_restored_entry`.
            let path = Path::new(&file.path);
            let computed: anyhow::Result<(String, bool, u64)> =
                match self.with_store(|store| Ok(store.file_hash_lookup(path))) {
                    Ok(crate::cache_key::FileHashLookup::Hit(hash)) => Ok((hash, true, 0)),
                    Ok(crate::cache_key::FileHashLookup::NeedsHash(fp)) => {
                        crate::cache_key::hash_file(path).map(|hash| {
                            // The lookup took its own stamp, after `observed_ns`.
                            if crate::cache_key::stamp_is_settled(&fp, observed_ns) {
                                // Brief re-lock just to persist the result.
                                let _ = self.with_store(|store| {
                                    store.file_hash_record(&fp, &hash);
                                    Ok(())
                                });
                            }
                            (hash, false, file.size.max(0) as u64)
                        })
                    }
                    Ok(crate::cache_key::FileHashLookup::Uncacheable) => {
                        crate::cache_key::hash_file(path)
                            .map(|hash| (hash, false, file.size.max(0) as u64))
                    }
                    Err(e) => Err(e),
                };

            match computed {
                Ok((hash, cache_hit, bytes_hashed)) => {
                    remember_ready_file_hash(
                        &self.file_hash_cache,
                        &key,
                        &hash,
                        settled,
                        crate::cache_key::FileFingerprint::from_path,
                    );

                    results.push(HashFileResult {
                        path: file.path.clone(),
                        size: file.size,
                        mtime_ns: file.mtime_ns,
                        ctime_ns: file.ctime_ns,
                        inode: file.inode,
                        refs_id: file.refs_id,
                        hash: Some(hash),
                        cache_hit,
                        bytes_hashed,
                        error: None,
                    });
                }
                Err(e) => results.push(HashFileResult {
                    path: file.path.clone(),
                    size: file.size,
                    mtime_ns: file.mtime_ns,
                    ctime_ns: file.ctime_ns,
                    inode: file.inode,
                    refs_id: file.refs_id,
                    hash: None,
                    cache_hit: false,
                    bytes_hashed: 0,
                    error: Some(e.to_string()),
                }),
            }
        }

        Response::ok_hash_results(results)
    }

    /// Handle a GC request — pure logic against the store.
    pub fn handle_gc(&self, req: &GcRequest) -> Response {
        let policy = match resolve_gc_request(req, self.config.gc_max_age_hours) {
            Ok(policy) => policy,
            Err(e) => return Response::err(format!("invalid GC request: {e}")),
        };
        match self.run_gc(policy, GcDriver::Requested) {
            Ok(report) if report.total.skipped => Response::ok_gc_skipped(report.breakdown()),
            Ok(report) => Response::ok_gc(report.total.entries_evicted, report.breakdown()),
            Err(e) => Response::err(format!("gc failed: {e}")),
        }
    }

    /// Read-only clients never send uploads, so one reaching a read-only
    /// daemon comes from a writable build whose upload is skipped. Warn at
    /// most once per window, not once per artifact.
    pub(crate) fn warn_readonly_upload_skipped(&self) {
        let due = warn_window_open(
            &mut self
                .readonly_skip_warned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            Instant::now(),
            Duration::from_secs(crate::wrapper::WARN_SESSION_SECS),
        );
        if due {
            tracing::warn!("{}", readonly_upload_skip_message());
        }
    }

    #[cfg(test)]
    pub(crate) fn readonly_skip_warned_at(&self) -> Option<Instant> {
        *self
            .readonly_skip_warned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Handle an upload job. If the upload queue is available, pushes to it (non-blocking).
    /// Otherwise falls back to direct upload (used in tests).
    pub async fn handle_upload(self: &Arc<Self>, job: &UploadJob) -> Response {
        if !crate::cache_key::is_valid_cache_key(&job.key) {
            return Response::err("invalid cache key");
        }
        if !crate::cache_key::is_valid_crate_name(&job.crate_name) {
            return Response::err("invalid crate name");
        }
        if self.config.remote_readonly {
            self.warn_readonly_upload_skipped();
            tracing::debug!(
                crate_name = job.crate_name,
                key = key_prefix(&job.key),
                "remote uploads disabled (read-only mode)"
            );
            return Response::ok();
        }

        if self.config.remote.is_none() {
            return Response::err("no remote configured");
        }
        // Intent publication blocks on the cross-process GC lock (a
        // concurrent sweep can hold it for seconds) plus store open and
        // `std::fs` work — park it on the blocking pool like the other
        // store-touching handlers (#281) instead of an async worker.
        let normalized_job = match persist_upload_job_async(&self.config, job).await {
            Ok(job) => job,
            Err(error) => {
                return Response::err(format!("persisting upload intent failed: {error:#}"));
            }
        };

        // If upload buffer is set up (server mode), push to it for async processing
        if let Some(tx) = self.upload_tx() {
            return self.enqueue_upload_job(tx, normalized_job).await;
        }

        if self.upload_queue_closed.load(Ordering::Relaxed) {
            return Response::err("upload queue closed");
        }

        // Fallback: direct upload (no queue available). `do_upload` owns
        // breaker admission and semaphore acquisition so callers can never
        // hold a permit while waiting for breaker recovery/retry.
        self.do_upload(&normalized_job).await
    }

    async fn enqueue_upload_job(
        &self,
        tx: tokio::sync::mpsc::UnboundedSender<UploadJob>,
        mut job: UploadJob,
    ) -> Response {
        loop {
            let mut pending = self.pending_uploads.write().await;
            if pending.contains(&job.key) {
                return Response::ok();
            }
            // A previous worker may have retired the intent after this handler
            // persisted it. Re-publish outside the shared lock, then check again
            // before enqueueing. Retirement holds this same lock through unlink.
            if !upload_spool_path(&self.config, &job.key).exists() {
                drop(pending);
                job = match persist_upload_job_async(&self.config, &job).await {
                    Ok(job) => job,
                    Err(error) => {
                        return Response::err(format!(
                            "persisting upload intent failed: {error:#}"
                        ));
                    }
                };
                continue;
            }
            pending.insert(job.key.clone());
            return match tx.send(job) {
                Ok(()) => Response::ok(),
                Err(error) => {
                    pending.remove(&error.0.key);
                    Response::err("upload queue closed")
                }
            };
        }
    }

    async fn retire_upload_job(&self, key: &str) -> Result<()> {
        self.retire_upload_job_with(key, |parent| {
            crate::atomic::fsync_dir(&parent).context("flushing upload spool removal")
        })
        .await
    }

    async fn retire_upload_job_with<F>(&self, key: &str, flush: F) -> Result<()>
    where
        F: FnOnce(PathBuf) -> Result<()> + Send + 'static,
    {
        let parent = {
            let mut pending = self.pending_uploads.write().await;
            let result = unlink_upload_job(&self.config, key);
            pending.remove(key);
            result?
        };
        // Only unlink must be ordered against enqueue. A slow directory flush
        // must neither hold the shared pending lock nor block a Tokio worker.
        if let Some(parent) = parent {
            tokio::task::spawn_blocking(move || flush(parent))
                .await
                .context("upload intent removal flush task failed")??;
        }
        Ok(())
    }

    /// Execute an upload directly (used by upload queue workers).
    pub async fn do_upload(self: &Arc<Self>, job: &UploadJob) -> Response {
        let key_short = key_prefix(&job.key);
        if !crate::cache_key::is_valid_cache_key(&job.key) {
            return Response::err("invalid cache key");
        }
        if !crate::cache_key::is_valid_crate_name(&job.crate_name) {
            return Response::err("invalid crate name");
        }
        if self.config.remote_readonly {
            // Reached by startup replay: the queued intent is then retired.
            self.warn_readonly_upload_skipped();
            tracing::debug!(
                crate_name = job.crate_name,
                key = key_short,
                "skipping upload (read-only mode)"
            );
            return Response::ok();
        }

        let Some(remote) = &self.config.remote else {
            return Response::err("no remote configured");
        };
        let _write_epoch = self
            .negative_keys
            .begin_write(&job.key)
            .expect("validated upload key must admit a knowledge epoch");
        let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);

        let Some(head_breaker) = self.remote_breaker.try_acquire(RemoteOperation::UploadHead)
        else {
            self.transfer_counters
                .uploads_suppressed
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                crate_name = job.crate_name,
                key = key_short,
                "deferring upload — write breaker is degraded"
            );
            return Response::err("retryable: write breaker open");
        };

        let remote_cache = match deadline
            .run("upload backend initialization", self.cache_remote())
            .await
        {
            Ok(b) => b,
            Err(e) => {
                let class = classify_remote_error(&e);
                head_breaker.failure(class, &format!("{e:#}"));
                tracing::warn!(
                    crate_name = job.crate_name,
                    key = key_short,
                    "remote backend init failed: {e:#}"
                );
                return if class.is_retryable() {
                    Response::err(format!("retryable: remote backend init failed: {e:#}"))
                } else {
                    Response::err(format!("remote backend init failed: {e:#}"))
                };
            }
        };
        let plan = crate::remote_plan::RemotePlanner::new(&self.config)
            .plan(crate::remote_plan::RemoteWorkload::BackgroundUpload);

        let head_queue_start = Instant::now();
        let head_semaphore = match deadline
            .run("upload HEAD queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await
        {
            Ok(permit) => permit,
            Err(error) => {
                let class = classify_remote_error(&error);
                head_breaker.failure(class, &format!("{error:#}"));
                return Response::err("retryable: upload HEAD queue deadline");
            }
        };
        let already_exists = deadline
            .run(
                "upload HEAD",
                remote_cache.exists_entry(&job.key, &job.crate_name),
            )
            .await;
        drop(head_semaphore);
        let _head_queue_ms = head_queue_start.elapsed().as_millis() as u64;
        let already_exists = match already_exists {
            Ok(exists) => exists,
            Err(e) => {
                let class = classify_remote_error(&e);
                head_breaker.failure(
                    class,
                    &format!("upload exists check failed ({class:?}): {e:#}"),
                );
                return if class.is_retryable() {
                    Response::err(format!("retryable: upload HEAD failed: {e:#}"))
                } else {
                    Response::err(format!("upload HEAD failed: {e:#}"))
                };
            }
        };
        head_breaker.success();

        if already_exists {
            self.note_key_present(&job.key, &job.crate_name).await;
            if let Err(error) = remove_upload_job(&self.config, &job.key) {
                tracing::warn!("failed to retire completed upload intent: {error:#}");
            }
            self.transfer_counters
                .uploads_skipped
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                crate_name = job.crate_name,
                key = key_short,
                "skipping upload — already in remote"
            );
            return Response::ok();
        }

        if remote_cache.backend_is_anonymous() {
            // Nothing below would reach the network: an anonymous backend
            // skips every write, so this is a skipped upload, not a
            // completed one. The key cache stays untouched (nothing was
            // written, so the key must not flip positive), no bytes are
            // recorded and no transfer event is emitted; the intent retires
            // like any other terminal skip.
            self.transfer_counters
                .uploads_skipped
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                crate_name = job.crate_name,
                key = key_short,
                "skipping upload — anonymous backend has no credentials"
            );
            if let Err(error) = remove_upload_job(&self.config, &job.key) {
                tracing::warn!("failed to retire skipped upload intent: {error:#}");
            }
            return Response::ok();
        }

        tracing::debug!(
            crate_name = job.crate_name,
            key = key_short,
            remote = %remote.describe(),
            "starting remote upload"
        );

        let entry_dir = PathBuf::from(&job.entry_dir);
        let blobs_dir = self.config.store_dir().join("blobs");
        let started_at_unix_ms = unix_time_ms();
        let start = Instant::now();
        let Some(put_breaker) = self.remote_breaker.try_acquire(RemoteOperation::UploadPut) else {
            self.transfer_counters
                .uploads_suppressed
                .fetch_add(1, Ordering::Relaxed);
            return Response::err("retryable: write breaker open before PUT");
        };
        let upload_result = deadline
            .run(
                "upload PUT",
                remote_cache.upload_entry(
                    &job.key,
                    &job.crate_name,
                    &entry_dir,
                    &blobs_dir,
                    self.config.compression_level,
                    deadline.at(),
                ),
            )
            .await;
        match upload_result {
            Ok(ul) => {
                put_breaker.success();
                let elapsed_ms = start.elapsed().as_millis() as u64;
                let finished_at_unix_ms = unix_time_ms();
                self.transfer_counters
                    .uploads_completed
                    .fetch_add(1, Ordering::Relaxed);
                self.transfer_counters
                    .bytes_uploaded
                    .fetch_add(ul.transfer.compressed_bytes, Ordering::Relaxed);
                self.push_transfer_event(TransferEvent {
                    accounting: None,
                    prefetch: None,
                    outcome: String::new(),
                    schema: kache_protocol::TRANSFER_SCHEMA,
                    crate_name: job.crate_name.clone(),
                    direction: TransferDirection::Upload,
                    format: ul.format.to_string(),
                    cache_key: job.key.clone(),
                    object_key: String::new(),
                    compressed_bytes: ul.transfer.compressed_bytes,
                    started_at_unix_ms,
                    finished_at_unix_ms,
                    elapsed_ms,
                    network_ms: ul.transfer.network_ms,
                    semaphore_wait_ms: 0,
                    head_ms: 0,
                    request_ms: 0,
                    body_ms: 0,
                    request_count: 0,
                    original_bytes: 0,
                    decompress_ms: 0,
                    extract_ms: 0,
                    disk_io_ms: 0,
                    import_lock_wait_ms: 0,
                    import_ms: 0,
                    compression_ms: ul.transfer.compression_ms,
                    head_checks_ms: ul.transfer.head_checks_ms,
                    blobs_skipped: 0,
                    blobs_total: 0,
                    ok: true,
                    timestamp: finished_at_unix_ms / 1_000,
                })
                .await;
                // A successful PUT flips the key positive immediately:
                // key-cache insert + negative-cache invalidation (#564).
                self.note_key_present(&job.key, &job.crate_name).await;
                if let Err(error) = remove_upload_job(&self.config, &job.key) {
                    tracing::warn!("failed to retire completed upload intent: {error:#}");
                }
                self.handle_gc_hint();
                Response::ok()
            }
            Err(e) => {
                let elapsed_ms = start.elapsed().as_millis() as u64;
                let finished_at_unix_ms = unix_time_ms();
                self.transfer_counters
                    .uploads_failed
                    .fetch_add(1, Ordering::Relaxed);
                self.push_transfer_event(TransferEvent {
                    accounting: None,
                    prefetch: None,
                    outcome: String::new(),
                    schema: kache_protocol::TRANSFER_SCHEMA,
                    crate_name: job.crate_name.clone(),
                    direction: TransferDirection::Upload,
                    format: plan.transfer_format().to_string(),
                    cache_key: job.key.clone(),
                    object_key: String::new(),
                    compressed_bytes: 0,
                    started_at_unix_ms,
                    finished_at_unix_ms,
                    elapsed_ms,
                    network_ms: 0,
                    semaphore_wait_ms: 0,
                    head_ms: 0,
                    request_ms: 0,
                    body_ms: 0,
                    request_count: 0,
                    original_bytes: 0,
                    decompress_ms: 0,
                    extract_ms: 0,
                    disk_io_ms: 0,
                    import_lock_wait_ms: 0,
                    import_ms: 0,
                    compression_ms: 0,
                    head_checks_ms: 0,
                    blobs_skipped: 0,
                    blobs_total: 0,
                    ok: false,
                    timestamp: finished_at_unix_ms / 1_000,
                })
                .await;
                let class = classify_remote_error(&e);
                put_breaker.failure(class, &format!("remote upload failed ({class:?}): {e:#}"));
                tracing::warn!(
                    crate_name = job.crate_name,
                    key = key_short,
                    elapsed_ms,
                    "remote upload failed: {e:#}"
                );
                if class.is_retryable() {
                    Response::err(format!("retryable: upload failed: {e:#}"))
                } else {
                    Response::err(format!("upload failed: {e:#}"))
                }
            }
        }
    }

    /// Record that `key` was observed present in the remote: updates the
    /// positive key cache and clears any remembered negative result, so the
    /// two views cannot contradict each other (#564).
    async fn note_key_present(&self, key: &str, crate_name: &str) {
        self.negative_keys.confirm_present(key);
        self.key_cache
            .insert(key.to_string(), Some(crate_name))
            .await;
    }

    /// Handle a remote check: look for a cache key and download it if found.
    /// Waits for the manifest prefetch to finish first so batch downloads aren't bypassed.
    #[cfg(test)]
    pub async fn handle_remote_check(&self, req: &RemoteCheckRequest) -> Response {
        self.handle_remote_check_started_at(req, Instant::now())
            .await
    }

    /// The remote's input prediction row for a unit the wrapper has no row
    /// for (kunobi-ninja/kache#1011). No remote, a portable identity the row
    /// may not answer, a missing object and a failed or slow transfer all
    /// answer "no row": the wrapper then runs the pre-pass as before.
    async fn handle_prediction_fetch(&self, req: &PredictionFetchRequest) -> Response {
        let mut response = Response::ok();
        let Some(remote) = self.config.remote.as_ref() else {
            return response;
        };
        if !prediction_identity_is_acceptable(&req.identity) {
            return Response::err("invalid prediction identity");
        }
        // A row only saves a dependency pre-pass. Leave recovery probes to
        // demand restores rather than retrying optional work while degraded.
        let Some(breaker) = self
            .remote_breaker
            .try_acquire_speculative(RemoteOperation::PredictionGet)
        else {
            return response;
        };
        let deadline =
            prediction_fetch_deadline(Instant::now(), self.config.remote_restore_timeout_secs);
        let fetch = async {
            let backend = self.get_remote_backend().await?;
            crate::remote_layout::RemoteLayout::new(backend.as_ref(), remote)
                .download_prediction(&req.identity)
                .await
        };
        match deadline.run("prediction row fetch", fetch).await {
            Ok(row) => {
                breaker.success();
                response.prediction = row;
            }
            Err(error) => {
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{error:#}"));
                tracing::debug!("prediction row fetch failed: {error:#}");
            }
        }
        response
    }

    /// Store a portable row on the remote in the background. Acknowledged at
    /// once: the wrapper does not wait for the upload. Skipped with no remote
    /// or a read-only one, the same gate artifact uploads use.
    fn handle_prediction_publish(self: &Arc<Self>, req: PredictionPublishRequest) -> Response {
        if !publishes_predictions(&self.config) {
            // Read-only clients send no rows, so this one is a writable
            // build's.
            if self.config.remote_readonly {
                self.warn_readonly_upload_skipped();
            }
            return Response::ok();
        }
        if !prediction_identity_is_acceptable(&req.identity) {
            return Response::err("invalid prediction identity");
        }
        let daemon = Arc::clone(self);
        tokio::spawn(async move {
            let Some(remote) = daemon.config.remote.as_ref() else {
                return;
            };
            let upload = async {
                let backend = daemon.get_remote_backend().await?;
                crate::remote_layout::RemoteLayout::new(backend.as_ref(), remote)
                    .upload_prediction(&req.identity, &req.row)
                    .await
            };
            if let Err(error) = upload.await {
                tracing::debug!("prediction row upload failed: {error:#}");
            }
        });
        Response::ok()
    }

    async fn handle_remote_check_started_at(
        &self,
        req: &RemoteCheckRequest,
        request_started_at: Instant,
    ) -> Response {
        if !crate::cache_key::is_valid_cache_key(&req.key) {
            return Response::err("invalid cache key");
        }
        if !crate::cache_key::is_valid_crate_name(&req.crate_name) {
            return Response::err("invalid crate name");
        }
        let cache_dir = match remote_check_cache_dir(
            &self.config.cache_dir,
            &self.config.volume_stores,
            req.shard_dir.as_deref(),
        ) {
            Ok(dir) => dir,
            Err(msg) => return Response::err(msg),
        };
        let expected_entry_dir = remote_check_entry_dir(cache_dir, &req.key);
        if Path::new(&req.entry_dir) != expected_entry_dir {
            return Response::err("remote-check entry directory does not match daemon store");
        }

        // The same monotonic budget is handed through every stage below and
        // mirrored by the client socket wait. Socket-handler queueing happens
        // before this function, so derive both budgets from the accept-time
        // instant rather than restarting the clock at dispatch. Claiming then
        // also counts singleflight queue time against that original budget.
        let deadline = RemoteDeadline::from_millis_at(
            request_started_at,
            remote_check_budget_ms(
                self.config.remote_restore_timeout_secs,
                self.config.demand_timeout_secs,
                req.deadline_ms,
            )
            .get(),
        );
        match self.remote_checks.claim(&req.key) {
            SingleflightClaim::Follower(follower) => follower
                .wait(deadline)
                .await
                .unwrap_or_else(|| Response::found(false)),
            SingleflightClaim::AtCapacity => {
                tracing::warn!(
                    key = key_prefix(&req.key),
                    max = REMOTE_CHECK_SINGLEFLIGHT_MAX_KEYS,
                    "remote-check singleflight at capacity; treating as miss"
                );
                Response::found(false)
            }
            SingleflightClaim::Leader(leader) => {
                let response = self.handle_remote_check_leader(req, deadline).await;
                leader.complete(response.clone());
                response
            }
        }
    }

    async fn handle_remote_check_leader(
        &self,
        req: &RemoteCheckRequest,
        deadline: RemoteDeadline,
    ) -> Response {
        let cache_dir = match remote_check_cache_dir(
            &self.config.cache_dir,
            &self.config.volume_stores,
            req.shard_dir.as_deref(),
        ) {
            Ok(dir) => dir.to_path_buf(),
            Err(msg) => return Response::err(msg),
        };
        let Some(_) = &self.config.remote else {
            return Response::err("no remote configured");
        };

        let warmed = deadline
            .run("warming barrier", async {
                Ok(self.wait_for_warming(REMOTE_CHECK_WARMING_GRACE).await)
            })
            .await
            .unwrap_or(false);
        tracing::debug!(
            warmed,
            grace_ms = REMOTE_CHECK_WARMING_GRACE.as_millis(),
            "remote check warming barrier completed"
        );

        // Adaptive prefetch cancellation (#581, #583 P0.5): per-plan demand
        // tracking. Every distinct demanded key counts (candidate or not) —
        // the old daemon-lifetime counters only incremented on prefetched
        // keys, making the hit ratio 100% by construction so cancellation
        // never fired. The decision itself is `should_cancel_prefetch`,
        // which counts downloaded-but-not-yet-demanded keys as potential
        // hits (they may have been consumed via the wrapper's local store
        // path without reaching the daemon).
        {
            let is_prefetched = self.prefetched_keys.read().await.contains(&req.key);
            if is_prefetched {
                // Phase-0 telemetry: count each prefetched key as "used" once
                // (distinct keys; daemon-visible lower bound).
                if self
                    .prefetch_used_keys
                    .write()
                    .await
                    .insert(req.key.clone())
                {
                    self.prefetch_stats
                        .keys_used
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            let fire_cancel = {
                let mut plan = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
                match plan.as_mut() {
                    Some(p) => {
                        let cancel = p.record_demand(&req.key);
                        if cancel {
                            self.prefetch_cancel.send_replace(true);
                        }
                        cancel
                    }
                    None => false,
                }
            };
            if fire_cancel {
                let (demanded, hits) = {
                    let plan = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
                    plan.as_ref()
                        .map(|p| (p.demanded.len(), p.demanded_candidates.len()))
                        .unwrap_or((0, 0))
                };
                tracing::info!(
                    "adaptive prefetch cancel: {hits}/{demanded} demanded keys were plan candidates, cancelling remaining downloads"
                );
            }
        }

        if deadline.check("demand preparation").is_err() {
            return Response::found(false);
        }

        let cn = &req.crate_name;
        let head_ms = 0u64;
        let mut semaphore_wait_ms = 0u64;

        // Negative-result cache (#564): a definitive remote miss recorded
        // within the TTL answers immediately, so parallel wrappers demanding
        // the same absent key don't each pay an S3 round trip. A successful
        // upload of the key clears its entry, so this can only delay
        // visibility of another machine's upload — the same staleness class
        // the key cache's LIST refresh already has.
        if self.negative_keys.check(&req.key) {
            tracing::debug!(
                "negative cache: {} definitively missed recently, skipping remote",
                &req.key
            );
            return Response::found(false);
        }
        let knowledge = self
            .negative_keys
            .begin_observation(&req.key)
            .expect("validated remote-check key must admit a knowledge epoch");

        // A fresh authoritative index can answer a miss without transport.
        // Otherwise fetch the known pack key directly; a GET 404 is definitive
        // and the restore verifies the pack before publishing it locally.
        if self.key_cache.check(&req.key).await == Some(false) {
            let authoritative = key_cache_miss_is_authoritative(
                self.config.remote_key_cache_refresh_secs,
                self.key_cache.age().await,
            );
            if authoritative {
                tracing::debug!("key cache: {} not found (skipping remote)", &req.key);
                return Response::found(false);
            }
        }

        let remote_cache = match deadline
            .run("demand backend initialization", self.cache_remote())
            .await
        {
            Ok(b) => b,
            Err(e) => {
                let class = classify_remote_error(&e);
                return if class.is_retryable() {
                    Response::found(false)
                } else {
                    Response::err(format!("remote backend init failed: {e}"))
                };
            }
        };
        let plan = crate::remote_plan::RemotePlanner::new(&self.config)
            .plan(crate::remote_plan::RemoteWorkload::RestoreCheck);

        // Download dedup — atomically claim this key. Exactly one task per key
        // is the leader that performs the download; everyone else receives the
        // leader's per-key `Notify` and parks on it until the leader's claim
        // guard drops (success OR failure), instead of polling the map at
        // 100ms for up to 30s. Claiming under one write lock collapses the old
        // read-check-then-write window where two tasks both saw "not
        // downloading" and both downloaded (racing on the destructive
        // entry_dir remove/recreate inside extraction) (#213).
        let mut reclaimed = false;
        if let Some(notify) = claim_download(&self.downloading, &req.key).await {
            tracing::debug!("already downloading {}, waiting for completion", &req.key);
            let join_start = Instant::now();
            let join_deadline = download_join_deadline(
                tokio::time::Instant::now(),
                deadline.at().map(tokio::time::Instant::from_std),
            );
            let entry_dir = remote_check_entry_dir(&cache_dir, &req.key);
            let outcome = join_inflight_download(
                &self.downloading,
                &req.key,
                &entry_dir,
                notify,
                join_deadline,
            )
            .await;
            // Phase-0 telemetry: how often and how long RemoteCheck blocks
            // behind another task's in-flight download (total elapsed wait,
            // bumped once per waiter).
            self.prefetch_stats
                .dedup_join_waits
                .fetch_add(1, Ordering::Relaxed);
            self.prefetch_stats
                .dedup_join_wait_ms
                .fetch_add(join_start.elapsed().as_millis() as u64, Ordering::Relaxed);
            match outcome {
                JoinOutcome::Found => {
                    // `meta.json` is only a wake-up hint: extraction writes it
                    // before Store publication, and an import failure may leave
                    // residue. Only a committed Store row is a cache hit.
                    let committed = self.import_store_contains(&cache_dir, &req.key).await;
                    if committed {
                        let was_prefetched = self.prefetched_keys.read().await.contains(&req.key);
                        return Response::found_prefetched(true, was_prefetched);
                    }
                    return Response::found(false);
                }
                JoinOutcome::Reclaimed => reclaimed = true,
                JoinOutcome::GaveUp => {
                    // The join budget expired with a leader still holding the
                    // claim. Post-#613 a live claim means a task is actively
                    // downloading, so becoming a second, unclaimed writer here
                    // would race the leader's destructive extraction over the
                    // same entry_dir — the exact hazard the claim exists to
                    // prevent (#620, #213). Report a miss instead: the wrapper
                    // compiles locally (always safe), and later same-key
                    // demand keeps deduplicating behind the leader. The
                    // wrapper's RemoteCheck read timeout is far below this
                    // budget, so no live request is waiting on this response.
                    return Response::found(false);
                }
            }
        }
        // Leader path: reached only with the claim held — either the first
        // claim above succeeded or this task won the re-claim. The claim is
        // released on every exit path below (incl. panic) by Drop, which also
        // wakes all waiters. After a download the import owns it, so the claim
        // lasts until the import ends even if this request is cancelled.
        let dl_guard = DownloadingGuard::new(self.downloading.clone(), req.key.clone());

        // The previous leader may have landed the entry between our
        // pre-re-claim meta.json check and its claim release. Re-check under
        // the claim we now hold so we don't destructively re-download over
        // the freshly published entry (#620, cross-family review finding —
        // the same re-check-under-claim defence the prefetch path uses).
        if reclaimed && self.import_store_contains(&cache_dir, &req.key).await {
            let was_prefetched = self.prefetched_keys.read().await.contains(&req.key);
            return Response::found_prefetched(true, was_prefetched);
        }

        // Re-check/admit under the claim: after cooldown exactly one demand
        // GET becomes the half-open read probe.
        let Some(breaker_permit) = self.remote_breaker.try_acquire(RemoteOperation::DemandGet)
        else {
            self.transfer_counters
                .downloads_suppressed
                .fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                "remote degraded before downloading {}, treating as miss",
                &req.key
            );
            return Response::found(false);
        };

        // Acquire semaphore for download
        let semaphore_start = Instant::now();
        let semaphore_permit = match deadline
            .run("demand GET queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await
        {
            Ok(permit) => permit,
            Err(_) => {
                // No backend request ran while waiting for local capacity.
                // Dropping preserves earlier failures; an unused half-open
                // probe reopens for its normal cooldown.
                return Response::found(false);
            }
        };
        semaphore_wait_ms =
            semaphore_wait_ms.saturating_add(semaphore_start.elapsed().as_millis() as u64);

        // Download to local store using the current remote layout, bounded by
        // the restore deadline (#327): on elapse the future is dropped (which
        // cancels the in-flight request) and the wrapper gets a miss — a
        // recompile is always cheaper than an unbounded wait. A partially
        // extracted entry_dir is safe to abandon: nothing consumes it before
        // `meta.json` lands, and the next download re-extracts from scratch —
        // the same tolerance the design already has for a daemon crash
        // mid-download.
        let entry_dir = remote_check_entry_dir(&cache_dir, &req.key);
        let blobs_dir = remote_check_blobs_dir(&cache_dir);
        let started_at_unix_ms = unix_time_ms();
        let start = Instant::now();
        self.transfer_counters
            .remote_check_roundtrips
            .fetch_add(1, Ordering::Relaxed);
        let key = req.key.clone();
        let crate_name = cn.to_string();
        let deadline_at = deadline.at();
        let remote_cache = Arc::clone(&remote_cache);
        let download_result = finish_compile_remote_download(deadline, async move {
            remote_cache
                .download_entry(&key, &crate_name, &entry_dir, &blobs_dir, deadline_at)
                .await
        })
        .await;
        drop(semaphore_permit);

        match download_result {
            Ok(dl) => {
                breaker_permit.success();
                if self.negative_keys.record_present(&knowledge) {
                    self.key_cache
                        .insert(req.key.clone(), Some(cn.as_str()))
                        .await;
                }
                let import_key = req.key.clone();
                let (import_result, import_lock_wait_ms, import_ms) = self
                    .with_import_store_timed(&cache_dir, move |store| {
                        let _claim = dl_guard;
                        store.import_restored_entry(&import_key)
                    })
                    .await;
                let import_ok = match import_result {
                    Ok(()) => true,
                    Err(e) => {
                        tracing::warn!("failed to import downloaded entry {}: {e:#}", &req.key);
                        false
                    }
                };
                let elapsed_ms = start.elapsed().as_millis() as u64;
                let finished_at_unix_ms = unix_time_ms();
                if import_ok {
                    self.transfer_counters
                        .downloads_completed
                        .fetch_add(1, Ordering::Relaxed);
                } else {
                    self.transfer_counters
                        .downloads_failed
                        .fetch_add(1, Ordering::Relaxed);
                }
                // The pack crossed the wire even when local publication failed.
                self.transfer_counters
                    .bytes_downloaded
                    .fetch_add(dl.compressed_bytes, Ordering::Relaxed);
                self.push_transfer_event(TransferEvent {
                    accounting: None,
                    prefetch: None,
                    outcome: String::new(),
                    schema: kache_protocol::TRANSFER_SCHEMA,
                    crate_name: cn.to_string(),
                    direction: TransferDirection::Download,
                    format: dl.format.to_string(),
                    cache_key: req.key.clone(),
                    object_key: dl.object_key,
                    compressed_bytes: dl.compressed_bytes,
                    started_at_unix_ms,
                    finished_at_unix_ms,
                    elapsed_ms,
                    network_ms: dl.network_ms,
                    semaphore_wait_ms,
                    head_ms,
                    request_ms: dl.request_ms,
                    body_ms: dl.body_ms,
                    request_count: dl.request_count,
                    original_bytes: dl.original_bytes,
                    decompress_ms: dl.decompress_ms,
                    extract_ms: dl.extract_ms,
                    disk_io_ms: dl.disk_io_ms,
                    import_lock_wait_ms,
                    import_ms,
                    compression_ms: 0,
                    head_checks_ms: 0,
                    blobs_skipped: dl.blobs_skipped,
                    blobs_total: dl.blobs_total,
                    ok: import_ok,
                    timestamp: finished_at_unix_ms / 1_000,
                })
                .await;
                Response::found(import_ok)
            }
            Err(e) if classify_remote_error(&e) == RemoteErrorClass::Miss => {
                // GET 404 = clean miss (#485 Phase 0). Reached when a
                // key-cache positive was stale (upload evicted/GC'd) or the
                // direct-GET path raced an upload. Correct the cache so the
                // next check doesn't repeat the GET, and report a miss — the
                // wrapper compiles as usual. Not a transfer failure: the
                // remote answered, so the breaker counts it as a success, and
                // the 404 is definitive, so the negative cache remembers it
                // (#564).
                tracing::debug!("remote GET 404 for {} — treating as miss", &req.key);
                breaker_permit.success();
                if self.negative_keys.record_miss(&knowledge) {
                    self.key_cache.remove(&req.key).await;
                }
                Response::found(false)
            }
            Err(e) => {
                let elapsed_ms = start.elapsed().as_millis() as u64;
                let finished_at_unix_ms = unix_time_ms();
                self.transfer_counters
                    .downloads_failed
                    .fetch_add(1, Ordering::Relaxed);
                self.push_transfer_event(TransferEvent {
                    accounting: None,
                    prefetch: None,
                    outcome: String::new(),
                    schema: kache_protocol::TRANSFER_SCHEMA,
                    crate_name: cn.to_string(),
                    direction: TransferDirection::Download,
                    format: plan.transfer_format().to_string(),
                    cache_key: req.key.clone(),
                    object_key: String::new(),
                    compressed_bytes: 0,
                    started_at_unix_ms,
                    finished_at_unix_ms,
                    elapsed_ms,
                    network_ms: 0,
                    semaphore_wait_ms,
                    head_ms,
                    request_ms: 0,
                    body_ms: 0,
                    request_count: 0,
                    original_bytes: 0,
                    decompress_ms: 0,
                    extract_ms: 0,
                    disk_io_ms: 0,
                    import_lock_wait_ms: 0,
                    import_ms: 0,
                    compression_ms: 0,
                    head_checks_ms: 0,
                    blobs_skipped: 0,
                    blobs_total: 0,
                    ok: false,
                    timestamp: finished_at_unix_ms / 1_000,
                })
                .await;
                // Transport failures can degrade remote health. Exhausting
                // Kache's own budget leaves health unchanged. Both return a
                // miss so the wrapper can compile locally.
                let class = classify_remote_error(&e);
                breaker_permit
                    .failure(class, &format!("remote download failed ({class:?}): {e:#}"));
                if class.is_retryable() {
                    tracing::warn!(
                        "remote download of {} failed after {elapsed_ms}ms — treating as miss",
                        &req.key
                    );
                    return Response::found(false);
                }
                Response::err(format!("remote download failed: {e}"))
            }
        }
    }

    /// Handle a batch remote check concurrently.
    #[cfg(test)]
    pub async fn handle_batch_remote_check(
        self: &Arc<Self>,
        req: &BatchRemoteCheckRequest,
    ) -> Response {
        self.handle_batch_remote_check_started_at(req, Instant::now())
            .await
    }

    async fn handle_batch_remote_check_started_at(
        self: &Arc<Self>,
        req: &BatchRemoteCheckRequest,
        request_started_at: Instant,
    ) -> Response {
        let futures: Vec<_> = req
            .checks
            .iter()
            .map(|check| self.handle_remote_check_started_at(check, request_started_at))
            .collect();
        let results = futures::future::join_all(futures).await;
        Response::ok_batch(results)
    }

    async fn packed_prefetch_list(
        &self,
        v3: &crate::cache_remote::V3Remote,
        prefix: &str,
        receipt: &mut PrefetchReceipt,
    ) -> Result<Vec<String>> {
        let breaker = self
            .remote_breaker
            .try_acquire(RemoteOperation::PrefetchGet)
            .ok_or_else(|| anyhow::anyhow!("remote read breaker open"))?;
        let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
        let gate = deadline
            .run("pack catalog gate", async {
                self.prefetch_gate
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| anyhow::anyhow!("prefetch gate closed"))
            })
            .await?;
        let semaphore = deadline
            .run("pack catalog LIST queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await?;
        anyhow::ensure!(
            !self.prefetch_stopping.load(Ordering::Acquire),
            "daemon stopping before packed prefetch request"
        );
        receipt.event.semaphore_wait_ms = receipt.started.elapsed().as_millis() as u64;
        let network_start = Instant::now();
        self.prefetch_stats
            .pack_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let result = deadline
            .run("pack catalog LIST", async {
                receipt.event.request_count = 1;
                v3.list_prefetch_objects(prefix).await
            })
            .await;
        receipt.event.network_ms = network_start.elapsed().as_millis() as u64;
        drop(semaphore);
        drop(gate);
        match result {
            Ok(objects) => {
                receipt.accounting().list_result_count = Some(objects.len() as u64);
                receipt.finish("completed");
                breaker.success();
                Ok(objects)
            }
            Err(error) => {
                receipt.finish("error");
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("packed-prefetch LIST failed: {error:#}"));
                Err(error)
            }
        }
    }

    async fn packed_prefetch_get(
        &self,
        v3: &crate::cache_remote::V3Remote,
        key: &str,
        max_bytes: u64,
        stage: &'static str,
        receipt: &mut PrefetchReceipt,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        let breaker = self
            .remote_breaker
            .try_acquire(RemoteOperation::PrefetchGet)
            .ok_or_else(|| anyhow::anyhow!("remote read breaker open"))?;
        let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
        let gate = deadline
            .run("packed-prefetch gate", async {
                self.prefetch_gate
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| anyhow::anyhow!("prefetch gate closed"))
            })
            .await?;
        let semaphore = deadline
            .run("packed-prefetch GET queue", async {
                self.s3_semaphore
                    .acquire()
                    .await
                    .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
            })
            .await?;
        anyhow::ensure!(
            !self.prefetch_stopping.load(Ordering::Acquire),
            "daemon stopping before packed prefetch request"
        );
        receipt.event.semaphore_wait_ms = receipt.started.elapsed().as_millis() as u64;
        let network_start = Instant::now();
        self.prefetch_stats
            .pack_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let result = deadline
            .run(stage, async {
                receipt.event.request_count = 1;
                receipt.accounting().bytes_complete = false;
                v3.get_prefetch_object(key, max_bytes).await
            })
            .await;
        receipt.event.network_ms = network_start.elapsed().as_millis() as u64;
        drop(semaphore);
        drop(gate);
        match result {
            Ok(object) => {
                breaker.success();
                if let Some(object) = &object {
                    receipt.received(object);
                    self.prefetch_stats
                        .pack_bytes_downloaded
                        .fetch_add(object.body.len() as u64, Ordering::Relaxed);
                }
                if object.is_none() {
                    receipt.accounting().bytes_complete = true;
                    receipt.finish("not_found");
                }
                Ok(object)
            }
            Err(error) => {
                receipt.finish("error");
                let class = classify_remote_error(&error);
                breaker.failure(class, &format!("{stage} failed: {error:#}"));
                Err(error)
            }
        }
    }

    async fn discover_packed_catalog(
        &self,
        context: &PackPrefetchContext,
        v3: &Arc<crate::cache_remote::V3Remote>,
        prefix: &str,
        origin: &PrefetchOrigin,
    ) -> Result<Option<crate::remote_pack::CatalogObjectRef>> {
        if self.config.prefetch_catalog_head {
            let key = crate::remote_pack::catalog_head_key(prefix, &context.selector)?;
            let mut receipt = PrefetchReceipt::new(
                self.prefetch_receipts.clone(),
                origin.clone(),
                &key,
                "pack_catalog_head",
                PrefetchOperation::Get,
            );
            let Some(object) = self
                .packed_prefetch_get(
                    v3,
                    &key,
                    crate::remote_pack::MAX_CATALOG_HEAD_BYTES,
                    "packed-prefetch catalog pointer GET",
                    &mut receipt,
                )
                .await
                .ok()
                .flatten()
            else {
                return Ok(None);
            };
            let reference =
                crate::remote_pack::decode_catalog_head(prefix, &context.selector, &object.body);
            receipt.finish(if reference.is_ok() {
                "completed"
            } else {
                "validation_error"
            });
            return reference.map(Some);
        }
        let catalog_prefix = crate::remote_pack::catalog_prefix(prefix, &context.selector)?;
        let mut list_receipt = PrefetchReceipt::new(
            self.prefetch_receipts.clone(),
            origin.clone(),
            &catalog_prefix,
            "pack_catalog",
            PrefetchOperation::List,
        );
        let objects = match self
            .packed_prefetch_list(v3.as_ref(), &catalog_prefix, &mut list_receipt)
            .await
        {
            Ok(objects) => objects,
            Err(error) => {
                list_receipt.finish("error");
                tracing::debug!("packed-prefetch catalog discovery failed: {error:#}");
                return Ok(None);
            }
        };
        drop(list_receipt);
        crate::remote_pack::latest_catalog_object(prefix, &context.selector, &objects)
    }

    /// Try the manifest-level immutable pack catalog, returning candidate keys
    /// successfully imported. Other candidates can still be fetched individually.
    async fn try_packed_prefetch(
        self: &Arc<Self>,
        context: &PackPrefetchContext,
        v3: &Arc<crate::cache_remote::V3Remote>,
        remote: &crate::config::RemoteConfig,
        candidates: &[(String, String, PathBuf)],
        bytes_at_plan_start: u64,
        attribution: &PackedAttribution<'_>,
    ) -> HashSet<String> {
        let mut imported = HashSet::new();
        if !self.config.prefetch_catalog_head
            && (!self.config.remote_key_listing || self.listing_refused.load(Ordering::Relaxed))
        {
            return imported;
        }
        let wanted = candidates
            .iter()
            .map(|(key, _, _)| key.clone())
            .collect::<HashSet<_>>();
        let catalog_ref = match self
            .discover_packed_catalog(context, v3, &remote.prefix, attribution.origin)
            .await
        {
            Ok(Some(catalog)) => catalog,
            Ok(None) => {
                self.prefetch_stats
                    .pack_fallback_entries
                    .fetch_add(wanted.len() as u64, Ordering::Relaxed);
                return imported;
            }
            Err(error) => {
                tracing::warn!("packed-prefetch catalog key rejected: {error:#}");
                self.prefetch_stats
                    .pack_validation_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.prefetch_stats
                    .pack_fallback_entries
                    .fetch_add(wanted.len() as u64, Ordering::Relaxed);
                return imported;
            }
        };
        let mut catalog_receipt = PrefetchReceipt::new(
            self.prefetch_receipts.clone(),
            attribution.origin.clone(),
            &catalog_ref.object_key,
            "pack_catalog",
            PrefetchOperation::Get,
        );
        let Some(catalog_object) = self
            .packed_prefetch_get(
                v3.as_ref(),
                &catalog_ref.object_key,
                crate::remote_pack::MAX_CATALOG_BYTES as u64,
                "packed-prefetch catalog GET",
                &mut catalog_receipt,
            )
            .await
            .inspect_err(|_| catalog_receipt.finish("error"))
            .ok()
            .flatten()
        else {
            self.prefetch_stats
                .pack_fallback_entries
                .fetch_add(wanted.len() as u64, Ordering::Relaxed);
            return imported;
        };
        catalog_receipt.event.outcome = "validation_error".to_owned();
        let now_ms = unix_time_ms();
        let catalog = match crate::remote_pack::decode_catalog_for_selector(
            &catalog_object.body,
            &catalog_ref.digest,
            &context.selector,
            now_ms,
        ) {
            Ok(catalog)
                if catalog.created_at_ms == catalog_ref.created_at_ms
                    && catalog.manifest_key == context.manifest_key
                    && catalog.namespace == context.namespace
                    && catalog.shard_hashes == context.shard_hashes =>
            {
                catalog
            }
            Ok(_) => {
                tracing::warn!("packed-prefetch catalog context binding mismatch");
                self.prefetch_stats
                    .pack_validation_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.prefetch_stats
                    .pack_fallback_entries
                    .fetch_add(wanted.len() as u64, Ordering::Relaxed);
                return imported;
            }
            Err(error) => {
                tracing::warn!("packed-prefetch catalog validation failed: {error:#}");
                self.prefetch_stats
                    .pack_validation_failures
                    .fetch_add(1, Ordering::Relaxed);
                self.prefetch_stats
                    .pack_fallback_entries
                    .fetch_add(wanted.len() as u64, Ordering::Relaxed);
                return imported;
            }
        };

        // Parsing owns the catalog data. Release its download reservation
        // before scheduling pack GETs against the same memory budget.
        catalog_receipt.finish("completed");
        drop(catalog_receipt);
        drop(catalog_object);
        let selected = catalog
            .packs
            .iter()
            .filter(|pack| {
                pack.entries
                    .iter()
                    .any(|entry| wanted.contains(&entry.cache_key))
            })
            .collect::<Vec<_>>();
        let already_spent = self
            .prefetch_stats
            .bytes_downloaded
            .load(Ordering::Relaxed)
            .saturating_sub(bytes_at_plan_start);
        let mut reserved = 0u64;
        let admitted = selected
            .into_iter()
            .filter(|pack| {
                if self.config.prefetch_max_bytes == 0 {
                    return true;
                }
                let fits = pack.pack_bytes
                    <= self
                        .config
                        .prefetch_max_bytes
                        .saturating_sub(already_spent.saturating_add(reserved));
                if fits {
                    reserved = reserved.saturating_add(pack.pack_bytes);
                }
                fits
            })
            .cloned()
            .collect::<Vec<_>>();
        use futures::StreamExt as _;
        let mut fetched = futures::stream::iter(admitted)
            .map(|pack_ref| async move {
                let pack_key =
                    crate::remote_pack::pack_object_key(&remote.prefix, &pack_ref.digest);
                let key = match pack_key {
                    Ok(key) => key,
                    Err(error) => {
                        tracing::warn!("packed-prefetch pack key rejected: {error:#}");
                        self.prefetch_stats
                            .pack_validation_failures
                            .fetch_add(1, Ordering::Relaxed);
                        return (pack_ref, None);
                    }
                };
                let mut receipt = PrefetchReceipt::new(
                    self.prefetch_receipts.clone(),
                    attribution.origin.clone(),
                    &key,
                    "pack",
                    PrefetchOperation::Get,
                );
                let object = match self
                    .packed_prefetch_get(
                        v3.as_ref(),
                        &key,
                        pack_ref.pack_bytes,
                        "packed-prefetch pack GET",
                        &mut receipt,
                    )
                    .await
                {
                    Ok(Some(object)) => Some((object, receipt)),
                    Ok(None) => None,
                    Err(_) => {
                        receipt.finish("error");
                        None
                    }
                };
                (pack_ref, object)
            })
            .buffer_unordered(prefetch_concurrency_cap(self.config.s3_concurrency));

        let mut verified = Vec::new();
        let mut receipts = Vec::new();
        // Consume each body as it arrives. Retaining completed bodies while
        // waiting for another GET can fill the budget and block that GET.
        while let Some((pack_ref, pack_object)) = fetched.next().await {
            let Some((pack_object, receipt)) = pack_object else {
                continue;
            };
            let pack_index = receipts.len();
            receipts.push(receipt);
            let receipt = &mut receipts[pack_index];
            let decoded = match crate::remote_pack::decode_catalog_pack(
                &pack_object.body,
                &pack_ref,
                crate::remote_pack::DEFAULT_MAX_PACK_BYTES,
            ) {
                Ok(decoded) => decoded,
                Err(error) => {
                    receipt.finish("validation_error");
                    tracing::warn!("packed-prefetch pack validation failed: {error:#}");
                    self.prefetch_stats
                        .pack_validation_failures
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            };
            self.transfer_counters
                .downloads_completed
                .fetch_add(1, Ordering::Relaxed);
            self.transfer_counters
                .bytes_downloaded
                .fetch_add(pack_object.body.len() as u64, Ordering::Relaxed);
            self.prefetch_stats
                .bytes_downloaded
                .fetch_add(pack_object.body.len() as u64, Ordering::Relaxed);

            for entry in decoded.entries {
                let key = &entry.descriptor.cache_key;
                let entry_index = receipt.accounting().entries.len();
                receipt.accounting().entries.push(PackedEntryTransfer {
                    cache_key: key.clone(),
                    crate_name: entry.descriptor.crate_name.clone(),
                    compressed_bytes: entry.payload.len() as u64,
                    prefetch: attribution.for_key(key),
                    outcome: "cancelled".to_owned(),
                    ..Default::default()
                });
                let entry_dir = self.entry_dir_for(key);
                if !try_claim_packed_download(&self.downloading, key, &entry_dir).await {
                    receipt.accounting().entries[entry_index].outcome =
                        "already_present_or_inflight".to_owned();
                    continue;
                }
                let guard = DownloadingGuard::new(self.downloading.clone(), key.clone());
                match crate::remote_layout::extract_verified_prefetch_entry(
                    key,
                    &entry.descriptor.crate_name,
                    &entry.descriptor.meta_digest,
                    entry.payload,
                    &entry_dir,
                    None,
                    self.config.restore_max_size,
                ) {
                    Ok(extracted) => verified.push((extracted, guard, pack_index, entry_index)),
                    Err(error) => {
                        receipt.accounting().entries[entry_index].outcome =
                            "validation_error".to_owned();
                        tracing::warn!(
                            key = key_prefix(key),
                            "packed-prefetch entry validation failed: {error:#}"
                        );
                        self.prefetch_stats
                            .pack_validation_failures
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }

        let (verified, claims): (Vec<_>, Vec<_>) = verified
            .into_iter()
            .map(|(entry, guard, pack_index, entry_index)| {
                ((entry, pack_index, entry_index), guard)
            })
            .unzip();
        let batch = verified
            .iter()
            .map(|(entry, _, _)| entry.restored.clone())
            .collect::<Arc<[_]>>();
        if !batch.is_empty() {
            let import_start = Instant::now();
            let import_batch = Arc::clone(&batch);
            let imported_batch = self.import_packed_batch(import_batch, claims).await;
            match imported_batch {
                Ok(_) => {
                    let completed_at_ms = unix_time_ms();
                    let original_bytes = verified
                        .iter()
                        .map(|(entry, _, _)| entry.original_bytes)
                        .sum::<u64>();
                    let extract_ms = verified
                        .iter()
                        .map(|(entry, _, _)| entry.extract_ms)
                        .sum::<u64>();
                    // No await before every successfully imported entry has its
                    // exact availability boundary, including other packs in this batch.
                    let import_ms = import_start.elapsed().as_millis() as u64;
                    // One shared batch import: charge its duration once, to
                    // the first imported pack, rather than once per object.
                    receipts[verified[0].1].event.import_ms = import_ms;
                    for (entry, pack_index, entry_index) in &verified {
                        let receipt = &mut receipts[*pack_index];
                        charge_packed_import(
                            &mut receipt.event,
                            entry.original_bytes,
                            entry.extract_ms,
                        );
                        let logical = &mut receipt.accounting().entries[*entry_index];
                        logical.finished_at_ms = completed_at_ms;
                        logical.outcome = "completed".to_owned();
                        let key = &entry.restored.cache_key;
                        imported.insert(key.clone());
                        let mut plan = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
                        if let Some(plan) = plan.as_mut() {
                            plan.record_download_from(
                                &logical.prefetch,
                                key,
                                logical.compressed_bytes,
                            );
                        }
                    }
                    self.prefetch_stats
                        .downloads_completed
                        .fetch_add(batch.len() as u64, Ordering::Relaxed);
                    tracing::info!(
                        entries = batch.len(),
                        original_bytes,
                        extract_ms,
                        import_ms = import_start.elapsed().as_millis() as u64,
                        "packed-prefetch batch imported"
                    );
                }
                Err(error) => {
                    tracing::warn!("packed-prefetch batch import failed: {error:#}");
                    self.prefetch_stats
                        .pack_validation_failures
                        .fetch_add(1, Ordering::Relaxed);
                    for (_, pack_index, entry_index) in &verified {
                        receipts[*pack_index].accounting().entries[*entry_index].outcome =
                            "import_error".to_owned();
                    }
                }
            }
        }
        for receipt in &mut receipts {
            // A body that failed whole-pack validation has no trustworthy entries.
            if receipt.event.outcome == "validation_error" {
                continue;
            }
            let failed = receipt.accounting().entries.iter().any(|entry| {
                entry.outcome == "validation_error" || entry.outcome == "import_error"
            });
            receipt.finish(if failed { "import_error" } else { "completed" });
        }
        drop(receipts);
        for (entry, _, _) in &verified {
            if imported.contains(&entry.restored.cache_key) {
                self.note_key_present(&entry.restored.cache_key, &entry.restored.meta.crate_name)
                    .await;
            }
        }
        drop(verified);

        if !imported.is_empty() {
            const MAX_PREFETCHED_KEYS: usize = 50_000;
            let mut prefetched = self.prefetched_keys.write().await;
            if prefetched.len().saturating_add(imported.len()) >= MAX_PREFETCHED_KEYS {
                prefetched.clear();
                self.prefetch_used_keys.write().await.clear();
            }
            prefetched.extend(imported.iter().cloned());
        }
        self.prefetch_stats.pack_fallback_entries.fetch_add(
            wanted.difference(&imported).count() as u64,
            Ordering::Relaxed,
        );
        imported
    }

    /// Own each independently scheduled task; receivers let coordinators
    /// enforce their concurrency cap without owning or detaching child handles.
    fn spawn_prefetch_task(
        &self,
        origin: PrefetchOrigin,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let mut tasks = self
            .prefetch_tasks
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        while tasks.try_join_next().is_some() {}
        if self.prefetch_stopping.load(Ordering::Acquire) {
            self.cancel_prefetch_plan(&origin);
            return None;
        }
        let (completed, receiver) = tokio::sync::oneshot::channel();
        let guard = PrefetchTaskGuard {
            origin: Some(origin),
            cancellations: self.prefetch_cancellations.clone(),
        };
        tasks.spawn(async move {
            task.await;
            guard.complete();
            let _ = completed.send(());
        });
        Some(receiver)
    }

    fn stop_prefetch_admission(&self) {
        self.prefetch_stopping.store(true, Ordering::Release);
    }

    fn record_rejected_prefetch_candidates(&self, remaining: impl Iterator) {
        self.prefetch_stats
            .keys_cancelled
            .fetch_add(1 + remaining.count() as u64, Ordering::Relaxed);
    }

    fn cancel_prefetch_plan(&self, origin: &PrefetchOrigin) {
        let mut slot = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(plan) = slot.as_mut()
            && plan.session_id == origin.session_id
            && plan.plan_id == origin.plan_id
            && plan.plan_source == origin.source
            && (self.prefetch_stopping.load(Ordering::Acquire) || *self.prefetch_cancel.borrow())
        {
            plan.cancelled = true;
        }
    }

    /// Stop admission, drain, then abort and join actual tasks before the
    /// summary. Include imports whose async callers were already cancelled.
    /// The timeout bounds waiting; started blocking work cannot be preempted.
    /// Inline Store opening, extraction and filesystem I/O can still prevent
    /// an async task from yielding; this is not a bound on synchronous I/O.
    async fn finish_prefetch_shutdown(self: &Arc<Self>, timeout: Duration) -> bool {
        self.stop_prefetch_admission();
        let mut tasks = std::mem::take(
            &mut *self
                .prefetch_tasks
                .lock()
                .unwrap_or_else(|p| p.into_inner()),
        );
        let timed_out = tokio::time::timeout(timeout, async {
            while tasks.join_next().await.is_some() {}
            self.import_tasks.wait().await;
        })
        .await
        .is_err();
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}

        let pending_imports = self.import_tasks.active.load(Ordering::Acquire);
        let imports_pending = pending_imports != 0;
        if imports_pending {
            tracing::warn!(
                pending_imports,
                "blocking remote imports still running after prefetch drain"
            );
        }
        // Async producers have exited; persist their receipts before the
        // summary. Outstanding blocking imports keep the summary incomplete.
        let receipts_complete = self.finish_prefetch_receipts().await;
        let cancellations = std::mem::take(
            &mut *self
                .prefetch_cancellations
                .lock()
                .unwrap_or_else(|p| p.into_inner()),
        );
        for origin in &cancellations.origins {
            self.cancel_prefetch_plan(origin);
        }
        let plan = self
            .active_plan
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if let Some(mut plan) = plan {
            let incomplete = !receipts_complete
                || timed_out
                || imports_pending
                || cancellations.overflowed
                || cancellations.origins.iter().any(|origin| {
                    plan.session_id == origin.session_id
                        && plan.plan_id == origin.plan_id
                        && plan.plan_source == origin.source
                });
            plan.cancelled |= incomplete;
            let daemon = self.clone();
            let reason = if timed_out || imports_pending {
                "shutdown_timeout"
            } else {
                "shutdown"
            };
            let writer = tokio::task::spawn_blocking(move || {
                daemon.emit_plan_summary(plan, reason, incomplete);
            });
            // Timing out does not cancel a blocking fsync. The runtime's
            // existing shutdown timeout remains the last resort for disk I/O.
            if tokio::time::timeout(Duration::from_secs(5), writer)
                .await
                .is_err()
            {
                tracing::warn!("shutdown summary write is still blocked on local I/O");
            }
        }
        timed_out || imports_pending
    }

    /// Handle a prefetch request through an owned background coordinator.
    pub async fn handle_prefetch(self: &Arc<Self>, req: &PrefetchRequest) -> Response {
        self.handle_prefetch_with_context(req, None, Instant::now())
            .await
    }

    async fn handle_prefetch_with_context(
        self: &Arc<Self>,
        req: &PrefetchRequest,
        pack_context: Option<PackPrefetchContext>,
        plan_started_at: Instant,
    ) -> Response {
        if self.prefetch_stopping.load(Ordering::Acquire) {
            if let Some(origin) = &req.origin {
                self.cancel_prefetch_plan(origin);
            }
            return Response::ok();
        }
        if !self.config.prefetch_enabled {
            tracing::debug!("prefetch request ignored: speculative prefetch disabled");
            return Response::ok();
        }
        let Some(remote) = &self.config.remote else {
            return Response::err("no remote configured");
        };

        let origin = req.origin.clone().unwrap_or_else(|| PrefetchOrigin {
            source: "unscoped".to_string(),
            ..PrefetchOrigin::default()
        });
        let init_deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
        let v3_remote = match init_deadline
            .run("prefetch backend initialization", self.v3_remote())
            .await
        {
            Ok(v3_remote) => v3_remote,
            Err(error) => return Response::err(format!("remote backend init failed: {error:#}")),
        };
        let v3_remote = Arc::clone(v3_remote);
        let remote_cache: Arc<dyn crate::cache_remote::CacheRemote> = v3_remote.clone();
        let bytes_at_plan_start = self.prefetch_stats.bytes_downloaded.load(Ordering::Relaxed);

        // Filter to keys that need downloading: (cache_key, crate_name, entry_dir)
        let mut keys_to_fetch: Vec<(String, String, PathBuf)> = Vec::new();
        let downloading_guard = self.downloading.read().await;
        for (key, crate_name) in &req.keys {
            if !crate::cache_key::is_valid_cache_key(key)
                || !crate::cache_key::is_valid_crate_name(crate_name)
            {
                tracing::warn!(
                    key = key_prefix(key),
                    "prefetch: skipping request key with invalid cache_key/crate_name"
                );
                continue;
            }
            let entry_dir = self.entry_dir_for(key);
            if entry_dir.exists() {
                continue;
            }
            if downloading_guard.contains_key(key) {
                continue;
            }
            // Explicit prefetch candidates are treated as authoritative. Negative
            // key-cache knowledge is only used during discovery paths, not to veto
            // planner- or caller-supplied keys here.
            keys_to_fetch.push((key.clone(), crate_name.clone(), entry_dir));
        }
        drop(downloading_guard);

        // Explicitly requested whole-remote warm (#615). Never inferred from an
        // empty candidate list: that made "nothing to prefetch" mean "download
        // the bucket".
        if req.warm_all {
            let deadline = RemoteDeadline::from_secs(self.config.remote_restore_timeout_secs);
            let s3_keys = if let Some(breaker) = self
                .remote_breaker
                .try_acquire(RemoteOperation::WarmAllList)
            {
                let result = self
                    .list_warm_all_keys(remote_cache.as_ref(), origin.clone(), deadline)
                    .await;
                match result {
                    Ok(keys) => {
                        breaker.success();
                        Some(keys)
                    }
                    Err(error) => {
                        let class = classify_remote_error(&error);
                        breaker.failure(class, &format!("{error:#}"));
                        None
                    }
                }
            } else {
                None
            };
            for (key, crate_name) in s3_keys.unwrap_or_default() {
                if !crate::cache_key::is_valid_cache_key(&key)
                    || !crate::cache_key::is_valid_crate_name(&crate_name)
                {
                    tracing::warn!(
                        key = key_prefix(&key),
                        "prefetch: skipping listing key with invalid cache_key/crate_name"
                    );
                    continue;
                }
                let entry_dir = self.entry_dir_for(&key);
                if !entry_dir.exists() {
                    keys_to_fetch.push((key, crate_name, entry_dir));
                }
            }
        }

        // Key budget (kunobi-ninja/kache#616). Applied AFTER the filters above,
        // so the budget bounds work actually to be done rather than being spent
        // on candidates that are already local or already in flight.
        let offered = keys_to_fetch.len();
        let dropped_over_key_budget =
            prefetch_key_budget_overflow(offered, self.config.prefetch_max_keys);
        if dropped_over_key_budget > 0 {
            keys_to_fetch.truncate(offered - dropped_over_key_budget);
        }

        let count = keys_to_fetch.len();
        if count == 0 {
            tracing::info!("prefetch: nothing to fetch");
            return Response::ok();
        }

        // Never silently truncate: a plan cut short by a budget must not look
        // like a plan that had nothing more to offer (#616).
        if dropped_over_key_budget > 0 {
            self.prefetch_stats
                .keys_over_budget
                .fetch_add(dropped_over_key_budget as u64, Ordering::Relaxed);
            tracing::warn!(
                offered,
                admitted = count,
                dropped = dropped_over_key_budget,
                max_keys = self.config.prefetch_max_keys,
                "prefetch: plan truncated by the key budget"
            );
        }

        // Candidates are deliberately NOT claimed here (kunobi-ninja/kache#613).
        // Claiming the whole plan up front put every candidate in `downloading`
        // before any of them was being downloaded, so a wrapper demanding a key
        // deep in the plan parked on its `Notify` for up to
        // `DOWNLOAD_JOIN_BUDGET` waiting for a leader that had not started —
        // and never reached the point of taking one of the S3 permits the
        // prefetch cap reserves for demand. Each task claims its own key
        // immediately before downloading it instead, so demand never queues
        // behind speculation.

        let candidate_sources = req.candidate_sources.clone();
        let ranks: HashMap<String, u64> = req
            .keys
            .iter()
            .enumerate()
            .rev()
            .map(|(rank, (key, _))| (key.clone(), rank as u64))
            .collect();

        // Spawn a single coordinator task with bounded concurrency
        let daemon = Arc::clone(self);
        let remote_config = (*remote).clone();
        let cancel_rx = self.prefetch_cancel.subscribe();
        self.spawn_prefetch_task(origin.clone(), async move {
            if daemon.prefetch_stopping.load(Ordering::Acquire) {
                daemon.cancel_prefetch_plan(&origin);
                daemon
                    .prefetch_stats
                    .keys_cancelled
                    .fetch_add(keys_to_fetch.len() as u64, Ordering::Relaxed);
                return;
            }
            if let Some(context) = pack_context.as_ref() {
                let packed = daemon
                    .try_packed_prefetch(
                        context,
                        &v3_remote,
                        &remote_config,
                        &keys_to_fetch,
                        bytes_at_plan_start,
                        &PackedAttribution {
                            origin: &origin,
                            ranks: &ranks,
                            sources: &candidate_sources,
                        },
                    )
                    .await;
                daemon.flush_prefetch_receipts();
                keys_to_fetch.retain(|(key, _, _)| !packed.contains(key));
            }

            let mut in_flight = futures::stream::FuturesUnordered::new();
            // Speculative prefetch is capped BELOW the S3 permit pool so an
            // interactive RemoteCheck can always acquire a permit without
            // queueing behind a wall of prefetch downloads (#485 Phase 0).
            // A fixed cap (not an available_permits snapshot, which raced
            // whatever happened to be free at spawn time): total minus a
            // reserve of 1/4 of the pool, at least 1, at most 4. With the
            // default 16 permits prefetch uses at most 12, leaving 4 for
            // on-demand traffic; a 1-permit pool degrades to no reservation.
            let max_concurrent = prefetch_concurrency_cap(daemon.config.s3_concurrency);

            // Byte and time budgets (#616). Both bound what this plan may still
            // START; work already in flight is left to finish, because
            // cancelling a live download throws away bytes already paid for.
            //
            // The byte budget is therefore SOFT: overshoot is bounded by what
            // was in flight when it tripped, at most `max_concurrent` objects.
            // A hard cap needs counted, cancellable reads in the backend.
            let byte_budget = daemon.config.prefetch_max_bytes;
            let bytes_at_start = bytes_at_plan_start;
            let deadline = match daemon.config.prefetch_deadline_secs {
                0 => None,
                secs => Some(Instant::now() + Duration::from_secs(secs)),
            };

            let mut keys_iter = keys_to_fetch.into_iter().peekable();
            while let Some((key, crate_name, entry_dir)) = keys_iter.next() {
                if let Some(deadline) = deadline
                    && Instant::now() >= deadline
                {
                    let dropped = 1 + keys_iter.count() as u64;
                    daemon
                        .prefetch_stats
                        .keys_over_budget
                        .fetch_add(dropped, Ordering::Relaxed);
                    tracing::warn!(
                        dropped,
                        deadline_secs = daemon.config.prefetch_deadline_secs,
                        "prefetch: plan truncated by the time budget"
                    );
                    break;
                }

                {
                    let spent = daemon
                        .prefetch_stats
                        .bytes_downloaded
                        .load(Ordering::Relaxed)
                        .saturating_sub(bytes_at_start);
                    if prefetch_byte_budget_exhausted(byte_budget, spent) {
                        let dropped = 1 + keys_iter.count() as u64;
                        daemon
                            .prefetch_stats
                            .keys_over_budget
                            .fetch_add(dropped, Ordering::Relaxed);
                        tracing::warn!(
                            dropped,
                            spent_bytes = spent,
                            max_bytes = byte_budget,
                            in_flight = in_flight.len(),
                            "prefetch: plan truncated by the byte budget (soft: in-flight \
                             downloads still finish)"
                        );
                        break;
                    }
                }

                // Check adaptive cancellation and shutdown independently:
                // shutdown must not set the adaptive hit-rate latch.
                if daemon.prefetch_stopping.load(Ordering::Acquire) || *cancel_rx.borrow() {
                    daemon.cancel_prefetch_plan(&origin);
                    tracing::info!("prefetch: remaining candidates cancelled");
                    // Nothing to drain: an un-started candidate holds no claim
                    // (#613), so no waiter can be parked on one. Tasks already
                    // in flight keep their own `DownloadingGuard`, which wakes
                    // their waiters when it drops.
                    let cancelled = 1 + keys_iter.count() as u64;
                    daemon
                        .prefetch_stats
                        .keys_cancelled
                        .fetch_add(cancelled, Ordering::Relaxed);
                    break;
                }

                // If we're at max concurrency, wait for one to complete
                while in_flight.len() >= max_concurrent {
                    use futures::StreamExt;
                    in_flight.next().await;
                    daemon.flush_prefetch_receipts();
                }

                let sem = daemon.s3_semaphore.clone();
                let d = daemon.clone();
                let remote_cache = remote_cache.clone();
                let download_plan = crate::remote_plan::RemotePlanner::new(&d.config)
                    .plan(crate::remote_plan::RemoteWorkload::Prefetch);
                let plan_deadline = deadline;
                let mut origin = origin.clone();
                origin.candidate_rank = ranks.get(&key).copied();
                origin.candidate_source = candidate_sources.get(&key).copied().unwrap_or_default();
                let task = daemon.spawn_prefetch_task(origin.clone(), async move {
                    if d.prefetch_stopping.load(Ordering::Acquire) {
                        d.cancel_prefetch_plan(&origin);
                        d.prefetch_stats
                            .keys_cancelled
                            .fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                    let item_deadline =
                        RemoteDeadline::from_secs(d.config.remote_restore_timeout_secs)
                            .min(RemoteDeadline::from_instant(plan_deadline));
                    // The entry may have landed since planning (an interactive
                    // RemoteCheck, or another coordinator) — re-check before
                    // spending a gate slot on it.
                    if entry_dir.exists() {
                        return;
                    }
                    let knowledge = d
                        .negative_keys
                        .begin_observation(&key)
                        .expect("validated prefetch key must admit a knowledge epoch");
                    let Some(breaker_permit) =
                        d.remote_breaker.try_acquire(RemoteOperation::PrefetchGet)
                    else {
                        d.transfer_counters
                            .downloads_suppressed
                            .fetch_add(1, Ordering::Relaxed);
                        return;
                    };
                    let mut receipt = PrefetchReceipt::new(
                        d.prefetch_receipts.clone(),
                        origin.clone(),
                        "",
                        download_plan.transfer_format(),
                        PrefetchOperation::Get,
                    );
                    receipt.event.cache_key = key.clone();
                    receipt.event.crate_name = crate_name.clone();
                    // Daemon-wide speculative gate FIRST, then the shared S3
                    // permit: bounds prefetch across ALL coordinators so the
                    // interactive reserve holds even when startup prefetch
                    // overlaps a BuildStarted plan (#485, cross-family review).
                    let gate = match item_deadline
                        .run("prefetch gate queue", async {
                            d.prefetch_gate
                                .clone()
                                .acquire_owned()
                                .await
                                .map_err(|_| anyhow::anyhow!("prefetch gate closed"))
                        })
                        .await
                    {
                        Ok(permit) => permit,
                        Err(error) => {
                            let class = classify_remote_error(&error);
                            breaker_permit.failure(class, &format!("{error:#}"));
                            receipt.finish("error");
                            return;
                        }
                    };
                    let semaphore_start = Instant::now();
                    let semaphore = match item_deadline
                        .run("prefetch remote queue", async {
                            sem.acquire()
                                .await
                                .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
                        })
                        .await
                    {
                        Ok(permit) => permit,
                        Err(error) => {
                            drop(gate);
                            let class = classify_remote_error(&error);
                            breaker_permit.failure(class, &format!("{error:#}"));
                            receipt.finish("error");
                            return;
                        }
                    };
                    let semaphore_wait_ms = semaphore_start.elapsed().as_millis() as u64;
                    // Claim LAST, once this task is ready to download right
                    // now (#613): the window where a key sits claimed but
                    // idle is what made demand park behind speculation, so it
                    // is kept to the span of the download itself. Someone else
                    // holding the claim means a demand-side download is
                    // already in flight — speculation has nothing to add, so
                    // drop the candidate rather than joining the wait.
                    if claim_download(&d.downloading, &key).await.is_some() {
                        tracing::debug!("prefetch: {} already claimed, skipping", key_prefix(&key));
                        receipt.finish("skipped");
                        return;
                    }
                    // Released on every exit path below (including panic) by
                    // Drop, which also wakes anyone parked on this key. After
                    // a download the import owns it, so the claim lasts until
                    // the import ends even if this task is cancelled.
                    let dl_guard = DownloadingGuard::new(d.downloading.clone(), key.clone());
                    if d.prefetch_stopping.load(Ordering::Acquire) {
                        d.cancel_prefetch_plan(&origin);
                        d.prefetch_stats
                            .keys_cancelled
                            .fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                    // Re-check under the claim: a leader that landed the entry
                    // between the check above and this claim would otherwise be
                    // followed by a destructive re-extraction over a directory
                    // a wrapper may already be hardlinking out of.
                    if entry_dir.exists() {
                        receipt.finish("skipped");
                        return;
                    }
                    let blobs_dir = d.config.store_dir().join("blobs");
                    let started_at_unix_ms = receipt.event.started_at_unix_ms;
                    let start = receipt.started;
                    receipt.event.semaphore_wait_ms = semaphore_wait_ms;
                    let mut observer = PrefetchBackendObserver {
                        receipt: &mut receipt,
                        stats: &d.prefetch_stats,
                        transfers: &d.transfer_counters,
                        network_started: None,
                    };
                    let download_result = item_deadline
                        .run(
                            "prefetch GET and extraction",
                            remote_cache.download_entry_observed(
                                &key,
                                &crate_name,
                                &entry_dir,
                                &blobs_dir,
                                item_deadline.at(),
                                &mut observer,
                            ),
                        )
                        .await;
                    drop(semaphore);
                    drop(gate);

                    match download_result {
                        Ok(dl) => {
                            breaker_permit.success();
                            if d.negative_keys.record_present(&knowledge) {
                                d.key_cache
                                    .insert(key.clone(), Some(crate_name.as_str()))
                                    .await;
                            }
                            let import_key = key.clone();
                            let (import_result, import_lock_wait_ms, import_ms) = d
                                .with_import_store_timed(&d.config.cache_dir, move |store| {
                                    let _claim = dl_guard;
                                    store.import_restored_entry(&import_key)
                                })
                                .await;
                            let import_ok = match import_result {
                                Ok(()) => true,
                                Err(e) => {
                                    tracing::warn!("prefetch import failed for {}: {e:#}", key);
                                    false
                                }
                            };
                            let elapsed_ms = start.elapsed().as_millis() as u64;
                            let finished_at_unix_ms = unix_time_ms();
                            if import_ok {
                                d.transfer_counters
                                    .downloads_completed
                                    .fetch_add(1, Ordering::Relaxed);
                                d.prefetch_stats
                                    .downloads_completed
                                    .fetch_add(1, Ordering::Relaxed);
                            } else {
                                d.transfer_counters
                                    .downloads_failed
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            // Per-plan attribution (#583 P0.5): byte-accurate
                            // downloaded set for the session summary.
                            if import_ok {
                                let mut plan =
                                    d.active_plan.lock().unwrap_or_else(|p| p.into_inner());
                                if let Some(p) = plan.as_mut() {
                                    p.record_download_from(&origin, &key, dl.compressed_bytes);
                                }
                            }
                            receipt.event = TransferEvent {
                                accounting: receipt.event.accounting.take(),
                                prefetch: Some(origin.clone()),
                                outcome: if import_ok {
                                    "completed"
                                } else {
                                    "import_error"
                                }
                                .to_string(),
                                schema: kache_protocol::TRANSFER_SCHEMA,
                                crate_name: crate_name.clone(),
                                direction: TransferDirection::Download,
                                format: dl.format.to_string(),
                                cache_key: key.clone(),
                                object_key: dl.object_key,
                                compressed_bytes: dl.compressed_bytes,
                                started_at_unix_ms,
                                finished_at_unix_ms,
                                elapsed_ms,
                                network_ms: dl.network_ms,
                                semaphore_wait_ms,
                                head_ms: 0,
                                request_ms: dl.request_ms,
                                body_ms: dl.body_ms,
                                request_count: dl.request_count,
                                original_bytes: dl.original_bytes,
                                decompress_ms: dl.decompress_ms,
                                extract_ms: dl.extract_ms,
                                disk_io_ms: dl.disk_io_ms,
                                import_lock_wait_ms,
                                import_ms,
                                compression_ms: 0,
                                head_checks_ms: 0,
                                blobs_skipped: dl.blobs_skipped,
                                blobs_total: dl.blobs_total,
                                ok: import_ok,
                                timestamp: 0,
                            };
                            if !import_ok {
                                return;
                            }
                            // Track as prefetched for PrefetchHit attribution.
                            // Bound the set: a long-lived daemon that
                            // prefetches many distinct keys would otherwise
                            // grow it without limit. The attribution memory
                            // is purely cosmetic (PrefetchHit vs LocalHit
                            // event labelling), so clearing on overflow is
                            // harmless.
                            {
                                const MAX_PREFETCHED_KEYS: usize = 50_000;
                                let mut pf = d.prefetched_keys.write().await;
                                if pf.len() >= MAX_PREFETCHED_KEYS {
                                    pf.clear();
                                    // Keep the used-key set consistent with the
                                    // attribution set it mirrors (the counter
                                    // keeps its lifetime total).
                                    d.prefetch_used_keys.write().await.clear();
                                }
                                pf.insert(key.clone());
                            }
                        }
                        Err(e) => {
                            let class = classify_remote_error(&e);
                            receipt.finish(if class == RemoteErrorClass::Miss {
                                "not_found"
                            } else {
                                "error"
                            });
                            if class == RemoteErrorClass::Miss {
                                breaker_permit.success();
                                if d.negative_keys.record_miss(&knowledge) {
                                    d.key_cache.remove(&key).await;
                                }
                            } else {
                                tracing::warn!("prefetch download failed for {}: {e}", key);
                                breaker_permit.failure(
                                    class,
                                    &format!("prefetch download failed ({class:?}): {e:#}"),
                                );
                                d.transfer_counters
                                    .downloads_failed
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                });
                if let Some(task) = task {
                    in_flight.push(task);
                } else {
                    daemon.record_rejected_prefetch_candidates(keys_iter);
                    break;
                }
            }

            // Drain remaining
            use futures::StreamExt;
            while in_flight.next().await.is_some() {
                daemon.flush_prefetch_receipts();
            }
            let wall_ms = plan_started_at.elapsed().as_millis() as u64;
            daemon
                .prefetch_stats
                .last_plan_wall_ms
                .store(wall_ms, Ordering::Relaxed);
            daemon
                .prefetch_stats
                .plan_wall_ms_total
                .fetch_add(wall_ms, Ordering::Relaxed);
            tracing::info!(wall_ms, "prefetch: completed {} downloads", count);
        });

        tracing::info!("prefetch: queued {} downloads", count);
        Response::ok()
    }

    /// Handle a build-started hint by asking the advisory remote planner first,
    /// then falling back to the in-process planner that matches the daemon's
    /// current shard/history/key-cache heuristics.
    /// Install a new active plan, finalizing (and summarizing) any previous
    /// one as `superseded`, and reset the adaptive-cancel latch so one bad
    /// build can't poison the next (#581).
    fn install_plan(
        &self,
        session_id: &str,
        plan_id: &str,
        plan_source: &'static str,
        candidates: impl Iterator<Item = String>,
        identity_key: Option<String>,
    ) {
        if self.prefetch_stopping.load(Ordering::Acquire) {
            return;
        }
        let candidates: HashSet<String> = candidates.collect();
        let mut plan = ActivePlan::new(
            session_id.to_string(),
            plan_id.to_string(),
            plan_source,
            candidates,
            self.prefetch_stats
                .list_requests_total
                .load(Ordering::Relaxed),
            self.prefetch_stats
                .list_duration_ms_total
                .load(Ordering::Relaxed),
        );
        plan.identity_key = identity_key;
        let prev = {
            let mut slot = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
            self.prefetch_cancel.send_replace(false);
            if let Some(existing) = slot.as_mut()
                && existing.session_id == session_id
            {
                existing.plan_id = plan.plan_id;
                existing.plan_source = plan.plan_source;
                existing.candidates = plan.candidates;
                existing
                    .candidates
                    .extend(existing.manifest_candidates.iter().cloned());
                // Demands recorded against the previous candidate set, including
                // the empty placeholder, count only where they match this plan.
                existing.demanded_candidates = existing
                    .demanded
                    .intersection(&existing.candidates)
                    .cloned()
                    .collect();
                existing.cancelled = false;
                existing.last_activity_ms = plan.last_activity_ms;
                if plan.identity_key.is_some() {
                    existing.identity_key = plan.identity_key;
                }
                self.claim_manifest_candidates(existing);
                return;
            }
            self.claim_manifest_candidates(&mut plan);
            slot.replace(plan)
        };
        if let Some(prev) = prev {
            self.emit_plan_summary(prev, "superseded", false);
        }
    }

    /// Start tracking a build even when planning produces no candidates. The
    /// session still owns the exact identity needed to publish its completed
    /// events for the next cold build.
    fn ensure_active_session(&self, req: &BuildStartedRequest) {
        if req.session_id.trim().is_empty() || self.prefetch_stopping.load(Ordering::Acquire) {
            return;
        }
        let mut plan = ActivePlan::new(
            req.session_id.clone(),
            String::new(),
            "none",
            HashSet::new(),
            self.prefetch_stats
                .list_requests_total
                .load(Ordering::Relaxed),
            self.prefetch_stats
                .list_duration_ms_total
                .load(Ordering::Relaxed),
        );
        plan.identity_key = req.intent.identity_key.clone();
        let prev = {
            let mut slot = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
            match slot.as_mut() {
                Some(existing) if existing.session_id == req.session_id => {
                    if plan.identity_key.is_some() {
                        existing.identity_key = plan.identity_key;
                    }
                    self.claim_manifest_candidates(existing);
                    existing.last_activity_ms = unix_time_ms();
                    return;
                }
                _ => {
                    self.claim_manifest_candidates(&mut plan);
                    self.prefetch_cancel.send_replace(false);
                    slot.replace(plan)
                }
            }
        };
        if let Some(prev) = prev {
            self.emit_plan_summary(prev, "superseded", false);
        }
    }

    fn include_manifest_candidates(&self, plan: &mut ActivePlan, keys: HashSet<String>) {
        plan.manifest_candidates.extend(keys);
        plan.candidates
            .extend(plan.manifest_candidates.iter().cloned());
        plan.demanded_candidates = plan
            .demanded
            .intersection(&plan.candidates)
            .cloned()
            .collect();
        plan.last_activity_ms = unix_time_ms();
        if plan.cancelled
            && !self.prefetch_stopping.load(Ordering::Acquire)
            && !plan.should_cancel()
        {
            plan.cancelled = false;
            self.prefetch_cancel.send_replace(false);
        }
    }

    // Call while holding active_plan, including while installing a session,
    // so startup metadata cannot arrive between claiming and publishing it.
    fn claim_manifest_candidates(&self, plan: &mut ActivePlan) {
        let mut pending = self
            .pending_manifest_candidates
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if pending
            .as_ref()
            .is_some_and(|manifest| manifest.matches(plan))
        {
            let manifest = pending.take().expect("matching pending manifest");
            self.include_manifest_candidates(plan, manifest.keys);
        }
    }

    fn register_manifest_candidates(
        &self,
        manifest_key: String,
        keys: HashSet<String>,
        explicit_manifest_key: Option<&str>,
    ) -> Option<PrefetchOrigin> {
        let explicitly_selected = explicit_manifest_key == Some(manifest_key.as_str());
        let manifest = ManifestPrefetchCandidates {
            manifest_key,
            keys,
            explicitly_selected,
        };
        let mut slot = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(plan) = slot.as_mut()
            && manifest.matches(plan)
        {
            self.include_manifest_candidates(plan, manifest.keys);
            Some(PrefetchOrigin {
                session_id: plan.session_id.clone(),
                plan_id: plan.plan_id.clone(),
                source: plan.plan_source.into(),
                ..Default::default()
            })
        } else {
            *self
                .pending_manifest_candidates
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(manifest);
            None
        }
    }

    /// Finalize the active plan if it has been inactive for `inactivity_ms`.
    /// Called from the periodic sweep; cargo gives no positive end-of-build
    /// signal, so inactivity IS the end signal (#583 P0.5).
    pub(crate) fn finalize_inactive_plan(&self, inactivity_ms: u64) {
        if self.prefetch_stopping.load(Ordering::Acquire) {
            return;
        }
        let prev = {
            let mut slot = self.active_plan.lock().unwrap_or_else(|p| p.into_inner());
            match slot.as_ref() {
                Some(p) if unix_time_ms().saturating_sub(p.last_activity_ms) >= inactivity_ms => {
                    slot.take()
                }
                _ => None,
            }
        };
        if let Some(prev) = prev {
            self.emit_plan_summary(prev, "inactivity", false);
        }
    }

    /// Normal closure is a conservative snapshot, not a per-origin barrier.
    /// Complete precision qualification requires the drained shutdown summary.
    fn prefetch_accounting_incomplete(&self) -> bool {
        let tasks_pending = {
            let mut tasks = self
                .prefetch_tasks
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            while tasks.try_join_next().is_some() {}
            !tasks.is_empty()
        };
        let receipts_pending = {
            let queue = self
                .prefetch_receipts
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            queue.overflowed
                || queue.writing
                || !queue.events.is_empty()
                || queue.active_receipts > 0
        };
        let cancelled = {
            let cancellations = self
                .prefetch_cancellations
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            cancellations.overflowed || !cancellations.origins.is_empty()
        };
        tasks_pending
            || self.import_tasks.active.load(Ordering::Acquire) != 0
            || receipts_pending
            || cancelled
            || self.prefetch_receipt_failed.load(Ordering::Acquire)
    }

    /// Append the per-session summary to `summaries.jsonl`. Best-effort:
    /// telemetry must never fail the daemon.
    fn emit_plan_summary(&self, plan: ActivePlan, closure_reason: &str, incomplete: bool) {
        let incomplete = incomplete || self.prefetch_accounting_incomplete();
        let used_bytes = plan.used_bytes();
        let downloaded_bytes: u64 = plan.downloaded.values().sum();
        let event = crate::events::BuildSummaryEvent {
            ts: jiff::Timestamp::now(),
            schema: 2,
            incomplete,
            session_id: plan.session_id.clone(),
            root: String::new(),
            plan_source: plan.plan_source.to_string(),
            plan_id: plan.plan_id,
            closure_reason: closure_reason.to_string(),
            started_at_ms: plan.started_at_ms,
            last_activity_ms: plan.last_activity_ms,
            candidate_keys: plan.candidates.len() as u64,
            downloaded_keys: plan.downloaded.len() as u64,
            downloaded_bytes,
            used_keys: plan.used.len() as u64,
            used_bytes,
            demanded_keys: plan.demanded.len() as u64,
            demanded_candidate_keys: plan.demanded_candidates.len() as u64,
            cancelled: plan.cancelled,
            list_requests: self
                .prefetch_stats
                .list_requests_total
                .load(Ordering::Relaxed)
                .saturating_sub(plan.list_requests_at_install),
            list_duration_ms: self
                .prefetch_stats
                .list_duration_ms_total
                .load(Ordering::Relaxed)
                .saturating_sub(plan.list_duration_ms_at_install),
        };
        let path = self.config.summary_log_path();
        let shutdown = matches!(closure_reason, "shutdown" | "shutdown_timeout");
        let logged = if shutdown {
            crate::events::log_summary_durable(&path, &event)
        } else {
            crate::events::log_summary(&path, &event)
        };
        if let Err(e) = logged {
            tracing::debug!("failed to write build summary: {e}");
        }
        if shutdown {
            return;
        }
        let _ = self.maybe_publish_identity_manifest(
            plan.identity_key.as_deref(),
            plan.session_id.as_str(),
        );
    }

    /// Remember a refused listing, so catalog discovery stops listing too.
    fn record_refresher_exit(&self, exit: RefresherExit) {
        if exit == RefresherExit::ListingRefused {
            self.listing_refused.store(true, Ordering::Relaxed);
        }
    }

    /// Best-effort rank-0 publish when a session ends. Failures must not
    /// affect the daemon: the next `save-manifest` still writes the same
    /// events.
    fn maybe_publish_identity_manifest(
        &self,
        identity_key: Option<&str>,
        session_id: &str,
    ) -> bool {
        if self.prefetch_stopping.load(Ordering::Acquire) {
            return false;
        }
        let Some((identity_key, session_id)) = identity_publish_context(
            identity_key,
            session_id,
            self.config.remote.is_some(),
            self.config.remote_readonly,
        ) else {
            return false;
        };
        let config = self.config.clone();
        let publish = move || {
            if let Err(error) =
                crate::cli::save_manifest_auto_for_session(&config, &identity_key, &session_id)
            {
                tracing::debug!("identity manifest auto-publish failed: {error:#}");
            }
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(publish);
        } else {
            publish();
        }
        true
    }

    pub async fn handle_build_started(self: &Arc<Self>, req: &BuildStartedRequest) -> Response {
        self.handle_build_started_with_planner(
            req,
            crate::planner_client::resolve_prefetch_plan(&req.intent),
        )
        .await
    }

    async fn handle_build_started_with_planner<F>(
        self: &Arc<Self>,
        req: &BuildStartedRequest,
        planner_lookup: F,
    ) -> Response
    where
        F: Future<Output = Result<Option<PrefetchPlan>>>,
    {
        self.handle_build_started_with_planner_and_prefetch(
            req,
            planner_lookup,
            |daemon, prefetch_req, pack_context, plan_started_at| async move {
                daemon
                    .handle_prefetch_with_context(&prefetch_req, pack_context, plan_started_at)
                    .await
            },
        )
        .await
    }

    async fn handle_build_started_with_planner_and_prefetch<F, E, EFut>(
        self: &Arc<Self>,
        req: &BuildStartedRequest,
        planner_lookup: F,
        execute_prefetch: E,
    ) -> Response
    where
        F: Future<Output = Result<Option<PrefetchPlan>>>,
        E: Fn(Arc<Self>, PrefetchRequest, Option<PackPrefetchContext>, Instant) -> EFut,
        EFut: Future<Output = Response>,
    {
        let plan_started_at = Instant::now();
        let pack_context = PackPrefetchContext::from_intent(&req.intent);
        let Some(_remote) = &self.config.remote else {
            return Response::err("no remote configured");
        };
        self.ensure_active_session(req);
        if speculative_prefetch_disabled(self.config.prefetch_enabled) {
            tracing::debug!("build-started: speculative prefetch disabled");
            return Response::ok();
        }

        // Identity resolution only reads the small manifest metadata. Start it
        // while the advisory planner is in flight, but do not start artifact
        // downloads until the planner disposition is known. Keep the identity
        // future owned so the selected advisory plan can cancel it before
        // taking artifact-prefetch capacity.
        let mut identity_lookup = Some(Box::pin(
            crate::fallback_planner::resolve_identity_candidates_speculative(self, &req.intent),
        ));
        tokio::pin!(planner_lookup);
        let mut early_identity_resolution = None;
        // Biased toward the identity lookup: when it and the planner finish
        // together, keep the finished lookup instead of dropping it and
        // fetching the same manifest again.
        let planner_result = tokio::select! {
            biased;
            resolution = identity_lookup
                .as_mut()
                .expect("identity lookup is present")
                .as_mut() => {
                early_identity_resolution = Some(resolution);
                planner_lookup.await
            }
            result = &mut planner_lookup => result,
        };
        if early_identity_resolution.is_some() {
            identity_lookup.take();
        }

        match planner_result {
            Ok(Some(plan)) => {
                let plan_id = plan.plan_id.clone();
                let planner = plan.planner.clone();
                match plan.disposition {
                    PrefetchDisposition::Execute if plan.candidates.is_empty() => {
                        tracing::warn!(
                            plan_id = ?plan_id,
                            planner = ?planner,
                            "build-started: planner returned execute with no candidates, falling back to local planning"
                        );
                    }
                    PrefetchDisposition::Execute => {
                        // The speculative metadata GET may hold both a
                        // prefetch-gate permit and an S3 permit. Cancel it
                        // before artifact prefetch so lookahead cannot reduce
                        // the capacity available to the selected plan.
                        drop(identity_lookup.take());
                        let mut prefetch_req = prefetch_from_plan(plan);
                        prefetch_req.origin = Some(PrefetchOrigin {
                            session_id: req.session_id.clone(),
                            plan_id: plan_id.clone().unwrap_or_default(),
                            source: "advisory".to_string(),
                            candidate_rank: None,
                            candidate_source: kache_core::CandidateSource::Unknown,
                        });
                        let candidate_count = prefetch_req.keys.len();
                        self.install_plan(
                            &req.session_id,
                            plan_id.as_deref().unwrap_or(""),
                            "advisory",
                            prefetch_req.keys.iter().map(|(k, _)| k.clone()),
                            req.intent.identity_key.clone(),
                        );
                        let resp = execute_prefetch(
                            Arc::clone(self),
                            prefetch_req,
                            pack_context.clone(),
                            plan_started_at,
                        )
                        .await;
                        if resp.ok {
                            self.prefetch_stats
                                .plans_advisory
                                .fetch_add(1, Ordering::Relaxed);
                            self.prefetch_stats
                                .last_plan_candidates
                                .store(candidate_count as u64, Ordering::Relaxed);
                            tracing::info!(
                                plan_id = ?plan_id,
                                planner = ?planner,
                                candidate_count,
                                "build-started: using advisory planner plan"
                            );
                            return resp;
                        }
                        tracing::warn!(
                            plan_id = ?plan_id,
                            planner = ?planner,
                            "build-started: planner plan execution failed, falling back to local planning"
                        );
                    }
                    PrefetchDisposition::UseFallback => {
                        tracing::debug!(
                            plan_id = ?plan_id,
                            planner = ?planner,
                            "build-started: planner requested fallback to local planning"
                        );
                    }
                    PrefetchDisposition::DoNothing => {
                        drop(identity_lookup.take());
                        tracing::info!(
                            plan_id = ?plan_id,
                            planner = ?planner,
                            "build-started: planner explicitly requested no prefetch"
                        );
                        return Response::ok();
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                tracing::warn!(
                    "build-started: planner lookup failed, falling back to local planning: {e}"
                );
            }
        }

        let resolved_identity = match early_identity_resolution {
            Some(resolution) => resolution,
            None => {
                // Fallback is now selected. Cancel unresolved speculative
                // work and retry its exact keys through ordinary demand
                // admission, including after an advisory execution failure.
                drop(identity_lookup.take());
                crate::fallback_planner::retry_identity_with_ordinary_admission(&req.intent).await
            }
        };
        let fallback_plan = match crate::fallback_planner::build_prefetch_plan_with_identity(
            self,
            &req.intent,
            resolved_identity,
        )
        .await
        {
            Ok(plan) => plan,
            Err(e) => return Response::err(format!("fallback planning failed: {e}")),
        };

        if fallback_plan.candidates.is_empty() {
            tracing::debug!(
                "build-started: nothing to prefetch ({} crate names checked)",
                req.intent.crate_names.len()
            );
            return Response::ok();
        }

        tracing::info!(
            "build-started: using fallback planner with {} candidates for {} crates",
            fallback_plan.candidates.len(),
            req.intent.crate_names.len()
        );
        self.prefetch_stats
            .plans_fallback
            .fetch_add(1, Ordering::Relaxed);
        self.prefetch_stats
            .last_plan_candidates
            .store(fallback_plan.candidates.len() as u64, Ordering::Relaxed);

        let mut prefetch_req = prefetch_from_plan(fallback_plan);
        prefetch_req.origin = Some(PrefetchOrigin {
            session_id: req.session_id.clone(),
            plan_id: String::new(),
            source: "fallback".to_string(),
            candidate_rank: None,
            candidate_source: kache_core::CandidateSource::Unknown,
        });
        self.install_plan(
            &req.session_id,
            "",
            "fallback",
            prefetch_req.keys.iter().map(|(k, _)| k.clone()),
            req.intent.identity_key.clone(),
        );
        self.handle_prefetch_with_context(&prefetch_req, pack_context, plan_started_at)
            .await
    }

    /// Claim the hinted sweep. False while one is queued or running: that
    /// sweep measures the store when it starts, so it covers this hint too.
    fn claim_gc_hint(&self) -> bool {
        !self.gc_hint_pending.swap(true, Ordering::SeqCst)
    }

    /// Stage the target directory's recorded executables in the background;
    /// the wrapper that hinted does not wait.
    fn handle_prestage(self: &Arc<Self>, req: &PrestageRequest) -> Response {
        let cache_dir = self.config.cache_dir.clone();
        let store_dir = self.config.store_dir();
        let target_dir = PathBuf::from(&req.target_dir);
        tokio::task::spawn_blocking(move || {
            crate::prestage::stage(&cache_dir, &target_dir, |hash| {
                crate::store::blob_path_in_store_dir(&store_dir, hash)
            });
        });
        Response::ok()
    }

    /// A wrapper's size-pressure hint: acknowledge now, sweep on the blocking
    /// pool (#281). One sweep, where the wrapper's own worker sweeps twice:
    /// that worker exits and has no later chance at entries a live build
    /// pins, while the daemon sweeps again on the next hint or upload after
    /// the backoff.
    fn handle_gc_hint(self: &Arc<Self>) -> Response {
        if self.claim_gc_hint() {
            let daemon = Arc::clone(self);
            tokio::task::spawn_blocking(move || daemon.run_hinted_sweep());
        }
        Response::ok()
    }

    /// A delegated compiler already resolved its cache policy. Keep that
    /// snapshot when it requests eviction after a put. The wrapper's shared
    /// throttle limits requests; each sweep also takes the store's gc.lock.
    pub(crate) fn request_gc_for_invocation(self: &Arc<Self>, config: Config) {
        let daemon = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            if let Err(error) = daemon.sweep_invocation_under_size_pressure(&config) {
                tracing::warn!("invocation GC sweep failed: {error:#}");
            }
        });
    }

    fn sweep_invocation_under_size_pressure(&self, config: &Config) -> Result<()> {
        let main = self.sweep_shard_under_size_pressure(config);
        crate::volume_gc::run_on_volume_shards(config, |shard| {
            self.sweep_shard_under_size_pressure(shard)
        });
        main
    }

    fn run_hinted_sweep(&self) {
        // Released on unwind too, or one panic would swallow every later hint.
        struct Release<'a>(&'a AtomicBool);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        let _release = Release(&self.gc_hint_pending);
        if let Err(e) = self.sweep_under_size_pressure() {
            tracing::warn!("hinted GC sweep failed: {e:#}");
        }
    }

    /// The sweep behind the post-upload check and wrapper hints, of the main
    /// store and then each `[cache.volumes]` shard. A shard's failure is
    /// logged and never fails the main store's sweep.
    fn sweep_under_size_pressure(&self) -> Result<()> {
        let main = self.sweep_main_under_size_pressure();
        crate::volume_gc::run_on_volume_shards(&self.config, |shard| {
            self.sweep_shard_under_size_pressure(shard)
        });
        main
    }

    /// One shard's size-pressure sweep, under that shard's `gc.lock`.
    fn sweep_shard_under_size_pressure(&self, shard: &Config) -> Result<()> {
        crate::disk_recovery::run(shard);
        let store = Store::open(shard)?;
        let Some(_gc_lock) = store.try_gc_lock()? else {
            tracing::debug!(
                "gc.lock of shard {} held by another GC; skipping size-pressure eviction",
                shard.cache_dir.display()
            );
            return Ok(());
        };
        let size = store.physical_size()?;
        self.size_pressure_sweep_if_due(shard, size)
    }

    /// The main store's size-pressure sweep. Skips when another driver holds
    /// `gc.lock`, the store is under the trigger, or the backoff holds; each
    /// costs a lock attempt and one size query.
    fn sweep_main_under_size_pressure(&self) -> Result<()> {
        crate::disk_recovery::run(&self.config);
        let Some((_gc_lock, size)) = self.with_store(|store| {
            let Some(lock) = store.try_gc_lock()? else {
                return Ok(None);
            };
            // The size check is cheap; release the daemon's Store mutex
            // before the long eviction scan and per-entry removals.
            Ok(Some((lock, store.physical_size()?)))
        })?
        else {
            tracing::debug!("gc.lock held by another GC; skipping size-pressure eviction");
            return Ok(());
        };
        self.size_pressure_sweep_if_due(&self.config, size)
    }

    /// Sweep the store of `config`, now at `size`, if the shared trigger
    /// says a sweep is due. Caller holds that store's `gc.lock`.
    fn size_pressure_sweep_if_due(&self, config: &Config, size: u64) -> Result<()> {
        if !crate::wrapper::auto_gc_sweep_due(config, size) {
            return Ok(());
        }
        // Under gc.lock like every driver, so the totals cannot race.
        let store = Store::open(config)?;
        let stats = self.automatic_size_pass(config, &store, size)?;
        if let Err(e) = crate::report::record_gc_run(
            config,
            "daemon",
            crate::store::SweepOrigin::Automatic,
            &stats,
        ) {
            tracing::warn!("recording size-pressure GC run: {e:#}");
        }
        Ok(())
    }

    /// The size pass of an automatic sweep the shared trigger found due.
    /// Records where the store ended, so a sweep that could not clear the
    /// pressure backs off every automatic driver. Caller holds `gc.lock`.
    fn automatic_size_pass(
        &self,
        config: &Config,
        store: &Store,
        size: u64,
    ) -> Result<crate::store::GcStats> {
        tracing::info!(
            "store {} size {} over the automatic trigger (max {}), running LRU eviction",
            config.cache_dir.display(),
            size,
            config.max_size
        );
        let started = Instant::now();
        let mut stats = store.evict_for(crate::store::SweepOrigin::Automatic)?;
        stats.duration_ms = started.elapsed().as_millis() as u64;
        if let Ok(after) = store.physical_size() {
            crate::wrapper::record_auto_gc_outcome(config, after, stats.bytes_held);
        }
        Ok(stats)
    }

    /// The size pass of a full sweep. A requested `kache gc` always runs it
    /// and leaves the backoff alone. The timer runs it only when the shared
    /// trigger says a sweep is due; its age and duplicate passes are not
    /// size pressure and stay on schedule.
    fn size_pass(
        &self,
        config: &Config,
        driver: GcDriver,
        store: &Store,
    ) -> Result<crate::store::GcStats> {
        if driver == GcDriver::Requested {
            return store.evict();
        }
        let size = store.physical_size()?;
        if !crate::wrapper::auto_gc_sweep_due(config, size) {
            tracing::info!("periodic GC: size pass not due (under the trigger or backing off)");
            return Ok(crate::store::GcStats::default());
        }
        self.automatic_size_pass(config, store, size)
    }

    /// Sweep the main store, then each `[cache.volumes]` shard with its own
    /// budget (kunobi-ninja/kache#974). The report describes the main store.
    /// Each store's `gc.lock` is its own: a shard another GC holds is skipped,
    /// and a busy main store does not stop the shards from being swept.
    fn run_gc(&self, policy: GcPolicy, driver: GcDriver) -> Result<GcRunReport> {
        let report = self.run_gc_store(&self.config, policy, driver)?;
        crate::volume_gc::run_on_volume_shards(&self.config, |shard| {
            self.run_gc_store(shard, policy, driver)
        });
        Ok(report)
    }

    /// Sweep each store independently. Only lock contention schedules a retry.
    fn periodic_gc(&self, pending: Option<Vec<PathBuf>>) -> Vec<PathBuf> {
        let stores = pending.unwrap_or_else(|| {
            let mut seen = HashSet::new();
            std::iter::once(&self.config.cache_dir)
                .chain(self.config.volume_stores.iter().map(|shard| &shard.store))
                .filter(|path| seen.insert(*path))
                .cloned()
                .collect()
        });
        let policy = GcPolicy::Automatic {
            max_age_hours: self.config.gc_max_age_hours,
        };
        let mut held = Vec::new();
        for path in stores {
            // A volume can disappear or change between attempts. Check before
            // opening its store and compute its budget on the mounted filesystem.
            let config = if path == self.config.cache_dir {
                self.config.clone()
            } else if crate::volume_gc::shard_has_index(&path) {
                self.config
                    .for_store_dir(&path, crate::volume_gc::filesystem_bytes)
            } else {
                tracing::info!(store = %path.display(), "periodic GC: skipping volume shard with no index");
                continue;
            };
            match self.run_gc_store(&config, policy, GcDriver::Periodic) {
                Ok(report) if report.total.skipped => held.push(path),
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(store = %path.display(), "periodic GC failed: {error:#}")
                }
            }
        }
        held
    }

    /// Core GC logic for the store of `config` with an explicit policy and
    /// per-policy result accounting. Holds that store's `gc.lock`.
    fn run_gc_store(
        &self,
        config: &Config,
        policy: GcPolicy,
        driver: GcDriver,
    ) -> Result<GcRunReport> {
        let start = Instant::now();
        let mode = policy.mode();
        // Cross-process GC mutual exclusion (kunobi-ninja/kache#326): if another
        // GC driver holds gc.lock, automatic sweeps skip. Requested sweeps
        // wait so a startup sweep cannot discard the requested age policy.
        // GC may scan and remove thousands of entries. Use its own connection
        // so daemon lookups and uploads can still reach the main Store mutex.
        // SQLite and gc.lock continue to serialize the actual writes.
        let gc_store = Store::open(config)?;
        let _gc_lock = match driver {
            GcDriver::Requested => gc_store.acquire_gc_lock()?,
            GcDriver::Periodic => match gc_store.try_gc_lock()? {
                Some(lock) => lock,
                None => {
                    tracing::info!("gc.lock held by another GC; skipping this run");
                    return Ok(GcRunReport::skipped(mode));
                }
            },
        };
        let (dedup_stats, evict_stats, age_evict_stats, incremental_cleaned, orphan_stats) =
            (|| -> Result<_> {
                let store = &gc_store;
                // Backfill content_hash for legacy entries
                let backfilled = store.backfill_content_hashes().unwrap_or(0);
                if backfilled > 0 {
                    tracing::info!("backfilled {backfilled} content hashes");
                }

                // Backfill rebuild cost for entries written before it was
                // indexed (#594), so a value-aware policy has data to work with.
                let costs = store.backfill_compile_times().unwrap_or(0);
                if costs > 0 {
                    tracing::info!("backfilled {costs} compile times");
                }

                // Backfill entry→blob rows for entries written before the
                // table existed (#608), so eviction can rank on the bytes an
                // entry would actually free.
                let mapped = store.backfill_entry_blobs().unwrap_or(0);
                if mapped > 0 {
                    tracing::info!("backfilled {mapped} entry blob maps");
                }

                match store.file_hash_cache().prune_cc_preprocess_memos() {
                    Ok((memos, inputs)) => tracing::debug!(memos, inputs, "gc: pruned C/C++ memos"),
                    Err(error) => tracing::warn!("gc: C/C++ memo pruning failed: {error}"),
                }
                // Bound the post-eviction demand log, and report what it says
                // so far: a high demand rate means eviction is discarding
                // entries the build still wants (#594).
                let pruned = store
                    .prune_tombstones(crate::store::TOMBSTONE_RETENTION_DAYS)
                    .unwrap_or(0);
                if let Ok((tracked, demanded)) = store.tombstone_stats()
                    && tracked > 0
                {
                    tracing::info!(
                        tracked,
                        demanded,
                        pruned,
                        demand_rate_pct = demanded * 100 / tracked.max(1),
                        "gc: post-eviction demand"
                    );
                }
                // The #594 policy comparison: demand rate on entries the
                // value-density shadow would have KEPT vs entries it agreed
                // to evict. A markedly higher rate on the kept cohort is the
                // evidence for flipping the live policy; comparable rates
                // are the evidence against.
                if let Ok(split) = store.shadow_demand_split()
                    && split.agreed + split.shadow_kept > 0
                {
                    tracing::info!(
                        shadow_agreed = split.agreed,
                        shadow_agreed_demanded = split.agreed_demanded,
                        shadow_kept = split.shadow_kept,
                        shadow_kept_demanded = split.shadow_kept_demanded,
                        "gc: post-eviction demand by shadow verdict (value-density, #594)"
                    );
                }
                // Both sides over the same sweeps: what each policy's
                // evictions cost in rebuilds the build later asked for.
                if let Ok(cost) = store.shadow_counterfactual()
                    && cost.shadow.evicted > 0
                {
                    tracing::info!(
                        live_evicted = cost.live.evicted,
                        live_bytes = cost.live.bytes,
                        live_demanded_compile_time_ms = cost.live.demanded_compile_time_ms,
                        shadow_evicted = cost.shadow.evicted,
                        shadow_bytes = cost.shadow.bytes,
                        shadow_demanded_compile_time_ms = cost.shadow.demanded_compile_time_ms,
                        "gc: rebuild cost of each policy's evictions (value-density, #594)"
                    );
                }

                let (dedup_stats, age_evict_stats, evict_stats) = match policy {
                    GcPolicy::ExplicitAge { hours } => (
                        crate::store::GcStats::default(),
                        store.evict_older_than(hours)?,
                        crate::store::GcStats::default(),
                    ),
                    GcPolicy::Automatic { max_age_hours } => {
                        // Expire opt-in stale entries first. Duplicate and size
                        // pressure then observe the reduced physical store and
                        // cannot evict fresh entries for pressure age already
                        // relieved.
                        let age_stats = if max_age_hours > 0 {
                            store.evict_older_than(max_age_hours)?
                        } else {
                            crate::store::GcStats::default()
                        };
                        let duplicate_stats = store
                            .evict_duplicate_entries_for(driver.sweep_origin())
                            .unwrap_or_default();
                        let size_stats = self.size_pass(config, driver, store)?;
                        (duplicate_stats, age_stats, size_stats)
                    }
                };
                if dedup_stats.entries_evicted > 0 {
                    tracing::info!("evicted {} duplicate entries", dedup_stats.entries_evicted);
                }
                if age_evict_stats.entries_evicted > 0 {
                    tracing::info!(
                        "evicted {} entries by age policy",
                        age_evict_stats.entries_evicted
                    );
                }

                let incremental_cleaned = if self.config.clean_incremental {
                    store.clean_registered_incremental_dirs().unwrap_or(0)
                } else {
                    0
                };

                // Reclaim orphaned blob files (crash mid-put, or a meta-less
                // remove_entry that couldn't decrement refcounts). The grace
                // leaves blobs a concurrent build is materializing untouched; they
                // get reclaimed on a later pass once settled.
                let orphan_stats = store
                    .sweep_orphan_blobs(ORPHAN_BLOB_GRACE)
                    .unwrap_or_default();
                // Same grace for put-phase staging snapshots abandoned by a
                // crash between staging and publish (review finding #3).
                let staging_stats = store.sweep_stale_staging(crate::store::STAGING_SWEEP_GRACE);
                let trash_removed = store.sweep_evicted_trash();
                if trash_removed > 0 {
                    tracing::info!("removed {trash_removed} items left in the eviction trash");
                }
                if staging_stats.removed > 0 {
                    tracing::info!(
                        "swept {} stale staging files ({})",
                        staging_stats.removed,
                        crate::report::format_bytes(staging_stats.bytes_reclaimed)
                    );
                }
                if orphan_stats.removed > 0 {
                    tracing::info!(
                        "swept {} of {} blobs as orphans ({} reclaimed)",
                        orphan_stats.removed,
                        orphan_stats.scanned,
                        crate::report::format_bytes(orphan_stats.bytes_reclaimed)
                    );
                }

                Ok((
                    dedup_stats,
                    evict_stats,
                    age_evict_stats,
                    incremental_cleaned,
                    orphan_stats,
                ))
            })()?;

        // Key lock files and input predictions grow with every distinct key
        // and eviction removes neither (#1126). Still under gc.lock.
        let mut housekeeping = gc_store.sweep_housekeeping();
        // Flight files grow the same way, one per missed key (scheduler/).
        if !gc_store.is_read_only() {
            let flights = crate::scheduler::sweep_stale_flights(&config.cache_dir);
            housekeeping.flights_removed = flights.removed;
            housekeeping.flights_remaining = flights.remaining;
        }
        if config.cache_dir == self.config.cache_dir {
            self.sweep_daemon_housekeeping();
        }
        tracing::info!(
            key_locks_removed = housekeeping.key_locks_removed,
            key_locks_remaining = housekeeping.key_locks_remaining,
            flights_removed = housekeeping.flights_removed,
            flights_remaining = housekeeping.flights_remaining,
            predictions_pruned = housekeeping.predictions_pruned,
            file_hashes_pruned = housekeeping.file_hashes_pruned,
            "gc: housekeeping"
        );

        if incremental_cleaned > 0 {
            tracing::info!("cleaned {incremental_cleaned} registered incremental dirs");
        }

        // Aggregate stats
        let stats = crate::store::GcStats {
            entries_evicted: dedup_stats.entries_evicted
                + evict_stats.entries_evicted
                + age_evict_stats.entries_evicted,
            bytes_freed: dedup_stats.bytes_freed
                + evict_stats.bytes_freed
                + age_evict_stats.bytes_freed
                + orphan_stats.bytes_reclaimed,
            blobs_removed: dedup_stats.blobs_removed
                + evict_stats.blobs_removed
                + age_evict_stats.blobs_removed
                + orphan_stats.removed,
            duration_ms: start.elapsed().as_millis() as u64,
            skipped: false,
            entries_pinned: gc_entries_pinned_lower_bound(
                policy,
                dedup_stats.entries_pinned,
                age_evict_stats.entries_pinned,
                evict_stats.entries_pinned,
            ),
            entries_unreclaimable: dedup_stats.entries_unreclaimable
                + evict_stats.entries_unreclaimable
                + age_evict_stats.entries_unreclaimable,
            // Only the size pass measures it.
            bytes_held: evict_stats.bytes_held,
            disk_bytes_reclaimed: dedup_stats.disk_bytes_reclaimed
                + evict_stats.disk_bytes_reclaimed
                + age_evict_stats.disk_bytes_reclaimed,
            entries_failed: dedup_stats.entries_failed
                + evict_stats.entries_failed
                + age_evict_stats.entries_failed,
            entries_locked: dedup_stats.entries_locked
                + evict_stats.entries_locked
                + age_evict_stats.entries_locked,
            entries_busy_snapshot: dedup_stats.entries_busy_snapshot
                + evict_stats.entries_busy_snapshot
                + age_evict_stats.entries_busy_snapshot,
            entries_recent_prefiltered: dedup_stats.entries_recent_prefiltered
                + evict_stats.entries_recent_prefiltered
                + age_evict_stats.entries_recent_prefiltered,
            entries_import_pinned: dedup_stats.entries_import_pinned
                + evict_stats.entries_import_pinned
                + age_evict_stats.entries_import_pinned,
            evict_write_ms: dedup_stats.evict_write_ms
                + evict_stats.evict_write_ms
                + age_evict_stats.evict_write_ms,
            housekeeping: Some(housekeeping),
        };

        tracing::info!(
            "gc complete: {} entries evicted, {} freed, {} blobs removed in {}ms",
            stats.entries_evicted,
            crate::report::format_bytes(stats.bytes_freed),
            stats.blobs_removed,
            stats.duration_ms,
        );

        // Persist GC stats for reports and machine telemetry. Still under
        // gc.lock, so the record cannot race another driver.
        if let Err(e) =
            crate::report::record_gc_run(config, "daemon", driver.sweep_origin(), &stats)
        {
            tracing::debug!(
                "gc: could not record {}: {e:#}",
                crate::report::GC_STATS_FILE
            );
        }

        Ok(GcRunReport {
            mode,
            duplicate: dedup_stats,
            age: age_evict_stats,
            size: evict_stats,
            total: stats,
        })
    }

    /// These files belong to the daemon's main cache or runtime. Only the
    /// sweep holding the main gc.lock may remove them.
    fn sweep_daemon_housekeeping(&self) {
        let now = std::time::SystemTime::now();
        let markers = crate::wrapper::prune_session_markers(
            &self.config,
            crate::wrapper::SESSION_MARKER_RETENTION,
            now,
        );
        crate::build_script::sweep_hermetic_out_dirs_for_gc(&self.config.cache_dir);
        let handoffs = crate::daemon_publish::sweep_orphaned_handoffs(
            &self.config,
            crate::store::STAGING_SWEEP_GRACE,
        );
        Self::clean_tool_version_caches(&self.config.cache_dir);
        let prestage_pruned = crate::prestage::prune(&self.config.cache_dir, now);
        tracing::info!(
            markers,
            prestage_pruned,
            handoffs_removed = handoffs.removed,
            handoff_bytes_reclaimed = handoffs.bytes_reclaimed,
            "gc: pruned daemon files"
        );
    }

    /// Remove tool-version cache files older than 7 days.
    fn clean_tool_version_caches(cache_dir: &Path) {
        let cutoff = std::time::SystemTime::now() - std::time::Duration::from_secs(7 * 24 * 3600);

        let Ok(entries) = std::fs::read_dir(cache_dir) else {
            return;
        };

        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if (name.starts_with("rustc-ver-") || name.starts_with("linker-ver-"))
                && name.ends_with(".txt")
                && let Ok(meta) = entry.metadata()
                && let Ok(modified) = meta.modified()
                && modified < cutoff
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

// ── Server (thin I/O shell) ──────────────────────────────────────

/// Run the daemon server (foreground, blocking).
pub fn run_server(
    config: &Config,
    provenance: &crate::config::ConfigFileProvenance,
    invocation: &crate::invocation::InvocationEnv,
    readiness: Option<kunobi_daemon::readiness::channel::Notifier>,
) -> Result<()> {
    // An installed service with an empty chain fails loud here and never runs
    // anonymously; an auto-spawned child in the same state exits too (a stale
    // spawn decision — clients probe before spawning). A hand-started daemon
    // warns and runs: the operator is watching and asked for it.
    refuse_anonymous_daemon_start(config)?;
    // Acquire an exclusive file lock to guarantee only one daemon process runs
    // at a time.  We use a dedicated "daemon.run.lock" (separate from the
    // "daemon.lock" that start_daemon_background uses to serialize *spawning*)
    // so the two never deadlock.
    //
    // The lock is held for the daemon's entire lifetime and is automatically
    // released when this function returns or the process exits/crashes.
    let socket_path = config.available_socket_path()?;
    let lock_path = socket_path.with_extension("run.lock");
    prepare_daemon_socket_dir(config, &socket_path)?;

    let Some(_lock) =
        kunobi_daemon::ProcessLock::try_acquire(&lock_path).context("acquiring daemon run lock")?
    else {
        tracing::info!("another daemon holds the run lock, exiting");
        return Ok(());
    };
    // Before the runtime starts its threads, each of which would otherwise
    // take an arena of its own.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if let Some(arenas) = crate::platform::limit_malloc_arenas() {
        tracing::debug!(arenas, "capped glibc's malloc arenas");
    }
    #[cfg(unix)]
    match crate::platform::raise_open_file_limit() {
        Ok(Some((before, after))) => {
            tracing::info!("raised the open-file limit from {before} to {after}");
        }
        Ok(None) => {}
        Err(error) => tracing::warn!("could not raise the open-file limit: {error}"),
    }
    #[cfg(windows)]
    if let Err(error) = crate::platform::disable_execution_speed_throttling() {
        tracing::warn!(
            "could not disable Windows execution-speed throttling for the daemon: {error}"
        );
    }
    let coord = DaemonCoordFile::for_socket(&socket_path);
    coord
        .write_phase(DaemonPhase::Starting)
        .context("writing daemon coordinator state")?;
    let _coord_guard = DaemonCoordGuard::new(coord.path.clone());

    #[cfg(not(windows))]
    let manifest_path = PathBuf::from("Cargo.lock");
    #[cfg(windows)]
    let manifest_path = crate::platform::release_daemon_working_directory(&config.runtime_dir)
        .context("releasing the build working directory")?;

    let capacity = DaemonCapacity::discover(config.daemon_execution_concurrency);
    tracing::info!(
        pipeline_requests = capacity.executions,
        rpc_handlers = capacity.connections,
        blocking_threads = capacity.blocking_threads,
        "daemon request capacity"
    );
    let rt = tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(capacity.blocking_threads)
        .enable_all()
        .build()?;

    // Here and not in `server_main`, which tests run inside a shared process.
    crate::memo_writer::enable();
    run_daemon_runtime(
        rt,
        server_main(
            config,
            provenance,
            crate::config::config_file_watcher_for(provenance, invocation),
            coord,
            readiness,
            manifest_path,
            capacity,
        ),
    )
}

fn run_daemon_runtime(
    runtime: tokio::runtime::Runtime,
    server: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    let result = runtime.block_on(server);
    // The server has already drained handlers and durable uploads. Aborting
    // GC or migration does not cancel its spawn_blocking work: dropping the
    // runtime would wait forever and keep the daemon run lock held. This is
    // the foreground daemon's exit path; the process ends after we return.
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    result
}

fn start_manifest_warming(
    daemon: &Arc<Daemon>,
    lock_path: PathBuf,
) -> Option<tokio::task::JoinHandle<()>> {
    if should_start_speculative_prefetch(
        daemon.config.remote.is_some(),
        daemon.config.prefetch_enabled,
    ) {
        let manifest_daemon = daemon.clone();
        let namespace = std::env::var("KACHE_NAMESPACE").ok();
        Some(tokio::spawn(async move {
            manifest_prefetch(&manifest_daemon, namespace.as_deref(), &lock_path).await;
            manifest_daemon.signal_warming_complete();
        }))
    } else {
        // No warming task will run when no remote exists or speculation is
        // disabled, so release exact remote checks immediately.
        daemon.signal_warming_complete();
        None
    }
}

/// One upload worker job, start to finish: retried while its outcome is
/// retryable, then its durable intent retired.
///
/// A successful upload retires the intent itself. Every other terminal outcome
/// (a permanent error such as a denied PUT, a missing local entry, read-only
/// mode) must retire it here: the intent pins its entry against every eviction
/// policy, and nothing retries it until the daemon restarts, where a permanent
/// error fails it again. Kept, such intents hold the store above its size
/// limit for as long as the remote refuses.
async fn run_upload_job(daemon: &Arc<Daemon>, job: &UploadJob) -> Response {
    run_upload_job_with_delay(daemon, job, UPLOAD_RETRY_DELAY).await
}

fn upload_retry_delay(attempt: u32, base: Duration) -> Duration {
    base.saturating_mul(1 << attempt.saturating_sub(1).min(4))
        .min(Duration::from_secs(60))
}

async fn run_upload_job_with_delay(
    daemon: &Arc<Daemon>,
    job: &UploadJob,
    retry_base: Duration,
) -> Response {
    let max_attempts = daemon.config.remote_upload_max_attempts.max(1);
    let mut attempts = 0;
    let mut retry_round = 0_u32;
    let resp = loop {
        let response = daemon.do_upload(job).await;
        if !matches!(
            response.error.as_deref(),
            Some("retryable: write breaker open" | "retryable: write breaker open before PUT")
        ) {
            attempts += 1;
        }
        if upload_result_is_terminal(response.error.as_deref()) {
            break response;
        }
        if attempts >= max_attempts {
            break Response::err(format!(
                "upload retry limit reached after {attempts} attempts: {}",
                response
                    .error
                    .as_deref()
                    .unwrap_or("unknown upload failure")
            ));
        }
        retry_round = retry_round.saturating_add(1);
        let delay = upload_retry_delay(retry_round, retry_base);
        tracing::debug!(
            key = key_prefix(&job.key),
            attempts,
            retry_after_secs = delay.as_secs(),
            "durable upload deferred"
        );
        // No S3 permit is held here: `do_upload` owns and releases
        // each permit before returning a retryable outcome.
        tokio::time::sleep(delay).await;
    };
    match daemon.retire_upload_job(&job.key).await {
        Ok(()) => {
            if let Some(error) = resp.error.as_deref() {
                tracing::warn!(
                    "upload worker: {} failed: {error}; upload intent retired, \
                     automatic reupload abandoned; local entry retained until GC",
                    job.key
                );
            }
        }
        Err(error) => {
            tracing::warn!(
                key = job.key,
                upload_error = resp.error.as_deref(),
                "failed to retire finished upload intent: {error:#}"
            );
        }
    }
    resp
}

/// Drop the shared receiver guard before the worker starts network or GC work.
async fn next_upload_job(
    receiver: &tokio::sync::Mutex<tokio::sync::mpsc::Receiver<UploadJob>>,
) -> Option<UploadJob> {
    receiver.lock().await.recv().await
}

fn upload_result_is_terminal(error: Option<&str>) -> bool {
    !error.is_some_and(|error| error.starts_with("retryable:"))
}

fn daemon_idle_timeout(seconds: u64) -> Option<Duration> {
    std::num::NonZeroU64::new(seconds).map(|seconds| Duration::from_secs(seconds.get()))
}

/// The shutdown warning for `unpublished` hand-offs the publish worker never
/// stored, or `None` when it stored them all.
fn publish_drain_warning(unpublished: usize) -> Option<String> {
    (unpublished > 0).then(|| {
        format!(
            "publish worker stalled at shutdown; {unpublished} queued hand-offs were not stored"
        )
    })
}

/// Drain accepted publications until the worker finishes or stops making
/// progress, then close the upload queue.
///
/// Accepted hand-offs hold their key locks. The worker keeps going for as long
/// as it makes progress: a job it never reaches is an entry the next build
/// compiles again. Keep uploads open during that wait so entries stored by the
/// drain can be uploaded by this daemon. If the worker stalls, close uploads
/// anyway; durable intents it records later remain available for restart.
pub(crate) async fn drain_publications_then_close_uploads(
    daemon: &Daemon,
    publish_done: tokio::sync::oneshot::Receiver<()>,
) {
    daemon.publish_queue().close();
    let publish_progress = daemon.publish_queue().progress();
    let unpublished = crate::daemon_publish::drain_publications(
        publish_done,
        &publish_progress,
        crate::daemon_publish::PUBLISH_DRAIN_STALL,
    )
    .await;
    if let Some(warning) = publish_drain_warning(unpublished) {
        tracing::warn!("{warning}");
    }
    // Graceful shutdown: drop the daemon's sender to close the unbounded buffer.
    // The caller then gives the entire enqueue + worker drain one shared 30s
    // budget. The enqueue task itself can block on a full worker channel during
    // an outage, so awaiting it outside that deadline would make restart
    // unbounded even though every queued job is already durable on disk.
    daemon.close_upload_queue();
}

/// Close admission once the config file has changed and no request is running,
/// so the daemon exits and its next start loads the new config. Returns as soon
/// as admission closes for another reason. `changed` is called once per
/// `interval`, starting one interval in, until it first returns true. Kept out
/// of `server_main` so tests can drive it.
async fn reload_when_config_changes(
    lifecycle: Arc<Lifecycle>,
    interval: Duration,
    mut changed: impl FnMut() -> bool,
) {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticks.tick().await;
    let mut change_seen = false;
    loop {
        tokio::select! {
            biased;
            _ = lifecycle.draining() => return,
            _ = ticks.tick() => {}
        }
        if !change_seen {
            if !changed() {
                continue;
            }
            change_seen = true;
            tracing::info!(
                active = lifecycle.snapshot().active,
                "config file changed on disk, restarting to reload it once running requests finish"
            );
        }
        // A drain aborts handlers that outlive the drain timeout, and that
        // fails a compile the daemon has already accepted (#1987), so wait
        // until no request is running. `Lifecycle` cannot check and close
        // admission in one step, so a request can still be admitted between
        // the check and `start_drain`, and it is handled as any drain handles
        // it. A short request finishes within the drain timeout. On Unix a
        // compile admitted then is normally sent back to compile locally
        // before `Prepared`; on Windows the daemon sends `Prepared` before it
        // looks at the drain, so that compile can fail.
        if lifecycle.snapshot().active == 0 {
            if lifecycle.start_drain() {
                tracing::info!("no request running, restarting to reload the changed config");
            }
            return;
        }
    }
}

/// The files that make this daemon reachable, as found when it started: its
/// socket, its control socket and its run lock. Deleting one leaves a daemon
/// that holds the lock and listens, but that no client can find; under a
/// service manager nothing replaces it, because the job is still running
/// (kunobi-ninja/kache#2188).
///
/// A path is compared by device and inode, so a file put back at the same
/// path also counts as lost. Paths missing at startup are not watched, and
/// on Windows (named pipes, and a lock file that cannot be deleted while it
/// is open) nothing is.
struct EndpointFiles(Vec<(PathBuf, (u64, u64))>);

impl EndpointFiles {
    fn capture(paths: impl IntoIterator<Item = PathBuf>) -> Self {
        Self(
            paths
                .into_iter()
                .filter_map(|path| endpoint_file_identity(&path).ok().map(|id| (path, id)))
                .collect(),
        )
    }

    /// The first watched path that no longer names the file captured there.
    fn lost(&self) -> Option<&Path> {
        self.0
            .iter()
            .find(|(path, id)| match endpoint_file_identity(path) {
                Ok(current) => current != *id,
                Err(error) => matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ),
            })
            .map(|(path, _)| path.as_path())
    }
}

fn endpoint_file_identity(path: &Path) -> std::io::Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path).map(|meta| (meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(std::io::ErrorKind::Unsupported.into())
    }
}

/// Close admission once `lost` reports a deleted or replaced endpoint file
/// and no request is running. Returns true when it closed admission, false
/// when admission closed for another reason first. `lost` is called once per
/// `interval`, starting one interval in, until it first returns true.
///
/// The daemon then exits with an error, so launchd's `KeepAlive` or
/// systemd's `Restart=on-failure` starts a daemon that recreates the files,
/// and an unmanaged daemon is started again by the next build.
async fn drain_when_endpoint_lost(
    lifecycle: Arc<Lifecycle>,
    interval: Duration,
    mut lost: impl FnMut() -> bool,
) -> bool {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticks.tick().await;
    let mut loss_seen = false;
    loop {
        tokio::select! {
            biased;
            _ = lifecycle.draining() => return false,
            _ = ticks.tick() => {}
        }
        if !loss_seen {
            if !lost() {
                continue;
            }
            loss_seen = true;
        }
        // Accepted requests still finish: see `reload_when_config_changes`.
        if lifecycle.snapshot().active == 0 {
            return lifecycle.start_drain();
        }
    }
}

async fn server_main(
    config: &Config,
    provenance: &crate::config::ConfigFileProvenance,
    config_changed: impl Fn() -> bool + Send + 'static,
    mut coord: DaemonCoordFile,
    readiness: Option<kunobi_daemon::readiness::channel::Notifier>,
    manifest_path: PathBuf,
    capacity: DaemonCapacity,
) -> Result<()> {
    let socket_path = config.socket_path();
    let Some(listener) = crate::transport::bind_daemon_listener(&socket_path).await? else {
        tracing::info!("another daemon owns the endpoint");
        return Ok(());
    };
    let _socket_guard = SocketCleanupGuard::new(&socket_path)?;

    let lifecycle = Arc::new(Lifecycle::default());
    let mut control = lifecycle_control::serve(config, Arc::clone(&lifecycle)).await?;
    coord.control_version = Some(kunobi_daemon::wire::VERSION);
    coord.write_phase(DaemonPhase::Starting)?;
    let endpoint_files = EndpointFiles::capture([
        socket_path.clone(),
        lifecycle_control::endpoint(config),
        daemon_run_lock_path(&socket_path),
    ]);
    let endpoint_watch_handle = tokio::spawn(drain_when_endpoint_lost(
        Arc::clone(&lifecycle),
        DAEMON_ENDPOINT_WATCH_INTERVAL,
        move || {
            let Some(path) = endpoint_files.lost() else {
                return false;
            };
            tracing::warn!(
                path = %path.display(),
                "a daemon endpoint file was deleted or replaced, so clients cannot reach this daemon; restarting once running requests finish"
            );
            true
        },
    ));

    let daemon = Arc::new(Daemon::new_with_provenance(
        config.clone(),
        provenance,
        capacity,
    ));

    tracing::info!("daemon listening on {}", socket_path.display());

    // Exclude cache dir from Time Machine / Spotlight (once, not per-crate).
    #[cfg(target_os = "macos")]
    // Fire-and-forget (#588): the tmutil half runs on a detached thread with
    // its own timeout, so daemon readiness never gates on backupd.
    let _ = crate::store::exclude_from_indexing(&config.cache_dir);

    // The daemon is the longest-lived writer of the WAL index, so a cache dir on
    // a network or guest-visible mount is worth flagging here too — its log is
    // where a user looks after the fact, and a daemonised setup may never show a
    // wrapper's stderr (kunobi-ninja/kache#415). Log-only: the wrapper owns the
    // stderr advisory and its once-per-session dedup.
    match crate::cache_fs::classify(&crate::cache_fs::probe(&config.cache_dir)) {
        crate::cache_fs::CacheFsVerdict::NotLocal { name } => tracing::warn!(
            cache_dir = %config.cache_dir.display(),
            filesystem = %name,
            "cache directory is not on host-local storage: the WAL index needs working \
             file locking and a single writing machine, and can be corrupted on a shared \
             or network mount. Set KACHE_CACHE_DIR to a local path; to share artifacts \
             between machines use a remote cache instead."
        ),
        verdict => tracing::debug!(
            cache_dir = %config.cache_dir.display(),
            ?verdict,
            "cache filesystem locality check"
        ),
    }

    // Set up two-channel upload pipeline:
    //   handler → unbounded buffer → enqueue task → bounded worker channel → workers → S3
    let (buffer_tx, mut buffer_rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    let num_workers = (config.s3_concurrency as usize).max(1);
    let (worker_tx, worker_rx) = tokio::sync::mpsc::channel::<UploadJob>(num_workers * 2);
    let worker_rx = Arc::new(tokio::sync::Mutex::new(worker_rx));

    daemon.set_upload_tx(buffer_tx.clone());

    match load_upload_jobs(config) {
        Ok(jobs) => {
            let replay_count = jobs.len();
            for job in jobs {
                if daemon.pending_uploads.write().await.insert(job.key.clone())
                    && buffer_tx.send(job).is_err()
                {
                    tracing::warn!("upload replay buffer closed during startup");
                    break;
                }
            }
            tracing::info!(replay_count, "durable upload replay scan complete");
        }
        Err(error) => tracing::warn!("failed to replay durable upload intents: {error:#}"),
    }
    // The daemon-owned sender is the lifecycle handle. Keeping this setup
    // clone alive would prevent graceful shutdown from closing the buffer.
    drop(buffer_tx);

    // Enqueue task: drains the unbounded buffer into the bounded worker channel.
    // Backpressure: send().await blocks when workers are full.
    let enqueue_handle = tokio::spawn(async move {
        while let Some(job) = buffer_rx.recv().await {
            if worker_tx.send(job).await.is_err() {
                break;
            }
        }
    });

    // Spawn upload worker tasks
    let mut upload_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    for _ in 0..num_workers {
        let rx = worker_rx.clone();
        let d = daemon.clone();
        upload_handles.push(tokio::spawn(async move {
            while let Some(job) = next_upload_job(&rx).await {
                run_upload_job(&d, &job).await;
            }
        }));
    }
    tracing::info!("started {} upload workers", num_workers);

    // Publication of compiles handed off by cc wrappers: one worker thread
    // with its own store connection, fed by a bounded queue the handler
    // fills only after it holds the key lock (see `daemon_publish`).
    let (publish_tx, publish_rx) = tokio::sync::mpsc::channel::<crate::daemon_publish::PublishJob>(
        crate::daemon_publish::PUBLISH_QUEUE_CAPACITY,
    );
    daemon.publish_queue().set_sender(publish_tx);
    let publish_done = crate::daemon_publish::spawn_publish_worker(daemon.clone(), publish_rx)
        .context("starting the publish worker")?;

    // Periodic GC task: run immediately on startup, then every 6 hours
    let gc_daemon = daemon.clone();
    // Session-summary sweep (#583 P0.5): finalize an active prefetch plan
    // once its build session has gone quiet. 60s granularity against a
    // 5-minute inactivity window is plenty; the summary lands in
    // `summaries.jsonl` where `kache report` joins it with per-crate events.
    let sweep_daemon = daemon.clone();
    let sweep_handle = tokio::spawn(async move {
        const SESSION_INACTIVITY_MS: u64 = 300_000;
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            sweep_daemon.finalize_inactive_plan(SESSION_INACTIVITY_MS);
        }
    });

    // Entries a miss or a download stored without an fsync
    // (`cache.deferred_durability`).
    // Short interval: until an entry is flushed every hit on it re-reads its
    // blobs to verify them, and the wrapper hands the work here precisely so
    // the build does not wait for the disk.
    // The index's pages, back in the page cache while the machine has room
    // for them (`index_residency`): a hit reads them before anything else,
    // and an evicted page waits for a busy disk.
    #[cfg(target_os = "linux")]
    crate::index_residency::spawn(&daemon.config.index_db_path());

    let durability_daemon = daemon.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(2));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let daemon = durability_daemon.clone();
            // Blocking: fsync per blob, off the async workers (#281).
            let _ = tokio::task::spawn_blocking(move || daemon.flush_pending_durability()).await;
        }
    });

    let gc_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(6 * 3600));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            tracing::info!("periodic GC sweep starting");
            let sweep = |stores| {
                // Offload the blocking sweep so it never stalls an async worker —
                // the accept loop and in-flight RemoteCheck stay responsive (#281).
                let gc = gc_daemon.clone();
                async move {
                    tokio::task::spawn_blocking(move || gc.periodic_gc(stores))
                        .await
                        .unwrap_or_else(|e| {
                            tracing::warn!("periodic GC task panicked: {e}");
                            Vec::new()
                        })
                }
            };
            run_periodic_gc(
                sweep,
                tokio::time::sleep,
                PERIODIC_GC_RETRY,
                PERIODIC_GC_RETRIES,
            )
            .await;
        }
    });

    // Give back the free heap that sweeps and the builds' requests leave in
    // glibc's arenas, and once more when the builds stop: see
    // `HeapTrimGate`.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let trim_daemon = daemon.clone();
        tokio::spawn(async move {
            let gate = Arc::new(Mutex::new(crate::platform::HeapTrimGate::default()));
            let mut interval = tokio::time::interval(HEAP_TRIM_CHECK_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let gate = Arc::clone(&gate);
                let daemon = trim_daemon.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    let Ok(mut gate) = gate.lock() else {
                        return;
                    };
                    let quiet = || {
                        crate::maintenance::quiet_since(
                            &daemon.request_clock,
                            daemon.gc_hint_pending.load(Ordering::Acquire),
                            || crate::scheduler::permits_in_use(&daemon.config.cache_dir),
                        )
                    };
                    if let Some(run) = gate.trim_if_due(crate::platform::resident_bytes, quiet) {
                        tracing::info!(
                            reason = run.trim.as_str(),
                            before_bytes = run.before,
                            after_bytes = run.after,
                            elapsed_ms = run.elapsed.as_millis() as u64,
                            "gave free heap back"
                        );
                    }
                })
                .await;
            }
        });
    }

    let maintenance_handle = config
        .index_auto_compact
        .then(|| crate::maintenance::spawn_periodic(config.clone(), daemon.request_clock.clone()));

    // The remote key cache only serves speculative planning. Exact-key remote
    // checks and uploads do not depend on it, so the whole-remote LIST runs
    // only when `remote_key_listing` asks for it.
    let cache_handle = if should_list_remote_keys(
        config.remote.is_some(),
        config.prefetch_enabled,
        config.remote_key_listing,
    ) {
        let cache_daemon = daemon.clone();
        let refresh_secs = config.remote_key_cache_refresh_secs;
        Some(tokio::spawn(async move {
            let remote = cache_daemon.config.remote.clone();
            let populate = || {
                let daemon = cache_daemon.clone();
                async move { populate_key_cache(&daemon).await }
            };
            let exit = run_key_cache_refresher(
                populate,
                |error| listing_was_refused(error, remote.as_ref()),
                key_cache_refresh_period(refresh_secs),
                tokio::time::sleep,
            )
            .await;
            cache_daemon.record_refresher_exit(exit);
        }))
    } else {
        None
    };

    // Manifest auto-prefetch: download manifest from S3 and prefetch expensive crates.
    // Runs once on startup — subsequent builds update the manifest via `kache save-manifest`.
    // The shared launcher also releases the warming barrier immediately when no
    // remote exists or speculative prefetch is disabled.
    let manifest_handle = start_manifest_warming(&daemon, manifest_path);

    // Background blob migration: lazily migrate legacy entries on startup
    let migration_config = config.clone();
    tokio::spawn(async move {
        let result = tokio::task::spawn_blocking(move || {
            if let Ok(store) = Store::open(&migration_config) {
                store.migrate_to_blobs(|_, _| {})
            } else {
                Err(anyhow::anyhow!("failed to open store for migration"))
            }
        })
        .await;

        if let Ok(Ok(stats)) = result
            && stats.entries_migrated > 0
        {
            tracing::info!(
                "background migration: migrated {} entries",
                stats.entries_migrated,
            );
        }
    });

    // Readiness is published only after application setup can enter the accept loop.
    control.service.mark_ready();
    coord.write_phase(DaemonPhase::Ready)?;
    daemon_became_ready(&socket_path);
    if let Some(notifier) = readiness {
        let _ = notifier.ready();
    }
    let heartbeat_coord = coord.clone();
    // Stop issuing beats and allow an in-flight beat to finish. If it outlives
    // the stop timeout, it can only refresh a Ready record this daemon owns.
    let heartbeat_stop = Arc::new(Notify::new());
    let heartbeat_handle = tokio::spawn(run_heartbeat(
        DAEMON_COORD_HEARTBEAT_INTERVAL,
        Arc::clone(&heartbeat_stop),
        move || heartbeat_coord.refresh_ready(),
    ));

    // Config watchdog: the daemon loads its config once at startup, so an edit
    // to the config file (e.g. `local_max_size`) would otherwise require a
    // manual `kache daemon stop`. Periodically re-fingerprint the active config
    // file; on a change, wait until no request is running, then schedule a
    // graceful restart so the service manager (or the next build's auto-spawn)
    // brings the daemon back up with the new config. A compile that is running
    // finishes first. This watches only the file the daemon itself resolved and
    // sends no per-client signal, so it can't thrash across projects.
    let config_watch_handle = tokio::spawn(reload_when_config_changes(
        Arc::clone(&lifecycle),
        DAEMON_CONFIG_WATCH_INTERVAL,
        config_changed,
    ));

    // Idle watchdog: exit if no connections received for this duration.
    // Prevents zombie daemons from accumulating when the user isn't building.
    // The daemon will be auto-started again on the next build.
    // Configurable via KACHE_DAEMON_IDLE_TIMEOUT or config.toml; 0 = disabled.
    let idle_timeout = daemon_idle_timeout(config.daemon_idle_timeout_secs);

    accept_loop(
        &listener,
        &daemon,
        &lifecycle,
        idle_timeout,
        CONNECTION_HANDLER_DRAIN_TIMEOUT,
        shutdown_signal(),
    )
    .await;

    gc_handle.abort();
    if let Some(h) = maintenance_handle {
        h.abort();
    }
    // Stop producers before draining the tasks and taking the final counters.
    let producers = [Some(sweep_handle), cache_handle, manifest_handle];
    for handle in producers.iter().flatten() {
        handle.abort();
    }
    for handle in producers.into_iter().flatten() {
        let _ = handle.await;
    }
    if daemon
        .finish_prefetch_shutdown(PREFETCH_SHUTDOWN_TIMEOUT)
        .await
    {
        tracing::warn!(
            "prefetch drain incomplete; async tasks joined, blocking imports may still finish"
        );
    }
    heartbeat_stop.notify_one();
    if tokio::time::timeout(HEARTBEAT_STOP_TIMEOUT, heartbeat_handle)
        .await
        .is_err()
    {
        tracing::warn!("the heartbeat's state write did not finish in time; shutting down anyway");
    }
    config_watch_handle.abort();
    let endpoint_lost = endpoint_watch_handle.await.unwrap_or(false);

    drain_publications_then_close_uploads(&daemon, publish_done).await;
    drop(daemon);
    if drain_upload_pipeline(
        enqueue_handle,
        upload_handles,
        UPLOAD_PIPELINE_DRAIN_TIMEOUT,
    )
    .await
    {
        tracing::warn!("upload drain timeout, aborting remaining upload tasks");
    }

    // Handlers and uploads are done, so the index is as idle as this daemon
    // will see it. Quiet rules only: a contended index yields at once, and a
    // large store or live index is skipped, so shutdown stays short.
    if config.index_auto_compact {
        crate::maintenance::run_at_shutdown(config.clone()).await;
    }

    control.finish().await;
    // Socket file is cleaned up by `_socket_guard` (Drop).
    anyhow::ensure!(
        !endpoint_lost,
        "daemon stopped: its socket, control socket or run lock was deleted or replaced"
    );
    tracing::info!("daemon stopped");
    Ok(())
}

/// Drain the enqueue task and workers under one deadline. Returns true when
/// the deadline fired; all unfinished tasks are aborted because their jobs are
/// already represented by durable spool intents and will replay after restart.
async fn drain_upload_pipeline(
    mut enqueue_handle: tokio::task::JoinHandle<()>,
    mut upload_handles: Vec<tokio::task::JoinHandle<()>>,
    timeout: Duration,
) -> bool {
    let drain_deadline = tokio::time::sleep(timeout);
    tokio::pin!(drain_deadline);
    let mut timed_out = false;

    tokio::select! {
        _ = &mut enqueue_handle => {}
        _ = &mut drain_deadline => {
            timed_out = true;
        }
    }

    if !timed_out {
        for handle in &mut upload_handles {
            tokio::select! {
                _ = handle => {}
                _ = &mut drain_deadline => {
                    timed_out = true;
                    break;
                }
            }
        }
    }

    enqueue_handle.abort();
    for handle in upload_handles {
        handle.abort();
    }
    timed_out
}

/// Periodic wake interval for the accept loop. The loop is otherwise only woken
/// by an incoming connection, a shared drain notification, or the OS shutdown
/// signal; this tick guarantees the idle-timeout check still runs when the
/// daemon is completely quiet.
const ACCEPT_LOOP_IDLE_TICK: Duration = Duration::from_secs(60);

/// How long the accept loop pauses after the process runs out of file
/// descriptors. Retrying at once spins on the same error until a handler
/// closes one; the queued clients wait in the listen backlog either way.
#[cfg(unix)]
const ACCEPT_EXHAUSTED_BACKOFF: Duration = Duration::from_millis(50);

/// The pause before accepting again after `error`, if any.
fn accept_backoff(error: &std::io::Error) -> Option<Duration> {
    #[cfg(unix)]
    if matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE)) {
        return Some(ACCEPT_EXHAUSTED_BACKOFF);
    }
    #[cfg(not(unix))]
    let _ = error;
    None
}

/// `kache daemon restart` waits 35s for this process to drop the run lock.
/// Handler drain, prefetch shutdown, upload drain, and runtime shutdown are
/// that wait. A compile whose remote op is still running is already a miss.
const PREFETCH_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECTION_HANDLER_DRAIN_TIMEOUT: Duration = Duration::from_secs(12);
const UPLOAD_PIPELINE_DRAIN_TIMEOUT: Duration = Duration::from_secs(8);
const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);
/// After abort, a handler parked on an await joins immediately. One still
/// inside a call that does not yield is detached so the drain can return.
const HANDLER_ABORT_JOIN_GRACE: Duration = Duration::from_millis(200);

/// Overall budget a `RemoteCheck` waits behind another task's in-flight
/// download of the same key before giving up and reporting a remote miss
/// (never a second, unclaimed download — see [`JoinOutcome::GaveUp`]).
const DOWNLOAD_JOIN_BUDGET: Duration = Duration::from_secs(30);

fn download_join_deadline(
    now: tokio::time::Instant,
    overall: Option<tokio::time::Instant>,
) -> tokio::time::Instant {
    let join_budget = now
        .checked_add(DOWNLOAD_JOIN_BUDGET)
        .expect("download join budget fits monotonic time");
    overall.map_or(join_budget, |overall| overall.min(join_budget))
}

/// Outcome of waiting behind another task's in-flight download of a key.
#[derive(Debug, PartialEq, Eq)]
enum JoinOutcome {
    /// The leader left `meta.json`; the caller must verify committed Store state.
    Found,
    /// The leader failed and this task won the atomic re-claim: it is now
    /// the leader and MUST release the claim via [`DownloadingGuard`].
    Reclaimed,
    /// The join budget expired with a leader still holding the claim. The
    /// caller must treat the key as a remote miss — downloading without the
    /// claim would race the live leader's destructive extraction over the
    /// same entry dir (#620).
    GaveUp,
}

/// Park behind an in-flight download of `key` until the leader lands the
/// entry, fails (and this task wins the re-claim), or `deadline` passes with
/// a leader still holding the claim. Never elects a second concurrent writer:
/// the old behavior of proceeding without a claim after the budget let a
/// waiter extract over a directory the wedged leader was still writing, or a
/// wrapper was hardlinking out of (#620).
async fn join_inflight_download(
    downloading: &RwLock<HashMap<String, Arc<Notify>>>,
    key: &str,
    entry_dir: &Path,
    mut notify: Arc<Notify>,
    deadline: tokio::time::Instant,
) -> JoinOutcome {
    loop {
        // Missed-wakeup guard: register interest in the Notify BEFORE
        // re-checking the map. `notify_waiters` only wakes futures
        // that are already registered, so a leader whose guard drops
        // between "saw the key present" (the claim above / re-claim
        // below) and "started waiting" would otherwise be missed and
        // this task would stall until the deadline. `enable()`
        // registers the pinned future without awaiting it; the map
        // re-check then tells us whether the leader is already gone
        // (skip the wait entirely).
        let mut timed_out = false;
        let mut adopt: Option<Arc<Notify>> = None;
        {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            // Generation check, not mere presence (cross-family review
            // finding): the map entry must be THE SAME Notify we just
            // registered on. If the old leader failed and broadcast
            // before we registered, and another task already re-claimed
            // with a fresh Notify, waiting here on the OLD one would
            // stall until the deadline even though the new leader may
            // finish immediately. Adopt the current generation instead
            // and re-register (below this scope — the pinned future
            // borrows `notify`).
            //
            // The read guard MUST be dropped before awaiting the Notify: a
            // match scrutinee's temporaries live through the arms, and
            // holding the read lock across the await deadlocks against
            // DownloadingGuard's drop, which needs the write lock to remove
            // the claim and only notifies waiters after that removal — every
            // waiter would sit out its full deadline instead of waking
            // promptly (#620, cross-family review finding).
            let current = {
                let guard = downloading.read().await;
                guard.get(key).cloned()
            };
            if let Some(cur) = current {
                if Arc::ptr_eq(&cur, &notify) {
                    timed_out = tokio::time::timeout_at(deadline, notified).await.is_err();
                } else if tokio::time::Instant::now() < deadline {
                    adopt = Some(cur);
                } else {
                    // Generation changed but the budget is gone: fall
                    // through to the meta.json check + re-claim with
                    // the timeout semantics.
                    timed_out = true;
                }
            }
        }
        if let Some(cur) = adopt {
            notify = cur;
            continue;
        }
        // Woken (leader's guard dropped), leader already gone, or
        // budget exhausted — if the leader landed the entry, use it.
        if entry_dir.join("meta.json").exists() {
            return JoinOutcome::Found;
        }
        // The leader failed (or was cancelled). Re-claim atomically:
        // insert-if-absent elects exactly ONE waiter as the new
        // leader. (The old poll-based code re-inserted the key while
        // IGNORING the result, so every waiter that exhausted the poll
        // budget proceeded as an "owner" and double-downloaded — the
        // very race the #213 claim exists to prevent.)
        match claim_download(downloading, key).await {
            None => return JoinOutcome::Reclaimed,
            Some(next) => {
                if timed_out {
                    // Budget exhausted and another task still holds the
                    // claim. Give up as a miss rather than become a second
                    // writer (#620).
                    tracing::warn!(
                        key = key_prefix(key),
                        "download dedup wait exceeded {DOWNLOAD_JOIN_BUDGET:?} with the \
                         leader still holding the claim; treating as remote miss"
                    );
                    return JoinOutcome::GaveUp;
                }
                // A different waiter won the re-claim; keep waiting,
                // now on the NEW leader's Notify.
                notify = next;
            }
        }
    }
}

/// Atomically claim `key` for download in the `downloading` map.
///
/// Under a single write lock: if the key is absent, a fresh [`Notify`] is
/// inserted and `None` is returned — the caller is the LEADER and owns the
/// download (it must release the claim via [`DownloadingGuard`]). If the key
/// is already present, a clone of its `Notify` is returned — the caller is a
/// WAITER and should park on it until the leader's guard drops. Insert-if-
/// absent under one lock is what makes re-claiming after a failed leader
/// race-free: of N waiters retrying concurrently, exactly one sees the key
/// absent and becomes the new leader (#213).
async fn claim_download(
    downloading: &RwLock<HashMap<String, Arc<Notify>>>,
    key: &str,
) -> Option<Arc<Notify>> {
    use std::collections::hash_map::Entry;
    match downloading.write().await.entry(key.to_string()) {
        Entry::Occupied(e) => Some(e.get().clone()),
        Entry::Vacant(v) => {
            v.insert(Arc::new(Notify::new()));
            None
        }
    }
}

/// Claim a packed entry only when it is absent on disk and no other download
/// already owns the key. Keeping both rejection cases behind this seam makes
/// the short-circuit contract deterministic to test.
async fn try_claim_packed_download(
    downloading: &RwLock<HashMap<String, Arc<Notify>>>,
    key: &str,
    entry_dir: &Path,
) -> bool {
    if entry_dir.exists() {
        return false;
    }
    claim_download(downloading, key).await.is_none()
}

/// Releases a download claim when dropped: removes the key from the
/// `downloading` map and wakes every task parked on the key's [`Notify`], so
/// the claim is released on every exit path of a download — an early return,
/// the future being dropped, or a panic deep in the download/extract/import
/// stack (zstd/tar/blake3/sqlite). Without this, a panic between the claim
/// and the trailing remove would leave the key stuck, and every later
/// remote-check for it would block the full [`DOWNLOAD_JOIN_BUDGET`] until
/// the daemon restarts.
///
/// `Drop` cannot await, so removal has two paths: a `try_write` fast path
/// (the map is almost always uncontended at drop time), and a spawned async
/// removal when the lock is contended or the guard drops mid-unwind. On BOTH
/// paths waiters are notified only AFTER the key has been removed from the
/// map, so a woken waiter that re-checks the map is guaranteed to see the
/// key gone and its atomic re-claim can succeed.
struct DownloadingGuard {
    map: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    key: String,
}

impl DownloadingGuard {
    fn new(map: Arc<RwLock<HashMap<String, Arc<Notify>>>>, key: String) -> Self {
        Self { map, key }
    }
}

impl Drop for DownloadingGuard {
    fn drop(&mut self) {
        let key = std::mem::take(&mut self.key);
        // Fast path: the map is almost always uncontended at drop time.
        if let Ok(mut g) = self.map.try_write() {
            let notify = g.remove(&key);
            drop(g);
            // Notify only after the removal is visible (lock released).
            if let Some(notify) = notify {
                notify.notify_waiters();
            }
            return;
        }
        // Contended (or mid-unwind): hand the async removal to the runtime.
        let map = self.map.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let notify = map.write().await.remove(&key);
                if let Some(notify) = notify {
                    notify.notify_waiters();
                }
            });
        }
    }
}

/// Accept until the shared lifecycle closes admission, an idle budget expires,
/// or the OS requests shutdown. Per-request guards include response delivery.
async fn accept_loop(
    listener: &TokioListener,
    daemon: &Arc<Daemon>,
    lifecycle: &Arc<Lifecycle>,
    idle_timeout: Option<Duration>,
    handler_drain_timeout: Duration,
    shutdown_signal: impl std::future::Future<Output = ()>,
) {
    tokio::pin!(shutdown_signal);
    let mut last_activity = Instant::now();
    let mut handlers = tokio::task::JoinSet::new();

    // Bound the number of connection handlers doing work at once. Excess
    // connections park on `acquire_owned` (cheap) instead of all running
    // concurrently, so a burst of local clients can't pile up active handlers.
    let conn_limiter = Arc::new(tokio::sync::Semaphore::new(daemon.capacity.connections));

    loop {
        if !lifecycle.accepting_calls() {
            tracing::info!("shutdown requested via protocol, draining...");
            break;
        }

        // A compiler can be silent for minutes. Accepted work owns activity
        // independently of optional progress or heartbeat traffic.
        if lifecycle.snapshot().active != 0 {
            last_activity = Instant::now();
        }
        if let Some(timeout) = idle_timeout
            && last_activity.elapsed() > timeout
        {
            tracing::info!("daemon idle for {:?}, shutting down", timeout);
            break;
        }

        tokio::select! {
            accept = listener.accept() => {
                // interprocess returns `Stream` directly (no peer address tuple)
                match accept {
                    Ok(stream) => {
                        // Capture the request's monotonic age before it can park
                        // behind the handler limiter. A later dispatch must not
                        // restart a client whose end-to-end budget already ran
                        // out in this queue.
                        let request_started_at = Instant::now();
                        last_activity = request_started_at;
                        let d = daemon.clone();
                        let flag = lifecycle.clone();

                        let limiter = conn_limiter.clone();
                        handlers.spawn(async move {
                            if let Err(e) = handle_connection_after_queue(
                                stream,
                                &d,
                                &flag,
                                limiter,
                                request_started_at,
                            )
                            .await
                            {
                                // Downcast to check for client-disconnect I/O errors
                                // (broken pipe / connection reset) which are expected
                                // from fire-and-forget clients.
                                if e.downcast_ref::<std::io::Error>()
                                    .is_some_and(is_client_disconnect)
                                {
                                    tracing::debug!("connection handler: client disconnected: {e}");
                                } else {
                                    tracing::warn!("connection handler error: {e}");
                                }
                            }
                        });
                    }
                    Err(e) => {
                        tracing::warn!("accept error: {e}");
                        if let Some(pause) = accept_backoff(&e) {
                            tokio::time::sleep(pause).await;
                        }
                    }
                }
            }
            // Shared drain notification also wakes an otherwise idle listener.
            _ = lifecycle.draining() => {}
            // Wake periodically to check idle timeout (select won't fire otherwise)
            _ = tokio::time::sleep(idle_timeout.unwrap_or(ACCEPT_LOOP_IDLE_TICK).min(ACCEPT_LOOP_IDLE_TICK)) => {}
            _ = &mut shutdown_signal => {
                tracing::info!("shutdown signal received, draining...");
                break;
            }
            Some(result) = handlers.join_next(), if !handlers.is_empty() => {
                observe_connection_handler(result);
                last_activity = Instant::now();
            }
        }
    }

    // Every accepted connection is owned by this loop. Tell persistent
    // handlers to stop after their current response, then wait for those
    // responses under a deadline. This must happen before `server_main` drops
    // the runtime and starts draining uploads.
    lifecycle.start_drain();
    daemon.stop_prefetch_admission();
    daemon.file_hash_warmup.stop();
    let drain_deadline = tokio::time::Instant::now() + handler_drain_timeout;
    let _ = lifecycle.drain_until(drain_deadline).await;
    if drain_connection_handlers(
        &mut handlers,
        drain_deadline.saturating_duration_since(tokio::time::Instant::now()),
    )
    .await
    {
        tracing::warn!(
            timeout_ms = handler_drain_timeout.as_millis() as u64,
            "connection handler drain timed out; aborted remaining handlers"
        );
    }
}

fn observe_connection_handler(result: std::result::Result<(), tokio::task::JoinError>) -> bool {
    if let Err(error) = result
        && !error.is_cancelled()
    {
        tracing::warn!("connection handler task failed: {error}");
        return true;
    }
    false
}

/// Poll a compile-path download on a thread the handler does not share.
///
/// `RemoteDeadline::run` is polled on the handler task. A GET that blocks
/// inside `poll` (a silent read, a credential helper) never returns to that
/// poll, so the deadline, the connection permit, and stats all wait with it.
/// The worker thread owns that poll and is detached when `spawn` returns.
/// An elapsed budget answers from the handler; process exit reaps the thread.
///
/// The wait future owns the cancel sender. Dropping that wait (the budget
/// elapsed) closes the sender. The worker checks it before every poll of the
/// download. Tokio's timeout polls the inner future first, so a permit that
/// arrives after the budget would otherwise finish this GET. That completion
/// is this request's miss only: it must not stay joinable for the next check.
async fn finish_compile_remote_download<T, F>(
    deadline: RemoteDeadline,
    download: F,
) -> anyhow::Result<T>
where
    T: Send + 'static,
    F: Future<Output = anyhow::Result<T>> + Send + 'static,
{
    if deadline.check("demand GET and extraction").is_err() {
        return Err(compile_remote_download_abandoned());
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
    // The download is polled on the worker thread, but tasks it spawns (the
    // HTTP connections it puts in the shared pool) go to the daemon runtime.
    // A runtime owned by this thread would drop those connections when the
    // download returns, failing whichever request reuses them next.
    let runtime = tokio::runtime::Handle::current();
    if let Err(error) = std::thread::Builder::new()
        .name("kache-compile-remote".into())
        .spawn(move || {
            let outcome = runtime.block_on(async move {
                let mut download = std::pin::pin!(download);
                let mut cancel = cancel_rx;
                std::future::poll_fn(move |cx| {
                    poll_compile_download(download.as_mut(), &mut cancel, cx)
                })
                .await
            });
            let _ = tx.send(outcome);
        })
    {
        tracing::warn!("compile remote thread did not start: {error}");
        return Err(compile_remote_download_abandoned());
    }
    deadline
        .run("demand GET and extraction", async move {
            // Dropped when the budget wins, which closes `cancel_rx` before
            // this function returns to the caller.
            let _cancel = cancel_tx;
            match rx.await {
                Ok(result) => result,
                Err(_) => Err(compile_remote_download_abandoned()),
            }
        })
        .await
}

fn compile_remote_download_abandoned() -> anyhow::Error {
    anyhow::Error::new(crate::remote_resilience::RemoteDeadlineElapsed {
        stage: "demand GET and extraction",
    })
}

/// `cancel` is the handler's wait. Once that wait is gone, do not poll
/// `download`: a later wake (the permit the next check needs) would complete
/// the abandoned GET. Tokio timeout checks its future before its deadline.
fn poll_compile_download<F, T>(
    download: std::pin::Pin<&mut F>,
    cancel: &mut tokio::sync::oneshot::Receiver<()>,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<anyhow::Result<T>>
where
    F: Future<Output = anyhow::Result<T>>,
{
    if std::pin::Pin::new(cancel).poll(cx).is_ready() {
        return std::task::Poll::Ready(Err(compile_remote_download_abandoned()));
    }
    download.poll(cx)
}

/// Drain all accepted connection handlers under one deadline. Returns true if
/// unfinished handlers had to be aborted.
async fn drain_connection_handlers(
    handlers: &mut tokio::task::JoinSet<()>,
    timeout: Duration,
) -> bool {
    let drained = tokio::time::timeout(timeout, async {
        while let Some(result) = handlers.join_next().await {
            observe_connection_handler(result);
        }
    })
    .await
    .is_ok();

    if drained {
        return false;
    }

    handlers.abort_all();
    let joined = tokio::time::timeout(HANDLER_ABORT_JOIN_GRACE, async {
        while let Some(result) = handlers.join_next().await {
            observe_connection_handler(result);
        }
    })
    .await
    .is_ok();
    if !joined {
        handlers.detach_all();
    }
    true
}

/// Populate the key cache by listing every key in the remote.
async fn populate_key_cache(daemon: &Arc<Daemon>) -> Result<usize> {
    let mut receipt = PrefetchReceipt::new(
        daemon.prefetch_receipts.clone(),
        daemon.background_prefetch_origin(),
        "",
        "v3",
        PrefetchOperation::List,
    );
    let result = populate_key_cache_observed(daemon, &mut receipt).await;
    finish_open_prefetch_receipt(&mut receipt, result.is_ok());
    drop(receipt);
    daemon.flush_prefetch_receipts();
    result
}

async fn populate_key_cache_observed(
    daemon: &Daemon,
    receipt: &mut PrefetchReceipt,
) -> Result<usize> {
    daemon
        .config
        .remote
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("no remote configured"))?;

    let Some(breaker_permit) = daemon
        .remote_breaker
        .try_acquire(RemoteOperation::ListIndex)
    else {
        anyhow::bail!("remote degraded — key cache refresh suppressed");
    };
    let deadline = RemoteDeadline::from_secs(daemon.config.remote_restore_timeout_secs);
    let remote_cache = match deadline
        .run("index backend initialization", daemon.cache_remote())
        .await
    {
        Ok(remote_cache) => remote_cache,
        Err(error) => {
            let class = classify_remote_error(&error);
            breaker_permit.failure(class, &format!("{error:#}"));
            return Err(error);
        }
    };
    let listing_epoch = daemon.negative_keys.listing_epoch();
    let key_cache_revision = daemon.key_cache.refresh_revision();

    let list_start = Instant::now();
    let semaphore = match deadline
        .run("index LIST queue", async {
            daemon
                .s3_semaphore
                .acquire()
                .await
                .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
        })
        .await
    {
        Ok(permit) => permit,
        Err(error) => {
            let class = classify_remote_error(&error);
            breaker_permit.failure(class, &format!("{error:#}"));
            return Err(error);
        }
    };
    anyhow::ensure!(
        !daemon.prefetch_stopping.load(Ordering::Acquire),
        "daemon stopping before index LIST"
    );
    receipt.event.semaphore_wait_ms = list_start.elapsed().as_millis() as u64;
    let list_result = deadline
        .run(
            "index LIST",
            remote_cache.list_keys_observed(&mut PrefetchBackendObserver {
                receipt,
                stats: &daemon.prefetch_stats,
                transfers: &daemon.transfer_counters,
                network_started: None,
            }),
        )
        .await;
    drop(semaphore);
    let keys = match list_result {
        Ok(keys) => keys,
        Err(e) => {
            // Failures still cost wall time; count both (#583 P0.5).
            daemon
                .prefetch_stats
                .list_failures_total
                .fetch_add(1, Ordering::Relaxed);
            daemon
                .prefetch_stats
                .list_duration_ms_total
                .fetch_add(list_start.elapsed().as_millis() as u64, Ordering::Relaxed);
            let class = classify_remote_error(&e);
            breaker_permit.failure(
                class,
                &format!("key cache refresh failed ({class:?}): {e:#}"),
            );
            return Err(e);
        }
    };
    // Phase-0 telemetry (#485/#583): the LIST cost the coordination service
    // exists to retire. Last-refresh gauges plus cumulative totals — the
    // totals (and their per-session deltas in the build summary) are what
    // the P3-vs-P4a decision gate reads.
    let list_elapsed_ms = list_start.elapsed().as_millis() as u64;
    daemon
        .prefetch_stats
        .last_list_duration_ms
        .store(list_elapsed_ms, Ordering::Relaxed);
    daemon
        .prefetch_stats
        .last_list_key_count
        .store(keys.len() as u64, Ordering::Relaxed);
    daemon
        .prefetch_stats
        .list_duration_ms_total
        .fetch_add(list_elapsed_ms, Ordering::Relaxed);
    daemon
        .prefetch_stats
        .list_keys_total
        .fetch_add(keys.len() as u64, Ordering::Relaxed);
    breaker_permit.success();
    let count = keys.len();
    // Coherence (#564): a fresh listing proves some remembered misses stale
    // — another machine uploaded them. Drop those before the swap so the
    // negative cache can never contradict newer LIST data.
    daemon.negative_keys.remove_present_in(&keys, listing_epoch);
    let _ = daemon
        .key_cache
        .populate_if_unchanged(keys, key_cache_revision)
        .await;
    Ok(count)
}

/// Download recorded actions, then lockfile shards if those were missing.
///
/// Rank 0 is the identity manifest (lock + target + profile), with the
/// legacy host-triple key as a fallback. Rank 1 is content-addressed
/// shards for a cold first run of this command.
async fn manifest_prefetch(
    daemon: &Arc<Daemon>,
    namespace: Option<&str>,
    lock_path: &Path,
) -> usize {
    let Some(_) = &daemon.config.remote else {
        return 0;
    };

    let initialization_deadline =
        RemoteDeadline::from_secs(daemon.config.remote_restore_timeout_secs);
    let v3 = match initialization_deadline
        .run(
            "startup prefetch backend initialization",
            daemon.v3_remote(),
        )
        .await
    {
        Ok(v3) => v3,
        Err(e) => {
            tracing::warn!("manifest prefetch: remote backend init failed: {e}");
            return 0;
        }
    };

    let identity = crate::identity::profile_from_env().and_then(|profile| {
        crate::identity::identity_key(lock_path, &crate::identity::host_target_triple(), &profile)
    });
    let from_identity = identity_manifest_prefetch(daemon, identity.as_deref()).await;
    if identity_prefetch_satisfied(from_identity) {
        return from_identity;
    }

    if let Some(namespace) = namespace {
        if lock_path.exists() {
            match shard_prefetch(daemon, v3, namespace, lock_path).await {
                Ok(n) => {
                    tracing::info!("shard prefetch: queued {n} keys from shards");
                    return n;
                }
                Err(e) => {
                    tracing::warn!("shard prefetch failed: {e}");
                }
            }
        } else {
            tracing::info!("KACHE_NAMESPACE set but no Cargo.lock found");
        }
    }

    0
}

fn identity_prefetch_satisfied(count: usize) -> bool {
    count > 0
}

/// Shard-based prefetch: compute shard hashes from Cargo.lock, download matching shards
/// from the remote in parallel, collect cache keys.
async fn shard_prefetch(
    daemon: &Arc<Daemon>,
    v3: &Arc<crate::cache_remote::V3Remote>,
    namespace: &str,
    lock_path: &std::path::Path,
) -> anyhow::Result<usize> {
    let deps = crate::shards::parse_cargo_lock(lock_path)?;
    shard_prefetch_for_deps(daemon, v3, namespace, &deps).await
}

async fn shard_prefetch_for_deps(
    daemon: &Arc<Daemon>,
    v3: &Arc<crate::cache_remote::V3Remote>,
    namespace: &str,
    deps: &[(String, String)],
) -> anyhow::Result<usize> {
    let plan_started_at = Instant::now();
    let shard_set = crate::shards::compute_shards(deps);

    tracing::info!(
        "shard prefetch: {} deps -> {} shards for namespace '{namespace}'",
        deps.len(),
        shard_set.shards.len()
    );

    // Download all shards in parallel
    let mut handles = Vec::new();
    for (hash, _entries) in &shard_set.shards {
        let v = Arc::clone(v3);
        let d = Arc::clone(daemon);
        let ns = namespace.to_string();
        let h = hash.clone();
        handles.push(tokio::spawn(async move {
            let Some(breaker) = d.remote_breaker.try_acquire(RemoteOperation::ShardGet) else {
                return Ok(None);
            };
            let deadline = RemoteDeadline::from_secs(d.config.remote_restore_timeout_secs);
            let semaphore = match deadline
                .run("shard GET queue", async {
                    d.s3_semaphore
                        .acquire()
                        .await
                        .map_err(|_| anyhow::anyhow!("remote semaphore closed"))
                })
                .await
            {
                Ok(permit) => permit,
                Err(error) => {
                    let class = classify_remote_error(&error);
                    breaker.failure(class, &format!("{error:#}"));
                    return Err(error);
                }
            };
            let result = deadline.run("shard GET", v.get_shard(&ns, &h)).await;
            drop(semaphore);
            match &result {
                Ok(_) => breaker.success(),
                Err(error) => {
                    let class = classify_remote_error(error);
                    breaker.failure(class, &format!("{error:#}"));
                }
            }
            result
        }));
    }

    // Collect all cache keys from downloaded shards
    let mut prefetch_keys: Vec<(String, String)> = Vec::new();
    let mut shards_matched = 0usize;
    for handle in handles {
        match handle.await {
            Ok(Ok(Some(shard))) => {
                shards_matched += 1;
                for entry in shard.entries {
                    prefetch_keys.push((entry.cache_key, entry.crate_name));
                }
            }
            Ok(Ok(None)) => {} // shard not found in S3 — new deps, no cached artifacts yet
            Ok(Err(e)) => tracing::warn!("shard download error: {e}"),
            Err(e) => tracing::warn!("shard download task panicked: {e}"),
        }
    }

    tracing::info!(
        "shard prefetch: {shards_matched}/{} shards matched, {} keys to prefetch",
        shard_set.shards.len(),
        prefetch_keys.len()
    );

    if prefetch_keys.is_empty() {
        return Ok(0);
    }

    let count = prefetch_keys.len();
    let req = PrefetchRequest {
        keys: prefetch_keys,
        warm_all: false,
        origin: None,
        candidate_sources: HashMap::new(),
    };
    let manifest_key = crate::identity::manifest_lookup_keys(None)
        .into_iter()
        .next()
        .unwrap_or_else(crate::identity::host_target_triple);
    let pack_context = PackPrefetchContext::from_deps(manifest_key, namespace, deps).ok();
    let resp = daemon
        .handle_prefetch_with_context(&req, pack_context, plan_started_at)
        .await;
    if !resp.ok {
        anyhow::bail!(
            "prefetch failed: {}",
            resp.error.as_deref().unwrap_or("unknown")
        );
    }
    Ok(count)
}

/// Rank-0 prefetch: identity key, then the legacy host triple.
async fn identity_manifest_prefetch(daemon: &Arc<Daemon>, identity_key: Option<&str>) -> usize {
    let mut manifest = None;
    let mut manifest_key = String::new();
    for key in crate::identity::manifest_lookup_keys(identity_key) {
        match daemon.download_planner_manifest(&key).await {
            Ok(Some(found)) => {
                manifest_key = key;
                manifest = Some(found);
                break;
            }
            Ok(None) => {}
            Err(e) => {
                tracing::debug!("manifest prefetch '{key}': {e:#}");
            }
        }
    }
    let Some(manifest) = manifest else {
        tracing::info!("manifest prefetch: no identity or legacy manifest, skipping");
        return 0;
    };

    identity_manifest_prefetch_from(daemon, manifest_key, manifest).await
}

async fn identity_manifest_prefetch_from(
    daemon: &Arc<Daemon>,
    manifest_key: String,
    manifest: crate::remote::BuildManifest,
) -> usize {
    let origin = daemon.register_manifest_candidates(
        manifest_key.clone(),
        manifest
            .entries
            .iter()
            .map(|entry| entry.cache_key.clone())
            .collect(),
        crate::identity::explicit_manifest_key().as_deref(),
    );
    let min_compile_ms: u64 = std::env::var("KACHE_MIN_COMPILE_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);

    // Cost-benefit filter: skip crates cheaper to recompile than download
    let mut worth_prefetching: Vec<_> = manifest
        .entries
        .iter()
        .filter(|e| e.compile_time_ms >= min_compile_ms)
        .collect();

    // Most expensive crates first — maximizes value of limited S3 concurrency slots
    worth_prefetching.sort_by_key(|entry| std::cmp::Reverse(entry.compile_time_ms));

    let skipped = manifest.entries.len() - worth_prefetching.len();
    tracing::info!(
        "manifest prefetch '{manifest_key}': {} entries, prefetching {} (skipped {} cheap crates < {}ms)",
        manifest.entries.len(),
        worth_prefetching.len(),
        skipped,
        min_compile_ms
    );

    if worth_prefetching.is_empty() {
        return 0;
    }

    let prefetch_keys: Vec<(String, String)> = worth_prefetching
        .iter()
        .map(|e| (e.cache_key.clone(), e.crate_name.clone()))
        .collect();

    let candidate_sources = prefetch_keys
        .iter()
        .map(|(key, _)| (key.clone(), kache_core::CandidateSource::Manifest))
        .collect();
    let req = PrefetchRequest {
        keys: prefetch_keys,
        warm_all: false,
        origin,
        candidate_sources,
    };
    let resp = daemon.handle_prefetch(&req).await;
    if !resp.ok {
        tracing::warn!(
            "manifest prefetch failed: {}",
            resp.error.as_deref().unwrap_or("unknown")
        );
        return 0;
    }
    worth_prefetching.len()
}

/// Max bytes for a single request frame (one '\n'-terminated line). Requests
/// are small JSON objects; cap the buffer so a local client that streams bytes
/// without a newline can't drive the per-connection allocation arbitrarily high.
const MAX_REQUEST_FRAME_BYTES: usize = 8 * 1024 * 1024; // 8 MiB

/// Read one '\n'-terminated request frame, bounded to [`MAX_REQUEST_FRAME_BYTES`].
/// Mirrors `AsyncBufReadExt::lines()`: strips a trailing '\n'/'\r\n', returns
/// `Ok(None)` on clean EOF, and yields a final unterminated line — but rejects
/// (with `InvalidData`) a frame that grows past the cap instead of buffering it
/// without limit.
async fn read_bounded_line<R>(reader: &mut R, buf: &mut Vec<u8>) -> std::io::Result<Option<String>>
where
    R: AsyncBufRead + Unpin,
{
    buf.clear();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok((!buf.is_empty()).then(|| decode_request_frame(buf)));
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            buf.extend_from_slice(&available[..pos]);
            std::pin::Pin::new(&mut *reader).consume(pos + 1);
            return Ok(Some(decode_request_frame(buf)));
        }
        buf.extend_from_slice(available);
        let consumed = available.len();
        std::pin::Pin::new(&mut *reader).consume(consumed);
        if buf.len() > MAX_REQUEST_FRAME_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "request frame exceeds maximum size",
            ));
        }
    }
}

/// Read the next request only while the daemon is still accepting work.
/// Checking on both sides of the await covers handlers already parked between
/// persistent requests when another connection initiates shutdown.
async fn read_request_before_shutdown(
    lifecycle: &Arc<Lifecycle>,
    read: impl std::future::Future<Output = std::io::Result<Option<String>>>,
) -> std::io::Result<Option<String>> {
    if !lifecycle.accepting_calls() {
        return Ok(None);
    }

    let line = tokio::select! {
        biased;
        _ = lifecycle.draining() => return Ok(None),
        line = read => line?,
    };
    if !lifecycle.accepting_calls() {
        return Ok(None);
    }
    Ok(line)
}

fn decode_request_frame(buf: &[u8]) -> String {
    let mut s = String::from_utf8_lossy(buf).into_owned();
    if s.ends_with('\r') {
        s.pop();
    }
    s
}

/// Run a blocking daemon handler on tokio's blocking thread pool so its
/// `std::fs` work and `Mutex<Store>` hold never stall an async worker thread —
/// which would otherwise back up the accept loop and every other connection's
/// `RemoteCheck` (#281). A handler panic is mapped to an error response rather
/// than tearing down the connection task.
async fn offload<F>(f: F) -> Response
where
    F: FnOnce() -> Response + Send + 'static,
{
    match tokio::task::spawn_blocking(f).await {
        Ok(resp) => resp,
        Err(e) => Response::err(format!("daemon handler task failed: {e}")),
    }
}

async fn handle_connection_after_queue(
    stream: TokioStream,
    daemon: &Arc<Daemon>,
    lifecycle: &Arc<Lifecycle>,
    limiter: Arc<tokio::sync::Semaphore>,
    request_started_at: Instant,
) -> Result<()> {
    // Peer-credential gate before anything else: the check is a cheap
    // syscall, so unauthenticated peers are dropped before they can park on
    // the connection limiter or read a single request frame.
    #[cfg(unix)]
    if let Err(error) = crate::transport::require_self_peer(crate::transport::peer_euid(&stream)) {
        tracing::warn!(%error, "rejected IPC connection from another local user");
        return Ok(());
    }
    handle_connection_started_at(stream, daemon, lifecycle, Some(limiter), request_started_at).await
}

/// Requests that answer from in-memory state or a bounded read, never wait
/// on compiler work, and must stay available while every handler slot is
/// occupied by blocked pipelines: liveness, status and shutdown.
fn bypasses_handler_limit(request: &Request) -> bool {
    matches!(
        request,
        Request::Health
            | Request::Stats(_)
            | Request::ExecutionStatus { .. }
            | Request::Shutdown
            | Request::GcHint
    )
}

#[cfg(test)]
pub(crate) async fn handle_connection(
    stream: TokioStream,
    daemon: &Arc<Daemon>,
    lifecycle: &Arc<Lifecycle>,
) -> Result<()> {
    handle_connection_started_at(stream, daemon, lifecycle, None, Instant::now()).await
}

async fn handle_connection_started_at(
    stream: TokioStream,
    daemon: &Arc<Daemon>,
    lifecycle: &Arc<Lifecycle>,
    limiter: Option<Arc<tokio::sync::Semaphore>>,
    request_started_at: Instant,
) -> Result<()> {
    // Taken by the first request that needs a handler slot, then held for
    // the rest of the connection. Control requests never wait for one.
    let mut handler_slot = None;
    // Use borrow pattern: &TokioStream implements both AsyncRead and AsyncWrite.
    // Do NOT use stream.split() — interprocess docs warn that "dropping a half
    // does not shut it down", which causes the reader to never see EOF and
    // hangs the server loop (and tarpaulin coverage runs).
    let mut reader = BufReader::new(&stream);
    let mut frame = Vec::new();

    loop {
        let line = match read_request_before_shutdown(
            lifecycle,
            read_bounded_line(&mut reader, &mut frame),
        )
        .await
        {
            Ok(Some(l)) => l,
            Ok(None) => break,
            Err(e) if is_client_disconnect(&e) => {
                // Fire-and-forget client closed abruptly — not an error.
                tracing::debug!("client disconnected mid-read: {e}");
                break;
            }
            Err(e) => return Err(e.into()),
        };
        let parsed = serde_json::from_str::<Request>(&line);
        if handler_slot.is_none()
            && !parsed.as_ref().is_ok_and(bypasses_handler_limit)
            && let Some(limiter) = &limiter
        {
            handler_slot = tokio::select! {
                biased;
                _ = lifecycle.draining() => break,
                slot = Arc::clone(limiter).acquire_owned() => Some(slot?),
            };
        }
        let Some(_request) = lifecycle.begin() else {
            break;
        };
        let start = Instant::now();

        let client_version = parsed
            .as_ref()
            .ok()
            .and_then(Request::client_version)
            .map(str::to_owned);

        if parsed.as_ref().is_ok_and(Request::is_build_activity) {
            daemon.request_clock.touch(Instant::now());
        }

        let resp = match parsed {
            Ok(Request::ExecutionStatus {
                client_pid,
                client_version,
                trusted_pipeline,
            }) => {
                let mut response = Response::ok();
                response.execution_status = Some(execution::probe(
                    &stream,
                    client_pid,
                    &client_version,
                    trusted_pipeline,
                    daemon,
                ));
                response
            }
            Ok(Request::ExecuteV1(req)) => {
                #[cfg(any(unix, windows))]
                {
                    let result =
                        execution::handle(&stream, &mut reader, *req, daemon, lifecycle).await;
                    retire_for_newer_client(daemon, lifecycle, client_version.as_deref());
                    return result;
                }
                #[cfg(not(any(unix, windows)))]
                {
                    let _ = req;
                    Response::err("compiler execution is unavailable on this platform")
                }
            }
            Ok(Request::Upload(ref job)) => {
                tracing::debug!(
                    crate_name = job.crate_name,
                    key = key_prefix(&job.key),
                    "handling upload request"
                );
                daemon.handle_upload(job).await
            }
            Ok(Request::Gc(req) | Request::GcV2(req)) => {
                // Offload: a GC sweep is seconds of `std::fs` work holding the
                // store mutex — never run it on an async worker (#281).
                let d = Arc::clone(daemon);
                offload(move || d.handle_gc(&req)).await
            }
            Ok(Request::GcHint) => daemon.handle_gc_hint(),
            Ok(Request::Prestage(req)) => daemon.handle_prestage(&req),
            Ok(Request::SeedTarget(req)) => {
                let config = daemon.config.clone();
                offload(move || handle_seed_target(&config, &req)).await
            }
            Ok(Request::RemoteCheck(req)) => {
                daemon
                    .handle_remote_check_started_at(&req, request_started_at)
                    .await
            }
            Ok(Request::Health) => daemon.handle_health(),
            Ok(Request::Stats(req)) => {
                let d = Arc::clone(daemon);
                offload(move || d.handle_stats(&req)).await
            }
            Ok(Request::BatchRemoteCheck(req)) => {
                daemon
                    .handle_batch_remote_check_started_at(&req, request_started_at)
                    .await
            }
            Ok(Request::HashFiles(req)) => {
                // Offload: full-file blake3 hashing is blocking I/O (#281).
                let d = Arc::clone(daemon);
                offload(move || d.handle_hash_files(&req)).await
            }
            Ok(Request::HashFilesWarmup(req)) => daemon.handle_hash_files_warmup(&req),
            Ok(Request::Prefetch(req)) => daemon.handle_prefetch(&req).await,
            Ok(Request::BuildStarted(req)) => daemon.handle_build_started(&req).await,
            Ok(Request::CompileStarted(req)) => daemon.handle_compile_started(req),
            Ok(Request::CompileFinished(req)) => daemon.handle_compile_finished(&req),
            Ok(Request::PublishCc(req)) => daemon.handle_publish_cc(*req).await,
            Ok(Request::PredictionFetch(req)) => daemon.handle_prediction_fetch(&req).await,
            Ok(Request::PredictionPublish(req)) => daemon.handle_prediction_publish(req),
            Ok(Request::Shutdown) => {
                daemon.file_hash_warmup.stop();
                lifecycle.start_drain();
                // Wake the accept loop so it breaks now rather than on the next
                // periodic tick (issue #288).

                Response::ok()
            }
            Err(e) => {
                tracing::warn!("invalid request from client: {e}");
                Response::err(format!("invalid request: {e}"))
            }
        };
        let elapsed = start.elapsed();

        retire_for_newer_client(daemon, lifecycle, client_version.as_deref());

        if let Some((error, routine)) = request_failure(&resp) {
            let elapsed_ms = elapsed.as_millis() as u64;
            if routine {
                tracing::debug!(elapsed_ms, error, "request failed");
            } else {
                tracing::warn!(elapsed_ms, error, "request failed");
            }
        }

        let mut resp_line = serde_json::to_string(&resp)?;
        resp_line.push('\n');
        if let Err(e) = (&stream).write_all(resp_line.as_bytes()).await {
            // Client closed without reading (fire-and-forget mode) — not an error.
            tracing::debug!("response write failed (client likely closed): {e}");
            break;
        }
    }

    Ok(())
}

fn retire_for_newer_client(daemon: &Daemon, lifecycle: &Lifecycle, client_version: Option<&str>) {
    // Accepted work keeps its response and existing drain guarantees.
    // Legacy epochs are ignored: rebuilding a client is not an upgrade.
    if client_version.is_some_and(|version| client_version_is_newer(version, &daemon.version))
        && lifecycle.accepting_calls()
    {
        tracing::info!(
            daemon_version = daemon.version,
            client_version,
            "newer client release requested daemon replacement"
        );
        lifecycle.start_drain();
    }
}

/// Returns true for I/O errors that mean the client disconnected, so the
/// daemon can downgrade the log level instead of warning on every occurrence.
/// A failed response's error, and whether the client recovers from it on its
/// own (logged at debug instead of warn).
fn request_failure(resp: &Response) -> Option<(&str, bool)> {
    (!resp.ok).then(|| {
        let error = resp.error.as_deref().unwrap_or("unknown");
        (error, crate::daemon_publish::refusal_is_routine(error))
    })
}

fn is_client_disconnect(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
    ) || e.raw_os_error() == Some(32) // EPIPE on macOS may report as ErrorKind::Other
}

/// First (up to) 16 bytes of a key for log display, never panicking on a
/// non-char-boundary. A legitimate wrapper sends 64-char ASCII hex, but a
/// crafted client on the local socket could send arbitrary bytes, and
/// `&key[..16]` would panic mid-multibyte-char and kill the connection task.
fn key_prefix(key: &str) -> &str {
    let mut end = key.len().min(16);
    while end > 0 && !key.is_char_boundary(end) {
        end -= 1;
    }
    &key[..end]
}

fn send_retry_delay(attempt: u32, pid: u32) -> Duration {
    let jitter = (u64::from(pid) * 7) % 50;
    Duration::from_millis(100 * u64::from(attempt) + jitter)
}

fn should_warn_key_cache_refresh_failure(consecutive_refresh_failures: u32) -> bool {
    consecutive_refresh_failures == 1 || consecutive_refresh_failures.is_multiple_of(10)
}

fn rotate_daemon_log_if_large(log_path: &Path) {
    if std::fs::metadata(log_path).is_ok_and(|m| m.len() > 2 * 1024 * 1024) {
        let _ = std::fs::write(log_path, b"--- log rotated ---\n");
    }
}

use crate::platform::wait_for_shutdown as shutdown_signal;

// ── Client ───────────────────────────────────────────────────────

/// Send an upload job to the daemon. Auto-starts daemon if needed.
/// Non-blocking: if daemon can't be reached, logs a warning and returns Ok.
///
/// Uses fire-and-forget: the request is written into the kernel socket buffer
/// and the connection is closed immediately — no waiting for a response.
/// This avoids the read-timeout failures that occur when the daemon's Tokio
/// runtime is saturated during S3 key-cache population at startup.
pub fn send_upload_job(
    config: &Config,
    key: &str,
    entry_dir: &Path,
    crate_name: &str,
) -> Result<()> {
    if config.remote_readonly {
        return Ok(());
    }
    // An empty chain skips its own publishes in-process: persisting a durable
    // intent would outlive this client and hand its uploads to whatever daemon
    // starts next, and spawning one would create the anonymous daemon this
    // change removes. (The daemon side skips the same writes on its anonymous
    // backend; this just never gets that far.)
    if let Some(reason) = refuse_anonymous_shared_daemon(config) {
        tracing::debug!(
            crate_name,
            key = key_prefix(key),
            "upload skipped in-process: {reason}"
        );
        return Ok(());
    }
    let socket_path = config.socket_path();

    let job = UploadJob {
        key: key.to_string(),
        entry_dir: entry_dir.to_string_lossy().into_owned(),
        crate_name: crate_name.to_string(),
        client_epoch: build_epoch(),
        client_version: Some(VERSION.to_owned()),
    };
    // Durability precedes the fire-and-forget socket write. If the daemon is
    // absent or restarts after accepting bytes, startup replay still sees the
    // intent and no successful local compile silently loses its upload.
    let durable_job = persist_upload_job(config, &job)?;
    let req = Request::Upload(durable_job);

    let key_short = key_prefix(key);

    let try_send = |path: &Path| -> Result<()> { send_request_fire_and_forget(path, &req) };

    match try_send(&socket_path) {
        Ok(()) => return Ok(()),
        Err(first_err) => {
            tracing::debug!(
                crate_name,
                key = key_short,
                "initial upload send failed, starting daemon: {first_err:#}",
            );
            // Daemon unreachable — try auto-starting it.
            // Swallow errors: never fail the build over daemon startup issues.
            match Config::load()
                .and_then(|config| start_for_wrapper(&config))
                .map(|outcome| outcome.is_ready())
            {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    tracing::warn!(
                        crate_name,
                        key = key_short,
                        "could not reach or start daemon; upload remains queued durably"
                    );
                    return Ok(());
                }
            }
        }
    }

    // Daemon is (re)started — retry with backoff + jitter.
    // Only the connect() can fail now (daemon not yet listening); writes
    // always succeed once connected because the kernel buffers them.
    for attempt in 1..=3u32 {
        match try_send(&socket_path) {
            Ok(()) => return Ok(()),
            Err(e) => {
                if attempt < 3 {
                    let delay = send_retry_delay(attempt, std::process::id());
                    tracing::debug!(
                        crate_name,
                        key = key_short,
                        attempt,
                        "upload send retry {attempt}/3 failed, backoff {delay:?}: {e:#}",
                    );
                    std::thread::sleep(delay);
                } else {
                    tracing::warn!(
                        crate_name,
                        key = key_short,
                        socket = %socket_path.display(),
                        "upload send failed after {attempt} retries: {e:#}",
                    );
                }
            }
        }
    }
    Ok(()) // Non-blocking: don't fail the build
}

pub struct GcRequestOutcome {
    pub evicted: Option<usize>,
    pub skipped: bool,
    pub breakdown: Option<GcBreakdown>,
}

const GC_POLICY_PROTOCOL_VERSION: u32 = 2;

fn require_gc_policy_support(stats: &StatsResponse) -> Result<()> {
    if stats.gc_policy_version < GC_POLICY_PROTOCOL_VERSION {
        anyhow::bail!(
            "connected daemon predates GC policy version {GC_POLICY_PROTOCOL_VERSION}; refusing \
             to send a mutating GC request"
        );
    }
    Ok(())
}

fn require_daemon_started(started: bool) -> Result<()> {
    anyhow::ensure!(started, "could not reach or start daemon");
    Ok(())
}

fn gc_outcome_from_response(resp: Response) -> Result<GcRequestOutcome> {
    if !resp.ok {
        anyhow::bail!("daemon GC error: {}", resp.error.unwrap_or_default());
    }
    if resp.gc.is_none() {
        anyhow::bail!(
            "connected daemon omitted GC policy reporting; refusing to accept ambiguous semantics"
        );
    }
    Ok(GcRequestOutcome {
        evicted: resp.evicted,
        skipped: resp.skipped,
        breakdown: resp.gc,
    })
}

/// How long a wrapper waits for the daemon to acknowledge a GC hint. The
/// daemon answers before it sweeps, so this bounds a saturated daemon, never
/// a sweep.
const GC_HINT_ACK_TIMEOUT: Duration = Duration::from_millis(500);

/// Tell a running daemon the store is under size pressure. True when the
/// daemon took the hint and owns the sweep. False when no daemon listens, it
/// predates the hint, or it did not answer in time; the caller then sweeps
/// itself. Never starts a daemon: [`send_gc_request`] probes stats, starts
/// one and waits out the whole sweep, none of which a compile may pay for.
pub fn send_gc_hint(config: &Config) -> bool {
    gc_hint_accepted(send_request_with_timeout(
        &config.socket_path(),
        &Request::GcHint,
        GC_HINT_ACK_TIMEOUT,
    ))
}

fn gc_hint_accepted(reply: Result<String>) -> bool {
    reply
        .ok()
        .and_then(|line| serde_json::from_str::<Response>(&line).ok())
        .is_some_and(|resp| resp.ok)
}

const GC_REQUEST_TIMEOUT: Duration = Duration::from_secs(3600);

/// Send a GC request to the daemon. Auto-starts daemon if needed.
pub fn send_gc_request(config: &Config, max_age_hours: Option<u64>) -> Result<GcRequestOutcome> {
    send_gc_request_with_timeout(
        config,
        max_age_hours,
        GC_REQUEST_TIMEOUT,
        start_daemon_background,
    )
}

fn send_gc_request_with_timeout(
    config: &Config,
    max_age_hours: Option<u64>,
    read_timeout: Duration,
    mut start: impl FnMut() -> Result<bool>,
) -> Result<GcRequestOutcome> {
    let socket_path = config.socket_path();

    // Capability-check before mutation. New clients send v2 fields that an
    // old daemon silently ignores, so discovering incompatibility from the GC
    // response would be too late: the old daemon may already have evicted in
    // duplicate/size-before-age order (or run duplicate GC for --max-age).
    match send_stats_request(config, false, None, None) {
        Ok(stats) => require_gc_policy_support(&stats)?,
        Err(_) => {
            require_daemon_started(start()?)?;
            let stats = send_stats_request(config, false, None, None)
                .context("probing GC policy support after daemon start")?;
            require_gc_policy_support(&stats)?;
        }
    }

    // gc_v2 is itself the atomic compatibility gate: an old daemon cannot
    // deserialize it, even if it replaced the probed daemon between sockets.
    let req = Request::GcV2(match max_age_hours {
        Some(hours) => GcRequest::explicit_age(hours),
        None => GcRequest::automatic(config.gc_max_age_hours),
    });

    let try_send = |path: &Path| -> Result<Response> {
        let resp_str = send_request_with_timeout(path, &req, read_timeout)?;
        let resp: Response = serde_json::from_str(&resp_str)?;
        Ok(resp)
    };

    match try_send(&socket_path) {
        Ok(resp) => gc_outcome_from_response(resp),
        Err(error) if error.is::<DaemonConnectionFailure>() => {
            // The daemon may have exited after the capability probe. Any
            // replacement must pass the same pre-mutation check before retry.
            require_daemon_started(start()?)?;
            let stats = send_stats_request(config, false, None, None)
                .context("probing GC policy support before retry")?;
            require_gc_policy_support(&stats)?;
            let resp = try_send(&socket_path)?;
            gc_outcome_from_response(resp)
        }
        // A write or read failure may follow an accepted request. Its sweep
        // keeps running; replaying it can repeat eviction or discard its policy.
        Err(error) => Err(error.context("GC outcome unknown; request was not resent")),
    }
}

/// Send a remote check request to the daemon.
/// Returns `Some(true)` if downloaded, `Some(false)` if not in S3, `None` if daemon unreachable.
/// Does NOT auto-start daemon — builds should never break if daemon is down.
/// Result of a remote check: whether the artifact was found and if it came from prefetch.
pub struct RemoteCheckResult {
    pub found: bool,
    pub prefetched: bool,
}

fn remote_check_result_from_response_line(resp_str: &str) -> Option<RemoteCheckResult> {
    match serde_json::from_str::<Response>(resp_str) {
        Ok(resp) if resp.ok => resp.found.map(|found| RemoteCheckResult {
            found,
            prefetched: resp.prefetched.unwrap_or(false),
        }),
        Ok(resp) => {
            tracing::warn!(
                "remote check error: {}",
                resp.error.as_deref().unwrap_or("unknown")
            );
            None
        }
        Err(e) => {
            tracing::warn!("remote check response parse error: {e}");
            None
        }
    }
}

pub fn send_remote_check(
    config: &Config,
    key: &str,
    entry_dir: &Path,
    crate_name: &str,
    shard_dir: Option<&Path>,
) -> Option<RemoteCheckResult> {
    let socket_path = config.socket_path();

    // Fast path: if the daemon is not reachable, skip the full request.
    // On Unix this checks if the socket file exists and accepts connections.
    // On Windows (named pipes), this attempts a quick connect probe.
    if !crate::transport::is_reachable(&socket_path) {
        return None;
    }

    let client_budget_ms = wrapper_remote_check_budget_ms(
        config.remote_restore_timeout_secs,
        config.demand_timeout_secs,
    );
    let req = Request::RemoteCheck(RemoteCheckRequest {
        key: key.to_string(),
        entry_dir: entry_dir.to_string_lossy().into_owned(),
        crate_name: crate_name.to_string(),
        deadline_ms: Some(client_budget_ms.get()),
        shard_dir: shard_dir.map(|dir| dir.to_string_lossy().into_owned()),
    });

    // Bound the complete synchronous wait, including an older daemon that
    // ignores deadline_ms. An older daemon may still answer at its own 3 s cap.
    let client_timeout = Duration::from_millis(client_budget_ms.get());
    match send_request_with_timeout(&socket_path, &req, client_timeout) {
        Ok(resp_str) => remote_check_result_from_response_line(&resp_str),
        Err(e) => {
            tracing::debug!("remote check: daemon unreachable ({e})");
            None
        }
    }
}

/// Ask the daemon for the remote's input prediction row for `identity`
/// (kunobi-ninja/kache#1011). `None` for no row, no remote, no daemon, or a
/// daemon too old to know the request.
pub fn send_prediction_fetch(
    config: &Config,
    identity: &str,
) -> Option<crate::prediction_share::SharedPrediction> {
    config.remote.as_ref()?;
    let socket_path = config.socket_path();
    if !crate::transport::is_reachable(&socket_path) {
        return None;
    }
    let req = Request::PredictionFetch(PredictionFetchRequest {
        identity: identity.to_string(),
    });
    let reply = send_request_with_timeout(&socket_path, &req, prediction_fetch_wait()).ok()?;
    serde_json::from_str::<Response>(&reply)
        .ok()
        .filter(|response| response.ok)?
        .prediction
}

/// Hand a portable row to the daemon to store on the remote. Fire and forget:
/// a lost row costs another machine one pre-pass. Nothing is sent without a
/// writable remote.
pub fn send_prediction_publish(
    config: &Config,
    identity: &str,
    row: crate::prediction_share::SharedPrediction,
) {
    if !publishes_predictions(config) {
        return;
    }
    let req = Request::PredictionPublish(PredictionPublishRequest {
        identity: identity.to_string(),
        row,
    });
    if let Err(error) = send_request_fire_and_forget(&config.socket_path(), &req) {
        tracing::debug!("prediction row publish not sent: {error}");
    }
}

pub fn send_hash_files_request(
    socket_path: &Path,
    files: Vec<HashFileRequest>,
) -> Result<Vec<HashFileResult>> {
    if files.is_empty() {
        return Ok(Vec::new());
    }
    let req = Request::HashFiles(HashFilesRequest { files });
    let resp_str = send_request_with_timeout(socket_path, &req, std::time::Duration::from_secs(3))?;
    hash_files_results_from_response_line(&resp_str)
}

/// Queue cold fingerprints without waiting for disk reads. Old or unavailable
/// daemons return an error so the caller can retain blocking hashing.
pub fn send_hash_files_warmup_request(
    socket_path: &Path,
    files: Vec<HashFileRequest>,
) -> Result<Vec<HashFileResult>> {
    let keys = hash_warmup_keys(&files)?;
    if files.is_empty() {
        return Ok(Vec::new());
    }
    let request = Request::HashFilesWarmup(HashFilesRequest { files });
    let response = send_request_with_timeout(socket_path, &request, HASH_WARMUP_TIMEOUT)?;
    hash_warmup_results_from_response(&response, &keys)
}

fn hash_warmup_results_from_response(
    response: &str,
    keys: &[FileHashCacheKey],
) -> Result<Vec<HashFileResult>> {
    let response: Response = serde_json::from_str(response)?;
    anyhow::ensure!(
        response.ok && response.error.is_none(),
        "daemon rejected file hash warmup: {}",
        response.error.unwrap_or_default()
    );
    let results = response
        .hash_results
        .context("daemon did not return file hash warmup results")?;
    anyhow::ensure!(
        results.len() == keys.len(),
        "file hash warmup response length differs"
    );
    for (result, key) in results.iter().zip(keys) {
        let matched = result.path == key.path
            && result.size == key.size
            && result.mtime_ns == key.mtime_ns
            && result.ctime_ns == key.ctime_ns
            && result.inode == key.inode
            && result.refs_id == key.refs_id;
        anyhow::ensure!(
            matched && result.error.is_none() && result.bytes_hashed == 0,
            "file hash warmup response does not match its fingerprint"
        );
        match &result.hash {
            Some(hash) => anyhow::ensure!(
                result.cache_hit && crate::cache_key::is_valid_cache_key(hash),
                "invalid ready warmup hash"
            ),
            None => anyhow::ensure!(!result.cache_hit, "pending warmup hash claimed a hit"),
        }
    }
    Ok(results)
}

fn hash_files_results_from_response_line(resp_str: &str) -> Result<Vec<HashFileResult>> {
    let resp: Response = serde_json::from_str(resp_str)?;
    if !resp.ok {
        anyhow::bail!(
            "daemon hash_files error: {}",
            resp.error.unwrap_or_default()
        );
    }
    Ok(resp.hash_results.unwrap_or_default())
}

/// How long a probed "no S3 credentials" verdict stays cached on disk next
/// to the daemon socket. The verdict only changes when the fingerprint
/// changes (new credentials flip a presence bit or a profile file's mtime),
/// so expiry just bounds how long an answer from a flapping metadata endpoint
/// is trusted, not how fast real credentials are picked up.
const CHAIN_EMPTY_MARKER_TTL: Duration = Duration::from_secs(300);

/// The on-disk form of one [`client_credential_chain_empty`] verdict. The
/// fingerprint carries no secret values — presence bits, selectors and file
/// mtimes only — so this file is safe to leave next to the socket.
#[derive(Serialize, Deserialize)]
struct ChainEmptyMarker {
    fingerprint: String,
    empty: bool,
    probed_at_ms: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|age| age.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

/// Whether this client's S3 credential chain is fully empty: no explicit
/// keys, no selected profile, and no ambient source answers. `false` for
/// every non-S3 remote and for local-only clients.
///
/// A client with an empty chain never spawns the shared daemon: the daemon
/// would run anonymously and skip every later credentialed client's uploads.
/// The client runs in-process instead — remote reads through a running daemon
/// when one answers, local compiles otherwise — and its own publishes are
/// skipped in-process. A running daemon is still *used*; only the spawn is
/// skipped. Shares its emptiness definition with the backend itself
/// (`remote_backend::s3_credential_chain_empty`), so a guard and a backend
/// never disagree about "no credentials".
pub(crate) fn client_credential_chain_empty(config: &Config) -> bool {
    let Some(remote) = config.remote.as_ref() else {
        return false;
    };
    let RemoteBackendConfig::S3(s3) = &remote.backend else {
        return false;
    };
    // Local evidence decides without touching the network: any of these
    // leaves the chain non-empty (a stopped chain stays signed and loud).
    if local_credential_evidence(&s3.profile) {
        return false;
    }
    let fingerprint = chain_fingerprint(s3);
    if let Some(empty) = read_chain_empty_marker(config, &fingerprint) {
        return empty;
    }
    let empty = probe_chain_empty_blocking(s3);
    write_chain_empty_marker(config, &fingerprint, empty);
    empty
}

/// Cheap synchronous evidence that the chain cannot be empty. Conservative in
/// one direction only: `true` always means "a probe would find something or
/// fail loud", never "empty". Mirrors `remote_backend`'s chain order —
/// explicit KACHE keys (both halves), either half of the AWS pair (a partial
/// pair *stops* the chain instead of going anonymous), a selected profile,
/// and the web-identity / ECS selectors.
fn local_credential_evidence(configured_profile: &Option<String>) -> bool {
    let nonempty = |name: &str| std::env::var_os(name).is_some_and(|value| !value.is_empty());
    if nonempty("KACHE_S3_ACCESS_KEY") && nonempty("KACHE_S3_SECRET_KEY") {
        return true;
    }
    if nonempty("AWS_ACCESS_KEY_ID") || nonempty("AWS_SECRET_ACCESS_KEY") {
        return true;
    }
    if configured_profile
        .as_deref()
        .is_some_and(|profile| !profile.is_empty())
        || nonempty("AWS_PROFILE")
    {
        return true;
    }
    if nonempty("AWS_ROLE_ARN") && nonempty("AWS_WEB_IDENTITY_TOKEN_FILE") {
        return true;
    }
    if nonempty("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        || nonempty("AWS_CONTAINER_CREDENTIALS_FULL_URI")
    {
        return true;
    }
    false
}

/// What [`client_credential_chain_empty`] compares before trusting a cached
/// verdict. Presence bits and selectors, never secret values, plus the
/// identity (bucket/endpoint/region/profile) and mtimes of the profile files
/// the probe reads — so any credential that appears invalidates the cache.
fn chain_fingerprint(s3: &crate::config::S3RemoteConfig) -> String {
    let presence = |name: &str| std::env::var_os(name).is_some_and(|value| !value.is_empty());
    let value = |name: &str| std::env::var(name).unwrap_or_default();
    let mut parts = vec![
        format!("bucket={}", s3.bucket),
        format!("endpoint={}", s3.endpoint.as_deref().unwrap_or("")),
        format!("region={}", s3.region),
        format!("profile={}", s3.profile.as_deref().unwrap_or("")),
        format!(
            "kache_keys={}",
            presence("KACHE_S3_ACCESS_KEY") && presence("KACHE_S3_SECRET_KEY")
        ),
        format!(
            "aws_keys={}",
            presence("AWS_ACCESS_KEY_ID") || presence("AWS_SECRET_ACCESS_KEY")
        ),
        format!("aws_profile={}", value("AWS_PROFILE")),
        format!(
            "webidentity={}",
            presence("AWS_ROLE_ARN") && presence("AWS_WEB_IDENTITY_TOKEN_FILE")
        ),
        format!(
            "ecs={}",
            presence("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
                || presence("AWS_CONTAINER_CREDENTIALS_FULL_URI")
        ),
        format!("imdsoff={}", value("AWS_EC2_METADATA_DISABLED")),
        format!(
            "imds_endpoint={}",
            value("AWS_EC2_METADATA_SERVICE_ENDPOINT")
        ),
        format!("config_file={}", value("AWS_CONFIG_FILE")),
        format!("shared_creds={}", value("AWS_SHARED_CREDENTIALS_FILE")),
        format!("home={}", value("HOME")),
    ];
    for path in default_profile_paths() {
        parts.push(format!("{}@{}", path.display(), file_mtime_secs(&path)));
    }
    parts.join("\n")
}

/// The profile files the credential probe reads, in SDK order, for the
/// fingerprint: explicit paths win, otherwise the home-relative defaults.
fn default_profile_paths() -> Vec<PathBuf> {
    let mut paths = Vec::with_capacity(2);
    match std::env::var_os("AWS_SHARED_CREDENTIALS_FILE").filter(|value| !value.is_empty()) {
        Some(path) => paths.push(PathBuf::from(path)),
        None => {
            if let Some(home) = home_dir() {
                paths.push(home.join(".aws/credentials"));
            }
        }
    }
    match std::env::var_os("AWS_CONFIG_FILE").filter(|value| !value.is_empty()) {
        Some(path) => paths.push(PathBuf::from(path)),
        None => {
            if let Some(home) = home_dir() {
                paths.push(home.join(".aws/config"));
            }
        }
    }
    paths
}

fn home_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os("HOME").map(PathBuf::from)
    }
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(PathBuf::from))
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

fn file_mtime_secs(path: &Path) -> u64 {
    std::fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map(|age| age.as_secs())
        .unwrap_or(0)
}

fn chain_empty_marker_path(config: &Config) -> PathBuf {
    config.socket_path().with_extension("chain-empty.json")
}

/// A fresh cached verdict for this exact fingerprint, or `None` to probe.
fn read_chain_empty_marker(config: &Config, fingerprint: &str) -> Option<bool> {
    let bytes = std::fs::read(chain_empty_marker_path(config)).ok()?;
    let marker: ChainEmptyMarker = serde_json::from_slice(&bytes).ok()?;
    if marker.fingerprint != fingerprint {
        return None;
    }
    if now_ms().saturating_sub(marker.probed_at_ms) > CHAIN_EMPTY_MARKER_TTL.as_millis() as u64 {
        return None;
    }
    Some(marker.empty)
}

/// Cache one verdict next to the socket. Best-effort: an unwritable runtime
/// dir just means the next client probes again.
fn write_chain_empty_marker(config: &Config, fingerprint: &str, empty: bool) {
    let marker = ChainEmptyMarker {
        fingerprint: fingerprint.to_string(),
        empty,
        probed_at_ms: now_ms(),
    };
    let Ok(bytes) = serde_json::to_vec(&marker) else {
        return;
    };
    let path = chain_empty_marker_path(config);
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(&path, bytes);
}

/// Run the async chain probe to completion without disturbing the caller's
/// runtime: the guards run in sync wrapper paths that may already sit inside
/// one. A thread that cannot start, or a probe task that panics, reads as
/// non-empty (fail open: the backend build or the first signed request says
/// the loud part).
fn probe_chain_empty_blocking(s3: &crate::config::S3RemoteConfig) -> bool {
    let s3 = s3.clone();
    std::thread::Builder::new()
        .name("kache-chain-probe".to_string())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            match runtime {
                Ok(runtime) => {
                    runtime.block_on(crate::remote_backend::s3_credential_chain_empty(&s3))
                }
                Err(_) => false,
            }
        })
        .ok()
        .and_then(|handle| handle.join().ok())
        .unwrap_or(false)
}

/// Why this client must not start a shared daemon, when its chain is empty.
/// `None` means starting is allowed (the caller still checks the daemon is
/// actually missing before spawning).
fn refuse_anonymous_shared_daemon(config: &Config) -> Option<String> {
    if !client_credential_chain_empty(config) {
        return None;
    }
    let bucket = config
        .remote
        .as_ref()
        .map(|remote| match &remote.backend {
            RemoteBackendConfig::S3(s3) => s3.bucket.clone(),
            _ => String::new(),
        })
        .unwrap_or_default();
    Some(format!(
        "no S3 credentials found for s3://{bucket} (empty credential chain): not starting \
         a shared daemon, which would run anonymously and skip every later credentialed \
         client's uploads. The client runs in-process instead — remote reads through a \
         running daemon when one answers, local compiles otherwise — and its own publishes \
         are skipped. Configure credentials (KACHE_S3_ACCESS_KEY/Secret, AWS keys, \
         AWS_PROFILE, or an instance role) to share a daemon, or remove [cache.remote] \
         to run local-only."
    ))
}

/// What explicit `kache daemon start` / `restart` refuse with on an empty
/// chain. Auto-spawn paths stay silent (they just do not spawn); an operator
/// who asked gets the reason.
pub(crate) fn explicit_start_allowed(config: &Config) -> Result<()> {
    if let Some(reason) = refuse_anonymous_shared_daemon(config) {
        anyhow::bail!("{reason}");
    }
    Ok(())
}

/// Why `daemon run` must exit instead of serving, when its chain is empty
/// and the process was not started by hand. `managed` is
/// `service::manages_instance`; `self_spawned` is the auto-spawn marker the
/// spawn path sets on the child.
fn anonymous_daemon_start_error(bucket: &str, managed: bool, self_spawned: bool) -> Option<String> {
    if managed {
        Some(format!(
            "the installed kache service has no S3 credentials for s3://{bucket} (empty \
             credential chain): refusing to run anonymously. A service daemon outlives \
             every build and would skip every later credentialed client's uploads. \
             Configure credentials for the service user or remove [cache.remote] from \
             the watched config, then restart the service."
        ))
    } else if self_spawned {
        Some(format!(
            "an auto-spawned kache daemon has no S3 credentials for s3://{bucket} (empty \
             credential chain): refusing to run anonymously. This is a stale spawn \
             decision — clients probe before spawning — so the daemon exits and the \
             client retries in-process."
        ))
    } else {
        None
    }
}

/// Fail loud when this `daemon run` would serve anonymously from a service or
/// an auto-spawn. A hand-started daemon warns and runs: the operator is
/// watching and asked for it.
pub(crate) fn refuse_anonymous_daemon_start(config: &Config) -> Result<()> {
    let Some(remote) = config.remote.as_ref() else {
        return Ok(());
    };
    let RemoteBackendConfig::S3(s3) = &remote.backend else {
        return Ok(());
    };
    if !client_credential_chain_empty(config) {
        return Ok(());
    }
    let managed = crate::service::manages_instance_until(
        config,
        std::time::Instant::now() + std::time::Duration::from_millis(500),
    )?;
    let self_spawned = std::env::var_os(crate::platform::SELF_SPAWN_ENV).is_some();
    if let Some(reason) = anonymous_daemon_start_error(&s3.bucket, managed, self_spawned) {
        anyhow::bail!("{reason}");
    }
    tracing::warn!(
        "no S3 credentials found for s3://{}: this hand-started daemon reads unsigned and \
         skips every upload. Credentialed clients it serves keep their own publishes; \
         prefer `kache daemon stop` and a credentialed start.",
        s3.bucket
    );
    Ok(())
}

/// Send the once-per-session build hint, starting the daemon when needed.
/// Read-only consumers need the same daemon reads as writable builds.
///
/// The declared client release lets a daemon finish accepted work and drain
/// for a newer release. A running daemon needs no readiness round trip.
pub fn send_build_started(config: &Config, req: BuildStartedRequest) {
    send_build_started_with(config, req, || {
        Config::load()
            .and_then(|config| start_for_wrapper(&config))
            .map(|outcome| outcome.is_ready())
    });
}

fn send_build_started_with(
    config: &Config,
    mut req: BuildStartedRequest,
    start: impl FnOnce() -> Result<bool>,
) {
    if config.remote_readonly {
        // Older writable daemons publish this identity when the session ends.
        // Omit it for read-only callers; key and shard reads remain available.
        req.intent.identity_key = None;
    }
    let socket_path = config.socket_path();
    let crate_count = req.intent.crate_names.len();

    let req = Request::BuildStarted(req);

    match send_request_fire_and_forget(&socket_path, &req) {
        Ok(()) => {
            tracing::debug!("build-started hint sent for {} crates", crate_count);
        }
        Err(error) => {
            if config.remote.is_none() {
                return;
            }
            // An empty chain never spawns the shared daemon: it would run
            // anonymously and skip every later credentialed client's uploads.
            // A running daemon still gets the hint; nothing new starts.
            if let Some(reason) = refuse_anonymous_shared_daemon(config) {
                tracing::debug!("build-started hint: {reason}");
                return;
            }
            tracing::debug!("build-started hint: starting daemon after {error:#}");
            match start() {
                Ok(true) => {
                    if let Err(error) = send_request_fire_and_forget(&socket_path, &req) {
                        tracing::debug!("build-started hint after startup failed: {error:#}");
                    }
                }
                result => tracing::debug!("build-started daemon startup failed: {result:?}"),
            }
        }
    }
}

/// Seed a new target directory from the most recently used tracked targets
/// (see [`crate::target_seed`]), within [`crate::target_seed::SEED_DEADLINE`].
fn handle_seed_target(config: &Config, req: &SeedTargetRequest) -> Response {
    let deadline = std::time::Instant::now() + crate::target_seed::SEED_DEADLINE;
    let target = crate::target_seed::NewTarget {
        target_dir: PathBuf::from(&req.target_dir),
        workspace_root: PathBuf::from(&req.workspace_root),
    };
    let tracked = Store::open(config).and_then(|store| store.tracked_target_roots(0));
    let donors: Vec<_> = match tracked {
        Ok(tracked) => tracked
            .into_iter()
            .filter(|root| !root.discovered)
            .rev()
            .map(|root| crate::target_seed::Donor {
                target_dir: root.path,
                workspace_root: root.workspace_root,
                rustc: root.rustc,
            })
            .collect(),
        Err(error) => return Response::err(format!("reading tracked targets: {error:#}")),
    };
    let seeded = crate::target_seed::seed(
        &target,
        &req.rustc_version,
        &donors,
        &config.cache_dir,
        deadline,
    );
    if let Some(donor) = &seeded.donor {
        tracing::info!(
            "seeded {} registry units into {} from {}",
            seeded.units,
            target.target_dir.display(),
            donor.display()
        );
    }
    Response::ok()
}

/// Ask the daemon to seed a target directory Cargo has not built, and wait
/// until it has, up to the seeding deadline. Never starts the daemon: a
/// build without one simply is not seeded.
pub fn send_seed_target(config: &Config, target: &crate::target_seed::NewTarget, version: &str) {
    let req = Request::SeedTarget(SeedTargetRequest {
        target_dir: target.target_dir.to_string_lossy().into_owned(),
        workspace_root: target.workspace_root.to_string_lossy().into_owned(),
        rustc_version: version.to_owned(),
    });
    let wait = crate::target_seed::seed_wait();
    if let Err(e) = send_request_with_timeout(&config.socket_path(), &req, wait) {
        tracing::debug!("seed request: daemon unreachable or slow ({e}), building unseeded");
    }
}

/// Hint the daemon to stage `target_dir`'s recorded executables.
/// Non-blocking, fire-and-forget.
pub fn send_prestage(config: &Config, target_dir: &Path) {
    let req = Request::Prestage(PrestageRequest {
        target_dir: target_dir.to_string_lossy().into_owned(),
    });
    if let Err(e) = send_request_fire_and_forget(&config.socket_path(), &req) {
        tracing::debug!("prestage hint: daemon unreachable ({e}), skipping");
    }
}

/// Max age before an in-flight compile entry is dropped even while its
/// process runs: where the platform reports no process start, only age
/// keeps PID reuse from resurrecting a ghost.
const IN_FLIGHT_MAX_AGE_MS: u64 = 6 * 60 * 60 * 1000;

/// An in-flight compile and the process its PID named when it registered.
struct InFlightCompile {
    compile: CompileStartedRequest,
    process: crate::process_identity::ProcessIdentity,
}

/// Drop registry entries whose process is gone or whose age is absurd. Called
/// on both the register and snapshot paths (kunobi-ninja/kache#131) — a
/// wrapper killed by OOM or ^C never sends CompileFinished.
fn prune_in_flight(map: &mut HashMap<u32, InFlightCompile>) {
    prune_in_flight_at(map, unix_time_ms());
}

fn prune_in_flight_at(map: &mut HashMap<u32, InFlightCompile>, now: u64) {
    map.retain(|_, entry| {
        now.saturating_sub(entry.compile.started_at_ms) <= IN_FLIGHT_MAX_AGE_MS
            && entry.process.is_running()
    });
}

/// Register an in-flight compile (kunobi-ninja/kache#131). Fire-and-forget
/// from the wrapper's heartbeat monitor thread. Never auto-starts the daemon —
/// observability is not worth a daemon spawn — and never fails the build.
/// Takes the socket path rather than `&Config` so the monitor thread's context
/// stays a couple of PathBufs.
pub fn send_compile_started(socket_path: &std::path::Path, req: CompileStartedRequest) {
    // Probe before connecting (same pattern as send_remote_check): with no
    // daemon this returns immediately, and a wedged socket can't stall the
    // monitor thread — a lost registration only costs panel visibility, and
    // a lost Finished self-heals via liveness pruning.
    if !crate::transport::is_reachable(socket_path) {
        return;
    }
    let req = Request::CompileStarted(req);
    if let Err(e) = send_request_fire_and_forget(socket_path, &req) {
        tracing::debug!("compile-started: daemon unreachable ({e}), skipping");
    }
}

/// Deregister a finished compile — fire-and-forget counterpart of
/// [`send_compile_started`].
pub fn send_compile_finished(socket_path: &std::path::Path, pid: u32, started_at_ms: u64) {
    if !crate::transport::is_reachable(socket_path) {
        return;
    }
    let req = Request::CompileFinished(CompileFinishedRequest { pid, started_at_ms });
    if let Err(e) = send_request_fire_and_forget(socket_path, &req) {
        tracing::debug!("compile-finished: daemon unreachable ({e}), skipping");
    }
}

/// Verify readiness without waiting for store locks, scans or maintenance.
/// Legacy daemons use their existing health request; an unsupported reply requires restart.
pub fn send_health_request(config: &Config) -> Result<DaemonHealth> {
    let health = fetch_daemon_health(config)?;
    anyhow::ensure!(
        !client_version_is_newer(VERSION, &health.version),
        "daemon needs an upgrade"
    );
    Ok(health)
}

fn fetch_daemon_health(config: &Config) -> Result<DaemonHealth> {
    if let Some(health) =
        lifecycle_control::health(config, Instant::now() + Duration::from_secs(2))?
    {
        anyhow::ensure!(health.ready && !health.draining, "daemon is not ready");
        return Ok(DaemonHealth {
            version: health.build,
            build_epoch: health.revision,
            remote_readonly: None,
            remote_anonymous: None,
        });
    }
    let response = send_request_with_timeout(
        &config.socket_path(),
        &Request::Health,
        Duration::from_secs(2),
    )?;
    parse_daemon_health(&response)
}

/// Whether the daemon at `config`'s socket skips remote uploads, from one
/// legacy health round trip. The handler answers without touching the store,
/// so this stays cheap. `None` when no daemon answers or it predates the
/// field. Never starts, drains or replaces a daemon.
pub(crate) fn daemon_remote_readonly(config: &Config) -> Option<bool> {
    let response = send_request_with_timeout(
        &config.socket_path(),
        &Request::Health,
        Duration::from_secs(2),
    )
    .ok()?;
    parse_daemon_health(&response).ok()?.remote_readonly
}

/// How the daemon at `config`'s socket treats remote uploads, from one
/// health round trip. Both flags are `false` when no daemon answers or it
/// predates the fields. Never starts, drains or replaces a daemon.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct DaemonUploadMode {
    /// The daemon keeps the read-only setting it started with.
    pub readonly: bool,
    /// The daemon's backend skips writes for lack of credentials.
    pub anonymous: bool,
}

impl DaemonUploadMode {
    fn from_health(health: &DaemonHealth) -> Self {
        DaemonUploadMode {
            readonly: health.remote_readonly == Some(true),
            anonymous: health.remote_anonymous == Some(true),
        }
    }
}

pub(crate) fn daemon_upload_mode(config: &Config) -> DaemonUploadMode {
    send_request_with_timeout(
        &config.socket_path(),
        &Request::Health,
        Duration::from_secs(2),
    )
    .ok()
    .and_then(|response| parse_daemon_health(&response).ok())
    .map(|health| DaemonUploadMode::from_health(&health))
    .unwrap_or_default()
}

fn parse_daemon_health(response: &str) -> Result<DaemonHealth> {
    let response: Response = serde_json::from_str(response)?;
    anyhow::ensure!(response.ok, "daemon rejected readiness check");
    response.health.context("daemon omitted readiness response")
}

/// Send a stats request to the daemon. No auto-start — stats are best-effort.
/// Returns Err if daemon is unreachable.
pub fn send_stats_request(
    config: &Config,
    include_entries: bool,
    sort_by: Option<&str>,
    window: Option<crate::since::SinceWindow>,
) -> Result<StatsResponse> {
    send_stats_request_options(config, include_entries, false, sort_by, window)
}

/// Read stats without requesting a drain, starting a daemon, or waiting for a
/// replacement. Legacy daemons also receive epoch zero, meaning unknown.
pub fn send_stats_request_without_restart(
    config: &Config,
    include_entries: bool,
) -> Result<StatsResponse> {
    fetch_stats(
        config,
        include_entries,
        false,
        None,
        None,
        STATS_READ_TIMEOUT,
        false,
    )
}

pub(crate) fn send_stats_request_options(
    config: &Config,
    include_entries: bool,
    include_summaries: bool,
    sort_by: Option<&str>,
    window: Option<crate::since::SinceWindow>,
) -> Result<StatsResponse> {
    let stats = fetch_stats(
        config,
        include_entries,
        include_summaries,
        sort_by,
        window,
        STATS_READ_TIMEOUT,
        true,
    )?;

    refresh_stale_response(
        stats,
        VERSION,
        |stats| &stats.version,
        || restart_daemon_for_stale_client(config),
        || {
            fetch_stats(
                config,
                include_entries,
                include_summaries,
                sort_by,
                window,
                STATS_REFETCH_TIMEOUT,
                true,
            )
        },
    )
}

fn refresh_stale_response<T>(
    stats: T,
    client_version: &str,
    version: impl Fn(&T) -> &str,
    restart: impl FnOnce() -> Result<bool>,
    refetch: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if !client_version_is_newer(client_version, version(&stats)) {
        return Ok(stats);
    }
    tracing::info!(
        daemon_version = version(&stats),
        client_version,
        "older daemon release detected, replacing"
    );
    anyhow::ensure!(restart()?, "replacement daemon did not become ready");
    let fresh = refetch().context("reading replacement daemon response")?;
    anyhow::ensure!(
        matches!(
            compare_daemon_version(client_version, version(&fresh)),
            Some(std::cmp::Ordering::Equal | std::cmp::Ordering::Less)
        ),
        "replacement daemon did not report the required release version"
    );
    Ok(fresh)
}

/// One stats round trip: no auto-start, no restart, no retry.
fn fetch_stats(
    config: &Config,
    include_entries: bool,
    include_summaries: bool,
    sort_by: Option<&str>,
    window: Option<crate::since::SinceWindow>,
    read_timeout: Duration,
    request_upgrade: bool,
) -> Result<StatsResponse> {
    let req = Request::Stats(StatsRequest {
        include_entries,
        include_summaries,
        sort_by: sort_by.map(String::from),
        // Rounded up, not down: a daemon that predates `event_secs` should
        // answer with a superset of a sub-hour window rather than nothing.
        event_hours: window.map(|w| w.secs().div_ceil(3600)),
        event_secs: window.map(crate::since::SinceWindow::secs),
        client_epoch: if request_upgrade { build_epoch() } else { 0 },
        client_version: request_upgrade.then(|| VERSION.to_owned()),
    });

    let resp_str = send_request_with_timeout(&config.socket_path(), &req, read_timeout)?;
    let resp: Response = serde_json::from_str(&resp_str)?;

    if resp.ok {
        resp.stats
            .ok_or_else(|| anyhow::anyhow!("stats response missing payload"))
    } else {
        anyhow::bail!("daemon stats error: {}", resp.error.unwrap_or_default())
    }
}

/// Send a shutdown request to the running daemon.
///
/// Wait for ownership release after a verified drain acknowledgement. A timeout
/// leaves unfinished work running and reports failure.
pub fn send_shutdown_request(config: &Config) -> Result<()> {
    if let Err(error) = request_shutdown(config) {
        if daemon_is_absent(&error, daemon_run_lock_is_held(&config.socket_path())?) {
            eprintln!("daemon is not running");
            return Ok(());
        }
        return Err(error);
    }
    anyhow::ensure!(
        wait_for_run_lock_release(&config.socket_path(), Duration::from_secs(35))?,
        "daemon is still draining; ownership has not been released"
    );
    eprintln!("daemon stopped");
    Ok(())
}

fn request_shutdown(config: &Config) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    if lifecycle_control::request(config, kunobi_daemon::wire::operation::DRAIN, deadline)?
        .is_none()
    {
        let response =
            lifecycle_control::legacy_request(&config.socket_path(), &Request::Shutdown, deadline)?;
        let response: Response = serde_json::from_str(&response)?;
        anyhow::ensure!(response.ok, "daemon rejected shutdown");
    }
    Ok(())
}

/// Whether a failed shutdown request found no daemon at all: nothing
/// accepted the connection and no process holds the daemon's run lock.
fn daemon_is_absent(error: &anyhow::Error, run_lock_held: bool) -> bool {
    !run_lock_held && lifecycle_client::transient(error)
}

/// `kache daemon start`: start the daemon unless a ready one is running.
pub fn start(config: &Config) -> Result<Ensured> {
    lifecycle_client::ensure_outcome(config, false)
}

/// The thin compiler client can run locally while a different process starts the daemon.
pub fn start_for_compiler(config: &Config) -> Result<Ensured> {
    lifecycle_client::start_for_compiler(config)
}

/// A ready daemon ends the pause compiler invocations keep after a failed
/// start, whoever started it: a service, or a start that gave up too early.
fn daemon_became_ready(socket_path: &Path) {
    let _ = std::fs::remove_file(lifecycle_client::start_failures_path(socket_path));
}

/// As [`start`], for a compiler invocation: it waits for another starter, and
/// leaves startup alone for a while after a start ran out its budget.
pub fn start_for_wrapper(config: &Config) -> Result<Ensured> {
    lifecycle_client::start_for_invocation(config, true)
}

/// Drain and replace this cache's daemon through the shared exclusive coordinator.
/// Returns true only after the replacement answers a compatible readiness probe.
pub fn restart(config: &Config) -> Result<bool> {
    lifecycle_client::ensure(config, true)
}

/// Whether a daemon process owns this cache now, ready or not.
pub fn is_running(config: &Config) -> Result<bool> {
    daemon_run_lock_is_held(&config.socket_path())
}

/// Best-effort restart for stale-daemon detection from stats polling.
/// This path is intentionally outside build hot paths, so a short bounded wait
/// is acceptable to keep monitor/status output current.
pub(crate) fn restart_daemon_for_stale_client(config: &Config) -> Result<bool> {
    // Keep service-managed daemons under their manager after an upgrade.
    // A protocol shutdown followed by a direct spawn leaves launchd/systemd
    // stopped after a successful exit and gives the replacement no supervisor.
    restart(config)
}

#[derive(Debug)]
struct DaemonConnectionFailure;

impl std::fmt::Display for DaemonConnectionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("daemon connection failed before sending request")
    }
}

impl std::error::Error for DaemonConnectionFailure {}

/// Send a request to the daemon with a configurable read timeout.
pub(crate) fn send_request_with_timeout(
    socket_path: &Path,
    req: &Request,
    read_timeout: std::time::Duration,
) -> Result<String> {
    #[cfg(windows)]
    {
        send_request_with_async_timeout(socket_path, req, read_timeout)
    }

    #[cfg(not(windows))]
    {
        send_request_with_socket_timeout(socket_path, req, read_timeout)
    }
}

pub(crate) fn compiler_execution_status(
    config: &Config,
) -> Result<kache_protocol::execution::ExecutionStatus> {
    let request = Request::ExecutionStatus {
        client_pid: std::process::id(),
        client_version: crate::VERSION.into(),
        trusted_pipeline: config.trust_daemon_execution,
    };
    let response =
        send_request_with_timeout(&config.socket_path(), &request, Duration::from_secs(3))?;
    let response: Response = serde_json::from_str(&response)?;
    response
        .execution_status
        .filter(kache_protocol::execution::ExecutionStatus::compatible)
        .context("daemon execution protocol differs; restart it with this release")
}

#[cfg(not(windows))]
fn send_request_with_socket_timeout(
    socket_path: &Path,
    req: &Request,
    read_timeout: std::time::Duration,
) -> Result<String> {
    use interprocess::local_socket::traits::Stream as _;
    use std::io::{BufRead, Write};

    let mut stream = crate::transport::connect_sync(socket_path, crate::transport::BUSY_PIPE_WAIT)
        .with_context(|| format!("connecting to daemon socket {}", socket_path.display()))
        .context(DaemonConnectionFailure)?;

    // Best-effort timeouts: supported on Unix (UDS), not on Windows (named pipes).
    let _ = stream.set_recv_timeout(Some(read_timeout));
    let _ = stream.set_send_timeout(Some(std::time::Duration::from_secs(5)));

    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    stream
        .write_all(line.as_bytes())
        .context("writing request to daemon")?;
    stream.flush().context("flushing request to daemon")?;

    let mut reader = std::io::BufReader::new(&stream);
    let mut resp = String::new();
    reader.read_line(&mut resp).with_context(|| {
        format!(
            "reading response from daemon (timeout {:?}, socket {})",
            read_timeout,
            socket_path.display()
        )
    })?;

    Ok(resp)
}

#[cfg(windows)]
fn send_request_with_async_timeout(
    socket_path: &Path,
    req: &Request,
    read_timeout: std::time::Duration,
) -> Result<String> {
    let mut line = serde_json::to_string(req)?;
    line.push('\n');

    with_windows_client(|| async {
        tokio::time::timeout(
            read_timeout,
            send_request_with_async_transport(socket_path, line, read_timeout),
        )
        .await
        .with_context(|| {
            format!(
                "daemon request timed out after {:?} (socket {})",
                read_timeout,
                socket_path.display()
            )
        })?
    })
}

/// Run cancelable client I/O in an owned runtime. A caller already inside a
/// Tokio runtime uses a joined scoped thread, never a detached I/O worker.
#[cfg(windows)]
fn with_windows_client<T, F>(exchange: impl FnOnce() -> F + Send) -> Result<T>
where
    T: Send,
    F: std::future::Future<Output = Result<T>>,
{
    let run = || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .context("creating daemon client runtime")?;
        runtime.block_on(exchange())
    };
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .name("kache-client-runtime".into())
                .spawn_scoped(scope, run)
                .context("starting daemon client runtime thread")?
                .join()
                .map_err(|_| anyhow::anyhow!("daemon client runtime thread panicked"))?
        })
    } else {
        run()
    }
}

#[cfg(any(windows, test))]
async fn send_request_with_async_transport(
    socket_path: &Path,
    line: String,
    read_timeout: std::time::Duration,
) -> Result<String> {
    // Busy-pipe retries are cancelable and share the caller's timeout.
    let busy_wait = crate::transport::BUSY_PIPE_WAIT.min(read_timeout);
    let stream = crate::transport::connect_tokio(socket_path, busy_wait)
        .await
        .with_context(|| format!("connecting to daemon socket {}", socket_path.display()))
        .context(DaemonConnectionFailure)?;
    #[cfg(windows)]
    let _discard = crate::transport::discard_pipe_writes_on_drop(&stream);
    let mut stream = &stream;

    stream
        .write_all(line.as_bytes())
        .await
        .context("writing request to daemon")?;
    stream.flush().await.context("flushing request to daemon")?;

    let mut reader = BufReader::new(stream);
    let mut resp = String::new();
    reader.read_line(&mut resp).await.with_context(|| {
        format!(
            "reading response from daemon (timeout {:?}, socket {})",
            read_timeout,
            socket_path.display()
        )
    })?;

    Ok(resp)
}

/// Send a request to the daemon without waiting for a response.
///
/// Used for fire-and-forget operations (upload, prefetch) where the client
/// doesn't need confirmation.  The request is written into the kernel's
/// socket buffer and the connection is closed immediately — the daemon reads
/// and processes it whenever the Tokio runtime gets around to it.
///
/// This avoids the read-timeout failures that occur when the daemon's runtime
/// is saturated (e.g. during S3 key-cache population at startup).
fn send_request_fire_and_forget(socket_path: &Path, req: &Request) -> Result<()> {
    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    send_line_fire_and_forget(socket_path, line, FIRE_AND_FORGET_SEND_WAIT)
}

/// How long a fire-and-forget request may take to hand its line to the
/// daemon: the socket's send timeout on Unix, the helper thread's wait on
/// Windows.
const FIRE_AND_FORGET_SEND_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

#[cfg(not(windows))]
fn send_line_fire_and_forget(
    socket_path: &Path,
    line: String,
    send_wait: std::time::Duration,
) -> Result<()> {
    use interprocess::local_socket::traits::Stream as _;
    use std::io::Write;

    let mut stream = crate::transport::connect_sync(socket_path, crate::transport::BUSY_PIPE_WAIT)
        .with_context(|| format!("connecting to daemon socket {}", socket_path.display()))
        .context(DaemonConnectionFailure)?;

    let _ = stream.set_send_timeout(Some(send_wait));

    stream
        .write_all(line.as_bytes())
        .context("writing request to daemon")?;
    stream.flush().context("flushing request to daemon")?;

    // Don't read a response — just close. The daemon will see EOF on the
    // read half after processing the line and silently skip the response write.
    Ok(())
}

/// Windows: the same exchange, bounded by `send_wait` as a whole.
///
/// A named pipe has no send timeout. Two reusable I/O workers bound blocked
/// writes and flushes; queued work expires without starting. A timeout or a
/// full queue is a best-effort failure. Upload intent is already durable.
/// A worker flushes before closing so successful delivery does not depend on
/// interprocess starting another, unbounded background flush.
#[cfg(windows)]
fn send_line_fire_and_forget_windows(
    socket_path: &Path,
    line: String,
    send_wait: std::time::Duration,
) -> Result<()> {
    let deadline = std::time::Instant::now() + send_wait;
    let socket = socket_path.to_path_buf();
    let sent = crate::transport::finish_by(deadline, move || -> Result<()> {
        use std::io::Write;
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let busy_wait = crate::transport::BUSY_PIPE_WAIT.min(remaining);
        let stream = crate::transport::connect_sync(&socket, busy_wait)
            .with_context(|| format!("connecting to daemon socket {}", socket.display()))
            .context(DaemonConnectionFailure)?;
        let _discard = crate::transport::discard_sync_pipe_writes_on_drop(&stream);
        (&stream)
            .write_all(line.as_bytes())
            .context("writing request to daemon")?;
        let crate::transport::SyncStream::NamedPipe(pipe) = &stream;
        pipe.inner().flush().context("flushing request to daemon")?;
        Ok(())
    });
    sent.unwrap_or_else(|| {
        Err(anyhow::anyhow!(
            "writing request to daemon socket {} took longer than {send_wait:?}",
            socket_path.display()
        ))
    })
}

#[cfg(windows)]
use self::send_line_fire_and_forget_windows as send_line_fire_and_forget;

/// Start the daemon in the background and wait for it to be ready.
///
/// Uses a file lock to ensure only one process spawns the daemon when
/// multiple rustc wrapper processes race to auto-start simultaneously.
/// Processes that lose the lock race simply wait for the socket to appear.
///
/// Returns `Ok(true)` if the daemon is accepting connections,
/// `Ok(false)` if the timeout elapsed.
pub fn start_daemon_background() -> Result<bool> {
    let ready = start_daemon_background_inner()?;
    if !ready {
        tracing::warn!("daemon did not start after recovery");
    }
    Ok(ready)
}

fn start_daemon_background_inner() -> Result<bool> {
    lifecycle_client::ensure(&Config::load()?, false)
}

fn daemon_run_lock_path(socket_path: &Path) -> PathBuf {
    socket_path.with_extension("run.lock")
}

fn daemon_run_lock_is_held(socket_path: &Path) -> Result<bool> {
    kunobi_daemon::ProcessLock::is_held(daemon_run_lock_path(socket_path))
        .context("observing daemon run lock")
}

/// Observe the daemon run lock without creating it: a missing file reads as
/// "not held", so a probe on a host that never ran a daemon leaves nothing
/// behind for `doctor` to report.
pub(crate) fn existing_daemon_run_lock_is_held(socket_path: &Path) -> Result<bool> {
    daemon_run_lock_is_held(socket_path)
}

/// Environment variables that decide the daemon's REMOTE, stripped from an
/// auto-spawned daemon's environment (kunobi-ninja/kache#706).
/// `KACHE_REMOTE_READONLY` remains inherited: it restricts writes rather than
/// selecting the remote, including automatic manifest publication.
///
/// A background daemon outlives the build that happened to start it and serves
/// every later build on the machine, so inheriting these makes its remote a
/// lottery decided by whoever won the startup race. In the reported case a
/// monorepo kept `KACHE_S3_*` in per-checkout `.cargo/config.toml`, present in
/// some worktrees and absent in others: 2,330 `no remote configured` failures
/// in six hours, then the remote silently began working after an unrelated
/// restart. With the default `daemon_idle_timeout_secs = 0` one unlucky first
/// start pins the machine to remote-off indefinitely.
///
/// The deeper reason env cannot be authoritative here: the daemon watches its
/// config FILE and restarts when it changes, and there is no equivalent for a
/// parent process's environment. A setting the daemon cannot watch cannot stay
/// correct for the daemon's lifetime.
///
/// Only the auto-spawn path is affected. An operator running `kache daemon
/// run` directly, or a service manager supplying `Environment=`, does not pass
/// through here and keeps env precedence — that placement is deliberate, not a
/// race.
const AMBIENT_REMOTE_ENV_VARS: &[&str] = &[
    "KACHE_S3_BUCKET",
    "KACHE_S3_ENDPOINT",
    "KACHE_S3_REGION",
    "KACHE_S3_PREFIX",
    "KACHE_S3_PROFILE",
    "KACHE_S3_USER_AGENT",
    "KACHE_LOCAL_ONLY",
];

/// Warn when this build's environment is the ONLY place a remote is
/// configured, because the daemon we are about to start will not use it
/// (kunobi-ninja/kache#706).
///
/// Silence is the failure mode being fixed: before this, such a setup either
/// worked or did not depending on which build won the startup race, with
/// nothing said either way. Deterministically not applying it is only an
/// improvement if the user is told, so this prints the remedy once, at the
/// moment the decision is made.
///
/// Says nothing when the config file already declares a remote (the common
/// case, where env is redundant or an intentional per-build override of a
/// remote the daemon has anyway), so the warning stays rare enough to read.
fn warn_if_remote_is_env_only(config: &Config) -> bool {
    let set: Vec<&str> = AMBIENT_REMOTE_ENV_VARS
        .iter()
        .copied()
        .filter(|name| std::env::var_os(name).is_some())
        .collect();
    if set.is_empty() {
        return false;
    }
    // The merged view. With these variables set, a host remote yields to them
    // in this build, so a remote left here is one the chosen file declares.
    let file_config = Config::load_file_config().unwrap_or_default();
    if file_config
        .cache
        .as_ref()
        .is_some_and(|cache| cache.remote.is_some())
    {
        return false;
    }
    let daemon_remote = daemon_remote_after_env_strip(&crate::config::host_config_status());
    let message = format!(
        "kache: a remote is configured only in this build's environment ({vars}), and the \n         \
         background daemon does not inherit it — {daemon_remote}.\n         \
         A daemon outlives the build that starts it and cannot watch an environment for \n         \
         changes, so an inherited remote would silently depend on which build happened to \n         \
         start it (kunobi-ninja/kache#706).\n         \
         Fix: move the remote into `[cache.remote]` in {path}, or start the daemon \n         \
         yourself with `kache daemon run` from this environment.",
        vars = set.join(", "),
        path = crate::config::resolve_config_path().display(),
    );
    let marker = crate::wrapper::warn_marker_path("daemon-remote-env", &config.cache_dir);
    crate::wrapper::warn_once_per_session(&marker, crate::wrapper::WARN_SESSION_SECS, &message);
    true
}

/// What the daemon falls back to once it drops the build's remote variables:
/// the host config's remote when the host file declares one, else none.
fn daemon_remote_after_env_strip(host: &crate::config::HostConfigStatus) -> String {
    match host {
        crate::config::HostConfigStatus::Present { path, keys }
            if keys.iter().any(|entry| entry.key == "cache.remote") =>
        {
            format!(
                "the daemon will use the remote in the host config {} instead",
                path.display()
            )
        }
        _ => "the daemon will run local-only".to_string(),
    }
}

/// Spawn `kache daemon run` detached, without leaking this process's
/// inheritable handles to it (kunobi-ninja/kache#704), and without leaking the
/// remote configuration of whichever build happened to start it
/// (kunobi-ninja/kache#706).
/// Remove the ambient remote settings from a daemon spawn, so the daemon
/// resolves its remote from its watched config file rather than from whichever
/// build started it. Split out so the stripping is testable without spawning.
fn strip_ambient_remote_env(command: &mut std::process::Command) {
    for name in AMBIENT_REMOTE_ENV_VARS {
        command.env_remove(name);
    }
}

/// `kache daemon run` for the binary at `exe`. A wrapper running behind a
/// compiler shim can start the daemon, and there `exe` can be the shim, so
/// this goes through [`crate::platform::self_command`].
fn daemon_run_command(exe: &Path) -> std::process::Command {
    let mut command = crate::platform::self_command(exe, "daemon");
    command.arg("run");
    command
}

/// Start `kache daemon run` detached from this process, with stderr going to
/// `stderr_target`.
///
/// kunobi-daemon does the detaching. On Unix the daemon leads a new session,
/// so Ctrl-C and the hangup of the terminal a build runs in do not reach it
/// (kunobi-ninja/kache#1205), and it holds no descriptor of ours beyond its
/// standard streams. On Windows it inherits only its three standard handles,
/// so a caller's pipe cannot stay open because of it and keep cargo waiting
/// for end of file (kunobi-ninja/kache#704, #1001), and it leaves the caller's
/// job object when the job allows it. Cargo's job does not: a daemon started
/// under cargo stays in cargo's job and stops when the build is interrupted.
/// `kache daemon install` starts it from a scheduled task instead.
fn spawn_detached_daemon(
    exe: &Path,
    stderr_target: kunobi_daemon::launch::DaemonOutput,
) -> Result<kunobi_daemon::launch::DaemonChild> {
    spawn_detached(daemon_run_command(exe), stderr_target)
}

/// Start the daemon for the engine at `exe`, logging to what `stderr` opens.
///
/// On Windows the daemon runs from a copy of `exe` ([`image`]), so installing
/// a new release can replace `exe`. When the copy cannot be made or started,
/// the daemon runs from `exe`, as it did before.
fn spawn_daemon(
    exe: &Path,
    deadline: Instant,
    stderr: impl Fn() -> kunobi_daemon::launch::DaemonOutput,
) -> Result<kunobi_daemon::launch::DaemonChild> {
    #[cfg(windows)]
    {
        let root = image::root();
        if let Ok(root) = &root
            && exe.starts_with(root)
        {
            // A process the daemon started runs its copy already. That copy
            // finds its frontend only through the envelope it was given.
            let frontend =
                crate::platform::frontend_executable().context("locating the Kache frontend")?;
            return spawn_detached(image::command(exe, &frontend), stderr());
        }
        let wait = image::lock_deadline(Instant::now(), deadline);
        let started = root.and_then(|root| {
            let lock = image::lock(&root, wait)?;
            let staged = image::stage(exe, &root, &lock)?;
            spawn_detached(
                image::command(&staged, &kache_shims::frontend_for(exe)),
                stderr(),
            )
        });
        match started {
            Ok(child) => return Ok(child),
            Err(error) => tracing::warn!(
                "starting the daemon from a copy of {} failed, so it runs that file and an \
                 upgrade cannot replace it until the daemon stops: {error:#}",
                exe.display()
            ),
        }
    }
    #[cfg(not(windows))]
    let _ = deadline;
    spawn_detached_daemon(exe, stderr())
}

fn spawn_detached(
    mut command: std::process::Command,
    stderr_target: kunobi_daemon::launch::DaemonOutput,
) -> Result<kunobi_daemon::launch::DaemonChild> {
    strip_ambient_remote_env(&mut command);
    // argv[0] is not carried over: kunobi-daemon cannot set it. That is safe
    // because `SELF_SPAWN_ENV` and the `daemon` argument already route the
    // child as a self-spawn before any compiler-shim name is considered, which
    // is how Windows has always worked.
    let mut daemon = kunobi_daemon::launch::DaemonCommand::from(&command);
    daemon.stderr(stderr_target).readiness_channel();
    let child = {
        #[cfg(unix)]
        let _admission = kache_ipc::descriptors::spawn_guard();
        daemon.spawn().context("spawning daemon process")?
    };
    if child.in_callers_job() {
        tracing::debug!(
            "the daemon (PID {}) shares the build's job object and stops if the build is \
             interrupted; `kache daemon install` starts it outside any build",
            child.id()
        );
    }
    Ok(child)
}

// ── Tests ────────────────────────────────────────────────────────

// Daemon tests run on every platform via the cross-platform `transport` layer
// (Unix domain sockets on Unix, named pipes on Windows). The handful of tests
// that exercise Unix-only semantics directly — socket *files* on disk, POSIX
// process termination via `sh` — are individually `#[cfg(unix)]`-gated below.
#[cfg(test)]
mod tests;
