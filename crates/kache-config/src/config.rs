#[cfg(unix)]
pub mod unix_ipc;

use crate::invocation::InvocationEnv;
use anyhow::{Context, Result};
use bytesize::ByteSize;
use kache_core::store_config::IndexMode;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub const DEFAULT_DAEMON_IDLE_TIMEOUT_SECS: u64 = 0;

/// Default in-flight heartbeat cadence (kunobi-ninja/kache#131).
pub const DEFAULT_HEARTBEAT_SECS: u64 = 30;
pub const DEFAULT_PLANNER_TIMEOUT_MS: u64 = 750;
pub const DEFAULT_S3_POOL_IDLE_SECS: u64 = 300;

/// Prefetch plan budgets (kunobi-ninja/kache#616). These bound a pathological
/// plan; they are not tuned optima, and settling them needs the cold-CI
/// attribution that #618 is about. 0 disables a dimension.
pub const DEFAULT_PREFETCH_ENABLED: bool = true;
pub const DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS: u64 = 60;
/// The pull request prefix to use, from a configured value: `None` when it is
/// blank. It must differ from `base` and neither may contain the other, so
/// that nothing a pull request writes is ever under the base prefix.
pub fn pull_request_prefix_for(base: &str, configured: &str) -> Result<Option<String>> {
    scoped_prefix(base, configured, false)
}

fn scoped_prefix(base: &str, configured: &str, separate_bucket: bool) -> Result<Option<String>> {
    let configured = configured.trim();
    if configured.is_empty() {
        return Ok(None);
    }
    let prefix = resolve_remote_prefix(configured)?;
    let nested = |outer: &str, inner: &str| {
        outer.is_empty() || inner == outer || inner.starts_with(&format!("{outer}/"))
    };
    anyhow::ensure!(
        !prefix.is_empty()
            && (separate_bucket || (!nested(base, &prefix) && !nested(&prefix, base))),
        "pull_request_prefix {prefix:?} must differ from the remote prefix {base:?} and \
         neither may contain the other"
    );
    Ok(Some(prefix))
}

/// `remote_key_listing` when neither the environment nor the file sets it:
/// on for a filesystem remote, where listing is a directory walk that needs
/// no extra permission; off for S3, where it needs `s3:ListBucket` and costs a
/// LIST per daemon every refresh, so readers need only `s3:GetObject`.
pub fn default_remote_key_listing(remote: Option<&RemoteConfig>) -> bool {
    matches!(
        remote.map(|remote| &remote.backend),
        Some(RemoteBackendConfig::Filesystem(_))
    )
}
pub const DEFAULT_PREFETCH_MAX_KEYS: u64 = 2000;
pub const DEFAULT_PREFETCH_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
pub const DEFAULT_PREFETCH_DEADLINE_SECS: u64 = 300;

/// Put-side admission control is off by default. A non-zero threshold skips
/// local retention unless the current wrapper path can publish the canonical
/// entry to a writable remote.
pub const DEFAULT_MIN_STORE_COMPILE_MS: u64 = 0;

/// Put-side size-to-compile-time admission limit in decimal MB (`1_000_000`
/// bytes) per compile second (`0` = off). Applies to output sets larger than
/// 10 MB when compile time is non-zero, unless the current wrapper path can
/// publish the canonical entry to a writable remote.
pub const DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND: u64 = 0;

/// Age-based retention applied automatically by unattended GC sweeps, in
/// hours. This is opt-in because enabling a retention deadline on upgrade
/// would immediately delete previously valid cold entries.
pub const DEFAULT_GC_MAX_AGE_HOURS: u64 = 0;

/// Disk-share store budget when `KACHE_MAX_SIZE` / `[cache] local_max_size`
/// are unset. 5% of the volume that holds the store, rounded to the nearest
/// GiB, then clamped to 5GiB..=100GiB. A failed size probe falls back to
/// 50GiB so the store stays bounded.
pub const DISK_SHARE_PERCENT: u64 = 5;
pub const DISK_SHARE_FLOOR: u64 = 5 * 1024 * 1024 * 1024;
pub const DISK_SHARE_CAP: u64 = 100 * 1024 * 1024 * 1024;
pub const DISK_SHARE_FALLBACK: u64 = 50 * 1024 * 1024 * 1024;

/// Largest share of a volume `KACHE_MAX_SHARE` / `[cache] local_max_share`
/// accepts, in percent. The rest stays for the builds the cache serves.
pub const DISK_SHARE_MAX_PERCENT: u64 = 90;

/// Remote resilience (kunobi-ninja/kache#327, #564). The daemon-side operation
/// deadline matches `DEFAULT_PREFETCH_DEADLINE_SECS`: generous enough that no
/// legitimate background transfer changes behavior while still bounding a
/// slow-drip body. Synchronous compiler-wrapper demand has its own configurable
/// budget, which this operation deadline may shorten. The
/// negative TTL matches `DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS`: the daemon
/// already treats LIST data of that age as authoritative for misses, so
/// remembering a per-key definitive 404 for the same period introduces no new
/// staleness class.
pub const DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS: u64 = 300;
/// Limits for background uploads (kunobi-ninja/kache#1859).
pub const DEFAULT_REMOTE_UPLOAD_MAX_ATTEMPTS: u32 = 5;
pub const DEFAULT_REMOTE_UPLOAD_MEMORY_BYTES: u64 = 1 << 30;
pub const DEFAULT_REMOTE_UPLOAD_TIMEOUT_SECS: u64 = 300;

/// The upload admission budget must be at least 2 KiB.
pub fn checked_remote_upload_memory_bytes(bytes: u64) -> Option<u64> {
    (bytes >= 2048).then_some(bytes)
}

/// Default end-to-end synchronous restore wait, independently configurable.
pub const DEFAULT_DEMAND_TIMEOUT_SECS: u64 = 3;

/// A demand wait must stay positive and fit a finite, portable seconds range.
/// This also keeps conversion to milliseconds and supported Instant clocks bounded.
pub fn checked_demand_timeout_secs(seconds: u64) -> Option<u64> {
    let seconds = u32::try_from(seconds).ok()?;
    (seconds != 0).then_some(u64::from(seconds))
}

/// Default seconds a compiler invocation may spend in coordination waits, and a
/// test binary may wait for slots, before it runs without them.
pub const DEFAULT_SCHEDULER_WAIT_TIMEOUT_SECS: u64 = 1800;

/// A scheduler wait limit is whole seconds in a finite, portable range. Unlike
/// the demand wait, `0` is valid and means no limit.
pub fn checked_scheduler_wait_timeout_secs(seconds: u64) -> Option<u64> {
    u32::try_from(seconds).ok().map(u64::from)
}

pub const DEFAULT_REMOTE_NEGATIVE_TTL_SECS: u64 = 60;
/// Hard bound on durable upload intents. Shared by spool persistence/replay and
/// GC protection so an overfull directory fails closed instead of leaving an
/// unbounded or partially protected key set.
pub const UPLOAD_SPOOL_MAX_JOBS: usize = 65_536;

/// One volume-local shard of the content store: blobs and index for builds
/// whose outputs live on `volume`, so they share inodes instead of copying
/// across mounts on every build (kunobi-ninja/kache#191). The keyspace stays
/// global — a shard is an address, never an identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeStore {
    /// Normalized volume root this shard serves (`D:\` on Windows,
    /// `/mnt/biglake/` on Unix).
    pub volume: String,
    /// Shard store dir on that volume (holds `blobs/`, `index.db`,
    /// `staging/`). Sockets, events, and markers stay in the main runtime.
    pub store: PathBuf,
    /// Explicit `KACHE_MAX_SIZE` / `[cache] local_max_size`, which applies
    /// to each shard as it does to the main store. `None` means the shard's
    /// budget is the disk share of the filesystem that holds it, measured
    /// when GC sweeps it (kunobi-ninja/kache#974).
    pub max_size: Option<u64>,
}

/// Join a relative path onto the process cwd so `[cache.volumes]` keys, which
/// are absolute, can match compiler `-o` paths that cargo passes relatively.
fn absolutize_volume_path(path: &Path) -> PathBuf {
    if path.is_absolute() {
        return path.to_path_buf();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(path))
        .unwrap_or_else(|_| path.to_path_buf())
}

/// Default `[cache] event_log_max_size`. Rotation keeps the build in
/// progress up to half of this, which covers about 1,700 events of the
/// largest events seen (about 19 KB each, in a substrate build) and over
/// 20,000 of the usual 1.4 KB (kunobi-ninja/kache#1209).
pub const DEFAULT_EVENT_LOG_MAX_SIZE: u64 = 64 * 1024 * 1024;

/// Default `[cache] event_archive_days`: past the 24 h every windowed command
/// uses by default, and a week for `--since 7d`.
pub const DEFAULT_EVENT_ARCHIVE_DAYS: u64 = 8;

/// Default `[cache] event_archive_max_size`. Build events compress about
/// tenfold, so a busy machine's week fits.
pub const DEFAULT_EVENT_ARCHIVE_MAX_SIZE: u64 = 512 << 20;

/// Maximum bytes downloaded or unpacked for one restored entry or debug bundle.
pub const DEFAULT_RESTORE_MAX_SIZE: u64 = 8 * 1024 * 1024 * 1024;

/// Default for [`Config::build_script_out_dir_max_size`].
pub const DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE: u64 = 5 << 30;

/// Default for [`Config::incremental_seed_max_size`]. One finalized session of
/// a large crate built at `opt-level = 3` measures about 1.5 GiB.
pub const DEFAULT_INCREMENTAL_SEED_MAX_SIZE: u64 = 1 << 30;

/// Default for [`Config::incremental_seed_store_max_size`].
pub const DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE: u64 = 8 << 30;

/// Default for [`Config::incremental_seed_store_max_seeds`].
pub const DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS: u32 = 128;

/// Default for [`Config::auto_clean_unused_units_days`].
pub const DEFAULT_UNUSED_UNITS_DAYS: u64 = 30;

/// The free-space floor below which builds evict cache entries, unless
/// `cache.auto_recover_min_free_bytes` says otherwise.
pub const DEFAULT_RECOVERY_FLOOR: u64 = 10 << 30;

/// The floor when none is configured: [`DEFAULT_RECOVERY_FLOOR`], or none in
/// CI. A runner's disk lasts one job, and a CI cache keeps entries this job
/// did not use for the next one, so evicting them would cost later jobs hits
/// to free space the runner is about to discard.
pub fn default_recovery_floor(in_ci: bool) -> u64 {
    if in_ci { 0 } else { DEFAULT_RECOVERY_FLOOR }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub cache_dir: PathBuf,
    /// Job/process-lifetime state root. Defaults to [`Self::cache_dir`] for
    /// compatibility, but can be separated from a persistent node-local store
    /// with `KACHE_RUNTIME_DIR` / `[cache] runtime_dir`. When
    /// `KACHE_TRUST_DOMAIN` isolates the store, a defaulted runtime dir
    /// follows that isolated path; an explicit runtime dir does not.
    pub runtime_dir: PathBuf,
    /// Optional daemon IPC endpoint resolved once by [`Config::load`].
    /// `None` selects the default daemon endpoint.
    pub socket_path_override: Option<PathBuf>,
    /// Isolated Unix IPC chosen for the primary store before volume routing.
    pub shared_store_socket: Result<Option<PathBuf>, String>,
    /// Volume-local store shards from `[cache.volumes]` (empty when
    /// unconfigured). The wrapper opens the matching shard as `cache_dir`
    /// so ingest and restore stay on that volume.
    pub volume_stores: Vec<VolumeStore>,
    pub max_size: u64,
    /// Explicit `KACHE_MAX_SHARE` / `[cache] local_max_share`: the percent of
    /// its volume a store may use when no explicit size is set. `None` is
    /// the default [`DISK_SHARE_PERCENT`], clamped to
    /// [`DISK_SHARE_FLOOR`]..=[`DISK_SHARE_CAP`]; an explicit share keeps
    /// the floor but not the cap.
    pub max_share: Option<u64>,
    /// Per-entry remote download/extraction and debug-bundle unpack budget.
    /// `cache.restore_max_size` / `KACHE_RESTORE_MAX_SIZE`, default 8 GiB.
    pub restore_max_size: u64,
    pub remote: Option<RemoteConfig>,
    /// Why the remote is unavailable, when a remote *was* configured but could
    /// not be resolved. Kept as a message rather than propagated out of
    /// [`Config::load`] so a misconfigured remote degrades to local-only instead
    /// of failing every compiler invocation; commands that exist to talk to the
    /// remote surface it through [`Config::require_remote`].
    pub remote_error: Option<String>,
    pub disabled: bool,
    /// Route eligible local Cargo shim commands through Blaze. Off by default.
    /// `[cache] blaze` / `KACHE_BLAZE`; CI and explicit profiles stay with Cargo.
    pub blaze: bool,
    /// Give Cargo check and Clippy their own target directory unless the user
    /// configured an output directory. Enabled by default.
    pub separate_check_targets: bool,
    pub cache_executables: bool,
    /// Opt-in C/C++ whole-program link caching (epic #762 / #259). Off by
    /// default until path/repro gates pass. `KACHE_CACHE_CC_LINKS` or
    /// `[cache] cache_cc_links`.
    pub cache_cc_links: bool,
    /// Opt-in caching for rustc compiles that load a codegen backend from a
    /// dylib (`-Zcodegen-backend=<path>`). Such a backend can write files
    /// rustc does not report, which a cache hit would not restore, so these
    /// compiles bypass the cache unless this is set. The key covers the dylib
    /// file only, not libraries it loads at run time.
    /// `KACHE_TRUST_CODEGEN_BACKENDS` or `[cache] trust_codegen_backends`.
    pub trust_codegen_backends: bool,
    /// Capture Cargo liveness receipts for exact-scope unit cleanup. Off by default.
    /// `KACHE_TARGET_LIVENESS` or `[cache] target_liveness`.
    pub target_liveness: bool,
    pub clean_incremental: bool,
    /// Keep rustc incremental compilation for Cargo mutation workloads by
    /// bypassing artifact caching and isolating their incremental state.
    pub preserve_incremental: bool,
    /// Automatically preserve rustc incremental compilation when kache detects
    /// that repeated source variants benefit more from incremental reuse than
    /// artifact caching. Enabled by default; `preserve_incremental` remains the
    /// explicit force mode.
    pub adaptive_incremental: bool,
    /// Seed private incremental state from compatible local Cargo targets.
    /// Enabled by default; `KACHE_SEED_INCREMENTAL=0` opts out.
    pub seed_incremental: bool,
    /// Optional explicit donor profile for worktree incremental seeds.
    pub incremental_seed_from: Option<PathBuf>,
    /// Largest incremental state one seed import copies, 1 GiB by default. A
    /// larger session is not imported and the compile starts fresh.
    /// `KACHE_INCREMENTAL_SEED_MAX_SIZE` or `[cache] incremental_seed_max_size`.
    pub incremental_seed_max_size: u64,
    /// Bytes the seed store under the cache directory may hold, 8 GiB by
    /// default. The least recently kept sessions are dropped first.
    /// `KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE` or `[cache]
    /// incremental_seed_store_max_size`.
    pub incremental_seed_store_max_size: u64,
    /// Sessions the seed store under the cache directory may hold, `128` by
    /// default. `KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS` or `[cache]
    /// incremental_seed_store_max_seeds`.
    pub incremental_seed_store_max_seeds: u32,
    /// Enable all current and future experiments before they become defaults.
    /// `KACHE_UNSTABLE=1` / `[cache] unstable = true`. Off by default.
    pub unstable: bool,
    pub event_log_max_size: u64,
    pub event_log_keep_lines: usize,
    /// Days the events a log rotation drops stay in `events.jsonl.archive/`
    /// (default 8; `0` keeps no archive). `[cache] event_archive_days`.
    pub event_archive_days: u64,
    /// The most the event archive holds, compressed (default 512 MiB); the
    /// oldest segments go first. `[cache] event_archive_max_size`.
    pub event_archive_max_size: u64,
    /// Zstd compression level (1-19, default 3). Lower = faster, higher = smaller.
    pub compression_level: i32,
    /// Max concurrent S3 operations (default 16).
    pub s3_concurrency: u32,
    /// Enable speculative prefetch planning and downloads (default true).
    /// When false, the daemon skips manifest warming, advisory/fallback planning,
    /// and remote key-cache population. Exact-key remote checks and background
    /// uploads remain enabled. Set via `KACHE_PREFETCH_ENABLED` or
    /// `[cache] prefetch_enabled`.
    pub prefetch_enabled: bool,
    /// List the remote's keys (default false). Listing fills the daemon's key
    /// cache, whose entries back a last-resort prefetch guess for crates no
    /// manifest, shard or history covers, and finds packed-prefetch catalogs.
    /// It needs `s3:ListBucket`. Off, readers need only `s3:GetObject`. Set
    /// via `KACHE_REMOTE_KEY_LISTING` or `[cache] remote_key_listing`.
    pub remote_key_listing: bool,
    /// Read a publisher's packed-prefetch catalog pointer by exact key.
    pub prefetch_catalog_head: bool,
    /// Periodic remote key-cache refresh interval in seconds (default 60).
    /// `0` performs one initial population and disables periodic refreshes.
    /// Ignored when `prefetch_enabled` is false. Set via
    /// `KACHE_REMOTE_KEY_CACHE_REFRESH_SECS` or
    /// `[cache] remote_key_cache_refresh_secs`.
    pub remote_key_cache_refresh_secs: u64,
    /// Max cache entries one prefetch plan may download (default 2000, 0 =
    /// unlimited). A guardrail against a pathological plan, not a tuned
    /// optimum (kunobi-ninja/kache#616). Set via `KACHE_PREFETCH_MAX_KEYS` or
    /// `[cache] prefetch_max_keys`.
    pub prefetch_max_keys: u64,
    /// Max compressed bytes one prefetch plan may download (default 2 GiB,
    /// 0 = unlimited).
    ///
    /// SOFT cap: the coordinator stops LAUNCHING downloads once the budget is
    /// spent, so the overshoot is bounded by whatever was already in flight
    /// (at most `prefetch_concurrency_cap` objects). A hard cap would need a
    /// counted, cancellable read path in the remote backend. Set via
    /// `KACHE_PREFETCH_MAX_BYTES` or `[cache] prefetch_max_bytes`.
    pub prefetch_max_bytes: u64,
    /// How long one prefetch plan may keep starting downloads, in seconds
    /// (default 300, 0 = no deadline). Measured from plan dispatch. Downloads
    /// already in flight are allowed to finish: cancelling one throws away
    /// bytes already paid for.
    pub prefetch_deadline_secs: u64,
    /// Local put-side admission threshold in milliseconds (default `0`, off).
    /// A publish-capable path with a writable remote overrides it so admission
    /// never suppresses publication; local-only paths still honor the threshold.
    pub min_store_compile_ms: u64,
    /// Local put-side size-to-compile-time admission limit in decimal MB
    /// (`1_000_000` bytes) per compile second (default `0`, off). Output sets
    /// larger than 10 MB with non-zero compile time are not stored when their
    /// size in MB exceeds this limit times compile duration in seconds. A
    /// publish-capable path with a writable remote overrides it so admission
    /// never suppresses publication; local-only paths still honor the limit.
    pub max_store_mb_per_compile_second: u64,
    /// Age retention applied by unattended GC sweeps, in hours (default `0`,
    /// disabled). Set via `KACHE_GC_MAX_AGE_HOURS` or
    /// `[cache] gc_max_age_hours`.
    pub gc_max_age_hours: u64,
    /// Permit GC to evict an entry even when its last store blob is still
    /// hardlinked or block-cloned into a build target. Off by default because
    /// that eviction frees no disk and destroys a usable cache hit. Enable it
    /// only when enforcing the store namespace limit matters more than disk
    /// reclamation. Set via `KACHE_GC_EVICT_SHARED=1`/`=true` or
    /// `[cache] gc_evict_shared = true`.
    pub gc_evict_shared: bool,
    /// Whether bytes a build output still holds count toward `max_size`.
    /// Left out by default (kunobi-ninja/kache#1206). Counted, a size sweep
    /// still keeps those entries and tries to reach its target by evicting
    /// others. Set via `KACHE_COUNT_HELD_IN_MAX_SIZE=1`/`=true` or
    /// `[cache] count_held_in_max_size = true`.
    pub held_bytes_budget: kache_core::store_config::HeldBytesBudget,
    /// Daemon idle timeout in seconds (default 0 = no timeout).
    pub daemon_idle_timeout_secs: u64,
    /// How long an idle TCP/TLS connection is kept in the S3 client's pool, in
    /// seconds (default 300). Tuned higher than hyper's 90s default so that
    /// gaps between S3 bursts (e.g. between prefetch and post-build sync)
    /// reuse warm TLS sessions instead of re-handshaking. Set lower if you sit
    /// behind a load balancer with an aggressive idle timeout that may drop
    /// connections silently.
    pub s3_pool_idle_secs: u64,
    /// Total daemon deadline for a remote operation, in seconds (default 300,
    /// 0 = no daemon-configured deadline; kunobi-ninja/kache#327). Synchronous
    /// demand also respects `demand_timeout_secs`; background upload/prefetch
    /// work uses this operation deadline directly. On demand
    /// expiry the daemon reports a miss so rustc recompiles locally — the cache
    /// is an optimization, never a hard dependency. Set via
    /// `KACHE_REMOTE_RESTORE_TIMEOUT_SECS` or
    /// `[cache] remote_restore_timeout_secs`.
    pub remote_restore_timeout_secs: u64,
    /// Maximum background upload attempts, including the first (default 5).
    /// Exhaustion retires the upload intent and leaves the local entry for GC.
    pub remote_upload_max_attempts: u32,
    /// Buffered compressed upload pack budget (default 1 GiB, minimum 2 KiB).
    pub remote_upload_memory_bytes: u64,
    /// S3 upload response timeout in seconds (default 300). Reads retain their
    /// separate inactivity deadline; the daemon operation deadline still applies.
    pub remote_upload_timeout_secs: u64,
    /// Maximum synchronous wrapper demand wait, in seconds (default 3).
    /// Set on both peers and restart the daemon to allow a longer restore.
    /// Invalid zero or out-of-range values fall back to the file or default.
    pub demand_timeout_secs: u64,
    /// How long the daemon remembers a definitive remote miss (404 only), in
    /// seconds (default 60, 0 = disabled; kunobi-ninja/kache#564). Repeated
    /// checks for the same absent key within the TTL answer miss without
    /// touching S3, so parallel wrappers don't stampede the remote for keys
    /// nobody has uploaded yet. Soft failures (timeouts, 5xx, credential
    /// errors) are never remembered, and a successful upload of the key clears
    /// its entry immediately. Set via `KACHE_REMOTE_NEGATIVE_TTL_SECS` or
    /// `[cache] remote_negative_ttl_secs`.
    pub remote_negative_ttl_secs: u64,
    /// A secondary compiler-wrapper to hand ordinary passed-through compiles
    /// to. When kache declines to cache a compile outside its adaptive lane, it
    /// runs `<fallback> <compiler> <args>` instead of the bare
    /// compiler — so the fallback gets a chance to cache what kache
    /// doesn't. Kache runs its own isolated adaptive compiles directly so one
    /// implementation owns the incremental state and lock. `None` = plain
    /// passthrough. Set via `KACHE_FALLBACK` or `[cache] fallback` in the config
    /// file.
    pub fallback: Option<String>,
    /// An opaque string folded into every cache key. Lets a project
    /// force a cold cache on a change kache cannot otherwise observe —
    /// e.g. a cross-target libc/sysroot change, a toolchain-closure bump
    /// (mold/linker, a Nix store rebuild), or another change that alters
    /// compiled output but leaves every observed version unchanged. Set it to
    /// a hash of the toolchain
    /// (or any sentinel) and a change re-keys instead of serving a
    /// stale hit. `None`/empty = no effect (keys are byte-identical to
    /// not setting it). Set via `KACHE_KEY_SALT` or `[cache] key_salt`.
    pub key_salt: Option<String>,
    /// Env vars (besides OUT_DIR) whose values only locate an `include!`'d
    /// file, so their absolute path may be normalized in the cache key. Plain
    /// `VAR` entries remain gated by source/include safety checks. A scoped
    /// `rustc_crate_name:VAR` entry is an explicit assertion that bypasses
    /// those scans for exactly that crate and variable; crate names use
    /// rustc's underscore form. `CARGO_MANIFEST_DIR` is refused in both
    /// forms.
    /// Set via `KACHE_PATH_ONLY_ENV_VARS` (comma/space-separated) or
    /// `[cache] path_only_env_vars`. Empty (the default) leaves only built-in
    /// OUT_DIR normalization.
    /// For build-script runs, plain RUSTC_LINKER/RUSTC/RUSTDOC entries also
    /// normalize tool paths under KACHE_BASE_DIR and key their file contents.
    pub path_only_env_vars: Vec<String>,
    /// Crate names whose eligible compiles bypass the artifact cache with
    /// policy-owned rustc incremental state, regardless of the adaptive
    /// heuristic's state and of whether the Cargo command selects the package.
    ///
    /// Eligible listed crates use the adaptive policy's narrow Cargo layout,
    /// isolated directory, exclusive lease, hidden-input checks, and cache
    /// eligibility gates. Unsafe layouts, hidden inputs, exclusions, and
    /// lease contention keep the normal cache/passthrough path and strip
    /// Cargo's original incremental argument. User-facing executables first
    /// follow `cache_executables`; the existing intentional managed
    /// passthrough is available only when no fallback owns the compile. This
    /// is intended for edit-loop-hot leaf crates that should skip the
    /// adaptive policy's learning step (its first miss).
    ///
    /// Entries match the exact rustc `--crate-name`; `-` is normalized to `_`
    /// on both sides. A Cargo package name is not authoritative because one
    /// package may define differently named library, binary, and test targets.
    /// Set via
    /// `KACHE_INCREMENTAL_CRATES` (comma/whitespace-separated) or
    /// `[cache] incremental_crates`. Empty (the default) = feature off.
    pub incremental_crates: Vec<String>,
    /// Environment variables to fold into every cache key (kunobi-ninja/kache#635).
    ///
    /// rustc reports an env var as a dep-info `# env-dep:` line only when a
    /// crate reads it through `env!`/`option_env!`. A **proc macro** that
    /// branches on `std::env::var` at expansion time is invisible: the rustc
    /// command line and every reported input are byte-identical between a run
    /// with the var set and one without, so kache keys both compiles the same
    /// and can serve the wrong expansion. (`proc_macro::tracked_env` would fix
    /// this at the source, but it is still unstable.)
    ///
    /// Listing the vars that steer expansion makes them part of the key, so the
    /// two modes get distinct entries instead of colliding. Entries are exact
    /// names or a trailing-`*` prefix glob (`BOLTFFI_*`); matching is ASCII
    /// case-insensitive. Only vars actually present in the environment are
    /// folded, so an empty match set leaves the key byte-identical to the
    /// feature-off case. Union-only: a misdeclared entry can cost a cache miss,
    /// never a wrong restore. Set via `KACHE_KEY_ENV_VARS`
    /// (comma/whitespace-separated) or `[cache] key_env_vars`.
    pub key_env_vars: Vec<String>,
    /// Additional absolute path prefixes to normalize in both cache-key inputs
    /// and compiler-emitted paths. Unlike the legacy single-prefix
    /// `KACHE_BASE_DIR`, this is a file-only list (`[paths] base_dirs`) so a
    /// project can pin the same deterministic rule set for every contributor.
    /// Entries are lexically normalized, deduplicated, and sorted at load time;
    /// they need not exist on the current host (container/Snap/AppImage roots
    /// are commonly absent outside the environment that uses them).
    pub base_dirs: Vec<String>,
    /// User-declared cc/c++ flags to allow into caching ahead of
    /// built-in support (issue #95). kache's cc allow-list refuses any
    /// flag it doesn't model; listing one here makes kache *stop
    /// refusing* it and fold the flag verbatim into the cache key, so a
    /// different flag value still produces a different key (never a
    /// miscache by value). Matched **exactly** against the command line;
    /// only flags actually present are folded. This can only *add* to the
    /// hashable set — it cannot override structural refusals (link mode,
    /// coverage, multi-arch, PCH, modules, …). Empty = feature off (keys
    /// byte-identical to not setting it). Set via
    /// `KACHE_CC_EXTRA_ALLOWLIST_FLAGS` (whitespace-separated) or
    /// `[cc] extra_allowlist_flags`.
    ///
    /// Sharp edge: host-dependent flags like `-march=native` are a
    /// constant string but compile to per-CPU objects; folded verbatim
    /// they collide across machines. List explicit values, not `native`.
    pub cc_extra_allowlist_flags: Vec<String>,
    /// Strict local-only mode (#221): when on, kache ignores **all** remote
    /// and planner configuration and environment — no S3 bucket, no planner
    /// endpoint, no egress of any kind — so a build is guaranteed hermetic.
    /// Local caching stays fully on (unlike `disabled`, which turns caching
    /// off entirely). A single deterministic switch so a stray `~/.config`
    /// remote or leaked `KACHE_S3_*` / `KACHE_PLANNER_*` env can't pull a
    /// hermetic build off the network. Set via `KACHE_LOCAL_ONLY=1`/`=true`
    /// or `[cache] local_only`; env wins over the file.
    pub local_only: bool,
    /// Read-only remote consumer mode: when on, kache performs remote cache
    /// reads/restores as normal, but suppresses all remote uploads/writes.
    /// This is useful for environments with GET-only credentials (e.g. fork/PR
    /// CI or shared read-only caches). Set via `KACHE_REMOTE_READONLY=1`/`=true`
    /// or `[cache] remote_readonly`; env wins over the file.
    ///
    /// Untrusted CI (pull requests, tags, unprotected branches) also forces
    /// this on. `KACHE_REMOTE_READONLY=0` does not disable that. See
    /// [`crate::policy`].
    pub remote_readonly: bool,
    /// Another local store this process only reads, after its own: the
    /// directory that holds that store's `index.db`. For a CI container given
    /// the host's store through a read-only mount. A hit there is restored by
    /// private copy. The mount must enforce filesystem protection because
    /// SQLite can create WAL side files on a writable mount. Set via
    /// `KACHE_READONLY_STORE` or `[cache] readonly_store`; env wins over the
    /// file, and an empty value turns it off.
    pub readonly_store: Option<PathBuf>,
    /// The prefix this pull request job writes to and reads from after the
    /// base prefix: `[cache.remote] pull_request_prefix` or
    /// `KACHE_PULL_REQUEST_PREFIX`, resolved only in a pull request job
    /// ([`crate::policy::pull_request_job`]). Protected-branch pushes never
    /// read it. `None` elsewhere, and in a pull request job without it, which
    /// stays read-only. OCI pull request jobs always stay read-only because
    /// registry permissions apply to repositories rather than tag prefixes.
    pub pull_request_prefix: Option<String>,
    /// Opt-in too-new-input guard (kunobi-ninja/kache#324): when on, an
    /// invocation whose keyed inputs were modified at/after the build started
    /// is looked up but NOT stored (its hashes are racy relative to what the
    /// compiler reads). Off by default. A key derived after the compile, from
    /// the dep-info it emitted, always refuses a source modified since the
    /// build started; this option extends the check to the other keyed inputs
    /// and to keys taken before the compile, and refuses an input whose size,
    /// write time or inode moved after the key read it. It applies to rustc:
    /// C/C++ and CUDA compiles always check the files their key hashes, and a
    /// key taken before such a compile does not count a stamp ahead of the
    /// clock when it read the file as a write. Set via
    /// `KACHE_MODIFIED_INPUT_GUARD=1`/`=true` or `[cache] modified_input_guard`;
    /// env wins over the file.
    pub modified_input_guard: bool,
    /// Input-set predictions: each eligible rustc invocation remembers
    /// the source closure its dep-info pre-pass discovered, and a later build
    /// of the same unit derives the key from that record instead of spawning
    /// the pre-pass (kunobi-ninja/kache#939). Every path and env value in the
    /// record is re-validated first, and any doubt runs the pre-pass;
    /// `KACHE_VERIFY_INPUT_PREDICTIONS=sampled|always` cross-checks records
    /// against it and counts disagreements. Enabled by default; disable with
    /// `KACHE_INPUT_PREDICTIONS=0` or `[cache] input_predictions = false`.
    /// The environment overrides the file.
    pub input_predictions: bool,
    /// Make every `kache report` append its session line to
    /// `<cache dir>/telemetry/sessions.jsonl`, as `--record` does, and every
    /// GC run append one line to `telemetry/gc-runs.jsonl`. Off by default. Set via `KACHE_RECORD_SESSIONS=1`/`=true` or `[cache]
    /// record_sessions`; env wins over the file.
    pub record_sessions: bool,
    /// Windows only: restore cache hits via HARDLINK instead of copy (#429).
    /// Off by default — and only relevant on a non-CoW volume (NTFS), where the
    /// default is an independent copy because a hardlink to a read-only store
    /// blob is itself read-only and breaks any consumer that deletes or rewrites
    /// its output (Firefox's configure conftest). A ReFS volume (Dev Drive)
    /// always block-clones regardless of this flag — independent AND deduped.
    /// Turn this on ONLY if you accept the risk: your build must never delete or
    /// modify a restored object in place (an in-place strip/objcopy or a later
    /// overwrite would corrupt the shared store blob), and concurrent builds
    /// sharing the store may re-date an artifact another process is reading
    /// (#794). Trades correctness for working-tree dedup on NTFS. No effect off
    /// Windows. Set via
    /// `KACHE_WINDOWS_HARDLINK=1`/`=true` or `[cache] windows_hardlink`.
    pub windows_hardlink: bool,
    /// Let every target directory hardlink the same store blob (Unix, no
    /// reflink). Off, at most one target directory shares a blob's inode and
    /// later consumers get a private copy, because the restore-time mtime
    /// stamp on a shared inode re-dates the artifact in the other tree and
    /// can make that tree's dependents look stale (#794). Turn this on when
    /// target directories are single-use — a CI job's tree that no later
    /// `cargo` will examine — and restores of already-cached artifacts cost
    /// a link instead of a copy. Set via `KACHE_SHARED_HARDLINK_RESTORES=1`
    /// or `[cache] shared_hardlink_restores`.
    pub shared_hardlink_restores: bool,
    /// Compile before keying when a unit has no closure record and no remote
    /// could hold its entry (a certain miss), then key from the dep-info
    /// rustc emitted instead of spawning the dep-info pre-pass first. On by
    /// default; `KACHE_DEFERRED_DISCOVERY=0` or
    /// `[cache] deferred_discovery = false` keeps the pre-pass on every miss.
    pub deferred_discovery: bool,
    /// Compile a registry proc macro, or a lib only proc macros link, whose
    /// `OUT_DIR` is empty against one shared read-only directory under the
    /// cache dir (or `out_dir_alias_root`), so the path it bakes is the same
    /// in checkouts sharing that root. On by
    /// default on Unix; `KACHE_OUT_DIR_ALIAS=0` or
    /// `[cache] out_dir_alias = false` turns it off.
    pub out_dir_alias: bool,
    /// Shared empty OUT_DIR root, independent of the local store. Defaults to
    /// `<cache_dir>/out-dirs`. Must be absolute and outside the checkout.
    /// Set via `KACHE_OUT_DIR_ALIAS_ROOT` or `[cache] out_dir_alias_root`.
    pub out_dir_alias_root: Option<PathBuf>,
    /// Store new and downloaded entries without an fsync on the build path.
    /// The daemon (or the next `kache gc`) flushes them shortly after; until
    /// then a hit on such an entry verifies its bytes before restoring. On by
    /// default; `KACHE_DEFERRED_DURABILITY=0` or
    /// `[cache] deferred_durability = false` flushes every entry inside the
    /// compile or download that stored it.
    pub deferred_durability: bool,
    /// Local index policy: `auto` (default), `conservative`, or `off`.
    /// Auto currently resolves to conservative (WAL + NORMAL). Off disables
    /// index fsync and must be selected explicitly for disposable storage.
    pub index_mode: IndexMode,
    /// Hand a finished cc compile's store put to the daemon so the wrapper
    /// returns as soon as the object is written (see `daemon_publish`). On
    /// by default; `KACHE_DAEMON_PUBLISH=0` or `[cache] daemon_publish =
    /// false` keeps every put in the wrapper. Without a reachable daemon the
    /// wrapper stores on its own either way.
    pub daemon_publish: bool,
    /// Prepare cold MSVC runtime hashes in the daemon while native units compile.
    /// The first units may run without caching. Disable with
    /// `KACHE_NATIVE_RUNTIME_WARMUP=0` or `[cache] native_runtime_warmup = false`
    /// to wait for the hashes before compiling.
    pub native_runtime_warmup: bool,
    /// Permit a trusted daemon's pipeline to access the workspace under its
    /// own restrictions. Native children and restores still run in the client.
    /// Disabled unless `KACHE_TRUST_DAEMON_EXECUTION=1` or
    /// `[cache] trust_daemon_execution = true` is set on both peers.
    pub trust_daemon_execution: bool,
    /// Concurrent daemon pipeline requests. None selects a CPU-based default.
    /// Zero in the file or environment selects automatic sizing too.
    /// The daemon can lower this to fit its open-file limit.
    pub daemon_execution_concurrency: Option<usize>,
    /// The project's `[cache] exclude` and `bypass_*` rule lists, read once
    /// with the rest of the file. Every wrapper invocation consults them
    /// before any key work; re-reading the file for each list cost a C
    /// compile four config parses.
    pub project_rules: ProjectRules,
    /// Opportunistic size-pressure GC (kunobi-ninja/kache#497): when on (the
    /// default), the compiler wrapper — after storing a new entry — performs a
    /// cheap, throttled store-size check and, if the store has grown past
    /// `max_size` (plus slack), spawns a detached `kache gc` in the
    /// background. This applies size pressure for local-only builds where no
    /// daemon is running (the daemon's periodic GC and post-upload sweep
    /// were previously the *only* eviction triggers, so a daemon-less store
    /// grew without bound). GC never runs inside the compile hot path — the
    /// wrapper only pays one `stat()` per compile (plus one SQLite `SUM` at
    /// most once per check interval) and the actual eviction happens in the
    /// spawned process, serialized by `gc.lock`. Set via `KACHE_AUTO_GC=0`/
    /// `=false` or `[cache] auto_gc = false` to disable.
    pub auto_gc: bool,
    /// Daemon-side index maintenance: when on (the default), the daemon
    /// VACUUMs `index.db` once free pages dominate the file, either while the
    /// machine is quiet or, for a small live index, after it has stayed over
    /// the threshold for hours. The same switch covers the blob index heal
    /// that runs before it on a quiet machine: both take the index write lock
    /// unasked, which is the one reason to turn either off. Set via
    /// `KACHE_INDEX_AUTO_COMPACT=0`/`=false` or `[cache] index_auto_compact =
    /// false` to disable. `kache doctor --repair` does both on demand either
    /// way.
    pub index_auto_compact: bool,
    /// Let the daemon remove tracked target directories whose workspace has
    /// been deleted, on a quiet machine at most once an hour. On by default.
    /// Set via `KACHE_AUTO_CLEAN_ORPHANED_TARGETS=0`/`=false` or `[cache]
    /// auto_clean_orphaned_targets = false` to disable.
    pub auto_clean_orphaned_targets: bool,
    /// Let the daemon replace, on a quiet machine, target files that are full
    /// copies of blobs the store already holds with clones of those blobs.
    /// On by default. Set via `KACHE_AUTO_SHARE_TARGET_FILES=0`/`=false` or
    /// `[cache] auto_share_target_files = false` to disable. `kache targets
    /// share --apply` works either way.
    pub auto_share_target_files: bool,
    /// Let the daemon also remove tracked target directories no build has
    /// used for this many days (default `0`, disabled). Set via
    /// `KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS` or `[cache]
    /// auto_clean_idle_targets_days`.
    pub auto_clean_idle_targets_days: u64,
    /// Minimum free bytes on the store's volume. Below it, builds have
    /// auto-GC evict eligible store entries. With
    /// [`Config::auto_recover_targets`] on, quiet target cleanup also removes
    /// units unused for a day, then targets idle for a day, on a volume below
    /// it. Default 10 GiB; `0` disables. Set via
    /// `KACHE_AUTO_RECOVER_MIN_FREE_BYTES` or `[cache]
    /// auto_recover_min_free_bytes`.
    pub auto_recover_min_free_bytes: u64,
    /// Let free-space recovery also remove idle target directories, not only
    /// cache entries. Off by default: it deletes build output in worktrees,
    /// some of which no build through Kache has used. Set via
    /// `KACHE_AUTO_RECOVER_TARGETS=1`/`=true` or `[cache]
    /// auto_recover_targets = true`; `kache init` offers it.
    pub auto_recover_targets: bool,
    /// Under memory pressure, ordinary admission keeps compiles within a
    /// shared ceiling of permit slots that falls while pressure lasts.
    /// Recovery has a separate bound. On by default. Set via
    /// `KACHE_SCHEDULER_MEMORY_PRESSURE=0`/`=false` or `[cache]
    /// scheduler_memory_pressure = false` to disable.
    pub scheduler_memory_pressure: bool,
    /// Experimental, off by default: test leases from `kache test-runner`
    /// also keep within the memory-pressure ceiling of
    /// [`Config::scheduler_memory_pressure`], which must be on too. Set via
    /// `KACHE_SCHEDULER_TEST_MEMORY_PRESSURE=1`/`=true` or `[cache]
    /// scheduler_test_memory_pressure = true`; unstable mode turns it on
    /// unless it is set.
    pub scheduler_test_memory_pressure: bool,
    /// Let the daemon remove, from target directories still in use, build
    /// units no build has read for this many days (default `30`; `0`
    /// disables it). Set via `KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS` or
    /// `[cache] auto_clean_unused_units_days`.
    pub auto_clean_unused_units_days: u64,
    /// How many builds of each test binary, program, example or bench the
    /// daemon keeps in a target directory still in use, newest first by when
    /// each was built; older builds of the same executable, left behind when
    /// features, dependencies or the toolchain changed, are removed. `0`, the
    /// default, disables it. Set via `KACHE_AUTO_CLEAN_SUPERSEDED_EXECUTABLES`
    /// or `[cache] auto_clean_superseded_executables`.
    pub auto_clean_superseded_executables: u64,
    /// Let the daemon remove, from a workspace's own target directory, the
    /// build units of package versions its `Cargo.lock` no longer lists and
    /// every unit built on them, once a build has run against that lockfile.
    /// On by default. Set via `KACHE_AUTO_CLEAN_OUTDATED_UNITS=0`/`=false` or
    /// `[cache] auto_clean_outdated_units = false` to disable.
    pub auto_clean_outdated_units: bool,
    /// Copy another checkout's registry build units into a target directory
    /// Cargo has not built yet, before Cargo checks freshness. On by
    /// default. Set via `KACHE_SEED_NEW_TARGETS=0`/`=false` or `[cache]
    /// seed_new_targets = false` to disable.
    pub seed_new_targets: bool,
    /// Run cached build scripts with `OUT_DIR` in a shared directory named by
    /// their inputs, so a run is shared across target directories (Unix).
    /// Off by default. Set via `KACHE_BUILD_SCRIPT_HERMETIC=1`/`=true` or
    /// `[cache] build_script_hermetic = true`.
    pub build_script_hermetic: bool,
    /// Immutable toolchain image whose trusted workers may exchange build-script runs.
    pub build_script_image: Option<String>,
    /// Omit directory mtimes for declared inputs in Cargo's source caches.
    /// On by default; turn it off for a script that reads those times.
    /// Files and symlink referents retain their timestamp checks.
    /// `KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME=0`/`=false` or
    /// `[cache] build_script_omit_cargo_source_dir_mtime = false` turns it off.
    pub build_script_omit_cargo_source_dir_mtime: bool,
    /// Key a build script's declared inputs in the checkout, and the
    /// implicit package input, by content only, without modification times.
    /// Off by default: a script that embeds a time replays its first value.
    /// `KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME=1`/`=true` or
    /// `[cache] build_script_omit_checkout_mtime = true`.
    pub build_script_omit_checkout_mtime: bool,
    /// Largest build-script output kache stores: the regular files in
    /// `OUT_DIR` plus the outputs it names outside it. A larger run is not
    /// cached and runs again. 5 GiB by default.
    /// `KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE` or
    /// `[cache] build_script_out_dir_max_size`.
    pub build_script_out_dir_max_size: u64,
    /// Storage-layout advisories (kunobi-ninja/kache#551): when on (the
    /// default), a cache hit restored by COPY because the storage *layout*
    /// prevents zero-copy dedup — no copy-on-write on the volume, cache and
    /// build tree on different volumes, or an inconclusive capability probe —
    /// is surfaced as a deduplicated advisory with fix suggestions. CLI
    /// commands print it on stderr; compiler wrappers send it to the tracing
    /// log (`KACHE_LOG=warn`) so it never mixes with compiler output (#1067),
    /// and `kache doctor` and `kache report` show the copy reasons. Set
    /// `= false` when the layout is intentional and unfixable (e.g. an
    /// NTFS-only laptop that can never host a ReFS Dev Drive): the advisories
    /// drop to debug logging. Genuine clone *faults* (a large file failing to
    /// block-clone on a CoW-capable volume) are still reported — this knob
    /// mutes advice, never fault reports. Set via
    /// `KACHE_STORAGE_LAYOUT_ADVICE=0`/`=false` or
    /// `[cache] storage_layout_advice = false` to disable.
    pub storage_layout_advice: bool,
    /// In-flight compile heartbeat cadence, in seconds
    /// (kunobi-ninja/kache#131). While a cache-miss compile runs, the wrapper
    /// appends a structured heartbeat line to `events.jsonl` every this many
    /// seconds, so a long compile (Firefox's gkrust runs ~8 min) never looks
    /// frozen. With `KACHE_PROGRESS=verbose`/`all`, it also prints `still
    /// compiling <crate> — Xs elapsed (typical: Ys, ETA Zs)` to stderr. Stderr
    /// is opt-in because Cargo fingerprints compiler-wrapper diagnostics and
    /// replays them on later builds. The first beat fires after one full
    /// cadence, so ordinary fast compiles emit nothing. `0` disables both
    /// sinks. Set via `KACHE_HEARTBEAT_SECS` or `[cache] heartbeat_secs`.
    pub heartbeat_secs: u64,
    /// Opt-in miss diagnostics (kunobi-ninja/kache#131): on a cache miss for
    /// a crate that previously hit in this build tree, name the key input
    /// groups whose hashes changed (`key changed in: rustflags, env_deps`),
    /// turning "kache misses more than I expect" into a concrete field. Costs
    /// one event-log read per miss, so off by default — enable it while
    /// investigating unexpected misses. Set via `KACHE_EXPLAIN_MISS=1`/`=true`
    /// or `[cache] explain_miss`.
    pub explain_miss: bool,
    /// Machine-wide miss-path scheduler (default on). After a local and remote
    /// miss, the wrapper joins a flight and takes a memory-weighted permit
    /// before the per-key build lock. Hits never wait. A passthrough waits only
    /// when it runs a compile that takes a slot, such as the native runtime
    /// warmup. Set `KACHE_SCHEDULER=0`/`false` or `[cache] scheduler = false`
    /// to disable. An unusable scheduler directory fails open and compiles
    /// without a permit.
    pub scheduler: bool,
    /// Seconds a compiler invocation may spend in coordination waits, and a
    /// test binary may wait for slots, before it runs without them. `0` waits
    /// without a limit. Set via `KACHE_SCHEDULER_WAIT_TIMEOUT_SECS` or
    /// `[cache] scheduler_wait_timeout_secs`; default 1800.
    pub scheduler_wait_timeout_secs: u64,
    /// After a 30 s ordinary capacity wait, admit one compile at a time with up
    /// to two extra slots. `KACHE_SCHEDULER_RECOVERY=0`/`false` or
    /// `[cache] scheduler_recovery = false` keeps every compile in the queue.
    pub scheduler_recovery: bool,
    /// Lease marker of the `kache test-runner` test this process runs under,
    /// from `KACHE_TEST_LEASE`. A miss under a covering lease joins the
    /// flight but takes no permit: the test holds slots already. Operational,
    /// so `ignore_env` does not gate it.
    pub test_lease: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannerConfig {
    pub endpoint: String,
    pub timeout_ms: u64,
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteConfig {
    pub restore_max_size: u64,
    /// Key prefix for all remote artifacts (default: "artifacts").
    pub prefix: String,
    pub backend: RemoteBackendConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteBackendConfig {
    S3(S3RemoteConfig),
    Filesystem(FilesystemRemoteConfig),
    Gcs(GcsRemoteConfig),
    Oci(OciRemoteConfig),
}

/// OCI Distribution repository used for cache artifacts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OciRemoteConfig {
    pub repository: String,
    /// Use HTTP instead of HTTPS, for a local registry.
    pub insecure: bool,
}

impl OciRemoteConfig {
    pub fn reference(&self) -> Result<oci_spec::distribution::Reference> {
        let reference: oci_spec::distribution::Reference =
            self.repository.parse().context("invalid OCI repository")?;
        let expected = format!("{}:latest", self.repository);
        if reference.whole() != expected {
            anyhow::bail!(
                "OCI repository must include a registry host and repository, without a scheme, tag or digest"
            );
        }
        Ok(reference)
    }
}

/// A Google Cloud Storage remote. Credentials come from Application Default
/// Credentials: `GOOGLE_APPLICATION_CREDENTIALS`, the gcloud user credentials,
/// or the VM metadata server (GKE workload identity, Compute Engine).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcsRemoteConfig {
    pub bucket: String,
    /// Another endpoint than Google's, for a local emulator. Requests to it go
    /// unsigned.
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3RemoteConfig {
    /// Separate destination for a pull request job; shares the base endpoint and region.
    pub pull_request_bucket: Option<String>,
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: String,
    /// AWS profile name for credential lookup (e.g. "ceph").
    pub profile: Option<String>,
    /// Send requests unsigned and load no credentials. Makes the remote
    /// read-only.
    pub anonymous: bool,
    /// Custom User-Agent header for S3 HTTP requests.
    pub user_agent: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilesystemRemoteConfig {
    pub root: PathBuf,
    /// Staging directory used for atomic write-then-rename completion.
    pub atomic_write_dir: PathBuf,
}

impl Config {
    /// The configured remote, or an actionable error.
    ///
    /// For commands whose whole purpose is the remote (`sync`, `doctor`), a
    /// misconfiguration must be loud. [`Config::load`] deliberately swallows it so
    /// the compiler wrapper keeps working, so this is where that reason resurfaces
    /// instead of being reported as a plain "not configured".
    pub fn require_remote(&self) -> Result<&RemoteConfig> {
        if let Some(remote) = &self.remote {
            return Ok(remote);
        }
        if let Some(reason) = &self.remote_error {
            anyhow::bail!("remote cache configuration is unusable: {reason}");
        }
        if self.local_only {
            anyhow::bail!("local-only mode is enabled, so no remote cache is available");
        }
        anyhow::bail!("no remote configured; run `kache config` to set one up")
    }

    /// Whether `crate_name` is on the incremental force-list.
    /// See [`Config::incremental_crates`].
    pub fn incremental_crate_forced(&self, crate_name: &str) -> bool {
        incremental_crate_forced_in(&self.incremental_crates, crate_name)
    }
}

// Bucket isolation relies on distinct storage namespaces. Reject aliases, URLs,
// access-point ARNs and path components in either name in this mode.
fn valid_isolated_bucket(name: &str) -> bool {
    let alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    (3..=63).contains(&name.len())
        && name.bytes().next().is_some_and(alnum)
        && name.bytes().last().is_some_and(alnum)
        && name.bytes().all(|b| alnum(b) || b == b'-' || b == b'.')
        && !name.contains("..")
}

impl RemoteConfig {
    /// Stable machine-readable backend name for the JSON report.
    pub fn backend_kind(&self) -> &'static str {
        match &self.backend {
            RemoteBackendConfig::S3(_) => "s3",
            RemoteBackendConfig::Filesystem(_) => "filesystem",
            RemoteBackendConfig::Gcs(_) => "gcs",
            RemoteBackendConfig::Oci(_) => "oci",
        }
    }

    /// Whether requests go out unsigned (`anonymous = true` on an S3 remote).
    pub fn is_anonymous(&self) -> bool {
        matches!(&self.backend, RemoteBackendConfig::S3(s3) if s3.anonymous)
    }

    /// Human-readable root used by status, doctor, and logs.
    pub fn describe(&self) -> String {
        let base = match &self.backend {
            RemoteBackendConfig::S3(s3) => format!("s3://{}", s3.bucket),
            RemoteBackendConfig::Filesystem(fs) => format!("file://{}", fs.root.display()),
            RemoteBackendConfig::Gcs(gcs) => format!("gs://{}", gcs.bucket),
            RemoteBackendConfig::Oci(oci) => format!("oci://{}", oci.repository),
        };
        if self.prefix.is_empty() {
            base
        } else {
            format!("{base}/{}", self.prefix)
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn test_s3(bucket: &str, prefix: &str) -> Self {
        Self {
            restore_max_size: DEFAULT_RESTORE_MAX_SIZE,
            prefix: prefix.to_string(),
            backend: RemoteBackendConfig::S3(S3RemoteConfig {
                pull_request_bucket: None,
                bucket: bucket.to_string(),
                endpoint: None,
                region: "us-east-1".to_string(),
                profile: None,
                anonymous: false,
                user_agent: None,
            }),
        }
    }
}

/// Top-level directory the remote layout writes objects under. Kept here so the
/// staging-directory check cannot drift from `remote_layout`'s actual layout.
pub const V3_OBJECT_ROOT: &str = "v3";

/// Canonicalize a configured remote prefix, tolerating the shapes the
/// pre-OpenDAL loader accepted.
///
/// Empty prefixes and leading/trailing/duplicated slashes used to flow straight
/// into object keys: `prefix = ""` stored at `/v3/...` and `prefix = "team/"` at
/// `team//v3/...`. Neither shape survives the key canonicalization the transport
/// now enforces, but *rejecting* them fails every compiler invocation for a
/// config that worked before — the worst outcome for a build tool. Normalize
/// instead, and let the caller warn: the objects move once, which costs a single
/// cold cache rather than a broken build.
///
/// `.`/`..` segments and backslashes stay hard errors. There is no defensible
/// normalization for them, and silently reinterpreting a traversal-shaped prefix
/// is worse than refusing it.
pub fn normalize_remote_prefix(prefix: &str) -> Result<String> {
    let trimmed = prefix.trim();
    if trimmed.contains('\\') {
        anyhow::bail!("remote prefix must not contain backslashes: {prefix:?}");
    }
    let mut segments = Vec::new();
    for segment in trimmed.split('/') {
        if segment.is_empty() {
            // Leading, trailing and duplicated slashes collapse.
            continue;
        }
        if segment == "." || segment == ".." {
            anyhow::bail!("remote prefix must not contain '.' or '..' path segments: {prefix:?}");
        }
        segments.push(segment);
    }
    Ok(segments.join("/"))
}

/// Reject a staging directory that would leak staging files into the object
/// namespace.
///
/// A staging dir inside the *object tree* shows up in `list()` as if it were
/// cached content, which confuses sync and GC. Only the tree kache actually lists
/// matters (`<prefix>/v3/...`), not the whole root — the documented default
/// (`<path>/.kache-tmp`) deliberately sits beside it, and with an empty prefix the
/// staging dir is necessarily under the root, so comparing against the root would
/// reject the default configuration.
///
/// Purely lexical and I/O-free on purpose: this runs inside `Config::load`, which
/// is on the rustc-wrapper hot path where touching an unavailable network mount
/// could stall the compiler. The same-filesystem (`EXDEV`) check needs real
/// syscalls and therefore lives in `remote_backend::create_filesystem_operator`,
/// which only runs when the remote is actually used.
fn filesystem_staging_problem(
    root: &std::path::Path,
    atomic_write_dir: &std::path::Path,
    prefix: &str,
) -> Option<String> {
    let object_tree = join_remote_key(prefix, V3_OBJECT_ROOT);
    let object_tree = root.join(object_tree);
    if atomic_write_dir.starts_with(&object_tree) {
        return Some(format!(
            "[cache.remote] atomic_write_dir {} is inside the object tree {}; staging files would              be listed as cached objects. Put it outside it (the default is <path>/.kache-tmp).",
            atomic_write_dir.display(),
            object_tree.display()
        ));
    }
    None
}

/// Join a configured remote prefix with the rest of an object key.
///
/// The counterpart to [`normalize_remote_prefix`]: an empty prefix means "store at
/// the root", so it must not contribute a leading `/`. Keys are validated as
/// canonical relative paths at the transport boundary, which rejects both a
/// leading slash and the empty segment that naive `{prefix}/{rest}` formatting
/// produces.
pub fn join_remote_key(prefix: &str, rest: &str) -> String {
    if prefix.is_empty() {
        rest.to_string()
    } else {
        format!("{prefix}/{rest}")
    }
}

/// [`normalize_remote_prefix`] plus a one-line warning when normalization
/// actually changed the prefix, because that moves where objects live.
fn resolve_remote_prefix(configured: &str) -> Result<String> {
    let normalized = normalize_remote_prefix(configured)?;
    if normalized != configured {
        tracing::warn!(
            configured = %configured,
            normalized = %normalized,
            "remote prefix is not canonical; using the normalized form. Objects written under \
             the previous prefix will not be found, so the remote cache repopulates once."
        );
    }
    Ok(normalized)
}

#[derive(Debug, Deserialize, Serialize, Default, Clone)]
pub struct FileConfig {
    /// Take the keys this file leaves unset from the user config. Only read
    /// from a discovered project `.kache.toml`; off by default.
    pub inherit: Option<bool>,
    pub cache: Option<CacheFileConfig>,
    pub cc: Option<CcFileConfig>,
    pub paths: Option<PathsFileConfig>,
    /// Workspace-scoped declarations are interpreted by the compiler wrapper,
    /// but the config editor must preserve them semantically across a
    /// load/save round trip even though it does not expose form fields for
    /// them.
    pub workspace: Option<toml::Value>,
}

#[derive(Debug, Deserialize, Serialize, Default, Clone)]
pub struct PathsFileConfig {
    /// Extra absolute roots normalized by both rustc and cc-family caching.
    pub base_dirs: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Serialize, Default, Clone)]
pub struct CcFileConfig {
    /// User-declared cc flags to allow into caching.
    /// See [`Config::cc_extra_allowlist_flags`].
    pub extra_allowlist_flags: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, Serialize, Default, Clone)]
pub struct CacheFileConfig {
    /// Optional Blaze routing for local development. See [`Config::blaze`].
    pub blaze: Option<bool>,
    /// See [`Config::separate_check_targets`].
    pub separate_check_targets: Option<bool>,
    pub local_store: Option<String>,
    /// Job/process-lifetime state, separate from the persistent local store.
    pub runtime_dir: Option<String>,
    /// Another store read after the local one. See [`Config::readonly_store`].
    pub readonly_store: Option<String>,
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub local_max_size: Option<String>,
    /// See [`Config::max_share`]: `10`, or `"10%"`.
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub local_max_share: Option<String>,
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub restore_max_size: Option<String>,
    pub remote: Option<RemoteFileConfig>,
    pub planner: Option<PlannerFileConfig>,
    /// Strict local-only mode. See [`Config::local_only`].
    pub local_only: Option<bool>,
    /// Volume-local store shards. See [`Config::volume_stores`]: keys are
    /// volume roots (`"D:"`, `"/mnt/biglake"`), values shard store dirs.
    pub volumes: Option<HashMap<String, String>>,
    /// Read-only remote consumer mode. See [`Config::remote_readonly`].
    pub remote_readonly: Option<bool>,
    /// Additional GitHub Actions events allowed to write the shared remote cache.
    pub github_writes: Option<Vec<String>>,
    /// Too-new-input guard. See [`Config::modified_input_guard`].
    pub modified_input_guard: Option<bool>,
    /// Input-set predictions. See [`Config::input_predictions`].
    pub input_predictions: Option<bool>,
    /// Session recording. See [`Config::record_sessions`].
    pub record_sessions: Option<bool>,
    /// Windows hardlink restore opt-in. See [`Config::windows_hardlink`].
    pub windows_hardlink: Option<bool>,
    /// Shared-inode restore opt-in. See [`Config::shared_hardlink_restores`].
    pub shared_hardlink_restores: Option<bool>,
    /// Compile-before-key toggle. See [`Config::deferred_discovery`].
    pub deferred_discovery: Option<bool>,
    /// Shared read-only OUT_DIR toggle. See [`Config::out_dir_alias`].
    pub out_dir_alias: Option<bool>,
    /// Shared empty OUT_DIR root. See [`Config::out_dir_alias_root`].
    pub out_dir_alias_root: Option<String>,
    /// Deferred store flush toggle. See [`Config::deferred_durability`].
    pub deferred_durability: Option<bool>,
    /// Local index policy. See [`Config::index_mode`].
    pub index_mode: Option<String>,
    /// Daemon hand-off toggle. See [`Config::daemon_publish`].
    pub daemon_publish: Option<bool>,
    /// Background MSVC runtime hashing. See [`Config::native_runtime_warmup`].
    pub native_runtime_warmup: Option<bool>,
    pub trust_daemon_execution: Option<bool>,
    /// See [`Config::daemon_execution_concurrency`].
    pub daemon_execution_concurrency: Option<usize>,
    /// Opportunistic size-pressure GC toggle. See [`Config::auto_gc`].
    pub auto_gc: Option<bool>,
    /// Daemon index compaction toggle. See [`Config::index_auto_compact`].
    pub index_auto_compact: Option<bool>,
    /// See [`Config::auto_clean_orphaned_targets`].
    pub auto_clean_orphaned_targets: Option<bool>,
    /// See [`Config::auto_share_target_files`].
    pub auto_share_target_files: Option<bool>,
    /// See [`Config::auto_clean_idle_targets_days`].
    pub auto_clean_idle_targets_days: Option<u64>,
    /// See [`Config::auto_recover_min_free_bytes`].
    #[serde(default, deserialize_with = "crate::size::optional_bytes")]
    pub auto_recover_min_free_bytes: Option<u64>,
    /// See [`Config::auto_recover_targets`].
    pub auto_recover_targets: Option<bool>,
    /// See [`Config::scheduler_memory_pressure`].
    pub scheduler_memory_pressure: Option<bool>,
    /// See [`Config::scheduler_test_memory_pressure`].
    pub scheduler_test_memory_pressure: Option<bool>,
    /// See [`Config::auto_clean_unused_units_days`].
    pub auto_clean_unused_units_days: Option<u64>,
    /// See [`Config::auto_clean_superseded_executables`].
    pub auto_clean_superseded_executables: Option<u64>,
    /// See [`Config::auto_clean_outdated_units`].
    pub auto_clean_outdated_units: Option<bool>,
    /// See [`Config::seed_new_targets`].
    pub seed_new_targets: Option<bool>,
    /// See [`Config::build_script_hermetic`].
    pub build_script_hermetic: Option<bool>,
    pub build_script_image: Option<String>,
    /// See [`Config::build_script_omit_cargo_source_dir_mtime`].
    pub build_script_omit_cargo_source_dir_mtime: Option<bool>,
    /// See [`Config::build_script_omit_checkout_mtime`].
    pub build_script_omit_checkout_mtime: Option<bool>,
    /// See [`Config::build_script_out_dir_max_size`].
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub build_script_out_dir_max_size: Option<String>,
    /// Namespace-first GC compatibility mode. See [`Config::gc_evict_shared`].
    pub gc_evict_shared: Option<bool>,
    /// Held bytes count toward `max_size`. See [`Config::held_bytes_budget`].
    pub count_held_in_max_size: Option<bool>,
    /// Storage-layout advisory toggle. See [`Config::storage_layout_advice`].
    pub storage_layout_advice: Option<bool>,
    /// In-flight heartbeat cadence. See [`Config::heartbeat_secs`].
    pub heartbeat_secs: Option<u64>,
    /// Miss-diagnostics opt-in. See [`Config::explain_miss`].
    pub explain_miss: Option<bool>,
    /// Ignore `KACHE_*` env overrides for file-backed settings. File-only by
    /// design (env must not re-enable env). See [`Config::ignore_env_enabled`].
    pub ignore_env: Option<bool>,
    pub cache_executables: Option<bool>,
    pub cache_cc_links: Option<bool>,
    pub trust_codegen_backends: Option<bool>,
    pub target_liveness: Option<bool>,
    pub clean_incremental: Option<bool>,
    pub preserve_incremental: Option<bool>,
    pub adaptive_incremental: Option<bool>,
    pub seed_incremental: Option<bool>,
    pub incremental_seed_from: Option<String>,
    /// See [`Config::incremental_seed_max_size`].
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub incremental_seed_max_size: Option<String>,
    /// See [`Config::incremental_seed_store_max_size`].
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub incremental_seed_store_max_size: Option<String>,
    /// See [`Config::incremental_seed_store_max_seeds`].
    pub incremental_seed_store_max_seeds: Option<u32>,
    pub unstable: Option<bool>,
    pub exclude: Option<Vec<String>>,
    /// Declarative bypass rules (kunobi-ninja/kache#222). Siblings of
    /// `exclude`, which already covers the source-path case; each entry means
    /// "do not cache a matching invocation", never "force cache", so a
    /// misconfigured rule can only cost hit rate.
    pub bypass_env: Option<Vec<String>>,
    pub bypass_argv: Option<Vec<String>>,
    pub bypass_crates: Option<Vec<String>>,
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub event_log_max_size: Option<String>,
    pub event_log_keep_lines: Option<usize>,
    pub event_archive_days: Option<u64>,
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub event_archive_max_size: Option<String>,
    pub compression_level: Option<i32>,
    pub s3_concurrency: Option<u32>,
    pub prefetch_enabled: Option<bool>,
    pub remote_key_listing: Option<bool>,
    pub prefetch_catalog_head: Option<bool>,
    pub remote_key_cache_refresh_secs: Option<u64>,
    pub prefetch_max_keys: Option<u64>,
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub prefetch_max_bytes: Option<String>,
    pub prefetch_deadline_secs: Option<u64>,
    /// Put-side admission threshold. See [`Config::min_store_compile_ms`].
    pub min_store_compile_ms: Option<u64>,
    /// Put-side size-to-compile-time admission limit. See
    /// [`Config::max_store_mb_per_compile_second`].
    pub max_store_mb_per_compile_second: Option<u64>,
    /// Automatic GC age retention. See [`Config::gc_max_age_hours`].
    pub gc_max_age_hours: Option<u64>,
    pub daemon_idle_timeout_secs: Option<u64>,
    pub s3_pool_idle_secs: Option<u64>,
    /// Restore deadline. See [`Config::remote_restore_timeout_secs`].
    pub remote_restore_timeout_secs: Option<u64>,
    /// Background upload attempt limit. See [`Config::remote_upload_max_attempts`].
    pub remote_upload_max_attempts: Option<u32>,
    /// Buffered upload memory. See [`Config::remote_upload_memory_bytes`].
    #[serde(default, deserialize_with = "crate::size::optional_text")]
    pub remote_upload_memory_bytes: Option<String>,
    /// S3 upload response timeout. See [`Config::remote_upload_timeout_secs`].
    pub remote_upload_timeout_secs: Option<u64>,
    /// Synchronous demand deadline. See [`Config::demand_timeout_secs`].
    pub demand_timeout_secs: Option<u64>,
    /// Negative-result TTL. See [`Config::remote_negative_ttl_secs`].
    pub remote_negative_ttl_secs: Option<u64>,
    /// Secondary compiler-wrapper for passed-through compiles.
    /// See [`Config::fallback`].
    pub fallback: Option<String>,
    /// Opaque cache-key salt. See [`Config::key_salt`].
    pub key_salt: Option<String>,
    /// Path-only env-var allowlist. See [`Config::path_only_env_vars`].
    pub path_only_env_vars: Option<Vec<String>>,
    /// Incremental force-list. See [`Config::incremental_crates`].
    pub incremental_crates: Option<Vec<String>>,
    /// Env vars folded into every cache key. See [`Config::key_env_vars`].
    pub key_env_vars: Option<Vec<String>>,
    /// Machine-wide miss-path scheduler. See [`Config::scheduler`].
    pub scheduler: Option<bool>,
    /// Scheduler wait limit. See [`Config::scheduler_wait_timeout_secs`].
    pub scheduler_wait_timeout_secs: Option<u64>,
    /// Scheduler recovery admission. See [`Config::scheduler_recovery`].
    pub scheduler_recovery: Option<bool>,
}

/// Deliberately NOT `deny_unknown_fields`.
///
/// Serde fails the *whole* `FileConfig` parse on one unknown key, so a typo takes
/// every other setting with it. Measured with `key_salt = "from-file"` under
/// `[cache]` and a typo'd `bukcet` under `[cache.remote]`: `key_salt` resolves to
/// `None` (so the cache key shifts and the whole workspace rebuilds), the remote is
/// dropped, and `remote_error` is `None` — there is not even a reason left to show
/// in `kache status`. Silently rebuilding the world beats an ignored typo only if
/// you never make typos. Reporting unknown keys needs remote parsing isolated from
/// the rest of the config.
#[derive(Debug, Deserialize, Serialize, Default, Clone)]
pub struct RemoteFileConfig {
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub _type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub insecure: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anonymous: Option<bool>,
    #[serde(alias = "user-agent", skip_serializing_if = "Option::is_none")]
    pub user_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub atomic_write_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pull_request_prefix: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pull_request_bucket: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Default, Clone)]
pub struct PlannerFileConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

/// Tracks which config fields have active env var overrides.
pub struct EnvOverrides {
    pub cache_dir: bool,
    pub max_size: bool,
    pub cache_executables: bool,
    pub clean_incremental: bool,
    pub preserve_incremental: bool,
    pub adaptive_incremental: bool,
    pub s3_bucket: bool,
    pub s3_endpoint: bool,
    pub s3_region: bool,
    pub s3_prefix: bool,
    pub s3_profile: bool,
    pub s3_user_agent: bool,
    pub fallback: bool,
    pub key_salt: bool,
}

impl EnvOverrides {
    pub fn detect() -> Self {
        // When the pinned config sets `ignore_env`, gated env vars no longer win,
        // so they must NOT show as env-locked in the TUI.
        let ignore_env = Config::ignore_env_enabled(&Config::load_file_config());
        Self {
            cache_dir: env_or_ignored("KACHE_CACHE_DIR", ignore_env).is_ok(),
            max_size: env_or_ignored("KACHE_MAX_SIZE", ignore_env).is_ok(),
            cache_executables: env_or_ignored("KACHE_CACHE_EXECUTABLES", ignore_env).is_ok(),
            clean_incremental: env_or_ignored("KACHE_CLEAN_INCREMENTAL", ignore_env).is_ok(),
            preserve_incremental: env_or_ignored("KACHE_PRESERVE_INCREMENTAL", ignore_env).is_ok(),
            adaptive_incremental: env_or_ignored("KACHE_ADAPTIVE_INCREMENTAL", ignore_env).is_ok(),
            s3_bucket: env_or_ignored("KACHE_S3_BUCKET", ignore_env).is_ok(),
            s3_endpoint: env_or_ignored("KACHE_S3_ENDPOINT", ignore_env).is_ok(),
            s3_region: env_or_ignored("KACHE_S3_REGION", ignore_env).is_ok(),
            s3_prefix: env_or_ignored("KACHE_S3_PREFIX", ignore_env).is_ok(),
            s3_profile: env_or_ignored("KACHE_S3_PROFILE", ignore_env).is_ok(),
            s3_user_agent: env_or_ignored("KACHE_S3_USER_AGENT", ignore_env).is_ok(),
            fallback: env_or_ignored("KACHE_FALLBACK", ignore_env).is_ok(),
            key_salt: env_or_ignored("KACHE_KEY_SALT", ignore_env).is_ok(),
        }
    }
}

/// Normalize a list of user-declared cc flags: trim each, drop empties,
/// dedupe while preserving first-seen order. Keeps the cache-key fold
/// deterministic and the allow-list free of accidental blanks.
fn normalize_cc_flags(raw: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for flag in raw {
        let trimmed = flag.trim();
        if trimmed.is_empty() || out.iter().any(|f| f == trimmed) {
            continue;
        }
        out.push(trimmed.to_string());
    }
    out
}

/// Normalize the `incremental_crates` force-list: trim, drop empties, map `-`
/// to `_`, dedupe, and sort.
///
/// rustc crate names commonly use `_` where target names use `-`; accepting
/// either spelling is useful without treating a Cargo package name as the
/// source of truth. The list is control flow only (it is never folded into a
/// cache key), so normalization exists for predictable matching, not key
/// stability.
pub fn normalize_incremental_crates(raw: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = raw
        .into_iter()
        .map(|entry| entry.trim().replace('-', "_"))
        .filter(|entry| !entry.is_empty())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Whether `crate_name` is on the incremental force-list `list`.
///
/// `crate_name` gets the same `-`→`_` normalization as the stored entries.
pub fn incremental_crate_forced_in(list: &[String], crate_name: &str) -> bool {
    !list.is_empty()
        && (list.iter().any(|entry| entry == crate_name)
            || list
                .iter()
                .any(|entry| *entry == crate_name.replace('-', "_")))
}

/// Normalize the `key_env_vars` patterns: trim, drop empties, upper-case,
/// dedupe, and sort.
///
/// All four canonicalizations exist for the same reason: the patterns are
/// themselves folded into the cache key, so any two lists that *select the same
/// variables* have to reduce to the same bytes. Matching is ASCII
/// case-insensitive, so `BOLTFFI_*` and `boltffi_*` select identically and must
/// not split the cache; likewise a list's order and duplicate entries carry no
/// meaning. (Contrast [`normalize_cc_flags`], which keeps first-seen order —
/// those are matched verbatim against a command line.)
///
/// A `*` is a prefix glob only as the final character; anywhere else it is a
/// literal. So `A*B` matches only a variable actually named `A*B`, and `A*B*`
/// is a prefix glob over the literal bytes `A*B`. Both are legal on Unix but
/// almost never intended, so warn — a pattern that reads as "this var is keyed"
/// while quietly matching nothing lets the stale hit it was meant to prevent
/// keep happening. The pattern is still kept: silently rewriting someone's
/// declaration would be worse than a warning.
pub fn normalize_key_env_vars(raw: impl IntoIterator<Item = String>, source: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for pattern in raw {
        let trimmed = pattern.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.trim_end_matches('*').contains('*') {
            tracing::warn!(
                target: "kache::config",
                "{source}: pattern {trimmed:?} contains a `*` that is not the last character; \
                 only a trailing `*` is a prefix glob, so that earlier `*` is matched as a \
                 literal character in the variable name"
            );
        }
        out.push(trimmed.to_ascii_uppercase());
    }
    out.sort();
    out.dedup();
    out
}

/// Warn about `path_only_env_vars` entries that name `CARGO_MANIFEST_DIR`.
///
/// Kache refuses that variable in both the plain and the `crate:VAR` form, so
/// the entry does nothing and the value stays in the key. Without a warning the
/// only sign is a per-crate trace line at build time. Entries are otherwise
/// kept verbatim: they are matched against the names rustc reports, so trimming
/// or re-casing them here would change which variables they select.
/// Returns the entries it warned about, so the rule is testable without a
/// subscriber.
pub fn warn_inert_path_only_env_vars(entries: &[String], source: &str) -> Vec<String> {
    let mut inert = Vec::new();
    for entry in entries {
        let var = entry.split_once(':').map_or(entry.as_str(), |(_, var)| var);
        if crate::invocation::is_manifest_dir_var(var.trim()) {
            tracing::warn!(
                target: "kache::config",
                "{source}: entry {entry:?} is ignored. CARGO_MANIFEST_DIR is never \
                 path-only: rustc can embed it in crate metadata, and every crate's \
                 sources live under it, so normalizing it would serve another \
                 checkout's artifacts"
            );
            inert.push(entry.clone());
        }
    }
    inert
}

/// Validate and deterministically order `[paths].base_dirs` without requiring
/// the roots to exist on this host. Container, Snap, Flatpak, and AppImage
/// roots are often only mounted in the environment that performs the build, so
/// mandatory `canonicalize()` here would make a shared project config unusable
/// elsewhere.
fn normalize_base_dirs(raw: impl IntoIterator<Item = String>) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for (index, value) in raw.into_iter().enumerate() {
        let value = value.trim();
        if value.is_empty() {
            anyhow::bail!("[paths].base_dirs[{index}] must not be empty");
        }
        if value.starts_with(r"\\?\") || value.starts_with("//?/") {
            anyhow::bail!(
                "[paths].base_dirs[{index}] must not use a Windows verbatim prefix, got \
                 {value:?}"
            );
        }

        let bytes = value.as_bytes();
        let windows_drive = bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'/' | b'\\');
        let unc = value.starts_with("//") || value.starts_with(r"\\");
        let posix = value.starts_with('/');
        if !windows_drive && !unc && !posix {
            anyhow::bail!("[paths].base_dirs[{index}] must be absolute, got {value:?}");
        }
        let components: Vec<&str> = if windows_drive || unc {
            value
                .split(['/', '\\'])
                .filter(|component| !component.is_empty() && *component != ".")
                .collect()
        } else {
            // A backslash is an ordinary filename character on Unix. Treat it
            // as a separator only for explicitly Windows-shaped paths.
            value
                .split('/')
                .filter(|component| !component.is_empty() && *component != ".")
                .collect()
        };
        if components.contains(&"..") {
            anyhow::bail!(
                "[paths].base_dirs[{index}] must be normalized and must not contain `..`, got \
                 {value:?}"
            );
        }

        // Store a host-independent normalized spelling. Windows roots use `/`
        // here even on Windows; PathNormalizer adds native-separator variants
        // when constructing its rules.
        let normalized = if windows_drive {
            let drive = value[..2].to_ascii_uppercase();
            let tail = components.iter().skip(1).copied().collect::<Vec<_>>();
            if tail.is_empty() {
                format!("{drive}/")
            } else {
                format!("{drive}/{}", tail.join("/"))
            }
        } else if unc {
            if components.len() < 2 {
                anyhow::bail!(
                    "[paths].base_dirs[{index}] UNC root must include server and share, got \
                     {value:?}"
                );
            }
            format!("//{}", components.join("/"))
        } else if components.is_empty() {
            "/".to_string()
        } else {
            format!("/{}", components.join("/"))
        };
        if kache_fs::paths::is_filesystem_root_prefix(&normalized) {
            anyhow::bail!(
                "[paths].base_dirs[{index}] must be narrower than a filesystem root, got \
                 {value:?}"
            );
        }
        out.push(normalized);
    }

    // Config order is deliberately non-semantic. The stable lexical order
    // assigns the same `<BASE_DIR_N>` sentinel to the same entry for every
    // teammate using a shared `.kache.toml`.
    out.sort();
    out.dedup();
    Ok(out)
}

/// The `KACHE_*` env vars suppressed by `[cache] ignore_env`: every file-backed
/// setting. Deliberately excludes bootstrap/operational vars that have no file
/// representation — `KACHE_CONFIG` and `KACHE_HOST_CONFIG` (locate the files
/// themselves), `KACHE_DISABLED`
/// (operational kill switch), `KACHE_GITHUB_WRITES` (CI job permission), `KACHE_SOCKET_PATH`, `KACHE_TRUST_DOMAIN`
/// (trusted node-local store isolation; fail-open),
/// `KACHE_LOG`/`KACHE_LOG_FILE`/`KACHE_PROGRESS`, `KACHE_NAMESPACE`, `KACHE_BASE_DIR` — and S3 credentials
/// (`KACHE_S3_ACCESS_KEY`/`KACHE_S3_SECRET_KEY`), which are secrets, not config.
/// Used only to warn which overrides are being ignored; the gating itself is
/// done inline via [`env_or_ignored`].
const IGNORE_ENV_GATED_VARS: &[&str] = &[
    "KACHE_CACHE_DIR",
    "KACHE_RUNTIME_DIR",
    "KACHE_READONLY_STORE",
    "KACHE_MAX_SIZE",
    "KACHE_MAX_SHARE",
    "KACHE_RESTORE_MAX_SIZE",
    "KACHE_CACHE_EXECUTABLES",
    "KACHE_CACHE_CC_LINKS",
    "KACHE_TRUST_CODEGEN_BACKENDS",
    "KACHE_TARGET_LIVENESS",
    "KACHE_CLEAN_INCREMENTAL",
    "KACHE_PRESERVE_INCREMENTAL",
    "KACHE_ADAPTIVE_INCREMENTAL",
    "KACHE_SEED_INCREMENTAL",
    "KACHE_INCREMENTAL_SEED_FROM",
    "KACHE_INCREMENTAL_SEED_MAX_SIZE",
    "KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE",
    "KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS",
    "KACHE_UNSTABLE",
    "KACHE_COMPRESSION_LEVEL",
    "KACHE_S3_CONCURRENCY",
    "KACHE_PREFETCH_ENABLED",
    "KACHE_REMOTE_KEY_LISTING",
    "KACHE_PULL_REQUEST_PREFIX",
    "KACHE_PULL_REQUEST_BUCKET",
    "KACHE_REMOTE_KEY_CACHE_REFRESH_SECS",
    "KACHE_REMOTE_RESTORE_TIMEOUT_SECS",
    "KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS",
    "KACHE_REMOTE_UPLOAD_MEMORY_BYTES",
    "KACHE_REMOTE_UPLOAD_TIMEOUT_SECS",
    "KACHE_DEMAND_TIMEOUT_SECS",
    "KACHE_REMOTE_NEGATIVE_TTL_SECS",
    "KACHE_MIN_STORE_COMPILE_MS",
    "KACHE_MAX_STORE_MB_PER_COMPILE_SECOND",
    "KACHE_GC_MAX_AGE_HOURS",
    "KACHE_DAEMON_IDLE_TIMEOUT",
    "KACHE_S3_POOL_IDLE_SECS",
    "KACHE_FALLBACK",
    "KACHE_KEY_SALT",
    "KACHE_CC_EXTRA_ALLOWLIST_FLAGS",
    "KACHE_PATH_ONLY_ENV_VARS",
    "KACHE_INCREMENTAL_CRATES",
    "KACHE_KEY_ENV_VARS",
    "KACHE_S3_BUCKET",
    "KACHE_S3_ENDPOINT",
    "KACHE_S3_REGION",
    "KACHE_S3_PREFIX",
    "KACHE_S3_PROFILE",
    "KACHE_S3_USER_AGENT",
    "KACHE_LOCAL_ONLY",
    "KACHE_REMOTE_READONLY",
    "KACHE_MODIFIED_INPUT_GUARD",
    "KACHE_INPUT_PREDICTIONS",
    "KACHE_RECORD_SESSIONS",
    "KACHE_WINDOWS_HARDLINK",
    "KACHE_SHARED_HARDLINK_RESTORES",
    "KACHE_DEFERRED_DISCOVERY",
    "KACHE_DAEMON_PUBLISH",
    "KACHE_NATIVE_RUNTIME_WARMUP",
    "KACHE_TRUST_DAEMON_EXECUTION",
    "KACHE_DAEMON_EXECUTION_CONCURRENCY",
    "KACHE_OUT_DIR_ALIAS",
    "KACHE_OUT_DIR_ALIAS_ROOT",
    "KACHE_DEFERRED_DURABILITY",
    "KACHE_INDEX_MODE",
    "KACHE_AUTO_GC",
    "KACHE_INDEX_AUTO_COMPACT",
    "KACHE_AUTO_CLEAN_ORPHANED_TARGETS",
    "KACHE_AUTO_SHARE_TARGET_FILES",
    "KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS",
    "KACHE_AUTO_RECOVER_MIN_FREE_BYTES",
    "KACHE_AUTO_RECOVER_TARGETS",
    "KACHE_SCHEDULER_MEMORY_PRESSURE",
    "KACHE_SCHEDULER_TEST_MEMORY_PRESSURE",
    "KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS",
    "KACHE_AUTO_CLEAN_SUPERSEDED_EXECUTABLES",
    "KACHE_AUTO_CLEAN_OUTDATED_UNITS",
    "KACHE_SEED_NEW_TARGETS",
    "KACHE_BUILD_SCRIPT_HERMETIC",
    "KACHE_BUILD_SCRIPT_IMAGE",
    "KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME",
    "KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME",
    "KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE",
    "KACHE_STORAGE_LAYOUT_ADVICE",
    "KACHE_HEARTBEAT_SECS",
    "KACHE_EXPLAIN_MISS",
    "KACHE_BLAZE",
    "KACHE_SEPARATE_CHECK_TARGETS",
    "KACHE_SCHEDULER",
    "KACHE_SCHEDULER_WAIT_TIMEOUT_SECS",
    "KACHE_SCHEDULER_RECOVERY",
    "KACHE_PLANNER_ENDPOINT",
    "KACHE_PLANNER_TIMEOUT_MS",
    "KACHE_PLANNER_TOKEN",
    "KACHE_GC_EVICT_SHARED",
    "KACHE_COUNT_HELD_IN_MAX_SIZE",
    "KACHE_PREFETCH_MAX_KEYS",
    "KACHE_PREFETCH_MAX_BYTES",
    "KACHE_PREFETCH_DEADLINE_SECS",
];

/// Every file-backed `KACHE_*` variable and the config key it overrides, as
/// config resolution reads them. `kache doctor` names overrides from here. A
/// test fails if this file reads a `KACHE_*` variable that is neither listed
/// here nor operational, or if a key here is not in the config file schema.
const ENV_FILE_KEYS: &[(&str, &str)] = &[
    ("KACHE_CACHE_DIR", "cache.local_store"),
    ("KACHE_RUNTIME_DIR", "cache.runtime_dir"),
    ("KACHE_READONLY_STORE", "cache.readonly_store"),
    ("KACHE_MAX_SIZE", "cache.local_max_size"),
    ("KACHE_MAX_SHARE", "cache.local_max_share"),
    ("KACHE_RESTORE_MAX_SIZE", "cache.restore_max_size"),
    ("KACHE_CACHE_EXECUTABLES", "cache.cache_executables"),
    ("KACHE_CACHE_CC_LINKS", "cache.cache_cc_links"),
    (
        "KACHE_TRUST_CODEGEN_BACKENDS",
        "cache.trust_codegen_backends",
    ),
    ("KACHE_TARGET_LIVENESS", "cache.target_liveness"),
    ("KACHE_CLEAN_INCREMENTAL", "cache.clean_incremental"),
    ("KACHE_PRESERVE_INCREMENTAL", "cache.preserve_incremental"),
    ("KACHE_ADAPTIVE_INCREMENTAL", "cache.adaptive_incremental"),
    ("KACHE_SEED_INCREMENTAL", "cache.seed_incremental"),
    ("KACHE_INCREMENTAL_SEED_FROM", "cache.incremental_seed_from"),
    (
        "KACHE_INCREMENTAL_SEED_MAX_SIZE",
        "cache.incremental_seed_max_size",
    ),
    (
        "KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE",
        "cache.incremental_seed_store_max_size",
    ),
    (
        "KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS",
        "cache.incremental_seed_store_max_seeds",
    ),
    ("KACHE_UNSTABLE", "cache.unstable"),
    ("KACHE_COMPRESSION_LEVEL", "cache.compression_level"),
    ("KACHE_S3_CONCURRENCY", "cache.s3_concurrency"),
    ("KACHE_PREFETCH_ENABLED", "cache.prefetch_enabled"),
    ("KACHE_REMOTE_KEY_LISTING", "cache.remote_key_listing"),
    (
        "KACHE_PULL_REQUEST_PREFIX",
        "cache.remote.pull_request_prefix",
    ),
    (
        "KACHE_PULL_REQUEST_BUCKET",
        "cache.remote.pull_request_bucket",
    ),
    ("KACHE_PREFETCH_MAX_KEYS", "cache.prefetch_max_keys"),
    ("KACHE_PREFETCH_MAX_BYTES", "cache.prefetch_max_bytes"),
    (
        "KACHE_PREFETCH_DEADLINE_SECS",
        "cache.prefetch_deadline_secs",
    ),
    (
        "KACHE_REMOTE_KEY_CACHE_REFRESH_SECS",
        "cache.remote_key_cache_refresh_secs",
    ),
    (
        "KACHE_REMOTE_RESTORE_TIMEOUT_SECS",
        "cache.remote_restore_timeout_secs",
    ),
    (
        "KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS",
        "cache.remote_upload_max_attempts",
    ),
    (
        "KACHE_REMOTE_UPLOAD_MEMORY_BYTES",
        "cache.remote_upload_memory_bytes",
    ),
    (
        "KACHE_REMOTE_UPLOAD_TIMEOUT_SECS",
        "cache.remote_upload_timeout_secs",
    ),
    ("KACHE_DEMAND_TIMEOUT_SECS", "cache.demand_timeout_secs"),
    (
        "KACHE_REMOTE_NEGATIVE_TTL_SECS",
        "cache.remote_negative_ttl_secs",
    ),
    ("KACHE_MIN_STORE_COMPILE_MS", "cache.min_store_compile_ms"),
    (
        "KACHE_MAX_STORE_MB_PER_COMPILE_SECOND",
        "cache.max_store_mb_per_compile_second",
    ),
    ("KACHE_GC_MAX_AGE_HOURS", "cache.gc_max_age_hours"),
    ("KACHE_GC_EVICT_SHARED", "cache.gc_evict_shared"),
    (
        "KACHE_COUNT_HELD_IN_MAX_SIZE",
        "cache.count_held_in_max_size",
    ),
    (
        "KACHE_DAEMON_IDLE_TIMEOUT",
        "cache.daemon_idle_timeout_secs",
    ),
    ("KACHE_S3_POOL_IDLE_SECS", "cache.s3_pool_idle_secs"),
    ("KACHE_FALLBACK", "cache.fallback"),
    ("KACHE_KEY_SALT", "cache.key_salt"),
    ("KACHE_CC_EXTRA_ALLOWLIST_FLAGS", "cc.extra_allowlist_flags"),
    ("KACHE_PATH_ONLY_ENV_VARS", "cache.path_only_env_vars"),
    ("KACHE_INCREMENTAL_CRATES", "cache.incremental_crates"),
    ("KACHE_KEY_ENV_VARS", "cache.key_env_vars"),
    ("KACHE_S3_BUCKET", "cache.remote.bucket"),
    ("KACHE_S3_ENDPOINT", "cache.remote.endpoint"),
    ("KACHE_S3_REGION", "cache.remote.region"),
    ("KACHE_S3_PREFIX", "cache.remote.prefix"),
    ("KACHE_S3_PROFILE", "cache.remote.profile"),
    ("KACHE_S3_USER_AGENT", "cache.remote.user_agent"),
    ("KACHE_LOCAL_ONLY", "cache.local_only"),
    ("KACHE_REMOTE_READONLY", "cache.remote_readonly"),
    ("KACHE_GITHUB_WRITES", "cache.github_writes"),
    ("KACHE_MODIFIED_INPUT_GUARD", "cache.modified_input_guard"),
    ("KACHE_INPUT_PREDICTIONS", "cache.input_predictions"),
    ("KACHE_RECORD_SESSIONS", "cache.record_sessions"),
    ("KACHE_WINDOWS_HARDLINK", "cache.windows_hardlink"),
    (
        "KACHE_SHARED_HARDLINK_RESTORES",
        "cache.shared_hardlink_restores",
    ),
    ("KACHE_DEFERRED_DISCOVERY", "cache.deferred_discovery"),
    ("KACHE_OUT_DIR_ALIAS", "cache.out_dir_alias"),
    ("KACHE_OUT_DIR_ALIAS_ROOT", "cache.out_dir_alias_root"),
    ("KACHE_DEFERRED_DURABILITY", "cache.deferred_durability"),
    ("KACHE_INDEX_MODE", "cache.index_mode"),
    ("KACHE_DAEMON_PUBLISH", "cache.daemon_publish"),
    ("KACHE_NATIVE_RUNTIME_WARMUP", "cache.native_runtime_warmup"),
    (
        "KACHE_TRUST_DAEMON_EXECUTION",
        "cache.trust_daemon_execution",
    ),
    (
        "KACHE_DAEMON_EXECUTION_CONCURRENCY",
        "cache.daemon_execution_concurrency",
    ),
    ("KACHE_AUTO_GC", "cache.auto_gc"),
    ("KACHE_INDEX_AUTO_COMPACT", "cache.index_auto_compact"),
    (
        "KACHE_AUTO_CLEAN_ORPHANED_TARGETS",
        "cache.auto_clean_orphaned_targets",
    ),
    (
        "KACHE_AUTO_SHARE_TARGET_FILES",
        "cache.auto_share_target_files",
    ),
    (
        "KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS",
        "cache.auto_clean_idle_targets_days",
    ),
    (
        "KACHE_AUTO_RECOVER_MIN_FREE_BYTES",
        "cache.auto_recover_min_free_bytes",
    ),
    ("KACHE_AUTO_RECOVER_TARGETS", "cache.auto_recover_targets"),
    (
        "KACHE_SCHEDULER_MEMORY_PRESSURE",
        "cache.scheduler_memory_pressure",
    ),
    (
        "KACHE_SCHEDULER_TEST_MEMORY_PRESSURE",
        "cache.scheduler_test_memory_pressure",
    ),
    (
        "KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS",
        "cache.auto_clean_unused_units_days",
    ),
    (
        "KACHE_AUTO_CLEAN_SUPERSEDED_EXECUTABLES",
        "cache.auto_clean_superseded_executables",
    ),
    (
        "KACHE_AUTO_CLEAN_OUTDATED_UNITS",
        "cache.auto_clean_outdated_units",
    ),
    ("KACHE_SEED_NEW_TARGETS", "cache.seed_new_targets"),
    ("KACHE_BUILD_SCRIPT_HERMETIC", "cache.build_script_hermetic"),
    ("KACHE_BUILD_SCRIPT_IMAGE", "cache.build_script_image"),
    (
        "KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME",
        "cache.build_script_omit_cargo_source_dir_mtime",
    ),
    (
        "KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME",
        "cache.build_script_omit_checkout_mtime",
    ),
    (
        "KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE",
        "cache.build_script_out_dir_max_size",
    ),
    ("KACHE_STORAGE_LAYOUT_ADVICE", "cache.storage_layout_advice"),
    ("KACHE_HEARTBEAT_SECS", "cache.heartbeat_secs"),
    ("KACHE_EXPLAIN_MISS", "cache.explain_miss"),
    ("KACHE_BLAZE", "cache.blaze"),
    (
        "KACHE_SEPARATE_CHECK_TARGETS",
        "cache.separate_check_targets",
    ),
    ("KACHE_SCHEDULER", "cache.scheduler"),
    (
        "KACHE_SCHEDULER_WAIT_TIMEOUT_SECS",
        "cache.scheduler_wait_timeout_secs",
    ),
    ("KACHE_SCHEDULER_RECOVERY", "cache.scheduler_recovery"),
    ("KACHE_PLANNER_ENDPOINT", "cache.planner.endpoint"),
    ("KACHE_PLANNER_TIMEOUT_MS", "cache.planner.timeout_ms"),
    ("KACHE_PLANNER_TOKEN", "cache.planner.token"),
];

/// Read a `KACHE_*` env var, unless the pinned config asked to ignore env
/// (`[cache] ignore_env = true`). Returns `Err(NotPresent)` when locked, so
/// every existing env -> file -> default fallback arm transparently skips the
/// env value and takes the file/default. A drop-in for `std::env::var` on the
/// file-backed settings (see [`IGNORE_ENV_GATED_VARS`]).
fn env_flag_one_or_true(v: &str) -> bool {
    v == "1" || v.eq_ignore_ascii_case("true")
}

fn env_or_ignored(name: &str, ignore_env: bool) -> Result<String, std::env::VarError> {
    if ignore_env {
        Err(std::env::VarError::NotPresent)
    } else {
        std::env::var(name)
    }
}

fn env_or_ignored_for(
    invocation: &InvocationEnv,
    name: &str,
    ignore_env: bool,
) -> Result<String, std::env::VarError> {
    if ignore_env {
        Err(std::env::VarError::NotPresent)
    } else {
        invocation.var(name)
    }
}

/// The OUT_DIR alias setting from an env value, else the file, else on. Only
/// `0` and `false` turn it off.
fn out_dir_alias_setting(env: Option<&str>, file: Option<bool>) -> bool {
    match env {
        Some(value) => !(value == "0" || value.eq_ignore_ascii_case("false")),
        None => file.unwrap_or(true),
    }
}

/// Parse the permissive boolean spelling used by `KACHE_PREFETCH_ENABLED`.
/// Only `0` and case-insensitive `false` disable the feature; every other
/// present value enables it, matching the existing Kache boolean convention.
fn prefetch_enabled_from_env(value: &str) -> bool {
    value != "0" && !value.eq_ignore_ascii_case("false")
}

/// Warn (once, loudly) which gated `KACHE_*` overrides are present but being
/// ignored because the pinned config set `ignore_env = true`. The whole point
/// of the feature is that a stray machine-global export (e.g. `KACHE_KEY_SALT`)
/// can't *silently* shift the cache key — so make the suppression visible.
fn warn_ignored_env_overrides_for(invocation: &InvocationEnv) {
    let present: Vec<&str> = IGNORE_ENV_GATED_VARS
        .iter()
        .copied()
        .filter(|name| invocation.var_os(name).is_some())
        .collect();
    if !present.is_empty() {
        tracing::warn!(
            "[cache] ignore_env = true: ignoring set env override(s) {present:?} in favor of the \
             config file"
        );
    }
}

impl Config {
    pub fn load() -> Result<Self> {
        Self::load_for(&InvocationEnv::capture())
    }

    /// Resolve configuration using only this compiler invocation's environment.
    pub fn load_for(invocation: &InvocationEnv) -> Result<Self> {
        Self::load_with_provenance_for(invocation).map(|(config, _)| config)
    }

    /// Load config and the exact file snapshot used to select its values.
    pub fn load_with_provenance() -> Result<(Self, ConfigFileProvenance)> {
        Self::load_with_provenance_for(&InvocationEnv::capture())
    }

    pub fn load_with_provenance_for(
        invocation: &InvocationEnv,
    ) -> Result<(Self, ConfigFileProvenance)> {
        let path = resolve_config_path_for(invocation)?;
        let (file_config, provenance) =
            Self::load_file_config_with_provenance_for(invocation, path);
        let config = Self::load_resolved_for(invocation, file_config)?;
        Ok((config, provenance))
    }

    fn configured_cache_dir_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
        ignore_env: bool,
    ) -> Result<PathBuf> {
        let cache_dir = env_or_ignored_for(invocation, "KACHE_CACHE_DIR", ignore_env)
            .map(|s| shellexpand_for(invocation, &s))
            .or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.local_store.as_ref())
                    .map(|s| shellexpand_for(invocation, s))
                    .ok_or(())
            })
            .unwrap_or_else(|_| default_cache_dir_for(invocation));

        resolve_invocation_path(invocation, &cache_dir)
    }

    fn load_resolved_for(
        invocation: &InvocationEnv,
        file_config: Result<FileConfig>,
    ) -> Result<Self> {
        let ignore_env = Self::ignore_env_enabled(&file_config);
        if ignore_env {
            warn_ignored_env_overrides_for(invocation);
        }

        // NOTE: `KACHE_DISABLED` is intentionally NOT gated by `ignore_env` —
        // it's an operational kill switch, not a file-backed setting.
        let disabled = invocation
            .var("KACHE_DISABLED")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let cache_dir = Self::configured_cache_dir_for(invocation, &file_config, ignore_env)?;

        let readonly_store = env_or_ignored_for(invocation, "KACHE_READONLY_STORE", ignore_env)
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.readonly_store.clone())
            })
            .filter(|s| !s.is_empty())
            .map(|s| resolve_invocation_path(invocation, &shellexpand_for(invocation, &s)))
            .transpose()?;

        // Keep the historical single-directory layout unless explicitly split.
        // Resolve this once alongside `cache_dir`: wrappers and their daemon must
        // agree on every runtime path even if ambient env changes later.
        let configured_runtime = env_or_ignored_for(invocation, "KACHE_RUNTIME_DIR", ignore_env)
            .map(|s| shellexpand_for(invocation, &s))
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.runtime_dir.as_ref())
                    .map(|s| shellexpand_for(invocation, s))
            });
        let runtime_dir = resolve_invocation_path(
            invocation,
            configured_runtime.as_deref().unwrap_or(&cache_dir),
        )?;
        let runtime_follows_cache = runtime_dir == cache_dir;

        // Trusted node-local L1 (#811): isolate the persistent store under a
        // single path-safe label. Invalid or unusable labels fail open to the
        // unscoped cache dir. Do not export this on public/fork jobs.
        let trust_domain = invocation.var("KACHE_TRUST_DOMAIN").ok();
        let cache_dir = isolate_cache_dir_for_trust_domain(cache_dir, trust_domain.as_deref());
        let runtime_dir = if runtime_follows_cache {
            cache_dir.clone()
        } else {
            runtime_dir
        };

        // Operational rather than file-backed, so `ignore_env` deliberately
        // does not gate it. Snapshot once so ambient env cannot redirect a
        // manually constructed Config or change an existing Config mid-run.
        let socket_path_override =
            resolve_socket_path_override(invocation.var_os("KACHE_SOCKET_PATH"));
        #[cfg(unix)]
        let shared_store_socket = if socket_path_override.is_none() && configured_runtime.is_none()
        {
            unix_ipc::shared_store_socket(&cache_dir).map_err(|error| error.to_string())
        } else {
            Ok(None)
        };
        #[cfg(not(unix))]
        let shared_store_socket = Ok(None);

        let explicit_max_size = env_or_ignored_for(invocation, "KACHE_MAX_SIZE", ignore_env)
            .ok()
            .and_then(|s| parse_local_max_size(&s, "KACHE_MAX_SIZE"))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.local_max_size.as_ref())
                    .and_then(|s| parse_local_max_size(s, "[cache] local_max_size"))
            });
        let max_share = env_or_ignored_for(invocation, "KACHE_MAX_SHARE", ignore_env)
            .ok()
            .and_then(|s| parse_max_share(&s, "KACHE_MAX_SHARE"))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.local_max_share.as_ref())
                    .and_then(|s| parse_max_share(s, "[cache] local_max_share"))
            });
        let max_size = explicit_max_size.unwrap_or_else(|| {
            disk_share_budget_with(kache_fs::volume::probe(&cache_dir).total_bytes, max_share)
        });

        let restore_max_size = env_or_ignored_for(invocation, "KACHE_RESTORE_MAX_SIZE", ignore_env)
            .ok()
            .and_then(|s| parse_restore_max_size(&s, "KACHE_RESTORE_MAX_SIZE"))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.restore_max_size.as_deref())
                    .and_then(|s| parse_restore_max_size(s, "[cache] restore_max_size"))
            })
            .unwrap_or(DEFAULT_RESTORE_MAX_SIZE);

        let cache_executables =
            env_or_ignored_for(invocation, "KACHE_CACHE_EXECUTABLES", ignore_env)
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or_else(|_| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.cache_executables)
                        .unwrap_or(default_cache_executables())
                });

        let cache_cc_links = env_or_ignored_for(invocation, "KACHE_CACHE_CC_LINKS", ignore_env)
            .map(|v| env_flag_one_or_true(&v))
            .unwrap_or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.cache_cc_links)
                    .unwrap_or(false)
            });

        let trust_codegen_backends =
            env_or_ignored_for(invocation, "KACHE_TRUST_CODEGEN_BACKENDS", ignore_env)
                .map(|v| env_flag_one_or_true(&v))
                .unwrap_or_else(|_| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.trust_codegen_backends)
                        .unwrap_or(false)
                });

        let target_liveness = env_or_ignored_for(invocation, "KACHE_TARGET_LIVENESS", ignore_env)
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.target_liveness)
                    .unwrap_or(false)
            });

        let clean_incremental =
            env_or_ignored_for(invocation, "KACHE_CLEAN_INCREMENTAL", ignore_env)
                .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
                .unwrap_or_else(|_| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.clean_incremental)
                        .unwrap_or(true)
                });

        let preserve_incremental =
            env_or_ignored_for(invocation, "KACHE_PRESERVE_INCREMENTAL", ignore_env)
                .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                .unwrap_or_else(|_| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.preserve_incremental)
                        .unwrap_or(false)
                });

        let adaptive_incremental =
            env_or_ignored_for(invocation, "KACHE_ADAPTIVE_INCREMENTAL", ignore_env)
                .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
                .unwrap_or_else(|_| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.adaptive_incremental)
                        .unwrap_or(true)
                });

        let seed_incremental = env_or_ignored_for(invocation, "KACHE_SEED_INCREMENTAL", ignore_env)
            .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
            .unwrap_or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.seed_incremental)
                    .unwrap_or(true)
            });

        let event_log_max_size = file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.event_log_max_size.as_ref())
            .and_then(|s| parse_size_checked(s, "[cache] event_log_max_size"))
            .unwrap_or(DEFAULT_EVENT_LOG_MAX_SIZE);

        let event_log_keep_lines = file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.event_log_keep_lines)
            .unwrap_or(1000);

        let event_archive_days = file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.event_archive_days)
            .unwrap_or(DEFAULT_EVENT_ARCHIVE_DAYS);

        let event_archive_max_size = file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.event_archive_max_size.as_ref())
            .and_then(|s| parse_size_checked(s, "[cache] event_archive_max_size"))
            .unwrap_or(DEFAULT_EVENT_ARCHIVE_MAX_SIZE);

        let compression_level =
            env_or_ignored_for(invocation, "KACHE_COMPRESSION_LEVEL", ignore_env)
                .ok()
                .and_then(|s| s.parse::<i32>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.compression_level)
                })
                .unwrap_or(3)
                .clamp(1, 22);

        // Prefetch plan budgets (kunobi-ninja/kache#616). Guardrails against a
        // pathological plan, not tuned optima; 0 disables a dimension.
        let prefetch_enabled = env_or_ignored_for(invocation, "KACHE_PREFETCH_ENABLED", ignore_env)
            .map(|value| prefetch_enabled_from_env(&value))
            .unwrap_or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|config| config.cache.as_ref())
                    .and_then(|cache| cache.prefetch_enabled)
                    .unwrap_or(DEFAULT_PREFETCH_ENABLED)
            });
        let prefetch_catalog_head = file_config
            .as_ref()
            .ok()
            .and_then(|config| config.cache.as_ref())
            .and_then(|cache| cache.prefetch_catalog_head)
            .unwrap_or(false);
        // Resolved against the remote below when neither sets it.
        let explicit_remote_key_listing =
            env_or_ignored_for(invocation, "KACHE_REMOTE_KEY_LISTING", ignore_env)
                .ok()
                .map(|value| prefetch_enabled_from_env(&value))
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|config| config.cache.as_ref())
                        .and_then(|cache| cache.remote_key_listing)
                });

        let remote_key_cache_refresh_secs = env_or_ignored_for(
            invocation,
            "KACHE_REMOTE_KEY_CACHE_REFRESH_SECS",
            ignore_env,
        )
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .or_else(|| {
            file_config
                .as_ref()
                .ok()
                .and_then(|config| config.cache.as_ref())
                .and_then(|cache| cache.remote_key_cache_refresh_secs)
        })
        .unwrap_or(DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS);

        let prefetch_max_keys =
            env_or_ignored_for(invocation, "KACHE_PREFETCH_MAX_KEYS", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.prefetch_max_keys)
                })
                .unwrap_or(DEFAULT_PREFETCH_MAX_KEYS);

        let prefetch_max_bytes =
            env_or_ignored_for(invocation, "KACHE_PREFETCH_MAX_BYTES", ignore_env)
                .ok()
                .and_then(|s| parse_size_checked(&s, "KACHE_PREFETCH_MAX_BYTES"))
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.prefetch_max_bytes.as_ref())
                        .and_then(|s| parse_size_checked(s, "[cache] prefetch_max_bytes"))
                })
                .unwrap_or(DEFAULT_PREFETCH_MAX_BYTES);

        let prefetch_deadline_secs =
            env_or_ignored_for(invocation, "KACHE_PREFETCH_DEADLINE_SECS", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.prefetch_deadline_secs)
                })
                .unwrap_or(DEFAULT_PREFETCH_DEADLINE_SECS);

        let min_store_compile_ms =
            env_or_ignored_for(invocation, "KACHE_MIN_STORE_COMPILE_MS", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.min_store_compile_ms)
                })
                .unwrap_or(DEFAULT_MIN_STORE_COMPILE_MS);

        let max_store_mb_per_compile_second = env_or_ignored_for(
            invocation,
            "KACHE_MAX_STORE_MB_PER_COMPILE_SECOND",
            ignore_env,
        )
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| {
            file_config
                .as_ref()
                .ok()
                .and_then(|c| c.cache.as_ref())
                .and_then(|c| c.max_store_mb_per_compile_second)
        })
        .unwrap_or(DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND);

        let gc_max_age_hours = env_or_ignored_for(invocation, "KACHE_GC_MAX_AGE_HOURS", ignore_env)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.gc_max_age_hours)
            })
            .unwrap_or(DEFAULT_GC_MAX_AGE_HOURS);

        let s3_concurrency = env_or_ignored_for(invocation, "KACHE_S3_CONCURRENCY", ignore_env)
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.s3_concurrency)
            })
            .unwrap_or(16);

        let daemon_idle_timeout_secs =
            env_or_ignored_for(invocation, "KACHE_DAEMON_IDLE_TIMEOUT", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.daemon_idle_timeout_secs)
                })
                .unwrap_or(DEFAULT_DAEMON_IDLE_TIMEOUT_SECS);

        let s3_pool_idle_secs =
            env_or_ignored_for(invocation, "KACHE_S3_POOL_IDLE_SECS", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.s3_pool_idle_secs)
                })
                .unwrap_or(DEFAULT_S3_POOL_IDLE_SECS);

        let remote_restore_timeout_secs =
            env_or_ignored_for(invocation, "KACHE_REMOTE_RESTORE_TIMEOUT_SECS", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.remote_restore_timeout_secs)
                })
                .unwrap_or(DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS);

        let remote_upload_max_attempts = env_or_ignored_for(
            invocation,
            "KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS",
            ignore_env,
        )
        .ok()
        .and_then(|value| {
            let parsed = value.parse::<u32>().ok().filter(|attempts| *attempts != 0);
            if parsed.is_none() {
                tracing::warn!("ignoring invalid KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS; expected a positive attempt count");
            }
            parsed
        })
        .or_else(|| {
            let value = file_config.as_ref().ok()?.cache.as_ref()?.remote_upload_max_attempts?;
            if value == 0 {
                tracing::warn!("ignoring invalid cache.remote_upload_max_attempts; expected a positive attempt count");
                None
            } else {
                Some(value)
            }
        })
        .unwrap_or(DEFAULT_REMOTE_UPLOAD_MAX_ATTEMPTS);

        let remote_upload_memory_bytes = env_or_ignored_for(
            invocation,
            "KACHE_REMOTE_UPLOAD_MEMORY_BYTES",
            ignore_env,
        )
        .ok()
        .and_then(|value| {
            let parsed = parse_size(&value).and_then(checked_remote_upload_memory_bytes);
            if parsed.is_none() {
                tracing::warn!(
                    "ignoring invalid KACHE_REMOTE_UPLOAD_MEMORY_BYTES; expected at least 2KiB"
                );
            }
            parsed
        })
        .or_else(|| {
            let value = file_config
                .as_ref()
                .ok()?
                .cache
                .as_ref()?
                .remote_upload_memory_bytes
                .as_deref()?;
            let parsed = parse_size(value).and_then(checked_remote_upload_memory_bytes);
            if parsed.is_none() {
                tracing::warn!(
                    "ignoring invalid cache.remote_upload_memory_bytes; expected at least 2KiB"
                );
            }
            parsed
        })
        .unwrap_or(DEFAULT_REMOTE_UPLOAD_MEMORY_BYTES);

        let remote_upload_timeout_secs = env_or_ignored_for(
            invocation,
            "KACHE_REMOTE_UPLOAD_TIMEOUT_SECS",
            ignore_env,
        )
        .ok()
        .and_then(|value| {
            let parsed = value.parse().ok().and_then(checked_demand_timeout_secs);
            if parsed.is_none() {
                tracing::warn!("ignoring invalid KACHE_REMOTE_UPLOAD_TIMEOUT_SECS; expected positive finite seconds");
            }
            parsed
        })
        .or_else(|| {
            let value = file_config.as_ref().ok()?.cache.as_ref()?.remote_upload_timeout_secs?;
            let parsed = checked_demand_timeout_secs(value);
            if parsed.is_none() {
                tracing::warn!("ignoring invalid cache.remote_upload_timeout_secs; expected positive finite seconds");
            }
            parsed
        })
        .unwrap_or(DEFAULT_REMOTE_UPLOAD_TIMEOUT_SECS);

        let demand_timeout_secs = env_or_ignored_for(
            invocation,
            "KACHE_DEMAND_TIMEOUT_SECS",
            ignore_env,
        )
        .ok()
        .and_then(|value| {
            let parsed = value.parse().ok().and_then(checked_demand_timeout_secs);
            if parsed.is_none() {
                tracing::warn!(
                    "ignoring invalid KACHE_DEMAND_TIMEOUT_SECS; expected positive finite seconds"
                );
            }
            parsed
        })
        .or_else(|| {
            let value = file_config
                .as_ref()
                .ok()?
                .cache
                .as_ref()?
                .demand_timeout_secs?;
            let parsed = checked_demand_timeout_secs(value);
            if parsed.is_none() {
                tracing::warn!(
                    "ignoring invalid cache.demand_timeout_secs; expected positive finite seconds"
                );
            }
            parsed
        })
        .unwrap_or(DEFAULT_DEMAND_TIMEOUT_SECS);

        let remote_negative_ttl_secs =
            env_or_ignored_for(invocation, "KACHE_REMOTE_NEGATIVE_TTL_SECS", ignore_env)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.remote_negative_ttl_secs)
                })
                .unwrap_or(DEFAULT_REMOTE_NEGATIVE_TTL_SECS);

        // Fallback compiler-wrapper for passed-through compiles. Env
        // wins over the file; empty / "off" / "none" disables it.
        let fallback = env_or_ignored_for(invocation, "KACHE_FALLBACK", ignore_env)
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.fallback.clone())
            })
            .map(|s| s.trim().to_string())
            .filter(|s| {
                !s.is_empty() && !s.eq_ignore_ascii_case("off") && !s.eq_ignore_ascii_case("none")
            });

        // Cache-key salt. Env wins over the file; an empty / whitespace
        // value is treated as unset so it never silently shifts the key.
        let key_salt = env_or_ignored_for(invocation, "KACHE_KEY_SALT", ignore_env)
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.key_salt.clone())
            })
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        // User-declared cc allowlist flags (issue #95). Env wins over the
        // file: a set `KACHE_CC_EXTRA_ALLOWLIST_FLAGS` (whitespace-separated,
        // possibly empty → disables) replaces the file list entirely.
        let cc_extra_allowlist_flags =
            match env_or_ignored_for(invocation, "KACHE_CC_EXTRA_ALLOWLIST_FLAGS", ignore_env) {
                Ok(val) => normalize_cc_flags(val.split_whitespace().map(str::to_string)),
                Err(_) => normalize_cc_flags(
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cc.as_ref())
                        .and_then(|c| c.extra_allowlist_flags.clone())
                        .unwrap_or_default(),
                ),
            };

        // Path-only env-var allowlist (the OUT_DIR-style normalization opt-in).
        // Env wins over the file: a set `KACHE_PATH_ONLY_ENV_VARS`
        // (comma/whitespace-separated) replaces the file list entirely.
        let (path_only_env_vars, path_only_source) =
            match env_or_ignored_for(invocation, "KACHE_PATH_ONLY_ENV_VARS", ignore_env) {
                Ok(val) => (
                    val.split([',', ' ', '\t', '\n'])
                        .filter(|p| !p.is_empty())
                        .map(str::to_string)
                        .collect(),
                    "KACHE_PATH_ONLY_ENV_VARS",
                ),
                Err(_) => (
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.path_only_env_vars.clone())
                        .unwrap_or_default(),
                    "[cache] path_only_env_vars",
                ),
            };
        let _inert = warn_inert_path_only_env_vars(&path_only_env_vars, path_only_source);

        // Incremental force-list for the managed per-crate policy.
        // Env wins over the file: a set `KACHE_INCREMENTAL_CRATES`
        // (comma/whitespace-separated) replaces the file list entirely,
        // matching `path_only_env_vars` above.
        let incremental_crates =
            match env_or_ignored_for(invocation, "KACHE_INCREMENTAL_CRATES", ignore_env) {
                Ok(val) => normalize_incremental_crates(
                    val.split([',', ' ', '\t', '\n']).map(str::to_string),
                ),
                Err(_) => normalize_incremental_crates(
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.incremental_crates.clone())
                        .unwrap_or_default(),
                ),
            };

        // Env vars folded into the cache key (#635). Env wins over the file:
        // a set `KACHE_KEY_ENV_VARS` (comma/whitespace-separated) replaces the
        // file list entirely, matching `path_only_env_vars` above.
        let key_env_vars = match env_or_ignored_for(invocation, "KACHE_KEY_ENV_VARS", ignore_env) {
            Ok(val) => normalize_key_env_vars(
                val.split([',', ' ', '\t', '\n']).map(str::to_string),
                "KACHE_KEY_ENV_VARS",
            ),
            Err(_) => normalize_key_env_vars(
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.key_env_vars.clone())
                    .unwrap_or_default(),
                "[cache] key_env_vars",
            ),
        };

        let base_dirs = normalize_base_dirs(
            file_config
                .as_ref()
                .ok()
                .and_then(|c| c.paths.as_ref())
                .and_then(|p| p.base_dirs.clone())
                .unwrap_or_default(),
        )?;
        for (index, path) in base_dirs.iter().enumerate() {
            tracing::info!(
                target: "kache::config",
                "[paths].base_dirs[{index}] {} -> <BASE_DIR_{index}> / \
                 /kache/base-dir-{index}",
                path
            );
        }

        // Strict local-only mode (#221): suppress all remote config at the
        // source so every consumer that treats `remote = None` as "no remote"
        // becomes a clean no-op — no S3 client, no uploads, no remote checks.
        // The planner is suppressed symmetrically in `load_planner_config`.
        let local_only = Self::local_only_enabled_for(invocation, &file_config);
        let mut remote_readonly = Self::remote_readonly_enabled_for(invocation, &file_config);
        if let Some(forced) = Self::ci_readonly_for(invocation, &file_config) {
            tracing::debug!(
                reason = %forced.reason,
                "remote writes suppressed by CI policy"
            );
            remote_readonly = true;
        }
        let modified_input_guard = Self::modified_input_guard_enabled_for(invocation, &file_config);
        let input_predictions = Self::input_predictions_enabled_for(invocation, &file_config);
        let blaze = env_or_ignored_for(invocation, "KACHE_BLAZE", ignore_env)
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|file| file.cache.as_ref())
                    .and_then(|cache| cache.blaze)
                    .unwrap_or(false)
            });
        let separate_check_targets =
            env_or_ignored_for(invocation, "KACHE_SEPARATE_CHECK_TARGETS", ignore_env)
                .map(|value| value != "0" && !value.eq_ignore_ascii_case("false"))
                .unwrap_or_else(|_| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|file| file.cache.as_ref())
                        .and_then(|cache| cache.separate_check_targets)
                        .unwrap_or(true)
                });
        let record_sessions = Self::record_sessions_enabled_for(invocation, &file_config);
        let windows_hardlink = Self::windows_hardlink_enabled_for(invocation, &file_config);
        let shared_hardlink_restores =
            Self::shared_hardlink_restores_enabled_for(invocation, &file_config);
        let deferred_discovery = Self::deferred_discovery_enabled_for(invocation, &file_config);
        let out_dir_alias = Self::out_dir_alias_enabled_for(invocation, &file_config);
        let out_dir_alias_root =
            env_or_ignored_for(invocation, "KACHE_OUT_DIR_ALIAS_ROOT", ignore_env)
                .ok()
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()
                        .and_then(|c| c.cache.as_ref())
                        .and_then(|c| c.out_dir_alias_root.clone())
                })
                .filter(|value| !value.is_empty())
                .map(|value| shellexpand_for(invocation, &value));
        if let Some(root) = &out_dir_alias_root {
            anyhow::ensure!(
                root.is_absolute(),
                "cache.out_dir_alias_root must be an absolute path"
            );
        }
        let deferred_durability = Self::deferred_durability_enabled_for(invocation, &file_config);
        let index_mode = Self::index_mode_for(invocation, &file_config);
        let daemon_publish = Self::daemon_publish_enabled_for(invocation, &file_config);
        let native_runtime_warmup =
            Self::native_runtime_warmup_enabled_for(invocation, &file_config);
        let trust_daemon_execution = Self::trust_daemon_execution_for(invocation, &file_config);
        let daemon_execution_concurrency =
            Self::daemon_execution_concurrency_for(invocation, &file_config)?;
        let project_rules = ProjectRules::from_file_config(&file_config);
        let auto_gc = Self::auto_gc_enabled_for(invocation, &file_config);
        let index_auto_compact = Self::index_auto_compact_enabled_for(invocation, &file_config);
        let auto_clean_orphaned_targets =
            Self::auto_clean_orphaned_targets_enabled_for(invocation, &file_config);
        let auto_share_target_files =
            Self::auto_share_target_files_enabled_for(invocation, &file_config);
        let auto_clean_idle_targets_days =
            Self::auto_clean_idle_targets_days_for(invocation, &file_config);
        let auto_recover_min_free_bytes =
            Self::auto_recover_min_free_bytes_for(invocation, &file_config);
        let auto_recover_targets = Self::auto_recover_targets_enabled_for(invocation, &file_config);
        let scheduler_memory_pressure =
            Self::scheduler_memory_pressure_enabled_for(invocation, &file_config);
        let auto_clean_unused_units_days =
            Self::auto_clean_unused_units_days_for(invocation, &file_config);
        let auto_clean_superseded_executables =
            Self::auto_clean_superseded_executables_for(invocation, &file_config);
        let auto_clean_outdated_units =
            Self::auto_clean_outdated_units_enabled_for(invocation, &file_config);
        let seed_new_targets = Self::seed_new_targets_enabled_for(invocation, &file_config);
        let build_script_image =
            env_or_ignored_for(invocation, "KACHE_BUILD_SCRIPT_IMAGE", ignore_env)
                .ok()
                .or_else(|| {
                    file_config
                        .as_ref()
                        .ok()?
                        .cache
                        .as_ref()?
                        .build_script_image
                        .clone()
                });
        if let Some(image) = &build_script_image {
            anyhow::ensure!(
                image.strip_prefix("sha256:").is_some_and(|hex| {
                    hex.len() == 64
                        && hex
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                }),
                "cache.build_script_image must be a sha256: digest with 64 lowercase hex digits"
            );
        }
        let build_script_hermetic =
            Self::build_script_hermetic_enabled_for(invocation, &file_config);
        let build_script_omit_cargo_source_dir_mtime =
            Self::build_script_omit_cargo_source_dir_mtime_enabled_for(invocation, &file_config);
        let build_script_omit_checkout_mtime =
            Self::build_script_omit_checkout_mtime_enabled_for(invocation, &file_config);
        let build_script_out_dir_max_size =
            Self::build_script_out_dir_max_size_for(invocation, &file_config);
        let incremental_seed_max_size =
            Self::incremental_seed_max_size_for(invocation, &file_config);
        let incremental_seed_store_max_size =
            Self::incremental_seed_store_max_size_for(invocation, &file_config);
        let incremental_seed_store_max_seeds =
            Self::incremental_seed_store_max_seeds_for(invocation, &file_config);
        let gc_evict_shared = Self::gc_evict_shared_enabled_for(invocation, &file_config);
        let held_bytes_budget = Self::held_bytes_budget_for(invocation, &file_config);
        let storage_layout_advice =
            Self::storage_layout_advice_enabled_for(invocation, &file_config);
        let mut volume_stores = Self::load_volume_stores(&file_config, explicit_max_size);
        for shard in &mut volume_stores {
            shard.store = resolve_invocation_path(invocation, &shard.store)?;
        }
        let heartbeat_secs = env_or_ignored_for(invocation, "KACHE_HEARTBEAT_SECS", ignore_env)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.heartbeat_secs)
            })
            .unwrap_or(DEFAULT_HEARTBEAT_SECS);
        let explain_miss = Self::explain_miss_enabled_for(invocation, &file_config);
        let scheduler = Self::scheduler_enabled_for(invocation, &file_config);
        let scheduler_wait_timeout_secs =
            Self::scheduler_wait_timeout_secs_for(invocation, &file_config);
        let scheduler_recovery = Self::scheduler_recovery_enabled_for(invocation, &file_config);
        let test_lease = invocation
            .var_os(crate::TEST_LEASE_ENV)
            .map(PathBuf::from)
            .map(|path| resolve_invocation_path(invocation, &path))
            .transpose()?;
        // A remote that cannot be resolved must NOT fail the build. `Config::load`
        // runs on the rustc-wrapper hot path (`run_wrapper_mode`), where returning
        // an error means the compiler never runs at all — a config typo would
        // break every build instead of costing cache hits. Record the reason and
        // continue local-only.
        let (mut remote, remote_error) = if local_only {
            (None, None)
        } else {
            match Self::load_remote_config_for(invocation, &file_config) {
                Ok(remote) => (remote, None),
                Err(error) => {
                    let reason = format!("{error:#}");
                    tracing::warn!(
                        %reason,
                        "remote cache configuration is unusable — continuing without a remote \
                         cache. Run `kache doctor` for details."
                    );
                    (None, Some(reason))
                }
            }
        };
        if let Some(remote) = remote.as_mut() {
            remote.restore_max_size = restore_max_size;
            // Unsigned requests are for reading only, so no upload starts.
            remote_readonly |= remote.is_anonymous();
        }
        let remote_key_listing = explicit_remote_key_listing
            .unwrap_or_else(|| default_remote_key_listing(remote.as_ref()));
        let pull_request_prefix = if crate::policy::pull_request_job_with(|name| {
            invocation.var(name).ok()
        }) {
            remote.as_ref().and_then(|remote| {
                    if matches!(remote.backend, RemoteBackendConfig::Oci(_)) {
                        tracing::warn!(
                            "OCI pull request jobs stay read-only: tags in one repository share \
                         permissions, so pull_request_prefix cannot isolate writes"
                        );
                        return None;
                    }
                    let configured =
                        env_or_ignored_for(invocation, "KACHE_PULL_REQUEST_PREFIX", ignore_env)
                            .ok()
                            .or_else(|| {
                                file_config
                                    .as_ref()
                                    .ok()
                                    .and_then(|config| config.cache.as_ref())
                                    .and_then(|cache| cache.remote.as_ref())
                                    .and_then(|remote| remote.pull_request_prefix.clone())
                            })?;
                    if remote.is_anonymous() {
                        tracing::warn!(
                            "an anonymous remote is read-only, so pull_request_prefix does not apply"
                        );
                        return None;
                    }
                    let separate_bucket = matches!(&remote.backend, RemoteBackendConfig::S3(s3) if s3.pull_request_bucket.is_some());
                    match scoped_prefix(&remote.prefix, &configured, separate_bucket) {
                        Ok(prefix) => prefix,
                        Err(error) => {
                            tracing::warn!("{error:#}; this pull request job stays read-only");
                            None
                        }
                    }
                })
        } else {
            None
        };
        if pull_request_prefix.is_some()
            && !Self::remote_readonly_enabled_for(invocation, &file_config)
        {
            // The CI policy made this job read-only; writing to its own prefix
            // is the exception the configuration asked for.
            remote_readonly = false;
        }

        let unstable = env_or_ignored_for(invocation, "KACHE_UNSTABLE", ignore_env)
            .map(|value| value == "1" || value.eq_ignore_ascii_case("true"))
            .unwrap_or_else(|_| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|config| config.cache.as_ref())
                    .and_then(|cache| cache.unstable)
                    .unwrap_or(false)
            });
        let scheduler_test_memory_pressure =
            Self::scheduler_test_memory_pressure_enabled_for(invocation, &file_config, unstable);

        Ok(Config {
            cache_dir,
            runtime_dir,
            socket_path_override,
            shared_store_socket,
            max_size,
            restore_max_size,
            remote,
            remote_error,
            disabled,
            blaze,
            separate_check_targets,
            local_only,
            remote_readonly,
            readonly_store,
            pull_request_prefix,
            modified_input_guard,
            input_predictions,
            record_sessions,
            windows_hardlink,
            shared_hardlink_restores,
            deferred_discovery,
            out_dir_alias,
            out_dir_alias_root,
            deferred_durability,
            index_mode,
            daemon_publish,
            native_runtime_warmup,
            trust_daemon_execution,
            daemon_execution_concurrency,
            project_rules,
            auto_gc,
            index_auto_compact,
            auto_clean_orphaned_targets,
            auto_share_target_files,
            auto_clean_idle_targets_days,
            auto_recover_min_free_bytes,
            auto_recover_targets,
            scheduler_memory_pressure,
            scheduler_test_memory_pressure,
            auto_clean_unused_units_days,
            auto_clean_superseded_executables,
            auto_clean_outdated_units,
            max_share,
            seed_new_targets,
            build_script_hermetic,
            build_script_image,
            build_script_omit_cargo_source_dir_mtime,
            build_script_omit_checkout_mtime,
            build_script_out_dir_max_size,
            gc_evict_shared,
            held_bytes_budget,
            storage_layout_advice,
            volume_stores,
            heartbeat_secs,
            explain_miss,
            scheduler,
            scheduler_wait_timeout_secs,
            scheduler_recovery,
            test_lease,
            cache_executables,
            cache_cc_links,
            trust_codegen_backends,
            target_liveness,
            clean_incremental,
            preserve_incremental,
            adaptive_incremental,
            seed_incremental,
            unstable,
            incremental_seed_from: env_or_ignored_for(
                invocation,
                "KACHE_INCREMENTAL_SEED_FROM",
                ignore_env,
            )
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()?
                    .cache
                    .as_ref()?
                    .incremental_seed_from
                    .clone()
            })
            .filter(|value| !value.is_empty())
            .map(|path| resolve_invocation_path(invocation, Path::new(&path)))
            .transpose()?,
            incremental_seed_max_size,
            incremental_seed_store_max_size,
            incremental_seed_store_max_seeds,
            event_log_max_size,
            event_log_keep_lines,
            event_archive_days,
            event_archive_max_size,
            compression_level,
            s3_concurrency,
            prefetch_enabled,
            remote_key_listing,
            prefetch_catalog_head,
            remote_key_cache_refresh_secs,
            prefetch_max_keys,
            prefetch_max_bytes,
            prefetch_deadline_secs,
            min_store_compile_ms,
            max_store_mb_per_compile_second,
            gc_max_age_hours,
            daemon_idle_timeout_secs,
            s3_pool_idle_secs,
            remote_restore_timeout_secs,
            remote_upload_max_attempts,
            remote_upload_memory_bytes,
            remote_upload_timeout_secs,
            demand_timeout_secs,
            remote_negative_ttl_secs,
            fallback,
            key_salt,
            path_only_env_vars,
            incremental_crates,
            key_env_vars,
            base_dirs,
            cc_extra_allowlist_flags,
        })
    }

    #[cfg(test)]
    fn load_resolved(file_config: Result<FileConfig>) -> Result<Self> {
        Self::load_resolved_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn load_remote_config(file_config: &Result<FileConfig>) -> Result<Option<RemoteConfig>> {
        Self::load_remote_config_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn input_predictions_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::input_predictions_enabled_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn record_sessions_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::record_sessions_enabled_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn deferred_discovery_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::deferred_discovery_enabled_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn daemon_publish_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::daemon_publish_enabled_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn out_dir_alias_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::out_dir_alias_enabled_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn deferred_durability_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::deferred_durability_enabled_for(&InvocationEnv::capture(), file_config)
    }

    #[cfg(test)]
    fn shared_hardlink_restores_enabled(file_config: &Result<FileConfig>) -> bool {
        Self::shared_hardlink_restores_enabled_for(&InvocationEnv::capture(), file_config)
    }

    /// Load a raw FileConfig, without env overrides or defaults, from an
    /// explicit path. Returns `(config, file_existed)`. A file that exists but
    /// does not read or parse is an error, so the editor never starts from
    /// defaults and saves them over the user's file.
    pub fn load_raw_file_config_from(config_path: &std::path::Path) -> Result<(FileConfig, bool)> {
        let content = match std::fs::read_to_string(config_path) {
            Ok(content) => content,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok((FileConfig::default(), false));
            }
            Err(error) => {
                return Err(error).with_context(|| format!("reading {}", config_path.display()));
            }
        };
        let config = toml::from_str(&content).map_err(|error| {
            anyhow::anyhow!(
                "{} is not a valid kache config: {}",
                config_path.display(),
                describe_toml_error(&error)
            )
        })?;
        Ok((config, true))
    }

    /// Serialize and write a FileConfig to an explicit path.
    pub fn save_file_config_to(config: &FileConfig, path: &std::path::Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).context("creating config directory")?;
        }
        let content = toml::to_string_pretty(config).context("serializing config")?;
        std::fs::write(path, content).context("writing config file")?;
        Ok(())
    }

    /// Write the keys that differ between `before` and `after` into the file
    /// at `path`. Comments, formatting and keys kache does not know stay as
    /// they are. A missing file is written in full.
    pub fn update_file_config_at(
        path: &std::path::Path,
        before: &FileConfig,
        after: &FileConfig,
    ) -> Result<()> {
        let existing = match std::fs::read_to_string(path) {
            Ok(existing) => existing,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Self::save_file_config_to(after, path);
            }
            Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
        };
        let mut document: toml_edit::DocumentMut = existing
            .parse()
            .with_context(|| format!("{} is not valid TOML", path.display()))?;
        let before = toml::Table::try_from(before).context("serializing config")?;
        let after = toml::Table::try_from(after).context("serializing config")?;
        apply_table_changes(document.as_table_mut(), &before, &after)?;
        std::fs::write(path, document.to_string()).context("writing config file")?;
        Ok(())
    }

    /// Load the chosen file laid over the host layer (see [`HOST_CONFIG_PATH`]).
    /// The chosen file is still picked exactly as before; the host file only
    /// fills in the keys it leaves unset. The user config does the same for a
    /// project file that sets `inherit = true`.
    fn load_file_config_with_provenance(
        config_path: PathBuf,
    ) -> (Result<FileConfig>, ConfigFileProvenance) {
        Self::load_file_config_with_provenance_for(&InvocationEnv::capture(), config_path)
    }

    fn load_file_config_with_provenance_for(
        invocation: &InvocationEnv,
        config_path: PathBuf,
    ) -> (Result<FileConfig>, ConfigFileProvenance) {
        let host = read_host_config_snapshot_for(invocation);
        let host_layer = host_config_layer(host.as_ref());
        match std::fs::read(&config_path) {
            Ok(bytes) => {
                let user =
                    read_user_layer_snapshot(user_layer_path_for(invocation, &config_path), &bytes);
                let provenance = ConfigFileProvenance::from_snapshot(
                    config_path,
                    ConfigFileState::Present,
                    &bytes,
                    host.as_ref(),
                    user.as_ref(),
                );
                let parsed = std::str::from_utf8(&bytes)
                    .context("reading kache config file as UTF-8")
                    .and_then(|content| {
                        parse_layered_file_config_for(
                            invocation,
                            &provenance.path,
                            content,
                            host_layer,
                            user_config_layer(user.as_ref()),
                        )
                    });
                (parsed, provenance)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let provenance = ConfigFileProvenance::from_snapshot(
                    config_path,
                    ConfigFileState::Absent,
                    &[],
                    host.as_ref(),
                    None,
                );
                // With no chosen file, the host layer is the whole file config.
                // It already passed the schema check in `parse_host_config`.
                let host_only = host_layer
                    .and_then(|mut table| {
                        yield_host_tables_to_env_for(invocation, &mut table, None);
                        toml::Value::Table(table).try_into().ok()
                    })
                    .unwrap_or_default();
                (Ok(host_only), provenance)
            }
            Err(error) => {
                let provenance = ConfigFileProvenance::from_snapshot(
                    config_path,
                    ConfigFileState::Unreadable,
                    &[],
                    host.as_ref(),
                    None,
                );
                (Err(error).context("reading kache config file"), provenance)
            }
        }
    }

    /// Legacy file-only load used by config helpers that do not need to carry
    /// provenance beyond this call. Includes the host layer.
    pub fn load_file_config() -> Result<FileConfig> {
        Self::load_file_config_for(&InvocationEnv::capture())
    }

    fn load_file_config_for(invocation: &InvocationEnv) -> Result<FileConfig> {
        let path = resolve_config_path_for(invocation)?;
        Self::load_file_config_with_provenance_for(invocation, path).0
    }

    /// `[cache.remote] type = "gcs"`: a bucket, and optionally a prefix and an
    /// endpoint. Region, profile, user agent and filesystem fields do not apply.
    fn load_gcs_remote_config(file_remote: Option<&RemoteFileConfig>) -> Result<RemoteConfig> {
        let field = |value: Option<&String>| {
            value
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let inapplicable = file_remote.is_some_and(|r| {
            [
                &r.region,
                &r.profile,
                &r.user_agent,
                &r.path,
                &r.atomic_write_dir,
            ]
            .into_iter()
            .any(|value| field(value.as_ref()).is_some())
        });
        if inapplicable {
            anyhow::bail!(
                "[cache.remote] type = \"gcs\" takes bucket, prefix and endpoint only; \
                 region, profile, user_agent, path and atomic_write_dir do not apply"
            );
        }
        let bucket = field(file_remote.and_then(|r| r.bucket.as_ref()))
            .context("[cache.remote] type = \"gcs\" requires a non-empty bucket")?;
        let prefix = file_remote
            .and_then(|r| r.prefix.clone())
            .unwrap_or_else(|| "artifacts".to_string());
        Ok(RemoteConfig {
            restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
            prefix: resolve_remote_prefix(&prefix)?,
            backend: RemoteBackendConfig::Gcs(GcsRemoteConfig {
                bucket,
                endpoint: field(file_remote.and_then(|r| r.endpoint.as_ref())),
            }),
        })
    }

    fn load_oci_remote_config(remote: &RemoteFileConfig) -> Result<RemoteConfig> {
        if [
            &remote.bucket,
            &remote.endpoint,
            &remote.region,
            &remote.profile,
            &remote.user_agent,
            &remote.path,
            &remote.atomic_write_dir,
        ]
        .into_iter()
        .any(|field| {
            field
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty())
        }) {
            anyhow::bail!(
                "[cache.remote] type = \"oci\" takes repository, prefix and insecure only"
            );
        }
        let repository = remote
            .repository
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .context("[cache.remote] type = \"oci\" requires a non-empty repository")?;
        let config = OciRemoteConfig {
            repository: repository.to_string(),
            insecure: remote.insecure.unwrap_or(false),
        };
        config.reference()?;
        Ok(RemoteConfig {
            restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
            prefix: resolve_remote_prefix(remote.prefix.as_deref().unwrap_or("artifacts"))?,
            backend: RemoteBackendConfig::Oci(config),
        })
    }

    fn load_remote_config_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> Result<Option<RemoteConfig>> {
        let ignore_env = Self::ignore_env_enabled(file_config);
        let file_remote = file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.remote.as_ref());

        let configured_type = file_remote
            .and_then(|r| r._type.as_deref())
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_ascii_lowercase);

        let pull_request_bucket =
            crate::policy::pull_request_job_with(|name| invocation.var(name).ok())
                .then(|| {
                    env_or_ignored_for(invocation, "KACHE_PULL_REQUEST_BUCKET", ignore_env)
                        .ok()
                        .or_else(|| {
                            file_remote.and_then(|remote| remote.pull_request_bucket.clone())
                        })
                })
                .flatten();
        if pull_request_bucket.is_some()
            && configured_type.as_deref().is_some_and(|kind| kind != "s3")
        {
            anyhow::bail!("pull_request_bucket requires an S3 remote");
        }
        let anonymous = file_remote.and_then(|r| r.anonymous).unwrap_or(false);
        if anonymous && configured_type.as_deref().is_some_and(|kind| kind != "s3") {
            anyhow::bail!("[cache.remote] anonymous = true requires an S3 remote");
        }
        let file_has_s3_fields = pull_request_bucket.is_some()
            || anonymous
            || file_remote.is_some_and(|r| {
                [&r.bucket, &r.endpoint, &r.region, &r.profile, &r.user_agent]
                    .into_iter()
                    .any(|v| v.as_deref().is_some_and(|v| !v.trim().is_empty()))
            });
        let file_has_filesystem_fields = file_remote.is_some_and(|r| {
            [&r.path, &r.atomic_write_dir]
                .into_iter()
                .any(|v| v.as_deref().is_some_and(|v| !v.trim().is_empty()))
        });

        if let Some(remote) = file_remote {
            if configured_type.as_deref() == Some("oci") {
                return Self::load_oci_remote_config(remote).map(Some);
            }
            if remote.repository.is_some() || remote.insecure.is_some() {
                anyhow::bail!("repository and insecure require [cache.remote] type = \"oci\"");
            }
        }

        if configured_type.as_deref() == Some("gcs") {
            return Self::load_gcs_remote_config(file_remote).map(Some);
        }

        let use_filesystem = match configured_type.as_deref() {
            Some("filesystem" | "fs") => {
                if file_has_s3_fields {
                    anyhow::bail!(
                        "[cache.remote] type = \"filesystem\" cannot include S3 bucket, endpoint, region, profile, or user_agent"
                    );
                }
                true
            }
            Some("s3") => {
                if file_has_filesystem_fields {
                    anyhow::bail!(
                        "[cache.remote] type = \"s3\" cannot include path or atomic_write_dir"
                    );
                }
                false
            }
            Some(other) => {
                anyhow::bail!(
                    "unsupported [cache.remote] type {other:?}; supported types are \"s3\", \"gcs\", \"filesystem\" and \"oci\""
                );
            }
            None if file_has_s3_fields && file_has_filesystem_fields => {
                anyhow::bail!(
                    "[cache.remote] mixes S3 and filesystem fields; set type = \"s3\" or type = \"filesystem\""
                );
            }
            None => file_has_filesystem_fields,
        };

        if use_filesystem {
            let path = file_remote
                .and_then(|r| r.path.as_deref())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .with_context(
                    || "[cache.remote] type = \"filesystem\" requires a non-empty path",
                )?;
            let root = shellexpand_for(invocation, path);
            if !root.is_absolute() {
                anyhow::bail!(
                    "[cache.remote] filesystem path must be absolute: {}",
                    root.display()
                );
            }

            let atomic_write_dir = file_remote
                .and_then(|r| r.atomic_write_dir.as_deref())
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(|path| shellexpand_for(invocation, path))
                .unwrap_or_else(|| root.join(".kache-tmp"));
            if !atomic_write_dir.is_absolute() {
                anyhow::bail!(
                    "[cache.remote] atomic_write_dir must be absolute: {}",
                    atomic_write_dir.display()
                );
            }

            let prefix = file_remote
                .and_then(|r| r.prefix.clone())
                .unwrap_or_else(|| "artifacts".to_string());
            let prefix = resolve_remote_prefix(&prefix)?;
            if prefix.contains(':') {
                anyhow::bail!(
                    "[cache.remote] filesystem prefix cannot contain ':' because it can escape \
                     the configured root or address an alternate data stream on Windows: {prefix:?}"
                );
            }

            if let Some(problem) = filesystem_staging_problem(&root, &atomic_write_dir, &prefix) {
                anyhow::bail!("{problem}");
            }

            return Ok(Some(RemoteConfig {
                restore_max_size: DEFAULT_RESTORE_MAX_SIZE,
                prefix,
                backend: RemoteBackendConfig::Filesystem(FilesystemRemoteConfig {
                    root,
                    atomic_write_dir,
                }),
            }));
        }

        // A *present but empty* KACHE_S3_BUCKET is how a job neutralizes an
        // inherited remote. Falling through to the file-configured bucket would
        // silently point that job at a different remote than it asked for, so an
        // explicit empty override disables the remote instead.
        let env_bucket = env_or_ignored_for(invocation, "KACHE_S3_BUCKET", ignore_env).ok();
        let file_bucket_is_usable = file_remote
            .and_then(|r| r.bucket.as_deref())
            .is_some_and(|bucket| !bucket.trim().is_empty());
        if let Some(env_bucket) = &env_bucket
            && env_bucket.trim().is_empty()
            && file_bucket_is_usable
        {
            // Emptying the override is a deliberate operator action: disable the
            // remote. Treating it as an error here would be inconsistent, since the
            // build ends up local-only either way but remote-only commands would
            // report a failure instead of an intentional disable. A config with no
            // usable bucket anywhere falls through to the error below.
            tracing::warn!(
                "KACHE_S3_BUCKET is set but empty — treating the remote cache as disabled rather \
                 than falling back to the configured bucket"
            );
            return Ok(None);
        }

        let bucket = env_bucket
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                file_remote
                    .and_then(|r| r.bucket.as_deref())
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
            });

        let Some(bucket) = bucket else {
            if configured_type.as_deref() == Some("s3") {
                anyhow::bail!("[cache.remote] type = \"s3\" requires a non-empty bucket");
            }
            return Ok(None);
        };

        let endpoint = env_or_ignored_for(invocation, "KACHE_S3_ENDPOINT", ignore_env)
            .ok()
            .or_else(|| file_remote.and_then(|r| r.endpoint.clone()));

        let region = env_or_ignored_for(invocation, "KACHE_S3_REGION", ignore_env)
            .ok()
            .or_else(|| file_remote.and_then(|r| r.region.clone()))
            .unwrap_or_else(|| "us-east-1".to_string());

        let prefix = env_or_ignored_for(invocation, "KACHE_S3_PREFIX", ignore_env)
            .ok()
            .or_else(|| file_remote.and_then(|r| r.prefix.clone()))
            .unwrap_or_else(|| "artifacts".to_string());
        let prefix = resolve_remote_prefix(&prefix)?;

        let profile = env_or_ignored_for(invocation, "KACHE_S3_PROFILE", ignore_env)
            .ok()
            .or_else(|| file_remote.and_then(|r| r.profile.clone()))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if anonymous && profile.is_some() {
            anyhow::bail!(
                "[cache.remote] anonymous = true sends unsigned requests and cannot be combined \
                 with a profile; remove anonymous, or remove profile and KACHE_S3_PROFILE"
            );
        }

        let user_agent = env_or_ignored_for(invocation, "KACHE_S3_USER_AGENT", ignore_env)
            .ok()
            .or_else(|| file_remote.and_then(|r| r.user_agent.clone()))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        if let Some(pr) = &pull_request_bucket {
            anyhow::ensure!(
                pr != &bucket && valid_isolated_bucket(pr) && valid_isolated_bucket(&bucket),
                "pull_request_bucket requires two distinct, plain S3 bucket names"
            );
        }
        Ok(Some(RemoteConfig {
            restore_max_size: DEFAULT_RESTORE_MAX_SIZE,
            prefix,
            backend: RemoteBackendConfig::S3(S3RemoteConfig {
                pull_request_bucket,
                bucket,
                endpoint,
                region,
                profile,
                anonymous,
                user_agent,
            }),
        }))
    }

    /// Whether strict local-only mode is active (#221). Env wins over the
    /// file, mirroring the other toggles: `KACHE_LOCAL_ONLY=1`/`=true` (or any
    /// other value to force it *off*, overriding the file), else
    /// `[cache] local_only`, else off.
    /// Whether the pinned config asked kache to ignore `KACHE_*` env overrides
    /// for file-backed settings (`[cache] ignore_env = true`).
    ///
    /// Deliberately **file-only**: an env var must not be able to re-enable env
    /// overrides, or the lockdown a pinned config wants would be trivially
    /// undone by the same stray export it's meant to defend against. The intent
    /// is to let a project pin its config so a machine-global `KACHE_KEY_SALT`
    /// (or any other override) can't silently change behavior — see
    /// [`IGNORE_ENV_GATED_VARS`] for exactly what is and isn't covered.
    fn ignore_env_enabled(file_config: &Result<FileConfig>) -> bool {
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.ignore_env)
            .unwrap_or(false)
    }

    fn local_only_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_LOCAL_ONLY", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.local_only)
            .unwrap_or(false)
    }

    pub(crate) fn ci_readonly() -> Option<crate::policy::ForcedReadonly> {
        let invocation = InvocationEnv::capture();
        let file = Self::load_file_config_for(&invocation);
        Self::ci_readonly_for(&invocation, &file)
    }

    fn ci_readonly_for(
        invocation: &InvocationEnv,
        file: &Result<FileConfig>,
    ) -> Option<crate::policy::ForcedReadonly> {
        let file_events = file
            .as_ref()
            .ok()
            .and_then(|config| config.cache.as_ref())
            .and_then(|cache| cache.github_writes.as_deref());
        crate::policy::ci_readonly_with(|name| invocation.var(name).ok(), file_events)
    }

    fn remote_readonly_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_REMOTE_READONLY", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.remote_readonly)
            .unwrap_or(false)
    }

    /// Whether the opt-in too-new-input guard is active (kunobi-ninja/kache#324).
    /// Env wins over the file: `KACHE_MODIFIED_INPUT_GUARD=1`/`=true`, else
    /// `[cache] modified_input_guard`, else off.
    fn modified_input_guard_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_MODIFIED_INPUT_GUARD", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.modified_input_guard)
            .unwrap_or(false)
    }

    /// Whether input-set predictions are recorded. Env wins over the file:
    /// `KACHE_INPUT_PREDICTIONS=1`/`=true`, else `[cache] input_predictions`,
    /// else on.
    fn input_predictions_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_INPUT_PREDICTIONS", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.input_predictions)
            .unwrap_or(true)
    }

    /// Whether every `kache report` records its session. Env wins over the
    /// file: `KACHE_RECORD_SESSIONS=1`/`=true`, else `[cache] record_sessions`,
    /// else off.
    fn record_sessions_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_RECORD_SESSIONS", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.record_sessions)
            .unwrap_or(false)
    }

    /// Windows hardlink-restore opt-in: `KACHE_WINDOWS_HARDLINK=1`/`true`, else
    /// `[cache] windows_hardlink`, else off. See [`Config::windows_hardlink`].
    fn deferred_discovery_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_DEFERRED_DISCOVERY", ignore_env) {
            return !(v == "0" || v.eq_ignore_ascii_case("false"));
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.deferred_discovery)
            .unwrap_or(true)
    }

    fn daemon_publish_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_DAEMON_PUBLISH", ignore_env) {
            return !(v == "0" || v.eq_ignore_ascii_case("false"));
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.daemon_publish)
            .unwrap_or(true)
    }

    fn native_runtime_warmup_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        if let Ok(value) = env_or_ignored_for(
            invocation,
            "KACHE_NATIVE_RUNTIME_WARMUP",
            Self::ignore_env_enabled(file_config),
        ) {
            return !(value == "0" || value.eq_ignore_ascii_case("false"));
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|config| config.cache.as_ref())
            .and_then(|cache| cache.native_runtime_warmup)
            .unwrap_or(true)
    }

    fn daemon_execution_concurrency_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> Result<Option<usize>> {
        let configured =
            match env_or_ignored_for(
                invocation,
                "KACHE_DAEMON_EXECUTION_CONCURRENCY",
                Self::ignore_env_enabled(file_config),
            ) {
                Ok(value) => Some(value.parse::<usize>().context(
                    "KACHE_DAEMON_EXECUTION_CONCURRENCY must be a non-negative integer",
                )?),
                Err(_) => file_config
                    .as_ref()
                    .ok()
                    .and_then(|config| config.cache.as_ref())
                    .and_then(|cache| cache.daemon_execution_concurrency),
            };
        // Four RPC handlers per pipeline must fit Tokio's semaphore limit
        // (usize::MAX >> 3), including on 32-bit clients.
        anyhow::ensure!(
            configured.is_none_or(|value| value <= usize::MAX >> 5),
            "cache.daemon_execution_concurrency is too large"
        );
        Ok(configured.filter(|value| *value != 0))
    }

    fn trust_daemon_execution_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        if let Ok(value) = env_or_ignored_for(
            invocation,
            "KACHE_TRUST_DAEMON_EXECUTION",
            Self::ignore_env_enabled(file_config),
        ) {
            return value == "1" || value.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|config| config.cache.as_ref())
            .and_then(|cache| cache.trust_daemon_execution)
            .unwrap_or(false)
    }

    /// Shared read-only OUT_DIR: `KACHE_OUT_DIR_ALIAS` (env wins), else
    /// `[cache] out_dir_alias`, else on. See [`Config::out_dir_alias`].
    fn out_dir_alias_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        out_dir_alias_setting(
            env_or_ignored_for(invocation, "KACHE_OUT_DIR_ALIAS", ignore_env)
                .ok()
                .as_deref(),
            file_config
                .as_ref()
                .ok()
                .and_then(|c| c.cache.as_ref())
                .and_then(|c| c.out_dir_alias),
        )
    }

    fn deferred_durability_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_DEFERRED_DURABILITY", ignore_env) {
            return !(v == "0" || v.eq_ignore_ascii_case("false"));
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.deferred_durability)
            .unwrap_or(true)
    }

    /// `KACHE_INDEX_MODE` (env wins), else `[cache] index_mode`,
    /// else `auto`. See [`Config::index_mode`].
    fn index_mode_for(invocation: &InvocationEnv, file_config: &Result<FileConfig>) -> IndexMode {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, "KACHE_INDEX_MODE", ignore_env)
            .ok()
            .and_then(|value| parse_index_mode(&value, "KACHE_INDEX_MODE"))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.index_mode.as_deref())
                    .and_then(|value| parse_index_mode(value, "cache.index_mode"))
            })
            .unwrap_or_default()
    }

    fn shared_hardlink_restores_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_SHARED_HARDLINK_RESTORES", ignore_env)
        {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.shared_hardlink_restores)
            .unwrap_or(false)
    }

    fn windows_hardlink_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_WINDOWS_HARDLINK", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.windows_hardlink)
            .unwrap_or(false)
    }

    /// Opportunistic size-pressure GC (kunobi-ninja/kache#497): on by default so
    /// size pressure also runs for daemon-less, local-only builds.
    /// `KACHE_AUTO_GC=0`/`=false` (env wins), else `[cache] auto_gc`, else on.
    /// See [`Config::auto_gc`].
    fn auto_gc_enabled_for(invocation: &InvocationEnv, file_config: &Result<FileConfig>) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_AUTO_GC", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.auto_gc)
            .unwrap_or(true)
    }

    /// Daemon-side index compaction, on by default.
    /// `KACHE_INDEX_AUTO_COMPACT=0`/`=false` (env wins), else
    /// `[cache] index_auto_compact`, else on. See [`Config::index_auto_compact`].
    fn index_auto_compact_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_INDEX_AUTO_COMPACT", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.index_auto_compact)
            .unwrap_or(true)
    }

    /// Orphaned-target cleanup, on by default.
    /// `KACHE_AUTO_CLEAN_ORPHANED_TARGETS=0`/`=false` (env wins), else
    /// `[cache] auto_clean_orphaned_targets`, else on.
    fn auto_clean_orphaned_targets_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) =
            env_or_ignored_for(invocation, "KACHE_AUTO_CLEAN_ORPHANED_TARGETS", ignore_env)
        {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.auto_clean_orphaned_targets)
            .unwrap_or(true)
    }

    /// Target-file sharing, on by default.
    /// `KACHE_AUTO_SHARE_TARGET_FILES=0`/`=false` (env wins), else
    /// `[cache] auto_share_target_files`, else on.
    fn auto_share_target_files_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_AUTO_SHARE_TARGET_FILES", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.auto_share_target_files)
            .unwrap_or(true)
    }

    /// Target seeding, on by default. `KACHE_SEED_NEW_TARGETS=0`/`=false`
    /// (env wins), else `[cache] seed_new_targets`, else on.
    fn seed_new_targets_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_SEED_NEW_TARGETS", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.seed_new_targets)
            .unwrap_or(true)
    }

    /// Hermetic build-script runs, off by default.
    /// `KACHE_BUILD_SCRIPT_HERMETIC=1`/`=true` turns them on and any other
    /// value off (env wins), else `[cache] build_script_hermetic`, else off.
    fn build_script_hermetic_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_BUILD_SCRIPT_HERMETIC", ignore_env) {
            return v == "1" || v == "true";
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.build_script_hermetic)
            .unwrap_or(false)
    }

    /// Source-directory timestamp omission, on by default.
    /// `KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME=0`/`=false` (env wins),
    /// else `[cache] build_script_omit_cargo_source_dir_mtime`, else on.
    fn build_script_omit_cargo_source_dir_mtime_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(value) = env_or_ignored_for(
            invocation,
            "KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME",
            ignore_env,
        ) {
            return value != "0" && !value.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|config| config.cache.as_ref())
            .and_then(|cache| cache.build_script_omit_cargo_source_dir_mtime)
            .unwrap_or(true)
    }

    /// Content-only keys for checkout inputs, off by default.
    /// `KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME=1`/`=true` turns them on and
    /// any other value off (env wins), else `[cache]
    /// build_script_omit_checkout_mtime`, else off.
    fn build_script_omit_checkout_mtime_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(value) = env_or_ignored_for(
            invocation,
            "KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME",
            ignore_env,
        ) {
            return value == "1" || value == "true";
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|config| config.cache.as_ref())
            .and_then(|cache| cache.build_script_omit_checkout_mtime)
            .unwrap_or(false)
    }

    /// Largest build-script output to store, 5 GiB by default.
    /// `KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE` (env wins), else `[cache]
    /// build_script_out_dir_max_size`. A malformed or zero value falls
    /// through to the next source.
    fn build_script_out_dir_max_size_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(
            invocation,
            "KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE",
            ignore_env,
        )
        .ok()
        .and_then(|value| parse_positive_size(&value, "KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE"))
        .or_else(|| {
            file_config
                .as_ref()
                .ok()
                .and_then(|config| config.cache.as_ref())
                .and_then(|cache| cache.build_script_out_dir_max_size.as_deref())
                .and_then(|value| {
                    parse_positive_size(value, "[cache] build_script_out_dir_max_size")
                })
        })
        .unwrap_or(DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE)
    }

    /// Largest incremental state one seed import copies, 1 GiB by default.
    /// `KACHE_INCREMENTAL_SEED_MAX_SIZE` (env wins), else `[cache]
    /// incremental_seed_max_size`. A malformed or zero value falls through to
    /// the next source.
    fn incremental_seed_max_size_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, "KACHE_INCREMENTAL_SEED_MAX_SIZE", ignore_env)
            .ok()
            .and_then(|value| parse_positive_size(&value, "KACHE_INCREMENTAL_SEED_MAX_SIZE"))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|config| config.cache.as_ref())
                    .and_then(|cache| cache.incremental_seed_max_size.as_deref())
                    .and_then(|value| {
                        parse_positive_size(value, "[cache] incremental_seed_max_size")
                    })
            })
            .unwrap_or(DEFAULT_INCREMENTAL_SEED_MAX_SIZE)
    }

    /// Bytes the seed store may hold, 8 GiB by default.
    /// `KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE` (env wins), else `[cache]
    /// incremental_seed_store_max_size`. A malformed or zero value falls
    /// through to the next source.
    fn incremental_seed_store_max_size_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        const ENV: &str = "KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE";
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, ENV, ignore_env)
            .ok()
            .and_then(|value| parse_positive_size(&value, ENV))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|config| config.cache.as_ref())
                    .and_then(|cache| cache.incremental_seed_store_max_size.as_deref())
                    .and_then(|value| {
                        parse_positive_size(value, "[cache] incremental_seed_store_max_size")
                    })
            })
            .unwrap_or(DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE)
    }

    /// Sessions the seed store may hold, `128` by default.
    /// `KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS` (env wins), else `[cache]
    /// incremental_seed_store_max_seeds`. A malformed or zero value falls
    /// through to the next source.
    fn incremental_seed_store_max_seeds_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u32 {
        const ENV: &str = "KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS";
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, ENV, ignore_env)
            .ok()
            .and_then(|value| positive_count(value.parse().unwrap_or(0), ENV))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|config| config.cache.as_ref())
                    .and_then(|cache| cache.incremental_seed_store_max_seeds)
                    .and_then(|count| {
                        positive_count(count, "[cache] incremental_seed_store_max_seeds")
                    })
            })
            .unwrap_or(DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS)
    }

    /// Unused-unit cleanup age in days, `30` by default.
    /// `KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS` (env wins), else `[cache]
    /// auto_clean_unused_units_days`.
    fn auto_clean_unused_units_days_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, "KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS", ignore_env)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.auto_clean_unused_units_days)
            })
            .unwrap_or(DEFAULT_UNUSED_UNITS_DAYS)
    }

    /// Builds kept per executable, `0` (off) by default.
    /// `KACHE_AUTO_CLEAN_SUPERSEDED_EXECUTABLES` (env wins), else `[cache]
    /// auto_clean_superseded_executables`.
    fn auto_clean_superseded_executables_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(
            invocation,
            "KACHE_AUTO_CLEAN_SUPERSEDED_EXECUTABLES",
            ignore_env,
        )
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| {
            file_config
                .as_ref()
                .ok()
                .and_then(|c| c.cache.as_ref())
                .and_then(|c| c.auto_clean_superseded_executables)
        })
        .unwrap_or(0)
    }

    /// Outdated-unit cleanup, on by default.
    /// `KACHE_AUTO_CLEAN_OUTDATED_UNITS=0`/`=false` (env wins), else `[cache]
    /// auto_clean_outdated_units`, else on.
    fn auto_clean_outdated_units_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_AUTO_CLEAN_OUTDATED_UNITS", ignore_env)
        {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.auto_clean_outdated_units)
            .unwrap_or(true)
    }

    /// Memory-pressure admission, on by default.
    /// `KACHE_SCHEDULER_MEMORY_PRESSURE=0`/`=false` (env wins), else
    /// `[cache] scheduler_memory_pressure`, else on.
    fn scheduler_memory_pressure_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_SCHEDULER_MEMORY_PRESSURE", ignore_env)
        {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.scheduler_memory_pressure)
            .unwrap_or(true)
    }

    /// Experimental test admission under memory pressure, off by default.
    /// `KACHE_SCHEDULER_TEST_MEMORY_PRESSURE=1`/`=true` (env wins), else
    /// `[cache] scheduler_test_memory_pressure`, else unstable mode.
    fn scheduler_test_memory_pressure_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
        unstable: bool,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(
            invocation,
            "KACHE_SCHEDULER_TEST_MEMORY_PRESSURE",
            ignore_env,
        ) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.scheduler_test_memory_pressure)
            .unwrap_or(unstable)
    }

    /// Idle-target cleanup age in days, `0` (off) by default.
    /// `KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS` (env wins), else `[cache]
    /// auto_clean_idle_targets_days`.
    fn auto_clean_idle_targets_days_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, "KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS", ignore_env)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.auto_clean_idle_targets_days)
            })
            .unwrap_or(0)
    }

    /// Free-space threshold for store and target recovery, `0` (off) by
    /// default. `KACHE_AUTO_RECOVER_MIN_FREE_BYTES` (env wins), else
    /// `[cache] auto_recover_min_free_bytes`.
    fn auto_recover_min_free_bytes_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, "KACHE_AUTO_RECOVER_MIN_FREE_BYTES", ignore_env)
            .ok()
            .and_then(|s| parse_size_checked(&s, "KACHE_AUTO_RECOVER_MIN_FREE_BYTES"))
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.auto_recover_min_free_bytes)
            })
            .unwrap_or_else(|| {
                default_recovery_floor(crate::policy::running_in_ci_with(|name| {
                    invocation.var(name).ok()
                }))
            })
    }

    /// Target removal under the free-space floor, off by default.
    /// `KACHE_AUTO_RECOVER_TARGETS=1`/`=true` (env wins), else `[cache]
    /// auto_recover_targets`, else off.
    fn auto_recover_targets_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_AUTO_RECOVER_TARGETS", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.auto_recover_targets)
            .unwrap_or(false)
    }

    /// Preserve externally retained entries by default. The opt-in restores
    /// the older namespace-first policy for installations that require the
    /// registered store size to fall below `max_size` even when no filesystem
    /// blocks would be reclaimed.
    fn gc_evict_shared_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_GC_EVICT_SHARED", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.gc_evict_shared)
            .unwrap_or(false)
    }

    /// Whether held bytes count toward `max_size`: env wins, then
    /// `[cache] count_held_in_max_size`, else left out.
    fn held_bytes_budget_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> kache_core::store_config::HeldBytesBudget {
        let ignore_env = Self::ignore_env_enabled(file_config);
        let counted =
            match env_or_ignored_for(invocation, "KACHE_COUNT_HELD_IN_MAX_SIZE", ignore_env) {
                Ok(v) => v == "1" || v.eq_ignore_ascii_case("true"),
                Err(_) => file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.count_held_in_max_size)
                    .unwrap_or(false),
            };
        kache_core::store_config::HeldBytesBudget::from_count_held_in_max_size(counted)
    }

    /// Storage-layout advisories (kunobi-ninja/kache#551): on by default so
    /// users who *can* fix their layout hear about the dedup they're missing.
    /// `KACHE_STORAGE_LAYOUT_ADVICE=0`/`=false` (env wins), else
    /// `[cache] storage_layout_advice`, else on.
    /// See [`Config::storage_layout_advice`].
    fn storage_layout_advice_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_STORAGE_LAYOUT_ADVICE", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.storage_layout_advice)
            .unwrap_or(true)
    }

    /// Opt-in miss diagnostics (kunobi-ninja/kache#131). Env wins over the
    /// file: `KACHE_EXPLAIN_MISS=1`/`=true`, else `[cache] explain_miss`,
    /// else off. See [`Config::explain_miss`].
    fn explain_miss_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_EXPLAIN_MISS", ignore_env) {
            return v == "1" || v.eq_ignore_ascii_case("true");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.explain_miss)
            .unwrap_or(false)
    }

    /// Machine-wide miss-path scheduler: on by default.
    /// `KACHE_SCHEDULER=0`/`=false` (env wins), else `[cache] scheduler`, else on.
    fn scheduler_enabled_for(invocation: &InvocationEnv, file_config: &Result<FileConfig>) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_SCHEDULER", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.scheduler)
            .unwrap_or(true)
    }

    /// Seconds before a scheduler wait gives up: `KACHE_SCHEDULER_WAIT_TIMEOUT_SECS`
    /// (env wins), else `[cache] scheduler_wait_timeout_secs`, else 1800. `0` is
    /// valid (no limit); an invalid value is ignored with a warning.
    fn scheduler_wait_timeout_secs_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> u64 {
        let ignore_env = Self::ignore_env_enabled(file_config);
        env_or_ignored_for(invocation, "KACHE_SCHEDULER_WAIT_TIMEOUT_SECS", ignore_env)
            .ok()
            .and_then(|value| {
                let parsed = value
                    .parse()
                    .ok()
                    .and_then(checked_scheduler_wait_timeout_secs);
                if parsed.is_none() {
                    tracing::warn!(
                        "ignoring invalid KACHE_SCHEDULER_WAIT_TIMEOUT_SECS; expected whole seconds, 0 for no limit, at most 4294967295"
                    );
                }
                parsed
            })
            .or_else(|| {
                let value = file_config
                    .as_ref()
                    .ok()?
                    .cache
                    .as_ref()?
                    .scheduler_wait_timeout_secs?;
                let parsed = checked_scheduler_wait_timeout_secs(value);
                if parsed.is_none() {
                    tracing::warn!(
                        "ignoring invalid cache.scheduler_wait_timeout_secs; expected whole seconds, 0 for no limit, at most 4294967295"
                    );
                }
                parsed
            })
            .unwrap_or(DEFAULT_SCHEDULER_WAIT_TIMEOUT_SECS)
    }

    /// Scheduler recovery admission: on by default.
    /// `KACHE_SCHEDULER_RECOVERY=0`/`=false` (env wins), else
    /// `[cache] scheduler_recovery`, else on.
    fn scheduler_recovery_enabled_for(
        invocation: &InvocationEnv,
        file_config: &Result<FileConfig>,
    ) -> bool {
        let ignore_env = Self::ignore_env_enabled(file_config);
        if let Ok(v) = env_or_ignored_for(invocation, "KACHE_SCHEDULER_RECOVERY", ignore_env) {
            return v != "0" && !v.eq_ignore_ascii_case("false");
        }
        file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.scheduler_recovery)
            .unwrap_or(true)
    }

    /// The scheduler wait limit as a duration; `None` means no limit.
    pub fn scheduler_wait_limit(&self) -> Option<std::time::Duration> {
        (self.scheduler_wait_timeout_secs != 0)
            .then(|| std::time::Duration::from_secs(self.scheduler_wait_timeout_secs))
    }

    pub fn load_planner_config() -> Option<PlannerConfig> {
        Self::load_planner_config_for(&InvocationEnv::capture())
    }

    pub fn load_planner_config_for(invocation: &InvocationEnv) -> Option<PlannerConfig> {
        let path = resolve_config_path_for(invocation).ok()?;
        let file_config = Self::load_file_config_with_provenance_for(invocation, path).0;
        let ignore_env = Self::ignore_env_enabled(&file_config);

        // Strict local-only mode (#221) suppresses the planner entirely —
        // symmetric with `remote` being forced to `None` in `load`.
        if Self::local_only_enabled_for(invocation, &file_config) {
            return None;
        }

        let endpoint = env_or_ignored_for(invocation, "KACHE_PLANNER_ENDPOINT", ignore_env)
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.planner.as_ref())
                    .and_then(|c| c.endpoint.clone())
            })
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())?;

        let timeout_ms = env_or_ignored_for(invocation, "KACHE_PLANNER_TIMEOUT_MS", ignore_env)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.planner.as_ref())
                    .and_then(|c| c.timeout_ms)
            })
            .unwrap_or(DEFAULT_PLANNER_TIMEOUT_MS);

        let token = env_or_ignored_for(invocation, "KACHE_PLANNER_TOKEN", ignore_env)
            .ok()
            .or_else(|| {
                file_config
                    .as_ref()
                    .ok()
                    .and_then(|c| c.cache.as_ref())
                    .and_then(|c| c.planner.as_ref())
                    .and_then(|c| c.token.clone())
            })
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        Some(PlannerConfig {
            endpoint,
            timeout_ms,
            token,
        })
    }

    pub fn store_dir(&self) -> PathBuf {
        self.cache_dir.join("store")
    }

    /// Shard store dir serving `path`, if its volume is mapped in
    /// `[cache.volumes]`. Longest normalized-prefix match, so `/mnt` and
    /// `/mnt/biglake` can coexist with the tighter root winning. `None`
    /// means the main store (plus the cross-volume advisory on a real
    /// cross-mount build). Relative `path`s are joined onto the process cwd
    /// before matching; Unix keys only match absolute roots.
    pub fn volume_store_for(&self, path: &Path) -> Option<&Path> {
        Self::match_volume_store(&self.volume_stores, &absolutize_volume_path(path))
    }

    pub fn volume_store_for_invocation(&self, path: &Path, env: &InvocationEnv) -> Option<&Path> {
        Self::match_volume_store(&self.volume_stores, &env.resolve(path)?)
    }

    /// Config whose `cache_dir` is the shard for `path`. Runtime dir, socket,
    /// and remote settings stay on the main config so daemons and markers
    /// do not move with the shard.
    pub fn routed_for_path(&self, path: &Path) -> Config {
        self.routed_for_path_for(path, &InvocationEnv::capture())
    }

    pub fn routed_for_path_for(&self, path: &Path, invocation: &InvocationEnv) -> Config {
        let mut routed = self.clone();
        if let Some(path) = invocation.resolve(path)
            && let Some(store) = Self::match_volume_store(&self.volume_stores, &path)
        {
            routed.cache_dir = store.to_owned();
        }
        routed
    }

    /// Config GC uses to sweep `shard`: the shard as `cache_dir`, and its
    /// own budget. An explicit max size applies as it is; otherwise the
    /// budget is the disk share of the filesystem that holds the shard,
    /// which `filesystem_bytes` measures. Runtime dir, socket, and remote
    /// stay on the main config, as in [`Self::routed_for_path`].
    pub fn for_volume_store(
        &self,
        shard: &VolumeStore,
        filesystem_bytes: impl FnOnce(&Path) -> Option<u64>,
    ) -> Config {
        let mut swept = self.clone();
        swept.cache_dir = shard.store.clone();
        swept.max_size = shard.max_size.unwrap_or_else(|| {
            disk_share_budget_with(filesystem_bytes(&shard.store), self.max_share)
        });
        swept
    }

    /// Config GC uses for the store at `cache_dir`: the shard's own when
    /// `cache_dir` is a `[cache.volumes]` shard, the main config otherwise.
    pub fn for_store_dir(
        &self,
        cache_dir: &Path,
        filesystem_bytes: impl FnOnce(&Path) -> Option<u64>,
    ) -> Config {
        match self
            .volume_stores
            .iter()
            .find(|shard| shard.store == cache_dir)
        {
            Some(shard) => self.for_volume_store(shard, filesystem_bytes),
            None => self.clone(),
        }
    }

    /// Append `sep` unless already there. Pure and platform-neutral so the
    /// Linux mutation lane covers the Windows trailing-separator rule too.
    fn ensure_trailing_sep(mut text: String, sep: char) -> String {
        if !text.ends_with(sep) {
            text.push(sep);
        }
        text
    }

    /// Normalize a `[cache.volumes]` key to a canonical root with a trailing
    /// separator, so `D:`, `d:/`, and `D:\` name one volume (case-insensitive
    /// on Windows, case-sensitive elsewhere). `None` for empty or, on Unix,
    /// non-absolute roots: those can never match a real path.
    fn normalize_volume_root(root: &str) -> Option<String> {
        let root = root.trim();
        if root.is_empty() {
            return None;
        }
        #[cfg(windows)]
        {
            Some(Self::ensure_trailing_sep(
                root.replace('/', "\\").to_uppercase(),
                '\\',
            ))
        }
        #[cfg(not(windows))]
        {
            if !root.starts_with('/') {
                return None;
            }
            let trimmed = root.trim_end_matches('/');
            if trimmed.is_empty() {
                Some("/".to_string())
            } else {
                Some(Self::ensure_trailing_sep(trimmed.to_string(), '/'))
            }
        }
    }

    /// Longest normalized-prefix match of `path` against the shards. The
    /// trailing separator in every normalized root keeps `/mnt/big` from
    /// matching `/mnt/biglake`.
    fn match_volume_store<'a>(shards: &'a [VolumeStore], path: &Path) -> Option<&'a Path> {
        let candidate = Self::normalize_volume_root(&path.to_string_lossy())?;
        shards
            .iter()
            .filter(|shard| candidate.starts_with(&shard.volume))
            .max_by_key(|shard| shard.volume.len())
            .map(|shard| shard.store.as_path())
    }

    /// Parse `[cache.volumes]` into normalized shards. Invalid entries are
    /// skipped with a warning, never fatal: a typo must cost hits on one
    /// volume, not break every build (same policy as an unusable remote).
    fn load_volume_stores(
        file_config: &Result<FileConfig>,
        explicit_max_size: Option<u64>,
    ) -> Vec<VolumeStore> {
        let Some(map) = file_config
            .as_ref()
            .ok()
            .and_then(|c| c.cache.as_ref())
            .and_then(|c| c.volumes.as_ref())
        else {
            return Vec::new();
        };
        let mut shards: Vec<VolumeStore> = map
            .iter()
            .filter_map(|(volume, store)| {
                let volume = Self::normalize_volume_root(volume)?;
                if store.trim().is_empty() {
                    tracing::warn!(
                        "[cache.volumes] entry for {volume} has an empty store dir; ignoring"
                    );
                    return None;
                }
                Some(VolumeStore {
                    volume,
                    store: PathBuf::from(store),
                    max_size: explicit_max_size,
                })
            })
            .collect();
        // Deterministic order (HashMap iteration is random): by volume, then
        // store, so a duplicated volume always keeps the same shard and the
        // warning below names a stable loser.
        shards.sort_by(|a, b| (&a.volume, &a.store).cmp(&(&b.volume, &b.store)));
        let mut deduped: Vec<VolumeStore> = Vec::with_capacity(shards.len());
        for shard in shards {
            match deduped.last() {
                Some(last) if last.volume == shard.volume => {
                    tracing::warn!(
                        "[cache.volumes] volume {} is mapped twice; keeping {}",
                        shard.volume,
                        last.store.display()
                    );
                }
                _ => deduped.push(shard),
            }
        }
        deduped
    }

    /// Queued uploads. A pull request job queues under its own name, so a
    /// trusted job's daemon sharing the store never replays them into the
    /// base prefix.
    pub fn upload_spool_dir(&self) -> PathBuf {
        match self.pull_request_scope() {
            Some(scope) => self.cache_dir.join(format!("upload-queue-{scope}")),
            None => self.cache_dir.join("upload-queue"),
        }
    }

    /// A short name for this job's pull request prefix, when it has one.
    ///
    /// A daemon keeps the remote and policy it started with. A pull request
    /// job that reached a trusted job's daemon would publish into the base
    /// prefix, and a trusted job that reached a pull request daemon would read
    /// that pull request's objects. Naming the socket and the upload queue
    /// after the prefix keeps the two apart even when they share a runtime
    /// directory and a store.
    fn pull_request_scope(&self) -> Option<String> {
        self.pull_request_prefix.as_ref().map(|prefix| {
            let mut scope = blake3::Hasher::new();
            if let Some(RemoteConfig {
                backend: RemoteBackendConfig::S3(s3),
                ..
            }) = &self.remote
                && let Some(bucket) = &s3.pull_request_bucket
            {
                for segment in [
                    "s3-pr-bucket",
                    s3.endpoint.as_deref().unwrap_or(""),
                    &s3.region,
                    &s3.bucket,
                    bucket,
                ] {
                    scope.update(segment.as_bytes());
                    scope.update(&[0]);
                }
            }
            scope.update(prefix.as_bytes());
            let hash = scope.finalize().to_hex();
            format!("pr-{}", &hash[..8])
        })
    }

    pub fn index_db_path(&self) -> PathBuf {
        self.cache_dir.join("index.db")
    }

    pub fn event_log_path(&self) -> PathBuf {
        self.runtime_dir.join("events.jsonl")
    }

    pub fn transfer_log_path(&self) -> PathBuf {
        self.runtime_dir.join("transfers.jsonl")
    }

    /// Per-session prefetch summaries appended by the daemon on session
    /// finalization (kunobi-ninja/kache#583 P0.5).
    pub fn summary_log_path(&self) -> PathBuf {
        self.runtime_dir.join("summaries.jsonl")
    }

    /// Compatibility path for clients that probe IPC, then build locally if the
    /// daemon is unavailable. A child of the POSIX null device cannot be bound.
    pub fn socket_path(&self) -> PathBuf {
        self.available_socket_path()
            .unwrap_or_else(|_| PathBuf::from("/dev/null/d.sock"))
    }

    /// Daemon startup and service identification require a usable endpoint.
    pub fn available_socket_path(&self) -> Result<PathBuf> {
        let scope = self.pull_request_scope();
        if let Some(socket) = self
            .socket_path_override
            .as_ref()
            .and_then(|path| resolve_socket_path_override(Some(path.as_os_str().to_owned())))
        {
            return Ok(scoped_socket_path(socket, scope.as_deref()));
        }
        match &self.shared_store_socket {
            Ok(Some(socket)) => Ok(scoped_socket_path(socket.clone(), scope.as_deref())),
            Ok(None) => Ok(default_daemon_socket(
                &self.cache_dir,
                &self.runtime_dir,
                scope.as_deref(),
            )),
            Err(reason) => anyhow::bail!(
                "cannot select a private daemon endpoint for {}: {reason}; set KACHE_RUNTIME_DIR or KACHE_SOCKET_PATH to a private location",
                self.cache_dir.display()
            ),
        }
    }

    /// Return true when `source_path` matches one of `[cache].exclude`'s glob
    /// patterns from the active config file.
    pub fn source_excluded(source_path: &Path, roots: &[PathBuf]) -> bool {
        ProjectRules::from_file_config(&Self::load_file_config())
            .source_excluded(source_path, roots)
    }

    /// First matching user bypass rule for this invocation, or `None`.
    ///
    /// Fail-closed by construction (kunobi-ninja/kache#222): a rule can only
    /// decline caching, so a misconfiguration costs hit rate and can never
    /// produce a wrong artifact. Evaluated before key computation, next to the
    /// existing `exclude` check, and the returned string becomes the
    /// passthrough reason so `kache report` names the rule that fired.
    ///
    /// `crate_name` is matched exactly; `argv` entries match as substrings of
    /// any single argument; `env` entries are `NAME=VALUE` for an exact value
    /// or a bare `NAME` for presence alone.
    pub fn user_bypass_reason(crate_name: &str, argv: &[String]) -> Option<String> {
        ProjectRules::from_file_config(&Self::load_file_config())
            .user_bypass_reason(crate_name, argv)
    }

    /// Pure core of [`Self::user_bypass_reason`], with the rule lists and env
    /// lookup injected so the matching semantics are testable without touching
    /// process-global env or the config file.
    fn user_bypass_reason_with(
        crate_name: &str,
        argv: &[String],
        crates: &[String],
        argv_rules: &[String],
        env_rules: &[String],
        lookup_env: impl Fn(&str) -> Option<String>,
    ) -> Option<String> {
        // Empty rules are ignored at every layer. The loader already trims and
        // drops them, but an empty argv rule substring-matches EVERY argument,
        // so one blank line in a config would silently disable the whole
        // cache. Belt and braces: refuse them here too.
        if let Some(rule) = crates
            .iter()
            .find(|rule| !rule.is_empty() && *rule == crate_name)
        {
            return Some(format!("bypass rule: crate {rule}"));
        }
        if let Some(rule) = argv_rules
            .iter()
            .filter(|rule| !rule.is_empty())
            .find(|rule| argv.iter().any(|arg| arg.contains(rule.as_str())))
        {
            return Some(format!("bypass rule: argv contains {rule}"));
        }
        for rule in env_rules.iter().filter(|rule| !rule.is_empty()) {
            // `NAME=VALUE` demands that exact value; bare `NAME` matches on
            // presence, whatever the value.
            let fired = match rule.split_once('=') {
                Some((name, want)) => lookup_env(name).is_some_and(|got| got == want),
                None => lookup_env(rule).is_some(),
            };
            if fired {
                return Some(format!("bypass rule: env {rule}"));
            }
        }
        None
    }
}

/// The per-project rule lists a wrapper checks before keying anything: glob
/// patterns for sources that are never cached, and the user bypass rules
/// (kunobi-ninja/kache#222) by crate name, argv substring and environment.
/// All fail closed: a rule only ever declines caching.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ProjectRules {
    pub exclude: Vec<String>,
    pub bypass_crates: Vec<String>,
    pub bypass_argv: Vec<String>,
    pub bypass_env: Vec<String>,
}

impl ProjectRules {
    /// Take the four lists from a parsed config file, trimmed, with empties
    /// dropped: an empty argv rule substring-matches EVERY argument, so one
    /// blank line in a config would silently disable the whole cache.
    fn from_file_config(file_config: &Result<FileConfig>) -> Self {
        let cache = file_config.as_ref().ok().and_then(|c| c.cache.as_ref());
        let list = |pick: fn(&CacheFileConfig) -> Option<&Vec<String>>| -> Vec<String> {
            cache
                .and_then(pick)
                .map(|rules| {
                    rules
                        .iter()
                        .map(|p| p.trim().to_string())
                        .filter(|p| !p.is_empty())
                        .collect()
                })
                .unwrap_or_default()
        };
        Self {
            exclude: list(|c| c.exclude.as_ref()),
            bypass_crates: list(|c| c.bypass_crates.as_ref()),
            bypass_argv: list(|c| c.bypass_argv.as_ref()),
            bypass_env: list(|c| c.bypass_env.as_ref()),
        }
    }

    /// Return true when `source_path` matches one of the `exclude` globs.
    pub fn source_excluded(&self, source_path: &Path, roots: &[PathBuf]) -> bool {
        self.source_excluded_for(source_path, roots, &InvocationEnv::capture())
    }

    pub fn source_excluded_for(
        &self,
        source_path: &Path,
        roots: &[PathBuf],
        invocation: &InvocationEnv,
    ) -> bool {
        if self.exclude.is_empty() {
            return false;
        }
        let candidates = source_candidates_for(source_path, roots, invocation);
        self.exclude.iter().any(|pattern| {
            let (expanded, _) = expand_exclude_pattern_collecting_for(pattern, invocation);
            exclude_expanded_pattern_matches(&expanded, &candidates)
        })
    }

    pub fn user_bypass_reason_for(
        &self,
        crate_name: &str,
        argv: &[String],
        invocation: &InvocationEnv,
    ) -> Option<String> {
        Config::user_bypass_reason_with(
            crate_name,
            argv,
            &self.bypass_crates,
            &self.bypass_argv,
            &self.bypass_env,
            |name| invocation.var(name).ok(),
        )
    }

    /// First matching user bypass rule for this invocation, or `None`. See
    /// [`Config::user_bypass_reason`].
    pub fn user_bypass_reason(&self, crate_name: &str, argv: &[String]) -> Option<String> {
        self.user_bypass_reason_for(crate_name, argv, &InvocationEnv::capture())
    }
}

#[cfg(test)]
fn source_excluded_by_patterns(patterns: &[String], source_path: &Path, roots: &[PathBuf]) -> bool {
    if patterns.is_empty() {
        return false;
    }

    let candidates = source_candidates(source_path, roots);
    patterns
        .iter()
        .any(|pattern| exclude_pattern_matches(pattern, &candidates))
}

/// Whether user-facing executables (`bin` crates, `--test` harnesses) are
/// cached when nothing is configured. Platform-dependent, because the reason
/// this was ever off is platform-specific.
///
/// Measured on a 330-crate warm rebuild: caching executables took a `-j1` warm
/// build from 42.3 s to 35.1 s (**17%**), and collapsed the passthrough
/// population from 55 units to 18. The single final binary was 5.7 s on the
/// critical path of every warm build — more than all cache-key computation on
/// that path combined. Restored executables are byte-identical copies
/// (`LinkStrategy::Copy`, so a post-build `strip`/codesign cannot corrupt a
/// store blob) and are re-signed on restore where the platform needs it.
///
/// The cost is debuggability, and only where debug info lives *outside* the
/// binary:
///
/// - **Linux**: DWARF is embedded in the binary itself under the default
///   `-Cdebuginfo` settings, so a restored executable is self-contained and
///   debugs exactly like a freshly linked one. On by default.
/// - **macOS**: a `-g` Mach-O carries `N_OSO` records pointing at per-build
///   `.o` files, gone at any other restore location — but since
///   kunobi-ninja/kache#319 shipped, the store path bakes a self-contained
///   `.dSYM` via `dsymutil` while those `.o`s still exist and caches it with
///   the entry; restore materializes it next to the binary, where `lldb`
///   prefers it over the stale debug map. Source-level debugging of restored
///   executables works, so on by default.
/// - **Windows**: off by default. When enabled, the Rust adapter checks PE
///   outputs against their named PDBs and refuses debug records it cannot
///   restore with the executable.
///
/// A split-debuginfo configuration (`-Csplit-debuginfo=unpacked`) moves Linux
/// into the same external-reference shape, but the sidecars are themselves
/// cached artifacts (`ArtifactKind::DebugSidecar`) and this already applies to
/// rlibs, which have always been cached — executables are not special there.
///
/// Override either way with `KACHE_CACHE_EXECUTABLES` or
/// `[cache] cache_executables`.
pub fn default_cache_executables() -> bool {
    cfg!(target_os = "linux") || cfg!(target_os = "macos")
}

/// Where probe memos live for this process's effective configuration.
pub fn probe_memo_dir() -> PathBuf {
    let invocation = InvocationEnv::capture();
    probe_memo_dir_for(&invocation).unwrap_or_else(|_| {
        let domain = invocation.var("KACHE_TRUST_DOMAIN").ok();
        isolate_cache_dir_for_trust_domain(default_cache_dir_for(&invocation), domain.as_deref())
            .join("probes")
    })
}

/// Probe memos follow the configured writable store, including its trust domain.
pub fn probe_memo_dir_for(invocation: &InvocationEnv) -> Result<PathBuf> {
    invocation
        .derived_path(Path::new(""), "probe-memo-dir", || {
            let file_config = Config::load_file_config_for(invocation);
            let ignore_env = Config::ignore_env_enabled(&file_config);
            let cache_dir =
                Config::configured_cache_dir_for(invocation, &file_config, ignore_env).ok()?;
            let domain = invocation.var("KACHE_TRUST_DOMAIN").ok();
            Some(isolate_cache_dir_for_trust_domain(cache_dir, domain.as_deref()).join("probes"))
        })
        .context("resolving the configured probe memo directory")
}

pub fn default_cache_dir() -> PathBuf {
    dirs::cache_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("kache")
}

pub fn default_cache_dir_for(invocation: &InvocationEnv) -> PathBuf {
    invocation
        .cache_dir()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("kache")
}

fn resolve_invocation_path(invocation: &InvocationEnv, path: &Path) -> Result<PathBuf> {
    invocation.resolve(path).with_context(|| {
        format!(
            "cannot resolve relative config path {} without the invocation working directory",
            path.display()
        )
    })
}

const PROJECT_CONFIG_NAME: &str = ".kache.toml";

/// Keys a project's `.kache.toml` never takes from the user config it
/// inherits, and why. They match [`HOST_EXCLUDED_KEYS`]: whether the
/// environment is read for a project is that project's choice.
const USER_LAYER_EXCLUDED_KEYS: &[(&[&str], &str)] = &[
    (&["inherit"], INHERIT_IS_PROJECT_ONLY),
    (&["workspace"], "only a project's .kache.toml may set it"),
    (
        &["cache", "ignore_env"],
        "a project that inherits must set it itself",
    ),
];

/// Why `inherit` has no effect outside a discovered project file.
const INHERIT_IS_PROJECT_ONLY: &str = "it only applies in a project's .kache.toml";

/// Machine-wide config, read underneath whichever single file
/// [`resolve_config_path`] picks. It lets a host owner set a key for every
/// build on the machine, including CI jobs whose `KACHE_CONFIG` points at a
/// file the job writes itself. Windows reads
/// `%ProgramData%\kache\config.toml` instead.
pub const HOST_CONFIG_PATH: &str = "/etc/kache/config.toml";

/// The host file under `%ProgramData%` on Windows. [`HOST_CONFIG_PATH`]
/// has no drive there, so it names a file on whichever drive the working
/// directory is on.
#[cfg(any(test, windows))]
const WINDOWS_HOST_CONFIG_FILE: &str = r"kache\config.toml";

/// Tables a higher layer replaces whole instead of merging key by key. A
/// remote or a planner is one coherent description: laying a project's
/// `type = "s3"` over a host's `path = "/mnt/kache"` would name a remote
/// neither file configured. A volume set is one too: a project that lists
/// its volumes means exactly those.
const HOST_ATOMIC_TABLES: &[&[&str]] = &[
    &["cache", "remote"],
    &["cache", "planner"],
    &["cache", "volumes"],
];

/// Keys the host layer never contributes, and why. Workspace declarations
/// describe one Cargo workspace and are only read from its own `.kache.toml`.
/// A host `ignore_env` would turn off the environment for every build on the
/// machine, and the environment wins over both files.
const HOST_EXCLUDED_KEYS: &[(&[&str], &str)] = &[
    (&["inherit"], INHERIT_IS_PROJECT_ONLY),
    (&["workspace"], "only a project's .kache.toml may set it"),
    (
        &["cache", "ignore_env"],
        "environment variables always win over the host file",
    ),
];

/// Where to read the host layer from, or `None` when there is none to read.
///
/// `KACHE_HOST_CONFIG` names another file, and an empty value turns the layer
/// off, for debugging a machine. Unit tests never read the real `/etc`: they
/// have no host layer unless a test points its own thread at a file with
/// [`set_host_config_for_test`].
pub fn host_config_path() -> Option<PathBuf> {
    host_config_path_for(&InvocationEnv::capture())
}

pub fn host_config_path_for(invocation: &InvocationEnv) -> Option<PathBuf> {
    // A test that points its own thread at a host file wins over the
    // environment: the repository's cargo `[env]` sets KACHE_HOST_CONFIG to
    // empty for every test process.
    #[cfg(any(test, feature = "test-support"))]
    if let Some(path) = HOST_CONFIG_FOR_TEST.with(|path| path.borrow().clone()) {
        return Some(path);
    }
    match invocation.var("KACHE_HOST_CONFIG") {
        Ok(value) if value.is_empty() => None,
        Ok(value) => Some(shellexpand_for(invocation, &value)),
        #[cfg(test)]
        Err(_) => None,
        #[cfg(not(test))]
        Err(_) => default_host_config_path_for(invocation),
    }
}

/// The host file read when `KACHE_HOST_CONFIG` is unset: [`HOST_CONFIG_PATH`],
/// or on Windows `%ProgramData%\kache\config.toml`.
pub fn default_host_config_path() -> Option<PathBuf> {
    default_host_config_path_for(&InvocationEnv::capture())
}

fn default_host_config_path_for(invocation: &InvocationEnv) -> Option<PathBuf> {
    #[cfg(windows)]
    {
        windows_default_host_config_path(invocation)
    }
    #[cfg(not(windows))]
    {
        let _ = invocation;
        Some(PathBuf::from(HOST_CONFIG_PATH))
    }
}

/// The Windows host file read when `KACHE_HOST_CONFIG` is unset. See
/// [`windows_host_config_location`].
#[cfg(windows)]
fn windows_default_host_config_path(invocation: &InvocationEnv) -> Option<PathBuf> {
    let program_data = program_data_host_config_path(invocation);
    let chosen = windows_host_config_location(
        program_data.clone(),
        invocation.resolve(Path::new(HOST_CONFIG_PATH)),
    )?;
    if let Some(replacement) = program_data.filter(|replacement| *replacement != chosen) {
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            tracing::warn!(
                "host config read from {}; move it to {} (the legacy path stops being read once that file exists)",
                chosen.display(),
                replacement.display(),
            );
        });
    }
    Some(chosen)
}

/// `%ProgramData%\kache\config.toml`, or `None` when `ProgramData` is unset
/// or not absolute.
#[cfg(any(test, windows))]
fn program_data_host_config_path(invocation: &InvocationEnv) -> Option<PathBuf> {
    invocation
        .var_os("ProgramData")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .map(|path| path.join(WINDOWS_HOST_CONFIG_FILE))
}

/// Which Windows host file to read: `program_data`, the `%ProgramData%`
/// file, unless only `legacy` exists. Earlier releases read
/// [`HOST_CONFIG_PATH`] on Windows too, which names a file on the working
/// directory's drive, and the docs named that path for every platform. A
/// host owner who put the file there keeps it working, with a warning,
/// until the `%ProgramData%` file exists. A `%ProgramData%` file whose
/// existence cannot be checked, say behind an admin-only ACL, counts as
/// present, so its read error is reported instead of the legacy file being
/// read in its place.
#[cfg(any(test, windows))]
fn windows_host_config_location(
    program_data: Option<PathBuf>,
    legacy: Option<PathBuf>,
) -> Option<PathBuf> {
    match (program_data, legacy) {
        (Some(current), Some(legacy))
            if !current.try_exists().unwrap_or(true) && legacy.is_file() =>
        {
            Some(legacy)
        }
        (program_data, legacy) => program_data.or(legacy),
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Per-thread host path for unit tests. A thread-local, unlike
    /// `KACHE_HOST_CONFIG`, cannot leak into tests running on other threads.
    static HOST_CONFIG_FOR_TEST: std::cell::RefCell<Option<PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

/// Restores the calling thread's previous test host path when dropped.
#[cfg(any(test, feature = "test-support"))]
pub struct HostConfigForTest(Option<PathBuf>);

#[cfg(any(test, feature = "test-support"))]
impl Drop for HostConfigForTest {
    fn drop(&mut self) {
        let previous = self.0.take();
        HOST_CONFIG_FOR_TEST.with(|path| *path.borrow_mut() = previous);
    }
}

/// Point this thread's host layer at `path` until the guard drops.
#[cfg(any(test, feature = "test-support"))]
pub fn set_host_config_for_test(path: &std::path::Path) -> HostConfigForTest {
    HostConfigForTest(HOST_CONFIG_FOR_TEST.with(|current| current.replace(Some(path.into()))))
}

/// A file laid under the chosen one (the host file, or the user config a
/// project's `.kache.toml` inherits) as read at one moment, shared by the
/// merge and the provenance fingerprint so both see the same bytes.
#[derive(Debug, Clone)]
struct HostConfigSnapshot {
    path: PathBuf,
    state: ConfigFileState,
    bytes: Vec<u8>,
}

/// Read the host file. `None` when the layer is off or the file is absent,
/// so a machine without one resolves exactly as it did before the layer
/// existed.
fn read_host_config_snapshot() -> Option<HostConfigSnapshot> {
    read_host_config_snapshot_for(&InvocationEnv::capture())
}

fn read_host_config_snapshot_for(invocation: &InvocationEnv) -> Option<HostConfigSnapshot> {
    read_host_config_snapshot_at(resolve_host_config_path_for(invocation)?)
}

/// The host file for `invocation` as an absolute path, or `None` when the
/// layer is off. The watcher saves this path because it
/// can depend on the working directory: on Windows the default
/// [`HOST_CONFIG_PATH`] has no drive, so it names a file on the working
/// directory's drive, and `KACHE_HOST_CONFIG` may be relative.
fn resolve_host_config_path_for(invocation: &InvocationEnv) -> Option<PathBuf> {
    invocation.resolve(&host_config_path_for(invocation)?)
}

fn read_host_config_snapshot_at(path: PathBuf) -> Option<HostConfigSnapshot> {
    match std::fs::read(&path) {
        Ok(bytes) => Some(HostConfigSnapshot {
            path,
            state: ConfigFileState::Present,
            bytes,
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => Some(HostConfigSnapshot {
            path,
            state: ConfigFileState::Unreadable,
            bytes: Vec::new(),
        }),
    }
}

/// The user config the chosen file inherits, given that file's `bytes`, or
/// `None` when it does not inherit or the user config does not exist.
/// `user_path` comes from [`user_layer_path_for`].
fn read_user_layer_snapshot(
    user_path: Option<PathBuf>,
    bytes: &[u8],
) -> Option<HostConfigSnapshot> {
    let user_path = user_path?;
    if !sets_inherit(bytes) {
        return None;
    }
    read_host_config_snapshot_at(user_path)
}

/// The absolute path of the user config `chosen` may inherit, or `None` when
/// `chosen` is not a discovered project file. The watcher saves this path, as
/// it does the host file's, because `XDG_CONFIG_HOME` may be relative.
fn user_layer_path_for(invocation: &InvocationEnv, chosen: &Path) -> Option<PathBuf> {
    if !is_discovered_project_config(invocation, chosen) {
        return None;
    }
    invocation.resolve(&config_file_path_for(invocation))
}

/// Whether a config file's content sets `inherit = true`.
fn sets_inherit(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|content| toml::from_str::<toml::Table>(content).ok())
        .and_then(|table| table.get("inherit").and_then(toml::Value::as_bool))
        == Some(true)
}

/// Whether `path` is a `.kache.toml` found by walking up from the working
/// directory, as opposed to a file `KACHE_CONFIG` names.
fn is_discovered_project_config(invocation: &InvocationEnv, path: &Path) -> bool {
    invocation.var("KACHE_CONFIG").is_err()
        && path
            .file_name()
            .is_some_and(|name| name == PROJECT_CONFIG_NAME)
}

/// Parse the host file into a table ready to merge.
fn parse_host_config(host: &HostConfigSnapshot) -> Result<toml::Table> {
    parse_config_layer(host, "host config", HOST_EXCLUDED_KEYS)
}

/// Parse a layer file into a table ready to merge, without the `excluded`
/// keys. It is checked against the config schema on its own, so a typo is
/// reported against the layer's file instead of surfacing later as an error
/// in the chosen one.
fn parse_config_layer(
    layer: &HostConfigSnapshot,
    kind: &str,
    excluded: &[(&[&str], &str)],
) -> Result<toml::Table> {
    if matches!(layer.state, ConfigFileState::Unreadable) {
        anyhow::bail!("cannot read {}", layer.path.display());
    }
    let content =
        std::str::from_utf8(&layer.bytes).with_context(|| format!("reading {kind} as UTF-8"))?;
    let mut table: toml::Table =
        toml::from_str(content).with_context(|| format!("parsing {kind}"))?;
    for (key, reason) in excluded {
        if remove_config_key(&mut table, key) {
            tracing::warn!(
                "{kind} {}: ignoring {}: {reason}",
                layer.path.display(),
                key.join(".")
            );
        }
    }
    toml::Value::Table(table.clone())
        .try_into::<FileConfig>()
        .with_context(|| format!("{kind} does not match the kache config schema"))?;
    Ok(table)
}

/// Remove the key at `path`, a table or a value. `true` when it was there.
fn remove_config_key(table: &mut toml::Table, path: &[&str]) -> bool {
    match path {
        [] => false,
        [key] => table.remove(*key).is_some(),
        [first, rest @ ..] => match table.get_mut(*first) {
            Some(toml::Value::Table(inner)) => remove_config_key(inner, rest),
            _ => false,
        },
    }
}

/// The variables that describe an S3 remote on their own, without a file.
const REMOTE_ENV_VARS: &[&str] = &[
    "KACHE_S3_BUCKET",
    "KACHE_S3_ENDPOINT",
    "KACHE_S3_REGION",
    "KACHE_S3_PREFIX",
    "KACHE_S3_PROFILE",
    "KACHE_S3_USER_AGENT",
];

/// The variables that describe a planner on their own, without a file.
const PLANNER_ENV_VARS: &[&str] = &[
    "KACHE_PLANNER_ENDPOINT",
    "KACHE_PLANNER_TIMEOUT_MS",
    "KACHE_PLANNER_TOKEN",
];

/// `[cache]` tables whose host copy gives way to the environment, with the
/// variables that describe each. Without this, a host `type = "filesystem"`
/// picks the backend before `KACHE_S3_BUCKET` is read, and a job that sets
/// only `KACHE_PLANNER_ENDPOINT` gets the host planner's token sent to an
/// endpoint the job chose.
const HOST_TABLES_YIELDING_TO_ENV: &[(&str, &[&str])] =
    &[("remote", REMOTE_ENV_VARS), ("planner", PLANNER_ENV_VARS)];

/// Drop each host table in [`HOST_TABLES_YIELDING_TO_ENV`] that the
/// environment describes and the chosen file does not declare, so no host
/// key for it applies.
fn yield_host_tables_to_env_for(
    invocation: &InvocationEnv,
    host: &mut toml::Table,
    chosen: Option<&toml::Table>,
) {
    let chosen_cache = chosen
        .and_then(|table| table.get("cache"))
        .and_then(toml::Value::as_table);
    // A chosen `ignore_env` means kache does not read these variables.
    if chosen_cache
        .and_then(|cache| cache.get("ignore_env"))
        .and_then(toml::Value::as_bool)
        == Some(true)
    {
        return;
    }
    for (table, vars) in HOST_TABLES_YIELDING_TO_ENV {
        // A chosen table replaces the host one whole anyway.
        if chosen_cache.is_some_and(|cache| cache.contains_key(*table)) {
            continue;
        }
        let Some(var) = vars.iter().find(|name| invocation.var_os(name).is_some()) else {
            continue;
        };
        if remove_config_key(host, &["cache", table]) {
            tracing::debug!("{var} is set, so the host config's [cache.{table}] does not apply");
        }
    }
}

/// The host layer to merge under the chosen file, or `None`. A host file that
/// cannot be read or parsed is warned about and skipped: one bad machine-wide
/// file must not change how every build on the host resolves its settings.
fn host_config_layer(host: Option<&HostConfigSnapshot>) -> Option<toml::Table> {
    let host = host?;
    match parse_host_config(host) {
        Ok(table) => Some(table),
        Err(error) => {
            tracing::warn!("ignoring host config {}: {error:#}", host.path.display());
            None
        }
    }
}

/// The user config to merge under a project that inherits it, or `None`.
/// Like the host file, one that cannot be read or parsed is warned about and
/// skipped, so it cannot change how the project resolves the keys it sets.
fn user_config_layer(user: Option<&HostConfigSnapshot>) -> Option<toml::Table> {
    let user = user?;
    match parse_config_layer(user, "user config", USER_LAYER_EXCLUDED_KEYS) {
        Ok(table) => Some(table),
        Err(error) => {
            tracing::warn!(
                "ignoring user config {} under the project config: {error:#}",
                user.path.display()
            );
            None
        }
    }
}

fn is_host_atomic_table(path: &[String]) -> bool {
    HOST_ATOMIC_TABLES.iter().any(|table| {
        table.len() == path.len() && table.iter().zip(path).all(|(want, key)| *want == key)
    })
}

/// Lay `over` onto `base` key by key: a key `over` sets replaces that key in
/// `base`, and keys it does not set keep `base`'s value. Nested tables merge
/// recursively, except those in [`HOST_ATOMIC_TABLES`], which `over` replaces
/// whole. Arrays and scalars are always replaced, never concatenated.
fn merge_config_tables(base: &mut toml::Table, over: toml::Table) {
    merge_config_tables_at(base, over, &mut Vec::new());
}

fn merge_config_tables_at(base: &mut toml::Table, over: toml::Table, path: &mut Vec<String>) {
    for (key, value) in over {
        path.push(key.clone());
        let recurse = !is_host_atomic_table(path)
            && matches!(value, toml::Value::Table(_))
            && matches!(base.get(&key), Some(toml::Value::Table(_)));
        if recurse {
            if let (Some(toml::Value::Table(existing)), toml::Value::Table(incoming)) =
                (base.get_mut(&key), value)
            {
                merge_config_tables_at(existing, incoming, path);
            }
        } else {
            base.insert(key, value);
        }
        path.pop();
    }
}

/// Spellings serde accepts for the same key. An edit updates the spelling the
/// file already uses, so the file never ends up with both.
const FILE_CONFIG_KEY_ALIASES: [(&str, &str); 1] = [("user_agent", "user-agent")];

fn existing_key_spelling<'a>(table: &dyn toml_edit::TableLike, key: &'a str) -> &'a str {
    FILE_CONFIG_KEY_ALIASES
        .iter()
        .find_map(|&(canonical, alias)| {
            (key == canonical && !table.contains_key(canonical) && table.contains_key(alias))
                .then_some(alias)
        })
        .unwrap_or(key)
}

/// Apply the difference between two serialized configs to a parsed document.
fn apply_table_changes(
    table: &mut dyn toml_edit::TableLike,
    before: &toml::Table,
    after: &toml::Table,
) -> Result<()> {
    for key in before.keys().filter(|key| !after.contains_key(*key)) {
        let key = existing_key_spelling(table, key);
        table.remove(key);
    }
    for (key, new) in after {
        let old = before.get(key);
        if old == Some(new) {
            continue;
        }
        let key = existing_key_spelling(table, key);
        if let toml::Value::Table(new_table) = new {
            let empty = toml::Table::new();
            let old_table = old.and_then(toml::Value::as_table).unwrap_or(&empty);
            if let Some(existing) = table
                .get_mut(key)
                .and_then(toml_edit::Item::as_table_like_mut)
            {
                apply_table_changes(existing, old_table, new_table)?;
            } else {
                let mut created = toml_edit::Table::new();
                created.set_implicit(true);
                apply_table_changes(&mut created, &empty, new_table)?;
                if !created.is_empty() {
                    table.insert(key, toml_edit::Item::Table(created));
                }
            }
            continue;
        }
        let mut value: toml_edit::Value = new
            .to_string()
            .parse()
            .with_context(|| format!("encoding config value for {key}"))?;
        // Replace in place: inserting would drop the comments kept on the key.
        match table.get_mut(key) {
            Some(item) => {
                if let Some(previous) = item.as_value() {
                    *value.decor_mut() = previous.decor().clone();
                }
                *item = toml_edit::Item::Value(value);
            }
            None => {
                table.insert(key, toml_edit::Item::Value(value));
            }
        }
    }
    Ok(())
}

/// One line for a TOML error: its position and message, without the source
/// snippet of the multi-line form.
pub fn describe_toml_error(error: &toml::de::Error) -> String {
    let full = error.to_string();
    let position = full.lines().next().unwrap_or_default().trim();
    let message = error
        .message()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("; ");
    if position.is_empty() || position == message {
        message
    } else {
        format!("{position}: {message}")
    }
}

/// The chosen config file and why kache cannot use it, when it exists but
/// does not read or parse. Commands then run on defaults, so callers say so.
pub fn unusable_config_file() -> Option<(PathBuf, String)> {
    let path = normalize_config_path(resolve_config_path());
    let error = Config::load_file_config_with_provenance(path.clone())
        .0
        .err()?;
    let reason = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<toml::de::Error>())
        .map(describe_toml_error)
        .unwrap_or_else(|| format!("{error:#}"));
    Some((path, reason))
}

fn queue_checkout_config(invocation: &InvocationEnv, path: &Path) -> bool {
    // A queue checkout contains the proposed changes. Its auto-discovered
    // project file cannot grant that candidate permission to upload.
    invocation.var("GITHUB_EVENT_NAME").as_deref() == Ok("merge_group")
        && crate::policy::env_truthy(invocation.var("GITHUB_ACTIONS").ok())
        && is_discovered_project_config(invocation, path)
}

/// Parse the chosen file's content, laid over the user config it inherits and
/// the host layer when there are any. With neither this is exactly the
/// single-file parse.
fn parse_layered_file_config_for(
    invocation: &InvocationEnv,
    path: &Path,
    content: &str,
    host: Option<toml::Table>,
    user: Option<toml::Table>,
) -> Result<FileConfig> {
    let queue_project = queue_checkout_config(invocation, path);
    if host.is_none() && user.is_none() && !queue_project {
        let mut file: FileConfig = toml::from_str(content).context("parsing kache config file")?;
        drop_misplaced_inherit(invocation, path, &mut file);
        return Ok(file);
    }
    let mut merged = host.unwrap_or_default();
    let mut chosen: toml::Table = toml::from_str(content).context("parsing kache config file")?;
    if queue_project {
        remove_config_key(&mut chosen, &["cache", "github_writes"]);
    }
    // A project file and the user config it inherits stand where one chosen
    // file does: together they win over the host file, and the environment
    // wins over both.
    if let Some(mut user) = user {
        apply_user_limits(&mut chosen, &mut user);
        merge_config_tables(&mut user, chosen);
        chosen = user;
    }
    yield_host_tables_to_env_for(invocation, &mut merged, Some(&chosen));
    merge_config_tables(&mut merged, chosen);
    let mut file: FileConfig = toml::Value::Table(merged)
        .try_into()
        .context("parsing kache config file")?;
    drop_misplaced_inherit(invocation, path, &mut file);
    Ok(file)
}

/// Keep a project from loosening the user's limits on a remote or planner it
/// inherits. The project can tighten them, and a remote it declares itself
/// follows its own keys. A project key that loses is removed, so the merge
/// and `kache doctor` both see the user's value.
fn apply_user_limits(project: &mut toml::Table, user: &mut toml::Table) {
    let inherits =
        |table: &str| cache_key_of(user, table).is_some() && cache_key_of(project, table).is_none();
    let inherits_remote = inherits("remote");
    let inherits_planner = inherits("planner");
    let loosens = |key: &str| {
        cache_key_of(user, key).and_then(toml::Value::as_bool) == Some(true)
            && cache_key_of(project, key).and_then(toml::Value::as_bool) == Some(false)
    };
    let loosens_local_only = loosens("local_only");
    let loosens_readonly = loosens("remote_readonly");

    if inherits_remote {
        for (key, loosened) in [
            ("local_only", loosens_local_only),
            ("remote_readonly", loosens_readonly),
        ] {
            if loosened {
                remove_config_key(project, &["cache", key]);
                tracing::warn!(
                    "project config: ignoring cache.{key} = false: the user config sets it for the remote this project inherits"
                );
            }
        }
        limit_github_writes(project, user);
    } else if loosens_local_only && inherits_planner {
        // The project may use its own remote, but not the user's planner.
        remove_config_key(user, &["cache", "planner"]);
        tracing::warn!(
            "project config: not inheriting cache.planner: the user config sets local_only"
        );
    }
}

/// Drop the events a project's `github_writes` adds to the user's list. A
/// name kache does not know stays, because it turns every exception off.
fn limit_github_writes(project: &mut toml::Table, user: &toml::Table) {
    let Some(allowed) = cache_key_of(user, "github_writes").and_then(toml::Value::as_array) else {
        return;
    };
    let known = |event: &toml::Value| {
        event
            .as_str()
            .is_some_and(crate::policy::is_github_write_event)
    };
    if !allowed.iter().all(known) {
        remove_config_key(project, &["cache", "github_writes"]);
        return;
    }
    if let Some(events) = project
        .get_mut("cache")
        .and_then(|cache| cache.get_mut("github_writes"))
        .and_then(toml::Value::as_array_mut)
    {
        events.retain(|event| allowed.contains(event) || !known(event));
    }
}

/// The value of `[cache] key` in a config table.
fn cache_key_of<'a>(table: &'a toml::Table, key: &str) -> Option<&'a toml::Value> {
    table.get("cache")?.get(key)
}

/// Clear `inherit` and warn when the chosen file is not a discovered project
/// file, where the key has no effect.
fn drop_misplaced_inherit(invocation: &InvocationEnv, path: &Path, file: &mut FileConfig) {
    if is_discovered_project_config(invocation, path) {
        return;
    }
    if file.inherit.take().is_some() {
        tracing::warn!(
            "config {}: ignoring inherit: {INHERIT_IS_PROJECT_ONLY}",
            path.display()
        );
    }
}

/// What the host layer, or the user config a project inherits, contributes,
/// as `kache doctor` reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostConfigStatus {
    /// `KACHE_HOST_CONFIG` is set but empty: there is no host layer.
    Disabled,
    /// The host file does not exist.
    Absent { path: PathBuf },
    /// The host file exists but cannot be read or parsed, so it is ignored.
    Invalid { path: PathBuf, error: String },
    /// The host file is merged; `keys` says where each of its keys resolves.
    Present {
        path: PathBuf,
        keys: Vec<HostConfigKey>,
    },
}

/// One key the host file sets, and which layer's value is in effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostConfigKey {
    /// Dotted key, such as `cache.input_predictions`. A table replaced whole
    /// (see [`HOST_ATOMIC_TABLES`]) appears once, as `cache.remote`.
    pub key: String,
    pub source: HostKeySource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostKeySource {
    /// The host value is in effect.
    Host,
    /// A config file above the host layer sets the same key: the chosen
    /// file, or the user config that file inherits.
    ChosenFile(PathBuf),
    /// A `KACHE_*` variable overrides it.
    Env(&'static str),
}

/// Resolve what the host layer contributes and what overrides each of its
/// keys: the environment first, then the chosen file, then the user config
/// a project file inherits.
pub fn host_config_status() -> HostConfigStatus {
    let Some(path) = host_config_path() else {
        return HostConfigStatus::Disabled;
    };
    let Some(host) = read_host_config_snapshot() else {
        return HostConfigStatus::Absent { path };
    };
    let table = match parse_host_config(&host) {
        Ok(table) => table,
        Err(error) => {
            return HostConfigStatus::Invalid {
                path: host.path,
                error: format!("{error:#}"),
            };
        }
    };
    let invocation = InvocationEnv::capture();
    let chosen_path = normalize_config_path(resolve_config_path());
    let chosen_bytes = std::fs::read(&chosen_path).unwrap_or_default();
    let mut chosen = chosen_config_table(&invocation, &chosen_path, &chosen_bytes);
    let user = read_user_layer_snapshot(
        user_layer_path_for(&invocation, &chosen_path),
        &chosen_bytes,
    );
    let mut user_table = user_config_layer(user.as_ref());
    if let Some(table) = &mut user_table {
        apply_user_limits(&mut chosen, table);
    }
    let mut above = vec![(Some(&chosen), chosen_path.as_path())];
    if let (Some(user), Some(table)) = (&user, &user_table) {
        above.push((Some(table), user.path.as_path()));
    }
    let ignore_env = Config::ignore_env_enabled(&Config::load_file_config());
    let mut keys = Vec::new();
    collect_host_keys(&table, &above, &mut Vec::new(), ignore_env, &mut keys);
    HostConfigStatus::Present {
        path: host.path,
        keys,
    }
}

/// Resolve what the chosen project file inherits from the user config and what
/// overrides each of those keys. `None` when the project does not inherit.
/// [`HostKeySource::Host`] marks a key whose user value is in effect.
pub fn inherited_config_status(invocation: &InvocationEnv) -> Option<HostConfigStatus> {
    let chosen_path = resolve_config_path_for(invocation).ok()?;
    let user_path = user_layer_path_for(invocation, &chosen_path)?;
    let chosen_bytes = std::fs::read(&chosen_path).ok()?;
    if !sets_inherit(&chosen_bytes) {
        return None;
    }
    let Some(user) = read_host_config_snapshot_at(user_path.clone()) else {
        return Some(HostConfigStatus::Absent { path: user_path });
    };
    let mut table = match parse_config_layer(&user, "user config", USER_LAYER_EXCLUDED_KEYS) {
        Ok(table) => table,
        Err(error) => {
            return Some(HostConfigStatus::Invalid {
                path: user.path,
                error: format!("{error:#}"),
            });
        }
    };
    let mut chosen = chosen_config_table(invocation, &chosen_path, &chosen_bytes);
    apply_user_limits(&mut chosen, &mut table);
    let ignore_env = Config::ignore_env_enabled(&Config::load_file_config_for(invocation));
    let mut keys = Vec::new();
    collect_host_keys(
        &table,
        &[(Some(&chosen), chosen_path.as_path())],
        &mut Vec::new(),
        ignore_env,
        &mut keys,
    );
    Some(HostConfigStatus::Present {
        path: user.path,
        keys,
    })
}

/// The chosen file's keys as the merge reads them, empty when the file does
/// not parse.
fn chosen_config_table(invocation: &InvocationEnv, path: &Path, bytes: &[u8]) -> toml::Table {
    let mut table: toml::Table = std::str::from_utf8(bytes)
        .ok()
        .and_then(|content| toml::from_str(content).ok())
        .unwrap_or_default();
    if queue_checkout_config(invocation, path) {
        remove_config_key(&mut table, &["cache", "github_writes"]);
    }
    table
}

/// Record where each key of `host` resolves. `above` holds the tables of
/// the files laid over the host layer at this depth, highest first, each
/// with its file's path.
fn collect_host_keys(
    host: &toml::Table,
    above: &[(Option<&toml::Table>, &std::path::Path)],
    path: &mut Vec<String>,
    ignore_env: bool,
    out: &mut Vec<HostConfigKey>,
) {
    for (key, value) in host {
        path.push(key.clone());
        let above_values: Vec<_> = above
            .iter()
            .map(|(table, file)| (table.and_then(|table| table.get(key)), *file))
            .collect();
        match value {
            toml::Value::Table(inner) if !is_host_atomic_table(path) => {
                let above_inner: Vec<_> = above_values
                    .iter()
                    .map(|(value, file)| (value.and_then(toml::Value::as_table), *file))
                    .collect();
                collect_host_keys(inner, &above_inner, path, ignore_env, out);
            }
            _ => {
                let overriding_file = above_values
                    .iter()
                    .find_map(|(value, file)| value.map(|_| *file));
                let source = if let Some(var) = env_override_for(path, ignore_env) {
                    HostKeySource::Env(var)
                } else if let Some(file) = overriding_file {
                    HostKeySource::ChosenFile(file.to_path_buf())
                } else {
                    HostKeySource::Host
                };
                out.push(HostConfigKey {
                    key: path.join("."),
                    source,
                });
            }
        }
        path.pop();
    }
}

/// The set `KACHE_*` variable that overrides the key at `path`, looked up in
/// [`ENV_FILE_KEYS`]. A table replaced whole, such as `cache.remote`, is
/// overridden by the variable of any key inside it.
fn env_override_for(path: &[String], ignore_env: bool) -> Option<&'static str> {
    let key = path.join(".");
    if ignore_env && key != "cache.github_writes" {
        return None;
    }
    let inside = format!("{key}.");
    let whole_table = is_host_atomic_table(path);
    ENV_FILE_KEYS
        .iter()
        .find(|(var, file_key)| {
            (*file_key == key || (whole_table && file_key.starts_with(&inside)))
                && std::env::var_os(var).is_some()
        })
        .map(|(var, _)| *var)
}

/// Exact config-file snapshot used by one [`Config::load_with_provenance`].
/// The fingerprint includes the normalized absolute path, presence state, and
/// bytes, plus the host file's when one exists and the user config's when a
/// project file inherits it. It is stable across processes running the same
/// kache build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigFileProvenance {
    pub path: PathBuf,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Copy)]
enum ConfigFileState {
    Absent = 0,
    Present = 1,
    Unreadable = 2,
}

impl ConfigFileProvenance {
    fn from_snapshot(
        path: PathBuf,
        state: ConfigFileState,
        bytes: &[u8],
        host: Option<&HostConfigSnapshot>,
        user: Option<&HostConfigSnapshot>,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"kache.config-file-provenance.v1\0");
        hasher.update(path.as_os_str().as_encoded_bytes());
        hasher.update(&[0, state as u8]);
        hasher.update(&(bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
        // Each layer is folded in only when its file exists, so a machine
        // without one fingerprints exactly as before, and editing a layer
        // restarts a daemon the same way editing the chosen file does.
        for (tag, layer) in [(&b"\0host\0"[..], host), (&b"\0user\0"[..], user)] {
            if let Some(layer) = layer {
                hasher.update(tag);
                hasher.update(layer.path.as_os_str().as_encoded_bytes());
                hasher.update(&[0, layer.state as u8]);
                hasher.update(&(layer.bytes.len() as u64).to_le_bytes());
                hasher.update(&layer.bytes);
            }
        }
        Self {
            path,
            fingerprint: hasher.finalize().to_hex().to_string(),
        }
    }

    /// Capture current state for manually constructed configs and tests.
    #[cfg(any(test, feature = "test-support"))]
    pub fn current() -> Self {
        config_file_provenance_at(normalize_config_path(resolve_config_path()))
    }
}

fn normalize_config_path(path: PathBuf) -> PathBuf {
    let current_dir = std::env::current_dir().ok();
    normalize_config_path_from(path, current_dir.as_deref())
}

fn normalize_config_path_from(path: PathBuf, current_dir: Option<&std::path::Path>) -> PathBuf {
    // Make the configured path absolute without canonicalizing it. In
    // particular, POSIX `..` components must remain: collapsing them before
    // the OS resolves an earlier symlink can change which file the path names.
    // Keeping the configured identity also lets the watcher detect an atomic
    // symlink retarget.
    let rooted = if path.is_absolute() {
        path
    } else if let Some(current_dir) = current_dir {
        current_dir.join(path)
    } else {
        path
    };
    std::path::absolute(&rooted).unwrap_or(rooted)
}

pub fn config_file_provenance_at(path: PathBuf) -> ConfigFileProvenance {
    let invocation = InvocationEnv::capture();
    let host_path = resolve_host_config_path_for(&invocation);
    let user_path = user_layer_path_for(&invocation, &path);
    config_file_provenance_with_layers(path, host_path, user_path)
}

fn config_file_provenance_with_layers(
    path: PathBuf,
    host_path: Option<PathBuf>,
    user_path: Option<PathBuf>,
) -> ConfigFileProvenance {
    let host = host_path.and_then(read_host_config_snapshot_at);
    let host = host.as_ref();
    match std::fs::read(&path) {
        Ok(bytes) => {
            let user = read_user_layer_snapshot(user_path, &bytes);
            ConfigFileProvenance::from_snapshot(
                path,
                ConfigFileState::Present,
                &bytes,
                host,
                user.as_ref(),
            )
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            ConfigFileProvenance::from_snapshot(path, ConfigFileState::Absent, &[], host, None)
        }
        Err(_) => {
            ConfigFileProvenance::from_snapshot(path, ConfigFileState::Unreadable, &[], host, None)
        }
    }
}

/// Watch the files selected by the loading invocation, even if the daemon
/// later changes directory. Keep the path even when the host file is absent.
/// Each poll reads `inherit` again, so adding or removing it is a change.
pub fn config_file_watcher_for(
    provenance: &ConfigFileProvenance,
    invocation: &InvocationEnv,
) -> impl Fn() -> bool + Send + 'static + use<> {
    let host_path = resolve_host_config_path_for(invocation);
    let user_path = user_layer_path_for(invocation, &provenance.path);
    let baseline = provenance.clone();
    move || {
        config_file_provenance_with_layers(
            baseline.path.clone(),
            host_path.clone(),
            user_path.clone(),
        )
        .fingerprint
            != baseline.fingerprint
    }
}

pub fn config_file_has_changed(provenance: &ConfigFileProvenance) -> bool {
    config_file_provenance_at(provenance.path.clone()).fingerprint != provenance.fingerprint
}

/// Resolve the config file path to actually load from.
/// Priority: `KACHE_CONFIG` env var > nearest `.kache.toml` > XDG user config.
pub fn resolve_config_path() -> PathBuf {
    resolve_config_path_from(
        std::env::var("KACHE_CONFIG").ok().map(|s| shellexpand(&s)),
        std::env::current_dir().ok(),
    )
}

pub fn resolve_config_path_for(invocation: &InvocationEnv) -> Result<PathBuf> {
    let path = invocation
        .var("KACHE_CONFIG")
        .ok()
        .map(|path| shellexpand_for(invocation, &path))
        .or_else(|| nearest_project_config_path(invocation.cwd()))
        .unwrap_or_else(|| config_file_path_for(invocation));
    let absolute = resolve_invocation_path(invocation, &path)?;
    // Absolute inputs do not need the process cwd. Preserve symlinks and `..`
    // while matching the existing provenance identity for `.` components.
    // Windows absolute() collapses parent components, which would hide an
    // ambiguous workspace-rule root before extra_inputs can reject it.
    #[cfg(windows)]
    if absolute
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        return Ok(absolute);
    }
    Ok(std::path::absolute(&absolute).unwrap_or(absolute))
}

fn config_file_path_for(invocation: &InvocationEnv) -> PathBuf {
    let base = invocation
        .var("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            invocation
                .home_dir()
                .unwrap_or(Path::new("/tmp"))
                .join(".config")
        });
    base.join("kache/config.toml")
}

/// A fingerprint of the *active config file* — its resolved path plus content,
/// or a stable sentinel when the file is absent. The daemon records this at
/// startup and self-restarts when it changes, so editing e.g. `local_max_size`
/// takes effect on the next build without a manual `kache daemon stop`.
///
/// Only the file is fingerprinted, not env overrides: a running process's
/// environment is fixed for its lifetime, so the file is the only thing that
/// can change under a live daemon. Resolved the same way the daemon loads its
/// config, so it always tracks the exact file in effect.
#[cfg(any(test, feature = "test-support"))]
pub fn config_file_fingerprint() -> String {
    ConfigFileProvenance::current().fingerprint
}

/// The user's own config file: `KACHE_CONFIG`, else the user config. Never a
/// project's `.kache.toml`, for settings that belong to the machine.
pub fn user_config_path() -> PathBuf {
    resolve_config_path_from(
        std::env::var("KACHE_CONFIG").ok().map(|s| shellexpand(&s)),
        None,
    )
}

fn resolve_config_path_from(
    kache_config: Option<PathBuf>,
    current_dir: Option<PathBuf>,
) -> PathBuf {
    if let Some(p) = kache_config {
        return p;
    }

    if let Some(path) = nearest_project_config_path(current_dir.as_deref()) {
        return path;
    }

    config_file_path()
}

fn nearest_project_config_path(current_dir: Option<&std::path::Path>) -> Option<PathBuf> {
    let current_dir = current_dir?;
    for dir in current_dir.ancestors() {
        let candidate = dir.join(PROJECT_CONFIG_NAME);
        if candidate.exists() {
            if project_config_trusted(&candidate, current_dir) {
                return Some(candidate);
            }
            static WARNED: std::sync::Once = std::sync::Once::new();
            WARNED.call_once(|| {
                tracing::warn!(
                    "ignoring {}: another account owns it, anyone can write it, \
                     or it is not a file; point KACHE_CONFIG at it to use it anyway",
                    candidate.display()
                );
            });
        }
    }
    None
}

/// Whether a `.kache.toml` found by walking up from `start` may configure
/// this build. Walking up can leave the project, into a directory such as
/// `/tmp` where another account could have put a file that redirects the
/// store or the remote. A file is trusted when it belongs to this user, to
/// root, or to whoever owns the directory the build runs in (whose code the
/// build compiles anyway), and not everyone can write it. A symbolic link
/// must belong to one of them too, so another account cannot point it at a
/// trusted file while it is checked and elsewhere when it is read.
fn project_config_trusted(path: &Path, start: &Path) -> bool {
    #[cfg(not(unix))]
    {
        // Windows has no owner ids to compare.
        let _ = (path, start);
        true
    }
    #[cfg(unix)]
    project_config_trusted_unix(path, start)
}

#[cfg(unix)]
fn project_config_trusted_unix(path: &Path, start: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let (Ok(link), Ok(file)) = (std::fs::symlink_metadata(path), std::fs::metadata(path)) else {
        return false;
    };
    // SAFETY: geteuid has no preconditions and cannot fail.
    let euid = unsafe { libc::geteuid() };
    let start_owner = std::fs::metadata(start).ok().map(|meta| meta.uid());
    let trusted_owner = |owner| project_config_owner_trusted(owner, euid, start_owner);
    file.is_file()
        && file.mode() & 0o002 == 0
        && trusted_owner(file.uid())
        && trusted_owner(link.uid())
}

/// The overflow id stands for every account a user namespace does not map,
/// so owning the build directory as it proves nothing.
#[cfg(unix)]
const OVERFLOW_UID: u32 = 65534;

#[cfg(unix)]
fn project_config_owner_trusted(owner: u32, euid: u32, start_owner: Option<u32>) -> bool {
    owner == euid || owner == 0 || (owner != OVERFLOW_UID && Some(owner) == start_owner)
}

pub fn config_file_path() -> PathBuf {
    // Use XDG convention (~/.config) on all platforms instead of macOS's ~/Library/Application Support
    let config_base = std::env::var("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("/tmp"))
                .join(".config")
        });
    config_base.join("kache").join("config.toml")
}

/// The default endpoint used both by callers and by login-service discovery.
pub fn default_daemon_socket(cache: &Path, runtime: &Path, scope: Option<&str>) -> PathBuf {
    let socket = scoped_socket_path(runtime.join("daemon.sock"), scope);
    #[cfg(unix)]
    if runtime == cache {
        use std::os::unix::fs::PermissionsExt;
        // Keep both the data and control endpoints within the legacy path budget.
        let ipc = scoped_socket_path(runtime.join("ipc/d.sock"), scope);
        // Older daemons leave the run lock behind when they stop. A fresh
        // store always chooses ipc, even before the store directory exists.
        let legacy = std::fs::symlink_metadata(runtime)
            .is_ok_and(|meta| meta.is_dir() && meta.permissions().mode() & 0o7777 == 0o700)
            && socket.with_extension("run.lock").is_file()
            && !ipc.with_extension("run.lock").is_file();
        if !legacy {
            return ipc;
        }
    }
    #[cfg(not(unix))]
    let _ = cache;
    socket
}

/// Resolve the daemon endpoint once. Invalid values fall back to the default
/// instead of reaching daemon startup's `socket_path.parent().unwrap()` calls.
/// `daemon.sock` becomes `daemon-<scope>.sock` in the same directory.
fn scoped_socket_path(socket: PathBuf, scope: Option<&str>) -> PathBuf {
    let Some(scope) = scope else { return socket };
    let mut name = socket.file_stem().unwrap_or_default().to_os_string();
    name.push("-");
    name.push(scope);
    if let Some(extension) = socket.extension() {
        name.push(".");
        name.push(extension);
    }
    socket.with_file_name(name)
}

fn resolve_socket_path_override(raw: Option<std::ffi::OsString>) -> Option<PathBuf> {
    let raw = raw?;
    if raw.is_empty() {
        tracing::warn!(
            "ignoring empty KACHE_SOCKET_PATH; falling back to the default daemon socket"
        );
        return None;
    }

    let path = PathBuf::from(raw);
    // Every non-root absolute path has a usable parent; roots and directories
    // are rejected by the existing-target type check below.
    if !path.is_absolute() || !existing_socket_target_is_usable(&path) {
        tracing::warn!(
            path = %path.display(),
            "ignoring unusable KACHE_SOCKET_PATH; use an absolute socket filename in a private directory"
        );
        return None;
    }

    Some(path)
}

fn existing_socket_target_is_usable(path: &Path) -> bool {
    match std::fs::symlink_metadata(path) {
        #[cfg(unix)]
        Ok(metadata) => {
            use std::os::unix::fs::FileTypeExt;
            metadata.file_type().is_socket()
        }
        #[cfg(not(unix))]
        Ok(_) => false,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

pub fn shellexpand(s: &str) -> PathBuf {
    if let Some(home) = dirs::home_dir() {
        if s == "~" {
            return home;
        }
        if let Some(stripped) = s.strip_prefix("~/") {
            return home.join(stripped);
        }
    }
    PathBuf::from(s)
}

pub fn shellexpand_for(invocation: &InvocationEnv, s: &str) -> PathBuf {
    if let Some(home) = invocation.home_dir() {
        if s == "~" {
            return home.to_owned();
        }
        if let Some(rest) = s.strip_prefix("~/") {
            return home.join(rest);
        }
    }
    PathBuf::from(s)
}

/// Core `$VAR` / `${VAR}` expander. Returns the expanded string plus the names
/// of every referenced env var that was *unset* (no value and no
/// [`default_env_var_value`]) and so was left as a literal `$VAR` in the output.
///
/// An unset reference matters to cache-key callers: it silently survives as
/// text that matches nothing, so they fold a replayable pattern-set-only key
/// while believing the intended files are tracked. Reporting the unset names
/// lets those callers warn instead of degrading silently.
#[cfg(any(test, feature = "test-support"))]
fn expand_env_vars_collecting<F>(s: &str, lookup: F) -> (String, Vec<String>)
where
    F: Fn(&str) -> Option<String>,
{
    expand_env_vars_collecting_with_default(s, lookup, default_env_var_value)
}

fn expand_env_vars_collecting_with_default(
    s: &str,
    lookup: impl Fn(&str) -> Option<String>,
    default: impl Fn(&str) -> Option<String>,
) -> (String, Vec<String>) {
    let mut out = String::with_capacity(s.len());
    let mut unset: Vec<String> = Vec::new();
    let mut note_unset = |key: &str| {
        if !unset.iter().any(|k| k == key) {
            unset.push(key.to_string());
        }
    };
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '$' {
            out.push(ch);
            continue;
        }

        if chars.peek() == Some(&'{') {
            chars.next();
            let mut key = String::new();
            for c in chars.by_ref() {
                if c == '}' {
                    break;
                }
                key.push(c);
            }
            if let Some(value) = lookup(&key).or_else(|| default(&key)) {
                out.push_str(&value);
            } else {
                note_unset(&key);
                out.push_str("${");
                out.push_str(&key);
                out.push('}');
            }
            continue;
        }

        let mut key = String::new();
        while let Some(c) = chars.peek().copied() {
            if c == '_' || c.is_ascii_alphanumeric() {
                key.push(c);
                chars.next();
            } else {
                break;
            }
        }
        if key.is_empty() {
            out.push('$');
        } else if let Some(value) = lookup(&key).or_else(|| default(&key)) {
            out.push_str(&value);
        } else {
            note_unset(&key);
            out.push('$');
            out.push_str(&key);
        }
    }
    (out, unset)
}

#[cfg(any(test, feature = "test-support"))]
fn default_env_var_value(key: &str) -> Option<String> {
    match key {
        "CARGO_HOME" => {
            dirs::home_dir().map(|home| home.join(".cargo").to_string_lossy().into_owned())
        }
        _ => None,
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn expand_exclude_pattern(pattern: &str) -> String {
    expand_exclude_pattern_collecting(pattern).0
}

/// Like [`expand_exclude_pattern`] but also returns the names of env vars that
/// were referenced (`$VAR` / `${VAR}`) but unset. Such references stay literal
/// in the returned pattern and match nothing, so a caller folding the pattern
/// into a cache key warns rather than silently keying on a matches-nothing
/// pattern. See [`expand_env_vars_collecting`].
#[cfg(any(test, feature = "test-support"))]
pub fn expand_exclude_pattern_collecting(pattern: &str) -> (String, Vec<String>) {
    let (expanded, unset) = expand_env_vars_collecting(pattern, |key| std::env::var(key).ok());
    let s = shellexpand(&expanded).to_string_lossy().into_owned();
    (s, unset)
}

pub fn expand_exclude_pattern_collecting_for(
    pattern: &str,
    invocation: &InvocationEnv,
) -> (String, Vec<String>) {
    let (expanded, unset) = expand_env_vars_collecting_with_default(
        pattern,
        |key| invocation.var(key).ok(),
        |key| {
            if key == "CARGO_HOME" {
                invocation
                    .home_dir()
                    .map(|home| home.join(".cargo").to_string_lossy().into_owned())
            } else {
                None
            }
        },
    );
    (
        shellexpand_for(invocation, &expanded)
            .to_string_lossy()
            .into_owned(),
        unset,
    )
}

fn push_unique(paths: &mut Vec<PathBuf>, path: PathBuf) {
    if !paths.iter().any(|p| p == &path) {
        paths.push(path);
    }
}

#[cfg(test)]
fn source_candidates(source_path: &Path, roots: &[PathBuf]) -> Vec<PathBuf> {
    source_candidates_for(source_path, roots, &InvocationEnv::capture())
}

fn source_candidates_for(
    source_path: &Path,
    roots: &[PathBuf],
    invocation: &InvocationEnv,
) -> Vec<PathBuf> {
    let mut candidates = Vec::new();
    push_unique(&mut candidates, source_path.to_path_buf());

    let Some(absolute) = invocation.resolve(source_path) else {
        return candidates;
    };
    push_unique(&mut candidates, absolute.clone());
    if let Ok(canonical) = std::fs::canonicalize(&absolute) {
        push_unique(&mut candidates, canonical);
    }

    for root in roots {
        let Some(root_abs) = invocation.resolve(root) else {
            continue;
        };
        let root_forms = [
            root_abs.clone(),
            std::fs::canonicalize(&root_abs).unwrap_or(root_abs),
        ];
        for root_form in root_forms {
            if !source_path.is_absolute() {
                push_unique(&mut candidates, root_form.join(source_path));
            }
            if let Ok(rel) = absolute.strip_prefix(&root_form) {
                push_unique(&mut candidates, rel.to_path_buf());
            }
        }
    }

    candidates
}

#[cfg(test)]
fn exclude_pattern_matches(pattern: &str, candidates: &[PathBuf]) -> bool {
    exclude_expanded_pattern_matches(&expand_exclude_pattern(pattern), candidates)
}

fn exclude_expanded_pattern_matches(expanded: &str, candidates: &[PathBuf]) -> bool {
    let Ok(pattern) = glob::Pattern::new(expanded) else {
        tracing::warn!("ignoring invalid [cache].exclude glob pattern: {expanded}");
        return false;
    };
    candidates
        .iter()
        .any(|candidate| pattern.matches_path(candidate))
}

fn parse_restore_max_size(value: &str, source: &str) -> Option<u64> {
    let bytes = parse_size_checked(value, source)?;
    if bytes == 0 {
        tracing::warn!(%source, "restore size limit must be greater than zero; ignoring value");
        return None;
    }
    Some(bytes)
}

fn parse_positive_size(value: &str, source: &str) -> Option<u64> {
    let bytes = parse_size_checked(value, source)?;
    if bytes == 0 {
        tracing::warn!(%source, "size limit must be greater than zero; ignoring value");
        return None;
    }
    Some(bytes)
}

/// A count that must be greater than zero.
fn positive_count(count: u32, source: &str) -> Option<u32> {
    if count == 0 {
        tracing::warn!(%source, "count must be a positive whole number; ignoring value");
        return None;
    }
    Some(count)
}

pub fn parse_size(s: &str) -> Option<u64> {
    crate::size::parse_size(s)
}

/// Store budget derived from the volume that holds the cache directory.
///
/// Pure so tests pin floor / cap / rounding without touching a real disk.
/// `None` or `0` (probe failed) uses [`DISK_SHARE_FALLBACK`].
pub fn disk_share_budget(filesystem_bytes: Option<u64>) -> u64 {
    disk_share_budget_with(filesystem_bytes, None)
}

/// [`disk_share_budget`] for an explicit `share` in percent: the share of
/// the volume, rounded to the nearest GiB and floored at
/// [`DISK_SHARE_FLOOR`], with no cap. `None` is the default share and cap.
pub fn disk_share_budget_with(filesystem_bytes: Option<u64>, share: Option<u64>) -> u64 {
    let Some(total) = filesystem_bytes.filter(|&n| n > 0) else {
        return DISK_SHARE_FALLBACK;
    };
    let percent = share.unwrap_or(DISK_SHARE_PERCENT);
    let raw = u64::try_from(u128::from(total) * u128::from(percent) / 100).unwrap_or(u64::MAX);
    const GIB: u64 = 1024 * 1024 * 1024;
    let rounded = raw.saturating_add(GIB / 2) / GIB * GIB;
    let cap = if share.is_some() {
        u64::MAX
    } else {
        DISK_SHARE_CAP
    };
    rounded.clamp(DISK_SHARE_FLOOR, cap)
}

/// Parse a store share: a whole percent from 1 to [`DISK_SHARE_MAX_PERCENT`],
/// with or without `%`. Anything else is ignored with a warning, and the
/// next source or the default applies.
fn parse_max_share(value: &str, source: &str) -> Option<u64> {
    let digits = value.trim();
    let digits = digits.strip_suffix('%').unwrap_or(digits).trim();
    match digits.parse::<u64>() {
        Ok(percent) if (1..=DISK_SHARE_MAX_PERCENT).contains(&percent) => Some(percent),
        _ => {
            tracing::warn!(
                "ignoring {source}={value:?}: expected a whole percent from 1 to \
                 {DISK_SHARE_MAX_PERCENT}, such as `10` or `\"10%\"`"
            );
            None
        }
    }
}

/// Phrase the effective store limit for stats / gc / doctor.
///
/// When the effective cap matches the disk-share default for this volume, say
/// so. An explicit env/TOML value that happens to equal that number is labelled
/// the same way; that collision is rare and still names a real bound.
pub fn describe_max_size(max_size: u64, filesystem_bytes: Option<u64>) -> String {
    describe_max_size_with(max_size, filesystem_bytes, None)
}

/// [`describe_max_size`] for a store whose share is `share`; see
/// [`disk_share_budget_with`].
pub fn describe_max_size_with(
    max_size: u64,
    filesystem_bytes: Option<u64>,
    share: Option<u64>,
) -> String {
    let derived = disk_share_budget_with(filesystem_bytes, share);
    if max_size != derived {
        return ByteSize(max_size).to_string();
    }
    match filesystem_bytes.filter(|&n| n > 0) {
        Some(total) => format!(
            "{} ({})",
            ByteSize(max_size),
            disk_share_note_with(total, share)
        ),
        None => format!("{} (default; disk size unknown)", ByteSize(max_size)),
    }
}

/// `5% of 1.8 TiB, floor 5.0 GiB, cap 100.0 GiB`: how the disk-share default
/// was derived for a volume of `total` bytes.
pub fn disk_share_note(total: u64) -> String {
    format!(
        "{DISK_SHARE_PERCENT}% of {}, floor {}, cap {}",
        ByteSize(total),
        ByteSize(DISK_SHARE_FLOOR),
        ByteSize(DISK_SHARE_CAP)
    )
}

/// How the disk-share budget was derived for a volume of `total` bytes:
/// `5% of 1.8 TiB, floor 5.0 GiB, cap 100.0 GiB` for the default share,
/// `10% of 3.6 TiB, floor 5.0 GiB` for an explicit one, which has no cap.
pub fn disk_share_note_with(total: u64, share: Option<u64>) -> String {
    match share {
        None => disk_share_note(total),
        Some(percent) => format!(
            "{percent}% of {}, floor {}",
            ByteSize(total),
            ByteSize(DISK_SHARE_FLOOR)
        ),
    }
}

/// Parse an index policy, warning when it is set but unknown.
fn parse_index_mode(value: &str, source: &str) -> Option<IndexMode> {
    let parsed = IndexMode::parse(value);
    if parsed.is_none() {
        tracing::warn!(
            "ignoring unknown index mode {value:?} from {source}: expected `auto`, \
             `conservative`, or `off`; falling back to the next configured source or the default"
        );
    }
    parsed
}

/// Like [`parse_size_checked`], but `"none"` is not a size: unbounded stores
/// are the thing GC exists to stop, so the value is ignored and the disk-share
/// default applies.
fn parse_local_max_size(value: &str, source: &str) -> Option<u64> {
    if value.trim().eq_ignore_ascii_case("none") {
        tracing::warn!(
            "{source}={value:?} is not allowed: the store must stay bounded. \
             Ignoring it and using the disk-share default"
        );
        return None;
    }
    parse_size_checked(value, source)
}

/// Parse a human size string, warning loudly when it is set but malformed.
///
/// A value `ByteSize` can't parse (a typo'd unit like `100 gigs`, digit
/// grouping like `1_000`, plain garbage) otherwise degrades silently:
/// `Config::load` falls through to the next source and finally to a hardcoded
/// default, so the cap the user asked for is ignored without a word. `source`
/// names where the value came from (e.g. `KACHE_MAX_SIZE`) so the warning
/// points at the right place.
pub fn parse_size_checked(value: &str, source: &str) -> Option<u64> {
    let parsed = parse_size(value);
    if parsed.is_none() {
        tracing::warn!(
            "ignoring malformed size {value:?} from {source}: expected an integer with an \
             optional unit like `50GiB`, `512MiB`, or `1000000`; falling back to the next \
             configured source or the default"
        );
    }
    parsed
}

const TRUST_DOMAIN_MAX_LEN: usize = 64;

/// A trust-domain label is one path component: `[A-Za-z0-9._-]`, not `.`/`..`,
/// at most [`TRUST_DOMAIN_MAX_LEN`] bytes. Anything else is unusable so
/// callers can fail open.
pub fn sanitize_trust_domain(raw: &str) -> Option<&str> {
    let label = raw.trim();
    if label.is_empty() || label.len() > TRUST_DOMAIN_MAX_LEN {
        return None;
    }
    if label == "." || label == ".." {
        return None;
    }
    if label
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        Some(label)
    } else {
        None
    }
}

/// Isolate `base` under `KACHE_TRUST_DOMAIN` when the label is usable and the
/// directory can be created. Otherwise return `base` unchanged (fail open).
fn isolate_cache_dir_for_trust_domain(base: PathBuf, domain: Option<&str>) -> PathBuf {
    let Some(raw) = domain else {
        return base;
    };
    let Some(label) = sanitize_trust_domain(raw) else {
        tracing::warn!(
            domain = %raw,
            "KACHE_TRUST_DOMAIN is not a single path-safe label; using the unscoped cache dir"
        );
        return base;
    };
    let isolated = base.join(label);
    match std::fs::create_dir_all(&isolated) {
        Ok(()) => isolated,
        Err(error) => {
            tracing::warn!(
                path = %isolated.display(),
                %error,
                "node-local trust-domain store is unusable; using the unscoped cache dir"
            );
            base
        }
    }
}

impl From<&Config> for kache_core::store_config::Config {
    fn from(config: &Config) -> Self {
        Self {
            cache_dir: config.cache_dir.clone(),
            max_size: config.max_size,
            gc_evict_shared: config.gc_evict_shared,
            held_bytes_budget: config.held_bytes_budget,
            upload_spool_max_jobs: UPLOAD_SPOOL_MAX_JOBS,
            deferred_durability: config.deferred_durability,
            index_mode: config.index_mode,
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod invocation_tests {
    use super::*;
    use std::ffi::OsString;

    fn snapshot(root: &Path, vars: &[(&str, &str)]) -> InvocationEnv {
        let vars = vars
            .iter()
            .map(|(key, value)| (OsString::from(*key), OsString::from(*value)));
        InvocationEnv::from_parts(
            vars,
            Some(root.to_owned()),
            Some(root.join("home")),
            root.join("tmp"),
        )
    }

    #[cfg(unix)]
    #[test]
    fn a_project_file_anyone_can_write_is_not_used() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let project = root.path().join(PROJECT_CONFIG_NAME);
        std::fs::write(&project, "[cache]\n").unwrap();
        let nested = root.path().join("work");
        std::fs::create_dir(&nested).unwrap();
        let env = snapshot(&nested, &[]);

        std::fs::set_permissions(&project, std::fs::Permissions::from_mode(0o666)).unwrap();
        assert_ne!(resolve_config_path_for(&env).unwrap(), project);
        // Named explicitly, the user has chosen it.
        let chosen = snapshot(&nested, &[("KACHE_CONFIG", project.to_str().unwrap())]);
        assert_eq!(resolve_config_path_for(&chosen).unwrap(), project);

        std::fs::set_permissions(&project, std::fs::Permissions::from_mode(0o664)).unwrap();
        assert_eq!(resolve_config_path_for(&env).unwrap(), project);

        // A link this user made to its own file is followed.
        let linked = nested.join(PROJECT_CONFIG_NAME);
        std::os::unix::fs::symlink(&project, &linked).unwrap();
        assert_eq!(resolve_config_path_for(&env).unwrap(), linked);
        // Something other than a file is not a config.
        std::fs::remove_file(&linked).unwrap();
        std::fs::create_dir(&linked).unwrap();
        assert_eq!(resolve_config_path_for(&env).unwrap(), project);
    }

    #[cfg(unix)]
    #[test]
    fn a_project_file_must_belong_to_this_user_root_or_the_project() {
        let (me, other, project_owner) = (501, 502, 503);
        assert!(project_config_owner_trusted(me, me, Some(me)));
        assert!(project_config_owner_trusted(0, me, Some(me)));
        // A checkout another account owns, as in a container building a
        // bind-mounted tree: its own file configures its build.
        assert!(project_config_owner_trusted(
            project_owner,
            me,
            Some(project_owner)
        ));
        // A file left in a shared parent such as /tmp by a third account.
        assert!(!project_config_owner_trusted(other, me, Some(me)));
        assert!(!project_config_owner_trusted(other, me, None));
        // Unmapped accounts all show as the overflow id.
        assert!(!project_config_owner_trusted(
            OVERFLOW_UID,
            me,
            Some(OVERFLOW_UID)
        ));
    }

    #[test]
    fn size_settings_resolve_units_integer_bytes_and_snapshot_overrides() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(".kache.toml");
        let vars = [("KACHE_HOST_CONFIG", "")];
        let env = snapshot(root.path(), &vars);
        for (raw, expected) in [
            ("4096", 4096),
            ("\"1.5GiB\"", 1_610_612_736),
            ("\"1GB\"", 1_000_000_000),
        ] {
            std::fs::write(&path, format!("[cache]\nlocal_max_size = {raw}\nevent_log_max_size = {raw}\nprefetch_max_bytes = {raw}\nauto_recover_min_free_bytes = {raw}\nrestore_max_size = {raw}\n[cache.remote]\nbucket = \"test\"\n")).unwrap();
            let config = Config::load_for(&env).unwrap();
            assert_eq!(config.max_size, expected);
            assert_eq!(config.event_log_max_size, expected);
            assert_eq!(config.prefetch_max_bytes, expected);
            assert_eq!(config.auto_recover_min_free_bytes, expected);
            assert_eq!(config.restore_max_size, expected);
            assert_eq!(config.remote.unwrap().restore_max_size, expected);
        }
        let overridden = snapshot(
            root.path(),
            &[
                ("KACHE_HOST_CONFIG", ""),
                ("KACHE_RESTORE_MAX_SIZE", "12GiB"),
                ("KACHE_AUTO_RECOVER_MIN_FREE_BYTES", "500MB"),
            ],
        );
        let config = Config::load_for(&overridden).unwrap();
        assert_eq!(config.restore_max_size, 12_884_901_888);
        assert_eq!(config.remote.unwrap().restore_max_size, 12_884_901_888);
        assert_eq!(config.auto_recover_min_free_bytes, 500_000_000);
        std::fs::write(&path, "[cache]\nignore_env = true\nrestore_max_size = \"2GiB\"\nauto_recover_min_free_bytes = \"3GiB\"\n").unwrap();
        let config = Config::load_for(&overridden).unwrap();
        assert_eq!(config.restore_max_size, 2_147_483_648);
        assert_eq!(config.auto_recover_min_free_bytes, 3_221_225_472);
        for invalid in ["0", "garbage", "16EiB"] {
            std::fs::write(
                &path,
                format!("[cache]\nrestore_max_size = \"{invalid}\"\n"),
            )
            .unwrap();
            let config = Config::load_for(&env).unwrap();
            assert_eq!(config.restore_max_size, 8_589_934_592);
        }
        std::fs::write(&path, "[cache]\nrestore_max_size = \"2GiB\"\n").unwrap();
        let invalid_env = snapshot(
            root.path(),
            &[("KACHE_HOST_CONFIG", ""), ("KACHE_RESTORE_MAX_SIZE", "0")],
        );
        assert_eq!(
            Config::load_for(&invalid_env).unwrap().restore_max_size,
            2_147_483_648
        );
    }

    #[test]
    fn request_config_preserves_parent_components_for_workspace_validation() {
        let root = tempfile::tempdir().unwrap();
        let env = snapshot(root.path(), &[("KACHE_CONFIG", "nested/../.kache.toml")]);
        let config = resolve_config_path_for(&env).unwrap();
        assert_eq!(config, root.path().join("nested/../.kache.toml"));
        assert!(
            config
                .components()
                .any(|part| part == std::path::Component::ParentDir)
        );
    }

    #[test]
    fn independent_invocations_resolve_paths_policy_and_rules_from_their_snapshots() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let content = r#"
[cache]
local_store = "~/store"
runtime_dir = "run"
readonly_store = "~/read"
incremental_seed_from = "seed"
local_max_size = "1GiB"
exclude = ["$CARGO_HOME/**", "$CUSTOM/**"]
bypass_env = ["SKIP=1"]
[cache.remote]
bucket = "test"
prefix = "base"
pull_request_prefix = "pr/42"
"#;
        for root in [first.path(), second.path()] {
            std::fs::write(root.join(".kache.toml"), content).unwrap();
        }
        let one = snapshot(
            first.path(),
            &[
                ("KACHE_HOST_CONFIG", ""),
                ("KACHE_KEY_SALT", "first"),
                ("KACHE_SEED_INCREMENTAL", "false"),
                ("KACHE_TRUST_DOMAIN", "one"),
                ("SKIP", "1"),
                ("GITHUB_ACTIONS", "true"),
                ("GITHUB_EVENT_NAME", "pull_request"),
            ],
        );
        let two = snapshot(
            second.path(),
            &[
                ("KACHE_HOST_CONFIG", ""),
                ("KACHE_KEY_SALT", "second"),
                ("KACHE_TRUST_DOMAIN", "two"),
            ],
        );
        let (a, a_provenance) = Config::load_with_provenance_for(&one).unwrap();
        let (b, b_provenance) = Config::load_with_provenance_for(&two).unwrap();
        assert_eq!(a.cache_dir, first.path().join("home/store/one"));
        assert_eq!(b.cache_dir, second.path().join("home/store/two"));
        assert_eq!(a.runtime_dir, first.path().join("run"));
        assert_eq!(b.readonly_store, Some(second.path().join("home/read")));
        assert_eq!(a.incremental_seed_from, Some(first.path().join("seed")));
        assert_eq!(a.key_salt.as_deref(), Some("first"));
        assert!(!a.seed_incremental);
        assert!(b.seed_incremental);
        assert_eq!(b.key_salt.as_deref(), Some("second"));
        assert_eq!(a.max_size, 1 << 30);
        assert_eq!(a.auto_recover_min_free_bytes, 0);
        assert_eq!(b.auto_recover_min_free_bytes, 10 << 30);
        assert_eq!(a.pull_request_prefix.as_deref(), Some("pr/42"));
        assert_eq!(b.pull_request_prefix, None);
        assert_eq!(a_provenance.path, first.path().join(".kache.toml"));
        assert_eq!(b_provenance.path, second.path().join(".kache.toml"));
        assert_ne!(a_provenance.fingerprint, b_provenance.fingerprint);
        assert!(
            a.project_rules
                .user_bypass_reason_for("unit", &[], &one)
                .is_some()
        );
        assert!(
            b.project_rules
                .user_bypass_reason_for("unit", &[], &two)
                .is_none()
        );
        assert!(a.project_rules.source_excluded_for(
            &first.path().join("home/.cargo/lib.rs"),
            &[],
            &one
        ));
        assert!(!a.project_rules.source_excluded_for(
            &first.path().join("home/.cargo/lib.rs"),
            &[],
            &two
        ));
        let (expanded, unset) =
            expand_exclude_pattern_collecting_for("${CARGO_HOME}/$MISSING", &one);
        assert_eq!(
            expanded,
            format!(
                "{}/$MISSING",
                first.path().join("home").join(".cargo").display()
            )
        );
        assert_eq!(unset, ["MISSING"]);
        let mut routing = a.clone();
        routing.volume_stores = vec![VolumeStore {
            volume: Config::normalize_volume_root(first.path().to_str().unwrap()).unwrap(),
            store: first.path().join("shard"),
            max_size: None,
        }];
        assert_eq!(
            routing
                .routed_for_path_for(Path::new("artifact.o"), &one)
                .cache_dir,
            first.path().join("shard")
        );
        assert_eq!(
            routing
                .routed_for_path_for(Path::new("artifact.o"), &two)
                .cache_dir,
            a.cache_dir
        );
        let probe_one = snapshot(first.path(), &[("KACHE_CACHE_DIR", "probe-store")]);
        let probe_two = snapshot(second.path(), &[("KACHE_CACHE_DIR", "probe-store")]);
        assert_eq!(
            probe_memo_dir_for(&probe_one).unwrap(),
            first.path().join("probe-store/probes")
        );
        assert_eq!(
            probe_memo_dir_for(&probe_two).unwrap(),
            second.path().join("probe-store/probes")
        );
        // Loading another request cannot overwrite the original snapshot.
        assert_eq!(Config::load_for(&one).unwrap().key_salt, a.key_salt);
    }

    #[test]
    fn probe_memos_follow_the_writable_store_and_trust_domain() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join("kache.toml"),
            "[cache]\nlocal_store = 'local'\nreadonly_store = 'base'\nignore_env = true\n",
        )
        .unwrap();
        let invocation = snapshot(
            root.path(),
            &[
                ("KACHE_CONFIG", "kache.toml"),
                ("KACHE_HOST_CONFIG", ""),
                ("KACHE_CACHE_DIR", "ignored"),
                ("KACHE_TRUST_DOMAIN", "trusted"),
            ],
        );
        let expected = root.path().join("local/trusted/probes");
        assert_eq!(probe_memo_dir_for(&invocation).unwrap(), expected);
        assert_eq!(
            Config::load_for(&invocation)
                .unwrap()
                .cache_dir
                .join("probes"),
            expected,
        );
        assert!(
            !expected.exists(),
            "resolving the path must not create memos"
        );
    }

    #[test]
    fn explicit_config_keeps_host_atomic_tables_and_ignore_env_precedence() {
        let root = tempfile::tempdir().unwrap();
        let host = root.path().join("host.toml");
        let host_remote = root.path().join("remote");
        let content = format!(
            r#"
[cache]
key_salt = "host"
[cache.remote]
type = "filesystem"
path = {:?}
"#,
            host_remote.to_str().unwrap()
        );
        std::fs::write(&host, content).unwrap();
        std::fs::write(
            root.path().join("open.toml"),
            "[cache]\nlocal_store = 'store'\nlocal_max_size = '1GiB'\n",
        )
        .unwrap();
        std::fs::write(root.path().join("locked.toml"), "[cache]\nignore_env = true\nlocal_store = 'locked'\nlocal_max_size = '1GiB'\nkey_salt = 'project'\n").unwrap();
        let open = snapshot(
            root.path(),
            &[
                ("KACHE_CONFIG", "open.toml"),
                ("KACHE_HOST_CONFIG", host.to_str().unwrap()),
                ("KACHE_KEY_SALT", "environment"),
                ("KACHE_S3_BUCKET", "env-bucket"),
            ],
        );
        let locked = snapshot(
            root.path(),
            &[
                ("KACHE_CONFIG", "locked.toml"),
                ("KACHE_HOST_CONFIG", host.to_str().unwrap()),
                ("KACHE_KEY_SALT", "environment"),
                ("KACHE_S3_BUCKET", "env-bucket"),
                ("KACHE_DISABLED", "1"),
            ],
        );
        let a = Config::load_for(&open).unwrap();
        let b = Config::load_for(&locked).unwrap();
        assert_eq!(a.key_salt.as_deref(), Some("environment"));
        assert_eq!(b.key_salt.as_deref(), Some("project"));
        assert!(b.disabled);
        assert_eq!(b.cache_dir, root.path().join("locked"));
        assert!(
            matches!(a.remote.unwrap().backend, RemoteBackendConfig::S3(S3RemoteConfig { ref bucket, .. }) if bucket == "env-bucket")
        );
        assert!(
            matches!(b.remote.unwrap().backend, RemoteBackendConfig::Filesystem(FilesystemRemoteConfig { ref root, .. }) if root == &host_remote)
        );
    }

    #[test]
    fn missing_request_cwd_cannot_resolve_a_relative_config_in_the_daemon_directory() {
        let invocation = InvocationEnv::from_parts(
            [("KACHE_CONFIG", "relative.toml"), ("KACHE_HOST_CONFIG", "")],
            None,
            None,
            PathBuf::from("/tmp"),
        );
        assert!(
            Config::load_for(&invocation)
                .unwrap_err()
                .to_string()
                .contains("invocation working directory")
        );
    }
}
