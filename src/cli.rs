pub(crate) mod compiler_gc;
use crate::term;
use crate::term::human_println as println;
use anyhow::{Context, Result};
use bytesize::ByteSize;
use std::io::IsTerminal;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

use std::sync::Arc;

use crate::cache_remote::V3Prefetch;
use crate::config::Config;
use crate::daemon;
use crate::events;
use crate::machine::{PathIdentity, directory_identity};
use crate::since::SinceWindow;
use crate::store::{STAGING_SWEEP_GRACE, Store, StoreLock};
use kache_store::eviction::HeldBytesBudget;

mod doctor_daemon;
mod doctor_keys;
mod doctor_probe;
mod doctor_storage;
pub mod login;
mod miss_diagnosis;
mod sync_scope;
use miss_diagnosis::{Cause, MissDiagnosis};

// ── Stats snapshot (daemon-first, fallback to direct) ──────────────────────

/// Cached store + event stats, refreshed periodically.
/// Used by both the TUI monitor and `kache stats` CLI.
pub(crate) struct StatsSnapshot {
    pub stores: Vec<crate::store_view::StoreSummary>,
    pub total_size: u64,
    pub max_size: u64,
    pub entry_count: usize,
    pub entries: Vec<daemon::StatsEntry>,
    pub event_stats: daemon::EventStatsResponse,
    pub daemon_connected: bool,
    pub daemon_version: String,
    pub daemon_build_epoch: u64,
    pub pending_uploads: usize,
    pub active_downloads: usize,
    pub s3_concurrency_total: usize,
    pub s3_concurrency_used: usize,
    pub uploads_completed: u64,
    pub uploads_failed: u64,
    pub uploads_skipped: u64,
    pub uploads_suppressed: u64,
    pub downloads_completed: u64,
    pub downloads_failed: u64,
    pub downloads_suppressed: u64,
    /// RemoteChecks that reached S3 vs. answers from the negative cache
    /// (kunobi-ninja/kache#564), plus the breaker state (#327). Zeroed when
    /// the daemon is unreachable.
    pub remote_check_roundtrips: u64,
    pub negative_hits: u64,
    pub negative_entries: u64,
    pub remote_degraded: bool,
    pub bytes_uploaded: u64,
    pub bytes_downloaded: u64,
    pub recent_transfers: Vec<daemon::TransferEvent>,
    pub blob_stats: Option<crate::store::BlobStats>,
    /// Recent daemon-owned session summaries, or direct-store summaries when
    /// no daemon was reachable.
    pub recent_summaries: Vec<crate::events::BuildSummaryEvent>,
    /// Phase-0 prefetch/planning observability (#485); zeroed when the daemon
    /// is unreachable.
    pub prefetch: daemon::PrefetchStatsSnapshot,
    /// In-flight miss compiles (kunobi-ninja/kache#131); empty when the
    /// daemon is unreachable (the TUI then falls back to tailed heartbeats).
    pub in_flight: Vec<daemon::InFlightEntry>,
    /// The daemon's effective config from the stats response
    /// (kunobi-ninja/kache#689); `None` when the daemon is unreachable or
    /// predates effective-config reporting.
    pub daemon_effective_config: Option<daemon::EffectiveConfig>,
}

impl Default for StatsSnapshot {
    fn default() -> Self {
        Self {
            stores: Vec::new(),
            total_size: 0,
            max_size: 0,
            entry_count: 0,
            entries: Vec::new(),
            event_stats: daemon::EventStatsResponse {
                local_hits: 0,
                readonly_hits: 0,
                prefetch_hits: 0,
                remote_hits: 0,
                dups: 0,
                misses: 0,
                errors: 0,
                total_elapsed_ms: 0,
                total_flight_wait_ms: 0,
                total_permit_wait_ms: 0,
                longest_scheduler_wait: None,
                hit_elapsed_ms: 0,
                miss_elapsed_ms: 0,
                hit_compile_time_ms: 0,
                miss_compile_time_ms: 0,
                store_output_blobs: 0,
                store_duplicate_blobs: 0,
                store_new_blobs: 0,
            },
            daemon_connected: false,
            daemon_version: String::new(),
            daemon_build_epoch: 0,
            pending_uploads: 0,
            active_downloads: 0,
            s3_concurrency_total: 0,
            s3_concurrency_used: 0,
            uploads_completed: 0,
            uploads_failed: 0,
            uploads_skipped: 0,
            uploads_suppressed: 0,
            downloads_completed: 0,
            downloads_failed: 0,
            downloads_suppressed: 0,
            remote_check_roundtrips: 0,
            negative_hits: 0,
            negative_entries: 0,
            remote_degraded: false,
            bytes_uploaded: 0,
            bytes_downloaded: 0,
            recent_transfers: Vec::new(),
            blob_stats: None,
            recent_summaries: Vec::new(),
            prefetch: daemon::PrefetchStatsSnapshot::default(),
            in_flight: Vec::new(),
            daemon_effective_config: None,
        }
    }
}

pub fn count_hit_rate(es: &daemon::EventStatsResponse) -> f64 {
    let total = es.local_hits + es.prefetch_hits + es.remote_hits + es.dups + es.misses;
    if total > 0 {
        ((es.local_hits + es.prefetch_hits + es.remote_hits) as f64 / total as f64) * 100.0
    } else {
        0.0
    }
}

pub fn compile_weighted_hit_rate(es: &daemon::EventStatsResponse) -> Option<f64> {
    let total = es.hit_compile_time_ms + es.miss_compile_time_ms;
    if total > 0 {
        Some((es.hit_compile_time_ms as f64 / total as f64) * 100.0)
    } else {
        None
    }
}

/// Try daemon first, fall back to direct reads.
///
/// With `announce_auto_start` set, the daemon-unreachable path says on stderr
/// that it is starting a daemon inheriting this process's environment
/// (kunobi-ninja/kache#689) — otherwise the same command silently flips from
/// "daemon's config" to "my config" depending on daemon liveness. The CLI
/// passes true; the TUI passes false because its raw-mode alternate screen
/// owns the terminal.
pub(crate) fn fetch_stats_snapshot(
    config: &Config,
    include_entries: bool,
    sort_by: &str,
    window: SinceWindow,
    announce_auto_start: bool,
    include_summaries: bool,
) -> StatsSnapshot {
    // Try daemon
    if let Ok(resp) = daemon::send_stats_request_options(
        config,
        include_entries,
        include_summaries,
        Some(sort_by),
        Some(window),
    ) {
        return StatsSnapshot {
            stores: resp.stores,
            total_size: resp.total_size,
            max_size: resp.max_size,
            entry_count: resp.entry_count,
            entries: resp.entries.unwrap_or_default(),
            event_stats: resp.events,
            daemon_connected: true,
            daemon_version: resp.version,
            daemon_build_epoch: resp.build_epoch,
            pending_uploads: resp.pending_uploads,
            active_downloads: resp.active_downloads,
            s3_concurrency_total: resp.s3_concurrency_total,
            s3_concurrency_used: resp.s3_concurrency_used,
            uploads_completed: resp.uploads_completed,
            uploads_failed: resp.uploads_failed,
            uploads_skipped: resp.uploads_skipped,
            uploads_suppressed: resp.uploads_suppressed,
            downloads_completed: resp.downloads_completed,
            downloads_failed: resp.downloads_failed,
            downloads_suppressed: resp.downloads_suppressed,
            remote_check_roundtrips: resp.remote_check_roundtrips,
            negative_hits: resp.negative_hits,
            negative_entries: resp.negative_entries,
            remote_degraded: resp.remote_degraded,
            bytes_uploaded: resp.bytes_uploaded,
            bytes_downloaded: resp.bytes_downloaded,
            recent_transfers: resp.recent_transfers,
            blob_stats: resp.blob_stats,
            recent_summaries: resp.recent_summaries,
            prefetch: resp.prefetch,
            in_flight: resp.in_flight,
            daemon_effective_config: resp.effective_config,
        };
    }

    // Daemon unreachable or stale socket: best-effort auto-start for monitor/stats UX.
    // This path is not used by compile-time hot operations.
    if announce_auto_start {
        eprintln!(
            "kache: no daemon reachable at {}; starting one inheriting this process's environment",
            config.socket_path().display()
        );
    }
    if daemon::start_daemon_background().unwrap_or(false)
        && let Ok(resp) = daemon::send_stats_request_options(
            config,
            include_entries,
            include_summaries,
            Some(sort_by),
            Some(window),
        )
    {
        return StatsSnapshot {
            stores: resp.stores,
            total_size: resp.total_size,
            max_size: resp.max_size,
            entry_count: resp.entry_count,
            entries: resp.entries.unwrap_or_default(),
            event_stats: resp.events,
            daemon_connected: true,
            daemon_version: resp.version,
            daemon_build_epoch: resp.build_epoch,
            pending_uploads: resp.pending_uploads,
            active_downloads: resp.active_downloads,
            s3_concurrency_total: resp.s3_concurrency_total,
            s3_concurrency_used: resp.s3_concurrency_used,
            uploads_completed: resp.uploads_completed,
            uploads_failed: resp.uploads_failed,
            uploads_skipped: resp.uploads_skipped,
            uploads_suppressed: resp.uploads_suppressed,
            downloads_completed: resp.downloads_completed,
            downloads_failed: resp.downloads_failed,
            downloads_suppressed: resp.downloads_suppressed,
            remote_check_roundtrips: resp.remote_check_roundtrips,
            negative_hits: resp.negative_hits,
            negative_entries: resp.negative_entries,
            remote_degraded: resp.remote_degraded,
            bytes_uploaded: resp.bytes_uploaded,
            bytes_downloaded: resp.bytes_downloaded,
            recent_transfers: resp.recent_transfers,
            blob_stats: resp.blob_stats,
            recent_summaries: resp.recent_summaries,
            prefetch: resp.prefetch,
            in_flight: resp.in_flight,
            daemon_effective_config: resp.effective_config,
        };
    }

    // Fallback: direct reads (no daemon reachable).
    snapshot_from_direct_reads(config, include_entries, sort_by, window, include_summaries)
}

/// Build a [`StatsSnapshot`] by reading the store and event log directly, with no
/// daemon. Split out from [`fetch_stats_snapshot`]'s fallback so it is unit-
/// testable against a seeded cache without a running (or auto-started) daemon.
pub(crate) fn snapshot_from_direct_reads(
    config: &Config,
    include_entries: bool,
    sort_by: &str,
    window: SinceWindow,
    include_summaries: bool,
) -> StatsSnapshot {
    let inventory = crate::store_view::read(config, include_entries, sort_by).unwrap_or_default();

    let since = window.cutoff(jiff::Timestamp::now());
    let es = events::event_stats_since(&config.event_log_path(), since).unwrap_or_default();

    let recent_summaries = if include_summaries {
        let mut summaries =
            crate::events::read_summaries(&config.summary_log_path()).unwrap_or_default();
        let keep_from = summaries.len().saturating_sub(5);
        summaries.drain(..keep_from);
        summaries
    } else {
        Vec::new()
    };

    StatsSnapshot {
        total_size: inventory.total_size,
        max_size: inventory.max_size,
        entry_count: inventory.entry_count,
        entries: inventory.entries,
        stores: inventory.stores,
        event_stats: daemon::EventStatsResponse {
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
        daemon_connected: false,
        daemon_version: String::new(),
        daemon_build_epoch: 0,
        pending_uploads: 0,
        active_downloads: 0,
        s3_concurrency_total: 0,
        s3_concurrency_used: 0,
        uploads_completed: 0,
        uploads_failed: 0,
        uploads_skipped: 0,
        uploads_suppressed: 0,
        downloads_completed: 0,
        downloads_failed: 0,
        downloads_suppressed: 0,
        remote_check_roundtrips: 0,
        negative_hits: 0,
        negative_entries: 0,
        remote_degraded: false,
        bytes_uploaded: 0,
        bytes_downloaded: 0,
        recent_transfers: Vec::new(),
        blob_stats: Some(inventory.blob_stats),
        recent_summaries,
        prefetch: daemon::PrefetchStatsSnapshot::default(),
        in_flight: Vec::new(),
        daemon_effective_config: None,
    }
}

/// Index tables whose size explains a store: the entry and blob maps that grow
/// with the cache, and the key-side caches and tombstones beside them.
const MACHINE_INDEX_TABLES: [&str; 7] = [
    "entries",
    "blobs",
    "entry_blobs",
    "file_hashes",
    "cc_preprocess_memos",
    "input_predictions",
    "eviction_tombstones",
];

/// Read the shared cache without getting in a build's way: a read-only
/// connection (`query_only`, 25 ms busy timeout), no schema work and no
/// daemon, so a figure the index is too busy to answer is left out rather
/// than waited for. Read-only also means closing the connection can never
/// checkpoint the WAL into `index.db`.
pub(crate) fn machine_snapshot(config: &Config) -> crate::otel::MachineSnapshot {
    let db_path = config.index_db_path();
    let index_bytes = index_file_bytes(config);
    let mut snap = crate::otel::MachineSnapshot {
        index_bytes,
        wal_bytes: index_wal_bytes(config),
        gc: crate::report::read_gc_stats(&config.cache_dir),
        ..Default::default()
    };
    if index_bytes.is_none() {
        return snap;
    }
    let Ok(db) = crate::store::open_index_db_readonly(&db_path) else {
        return snap;
    };
    snap.store_physical_bytes = db
        .query_row("SELECT COALESCE(SUM(size), 0) FROM blobs", [], |row| {
            row.get::<_, i64>(0)
        })
        .ok()
        .map(|bytes| bytes.max(0) as u64);
    snap.index_free_bytes = index_free_bytes(&db);
    snap.blob_drift = crate::store::blob_refcount_drift(&db).ok();
    for table in MACHINE_INDEX_TABLES {
        let top: rusqlite::Result<Option<i64>> =
            db.query_row(&rowid_high_water_sql(table), [], |row| row.get(0));
        if let Ok(top) = top {
            snap.rowid_high_water
                .push((table, top.unwrap_or(0).max(0) as u64));
        }
    }
    snap
}

/// Bytes `index.db` holds in free pages: both pragmas read the database
/// header, so this costs no table scan.
fn index_free_bytes(db: &rusqlite::Connection) -> Option<u64> {
    let pragma = |sql: &str| db.query_row(sql, [], |row| row.get::<_, i64>(0)).ok();
    free_page_bytes(
        pragma("PRAGMA freelist_count")?,
        pragma("PRAGMA page_size")?,
    )
}

fn free_page_bytes(pages: i64, page_size: i64) -> Option<u64> {
    u64::try_from(pages)
        .ok()?
        .checked_mul(u64::try_from(page_size).ok()?)
}

/// A table's rowid high-water mark: one seek to the last leaf of its b-tree,
/// where `COUNT(*)` would read every page of a table that can hold gigabytes.
fn rowid_high_water_sql(table: &str) -> String {
    format!("SELECT MAX(rowid) FROM {table}")
}

/// `index.db` plus its `-wal`, or `None` when there is no index yet.
fn index_file_bytes(config: &Config) -> Option<u64> {
    let db_path = config.index_db_path();
    let mut wal = db_path.clone().into_os_string();
    wal.push("-wal");
    std::fs::metadata(&db_path)
        .ok()
        .map(|db| db.len() + std::fs::metadata(&wal).map(|w| w.len()).unwrap_or(0))
}

/// The index's `-wal` file alone: 0 when it is absent, `None` when there is
/// no index. A WAL that stays large means checkpoints are not keeping up
/// with the writes.
fn index_wal_bytes(config: &Config) -> Option<u64> {
    let db_path = config.index_db_path();
    std::fs::metadata(&db_path).ok()?;
    let mut wal = db_path.into_os_string();
    wal.push("-wal");
    Some(std::fs::metadata(&wal).map(|w| w.len()).unwrap_or(0))
}

/// The machine-level session log. In the cache dir, which every job on the
/// host shares, not the runtime dir a CI job deletes when it ends.
pub(crate) fn session_log_path(config: &Config) -> std::path::PathBuf {
    config.cache_dir.join("telemetry").join("sessions.jsonl")
}

/// Append `report` to the machine-level session log (`kache report
/// --record`): its summary and timing breakdown, plus what the host looked
/// like at that moment. Meant for the end of a CI job, before its runtime dir
/// and the events in it are deleted.
pub(crate) fn record_session(config: &Config, report: &crate::report::BuildReport) -> Result<()> {
    let mut loads = [0.0; 3];
    let written = crate::otel::sample_load_averages(&mut loads);
    let machine = crate::report::SessionMachine {
        load_1m: crate::otel::one_minute_load(written, loads[0]),
        cpus: std::thread::available_parallelism()
            .ok()
            .and_then(|n| u32::try_from(n.get()).ok()),
        index_bytes: index_file_bytes(config),
        store_max: config.max_size,
    };
    let record = crate::report::SessionRecord::from_report(report, machine);
    let path = session_log_path(config);
    crate::events::append_json_line(&path, &record)?;
    crate::events::rotate_if_needed(
        &path,
        config.event_log_max_size,
        config.event_log_keep_lines,
    )
}

/// Write cache counters as OTLP JSON for Kartero (`metrics.otlp.json` +
/// `schema_version`). Uses the running daemon when reachable; otherwise the
/// local store. Does not auto-start a daemon, so a finished bench dumps what
/// is already on disk instead of an empty new process.
/// Which sessions `kache telemetry push` sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimelineSelection {
    /// The session that finished last: what a CI post-step wants.
    Latest,
    /// Every session still in the logs.
    All,
    /// One session by id.
    Session(String),
}

/// Send build timeline records to the configured planner.
///
/// Records are advisory, so this reports problems and returns `Ok`: a CI
/// post-step must not fail a green job because a record did not land.
pub fn telemetry_push(
    config: &Config,
    selection: &TimelineSelection,
    labels: &[String],
    dry_run: bool,
) -> Result<()> {
    let labels = parse_labels(labels)?;
    let (records, events_seen, versions) = collect_timelines(config, selection, labels)?;
    if records.is_empty() {
        println!("{}", nothing_to_send(events_seen, &versions));
        return Ok(());
    }

    if dry_run {
        println!("{}", serde_json::to_string_pretty(&records)?);
        return Ok(());
    }

    let Some(planner) = crate::config::Config::load_planner_config() else {
        println!(
            "no planner configured; set KACHE_PLANNER_ENDPOINT to send {}",
            term::counted(records.len() as u64, "record", "records")
        );
        return Ok(());
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;
    for record in &records {
        match rt.block_on(crate::timeline_client::push_timeline(&planner, record)) {
            Ok(answer) => println!(
                "sent session {} ({}): {}",
                record.session_id,
                term::counted(record.units.len() as u64, "unit", "units"),
                answer.stored
            ),
            Err(error) => eprintln!("warning: session {} not sent: {error:#}", record.session_id),
        }
    }
    Ok(())
}

/// Why there was nothing to send.
///
/// Wrappers before kache 0.24 do not stamp a build session on their events, so
/// their logs cannot be grouped into builds. Saying that beats reporting an
/// empty log directory.
fn nothing_to_send(events_seen: usize, versions: &std::collections::BTreeSet<String>) -> String {
    if events_seen == 0 {
        return "no builds in the event log".to_string();
    }
    let versions: Vec<&str> = versions.iter().map(String::as_str).collect();
    format!(
        "{} in the log, none stamped with a build session: \
         the wrapper that wrote them ({}) predates session ids. Upgrade kache on the builder.",
        term::counted(events_seen as u64, "compile", "compiles"),
        if versions.is_empty() {
            "unknown version".to_string()
        } else {
            versions.join(", ")
        }
    )
}

/// Read the logs and build the records `selection` asks for, with what the log
/// held in case it produced nothing.
fn collect_timelines(
    config: &Config,
    selection: &TimelineSelection,
    labels: std::collections::BTreeMap<String, String>,
) -> Result<(
    Vec<kache_core::timeline::BuildTimeline>,
    usize,
    std::collections::BTreeSet<String>,
)> {
    let events = events::read_events(&config.event_log_path())?;
    let transfers = events::read_transfers(&config.transfer_log_path())?;
    let summaries = events::read_summaries(&config.summary_log_path())?;
    let env = crate::timeline::EnvSnapshot::from_env();
    let records = crate::timeline::build_timelines(&crate::timeline::TimelineInputs {
        events: &events,
        transfers: &transfers,
        summaries: &summaries,
        env: &env,
        labels,
        log: kache_core::timeline::LogLimits {
            event_log_max_size: config.event_log_max_size,
            event_log_keep_lines: config.event_log_keep_lines as u64,
        },
        kache_version: crate::VERSION.to_string(),
    });
    let versions = events
        .iter()
        .filter(|event| !event.version.is_empty())
        .map(|event| event.version.clone())
        .collect();
    Ok((select_timelines(records, selection), events.len(), versions))
}

/// Apply the selection to records the builder returned oldest first.
fn select_timelines(
    records: Vec<kache_core::timeline::BuildTimeline>,
    selection: &TimelineSelection,
) -> Vec<kache_core::timeline::BuildTimeline> {
    match selection {
        TimelineSelection::All => records,
        TimelineSelection::Latest => records.into_iter().next_back().into_iter().collect(),
        TimelineSelection::Session(wanted) => records
            .into_iter()
            .filter(|record| &record.session_id == wanted)
            .collect(),
    }
}

/// `--label key=value`, repeatable.
fn parse_labels(labels: &[String]) -> Result<std::collections::BTreeMap<String, String>> {
    labels
        .iter()
        .map(|label| {
            let (key, value) = label
                .split_once('=')
                .with_context(|| format!("label `{label}` is not key=value"))?;
            let key = key.trim();
            if key.is_empty() {
                anyhow::bail!("label `{label}` has an empty key");
            }
            Ok((key.to_string(), value.trim().to_string()))
        })
        .collect()
}

pub fn telemetry_write(
    config: &Config,
    dir: &std::path::Path,
    scenario: Option<&str>,
    phase: Option<&str>,
) -> Result<()> {
    let snap = match daemon::send_stats_request_options(
        config,
        false,
        false,
        None,
        Some(SinceWindow::DEFAULT),
    ) {
        Ok(resp) => StatsSnapshot {
            stores: resp.stores,
            total_size: resp.total_size,
            max_size: resp.max_size,
            entry_count: resp.entry_count,
            entries: resp.entries.unwrap_or_default(),
            event_stats: resp.events,
            daemon_connected: true,
            daemon_version: resp.version,
            daemon_build_epoch: resp.build_epoch,
            pending_uploads: resp.pending_uploads,
            active_downloads: resp.active_downloads,
            s3_concurrency_total: resp.s3_concurrency_total,
            s3_concurrency_used: resp.s3_concurrency_used,
            uploads_completed: resp.uploads_completed,
            uploads_failed: resp.uploads_failed,
            uploads_skipped: resp.uploads_skipped,
            uploads_suppressed: resp.uploads_suppressed,
            downloads_completed: resp.downloads_completed,
            downloads_failed: resp.downloads_failed,
            downloads_suppressed: resp.downloads_suppressed,
            remote_check_roundtrips: resp.remote_check_roundtrips,
            negative_hits: resp.negative_hits,
            negative_entries: resp.negative_entries,
            remote_degraded: resp.remote_degraded,
            bytes_uploaded: resp.bytes_uploaded,
            bytes_downloaded: resp.bytes_downloaded,
            recent_transfers: resp.recent_transfers,
            blob_stats: resp.blob_stats,
            recent_summaries: resp.recent_summaries,
            prefetch: resp.prefetch,
            in_flight: resp.in_flight,
            daemon_effective_config: resp.effective_config,
        },
        Err(_) => snapshot_from_direct_reads(config, false, "size", SinceWindow::DEFAULT, false),
    };
    crate::otel::write_otlp(
        dir,
        &otel_snapshot_from_stats(config, &snap),
        &machine_snapshot(config),
        crate::VERSION,
        scenario,
        phase,
    )?;
    eprintln!(
        "wrote {} and {}",
        dir.join(crate::otel::METRICS_FILE).display(),
        dir.join(crate::otel::SCHEMA_VERSION_FILE).display()
    );
    Ok(())
}

fn otel_snapshot_from_stats(config: &Config, snap: &StatsSnapshot) -> crate::otel::OtelSnapshot {
    crate::otel::OtelSnapshot {
        remote_kind: config
            .remote
            .as_ref()
            .map(|remote| remote.backend_kind())
            .unwrap_or("none"),
        store_max: snap.max_size,
        store_size: Some(snap.total_size),
        store_entries: Some(snap.entry_count as u64),
        pending_uploads: Some(snap.pending_uploads as u64),
        active_downloads: Some(snap.active_downloads as u64),
        s3_concurrency_total: snap.s3_concurrency_total as u64,
        s3_concurrency_used: snap.s3_concurrency_used as u64,
        uploads_completed: snap.uploads_completed,
        uploads_failed: snap.uploads_failed,
        uploads_skipped: snap.uploads_skipped,
        uploads_suppressed: snap.uploads_suppressed,
        downloads_completed: snap.downloads_completed,
        downloads_failed: snap.downloads_failed,
        downloads_suppressed: snap.downloads_suppressed,
        bytes_uploaded: snap.bytes_uploaded,
        bytes_downloaded: snap.bytes_downloaded,
        remote_check_roundtrips: snap.remote_check_roundtrips,
        negative_hits: snap.negative_hits,
        negative_entries: snap.negative_entries,
        remote_degraded: snap.remote_degraded,
        prefetch_downloads: snap.prefetch.downloads_completed,
        prefetch_bytes: snap.prefetch.bytes_downloaded,
        prefetch_keys_used: snap.prefetch.keys_used,
        prefetch_keys_cancelled: snap.prefetch.keys_cancelled,
        prefetch_keys_over_budget: snap.prefetch.keys_over_budget,
        prefetch_plans_advisory: snap.prefetch.plans_advisory,
        prefetch_plans_fallback: snap.prefetch.plans_fallback,
        prefetch_list_requests: snap.prefetch.list_requests_total,
        prefetch_list_failures: snap.prefetch.list_failures_total,
        prefetch_pack_requests: snap.prefetch.pack_requests_total,
        prefetch_v3_requests: snap.prefetch.v3_requests_total,
        prefetch_cancelled: snap.prefetch.cancelled,
        prefetch_last_plan_candidates: snap.prefetch.last_plan_candidates,
        prefetch_last_plan_wall_ms: snap.prefetch.last_plan_wall_ms,
    }
}

// ── kache stats ────────────────────────────────────────────────────────────

/// What `kache gc` does about a store over its limit.
const GC_EVICTS: &str = "`kache gc` evicts toward 90% of the limit; entries in recent use or \
                         waiting to be uploaded stay";

/// Why a store over its `limit` is there, and what brings it down. `held`
/// is the part a size sweep finds build outputs holding
/// ([`Store::held_bytes`]), none when it may evict the entries behind it.
fn over_limit_note(bytes: u64, held: u64, limit: u64, budget: HeldBytesBudget) -> String {
    if held == 0 {
        return GC_EVICTS.to_string();
    }
    let own = bytes.saturating_sub(held);
    let held = term::bytes(held);
    if budget == HeldBytesBudget::Counted {
        let note =
            format!("build outputs hold {held}, which eviction cannot free while they exist");
        return if own == 0 {
            note
        } else {
            format!("{note}. For the other {}: {GC_EVICTS}", term::bytes(own))
        };
    }
    let note = format!(
        "build outputs hold {held} that the limit leaves out; once they are removed, kache can evict it"
    );
    if store_over_limit(Some(own), limit) {
        format!(
            "{note}. The other {} is over the limit too: {GC_EVICTS}",
            term::bytes(own)
        )
    } else {
        note
    }
}

/// The `kache stats` row of a main store over its limit.
fn over_limit_row(disk: &crate::machine::DiskView, held: u64, config: &Config) -> StatsRow {
    let (bytes, limit) = (disk.store_bytes, disk.store_limit_bytes);
    let note = over_limit_note(bytes, held, limit, config.held_bytes_budget);
    (
        "Over limit",
        term::bytes(bytes.saturating_sub(limit)),
        // The other rows add the volume stores up.
        if config.volume_stores.is_empty() {
            note
        } else {
            format!("main store only: {note}")
        },
    )
}

fn cloned_targets_row(disk: &crate::machine::DiskView, config: &Config) -> Option<StatsRow> {
    let cloned = disk.cloned_into_targets_bytes;
    let snapshot = disk.snapshot_retained_bytes;
    if cloned == 0 && snapshot == 0 {
        return None;
    }
    let mut notes = vec!["private".to_string()];
    if cloned > 0 {
        // Every cloned blob counts here. The limit leaves out only those a
        // single entry keeps, so do not say that it leaves this figure out.
        notes.push(format!(
            "{} cloned into target/{}",
            term::bytes(cloned),
            if config.gc_evict_shared || config.held_bytes_budget == HeldBytesBudget::Counted {
                ", counted in the limit"
            } else {
                ", left out of the limit unless entries share it"
            }
        ));
    }
    if snapshot > 0 {
        notes.push(format!(
            "{} held only by filesystem snapshots",
            term::bytes(snapshot)
        ));
    }
    Some((
        "On disk",
        term::bytes(disk.disk_private_bytes),
        notes.join(", "),
    ))
}

/// The volume holding the cache: its size, what is free, and the free-space
/// floor below which kache recovers space.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(crate) struct VolumeView {
    total_bytes: u64,
    free_bytes: u64,
    /// `cache.auto_recover_min_free_bytes`; `0` means recovery is off.
    recovery_floor_bytes: u64,
    /// Free space is below a recovery floor that is set.
    below_floor: bool,
    /// Recovery also removes idle target directories
    /// (`cache.auto_recover_targets`), not only cache entries.
    recovers_targets: bool,
}

impl VolumeView {
    fn new(usage: kache_fs::VolumeUsage, floor: u64, targets: bool) -> Self {
        Self {
            total_bytes: usage.total,
            free_bytes: usage.free,
            recovery_floor_bytes: floor,
            below_floor: floor > 0 && usage.free < floor,
            recovers_targets: floor > 0 && targets,
        }
    }
}

/// The cache volume, `None` where its usage cannot be read.
fn volume_view(config: &Config, daemon: Option<&daemon::EffectiveConfig>) -> Option<VolumeView> {
    let (floor, targets) = recovery_in_effect(config, daemon);
    kache_fs::volume_usage(&config.cache_dir).map(|usage| VolumeView::new(usage, floor, targets))
}

/// The recovery floor and target switch in effect: the daemon's, which is
/// what evicts and removes, when it reports them; otherwise this process's.
fn recovery_in_effect(config: &Config, daemon: Option<&daemon::EffectiveConfig>) -> (u64, bool) {
    daemon
        .and_then(|daemon| {
            Some((
                daemon.auto_recover_min_free_bytes?,
                daemon.auto_recover_targets?,
            ))
        })
        .unwrap_or((
            config.auto_recover_min_free_bytes,
            config.auto_recover_targets,
        ))
}

fn volume_row(volume: &VolumeView) -> StatsRow {
    let used = volume.total_bytes.saturating_sub(volume.free_bytes);
    let percent = if volume.total_bytes == 0 {
        0
    } else {
        (used as u128 * 100 / volume.total_bytes as u128) as u64
    };
    let scope = if volume.recovers_targets {
        "cache and idle targets"
    } else {
        "cache only"
    };
    let recovery = if volume.recovery_floor_bytes == 0 {
        "free-space recovery off".to_string()
    } else if volume.below_floor {
        format!(
            "below the {} recovery floor · {scope}",
            term::bytes(volume.recovery_floor_bytes)
        )
    } else {
        format!(
            "recovery keeps {} free · {scope}",
            term::bytes(volume.recovery_floor_bytes)
        )
    };
    (
        "Volume",
        format!("{} free", term::bytes(volume.free_bytes)),
        format!(
            "of {} · {percent}% used · {recovery}",
            term::bytes(volume.total_bytes)
        ),
    )
}

/// Print a one-shot stats summary to stdout.
pub fn stats(
    config: &Config,
    provenance: &crate::config::ConfigFileProvenance,
    window: SinceWindow,
    json: bool,
) -> Result<()> {
    let snap = fetch_stats_snapshot(config, false, "size", window, true, true);

    // #689: the numbers below are daemon-first, so before rendering them say
    // when the daemon's effective config disagrees with this invocation's —
    // otherwise a config edit that has not reached the daemon masquerades as
    // "kache ignores config files".
    if let Some(eff) = &snap.daemon_effective_config {
        for warning in config_mismatch_warnings(config, provenance, eff) {
            eprintln!("{warning}");
        }
    }

    let main_store = snap.stores.first();
    let store_bytes = main_store
        .and_then(|s| s.blob_stats.as_ref())
        .or(snap.blob_stats.as_ref())
        .map(|s| s.total_blob_size)
        .unwrap_or(snap.total_size);
    let disk = crate::machine::disk_view(
        &config.store_dir(),
        store_bytes,
        main_store.map_or(snap.max_size, |s| s.max_size),
    );
    let volume = volume_view(config, snap.daemon_effective_config.as_ref());
    let host_config = host_config_in_effect(&crate::config::host_config_status());
    let machine = machine_snapshot(config);
    let lifetime = crate::savings::lifetime(config);
    let seed_bytes = crate::incremental_policy::seed_store_bytes(&config.cache_dir);

    if json {
        #[derive(serde::Serialize)]
        struct Body<'a> {
            disk: crate::machine::DiskView,
            /// The volume holding the cache. Absent where its usage cannot
            /// be read.
            #[serde(skip_serializing_if = "Option::is_none")]
            volume: Option<VolumeView>,
            stores: &'a [crate::store_view::StoreSummary],
            /// This machine's shared index (`index.db` plus `-wal`) and each
            /// table's largest rowid, as `kache telemetry write` reports them.
            /// The rowid grows with every insert and replacement; it is not
            /// a row count.
            #[serde(skip_serializing_if = "Option::is_none")]
            index_bytes: Option<u64>,
            /// The `-wal` file alone, also counted in `index_bytes`.
            #[serde(skip_serializing_if = "Option::is_none")]
            index_wal_bytes: Option<u64>,
            #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
            index_rowid_high_water: std::collections::BTreeMap<&'static str, u64>,
            /// Incremental sessions kept for seeding, in `incremental-seeds/`.
            /// Outside `cache.local_max_size`. Absent when there are none.
            #[serde(skip_serializing_if = "Option::is_none")]
            incremental_seed_bytes: Option<u64>,
            /// The last GC run, from `gc_stats.json`.
            #[serde(skip_serializing_if = "Option::is_none")]
            gc: Option<crate::report::GcStatsPersisted>,
            /// Totals since counting began: the savings ledger plus the
            /// event log. Absent while nothing is recorded.
            #[serde(skip_serializing_if = "Option::is_none")]
            lifetime: Option<crate::savings::Totals>,
            entries: usize,
            hit_rate_pct: f64,
            weighted_hit_rate_pct: Option<f64>,
            time_saved_ms: u64,
            hit_elapsed_ms: u64,
            miss_elapsed_ms: u64,
            total_elapsed_ms: u64,
            total_flight_wait_ms: u64,
            total_permit_wait_ms: u64,
            #[serde(skip_serializing_if = "Option::is_none")]
            longest_scheduler_wait: Option<&'a kache_core::scheduler::SchedulerWait>,
            local_hits: usize,
            /// Local hits restored from `[cache] readonly_store`; part of
            /// `local_hits`.
            readonly_hits: usize,
            prefetch_hits: usize,
            remote_hits: usize,
            dups: usize,
            misses: usize,
            daemon_connected: bool,
            daemon_version: String,
            daemon_epoch: u64,
            /// Whether the daemon skips remote uploads. Absent when no daemon
            /// answered or it predates the field.
            #[serde(skip_serializing_if = "Option::is_none")]
            daemon_remote_readonly: Option<bool>,
            /// Whole hours, rounded down (0 for a sub-hour window). Kept for
            /// consumers that predate `since_secs`.
            hours: u64,
            since_secs: u64,
            /// The window as requested: `15m`, `2h`, `24h`.
            since: String,
            #[serde(skip_serializing_if = "Option::is_none")]
            remote: Option<&'a str>,
            /// The host config file merged under the chosen one, when there is
            /// one in effect.
            #[serde(skip_serializing_if = "Option::is_none")]
            host_config: Option<&'a str>,
        }
        let hit_rate = count_hit_rate(&snap.event_stats);
        let remote = config.remote.as_ref().map(|r| r.describe());
        return crate::machine::emit(
            "stats",
            Body {
                disk: disk.clone(),
                volume,
                stores: &snap.stores,
                index_bytes: machine.index_bytes,
                index_wal_bytes: machine.wal_bytes,
                index_rowid_high_water: machine.rowid_high_water.iter().copied().collect(),
                incremental_seed_bytes: seed_bytes,
                gc: machine.gc.clone(),
                lifetime,
                entries: snap.entry_count,
                hit_rate_pct: hit_rate,
                weighted_hit_rate_pct: compile_weighted_hit_rate(&snap.event_stats),
                time_saved_ms: snap.event_stats.hit_compile_time_ms,
                hit_elapsed_ms: snap.event_stats.hit_elapsed_ms,
                miss_elapsed_ms: snap.event_stats.miss_elapsed_ms,
                total_elapsed_ms: snap.event_stats.total_elapsed_ms,
                total_flight_wait_ms: snap.event_stats.total_flight_wait_ms,
                total_permit_wait_ms: snap.event_stats.total_permit_wait_ms,
                longest_scheduler_wait: snap.event_stats.longest_scheduler_wait.as_ref(),
                local_hits: snap.event_stats.local_hits,
                readonly_hits: snap.event_stats.readonly_hits,
                prefetch_hits: snap.event_stats.prefetch_hits,
                remote_hits: snap.event_stats.remote_hits,
                dups: snap.event_stats.dups,
                misses: snap.event_stats.misses,
                daemon_connected: snap.daemon_connected,
                daemon_version: snap.daemon_version.clone(),
                daemon_epoch: snap.daemon_build_epoch,
                daemon_remote_readonly: snap
                    .daemon_effective_config
                    .as_ref()
                    .and_then(|eff| eff.remote_readonly),
                hours: window.hours(),
                since_secs: window.secs(),
                since: window.label(),
                remote: remote.as_deref(),
                host_config: host_config.as_deref(),
            },
            crate::machine::next_for_clones(&disk),
        );
    }

    let mut extras = StatsExtras {
        lifetime: lifetime_rows(lifetime.as_ref(), jiff::Zoned::now().date()),
        ..Default::default()
    };
    // Without a blob inventory the size is logical, not what is limited.
    let inventory = main_store.map_or(&snap.blob_stats, |s| &s.blob_stats);
    if inventory.is_some()
        && store_over_limit(Some(disk.store_bytes), disk.store_limit_bytes)
        && let Ok(held) = Store::open(config).and_then(|store| store.held_bytes())
    {
        extras.cache.push(over_limit_row(&disk, held, config));
    }
    extras.cache.extend(cloned_targets_row(&disk, config));
    extras.cache.extend(volume.as_ref().map(volume_row));
    let mut compact_machine = machine.clone();
    compact_machine.rowid_high_water.clear();
    extras.cache.extend(machine_rows(&compact_machine));
    extras.cache.extend(seed_bytes.map(seed_store_row));
    if let Some(path) = &host_config {
        extras
            .service
            .push(("Host config", path.clone(), String::new()));
    }
    for line in render_stats_with(&snap, config, window, &extras) {
        println!("{line}");
    }

    // Recent per-session prefetch summaries (#583 P0.5): the durable record
    // (survives daemon restarts) behind the live snapshot above. Keys/bytes
    // are daemon-visible lower bounds; join events.jsonl by session_id for
    // full attribution.
    for line in prefetch_session_lines(&snap.recent_summaries) {
        println!("{line}");
    }
    println!();
    println!("Details: `kache stats --full`");
    suggest_github_star(snap.event_stats.hit_compile_time_ms);
    Ok(())
}

/// Offer the link once per user configuration directory, after a cache win.
fn suggest_github_star(time_saved_ms: u64) {
    if time_saved_ms == 0
        || !std::io::stdin().is_terminal()
        || !std::io::stdout().is_terminal()
        || crate::policy::running_in_ci_with(|name| std::env::var(name).ok())
    {
        return;
    }

    let marker = crate::config::config_file_path().with_file_name("github-star-prompt-shown");
    let Some(dir) = marker.parent() else {
        return;
    };
    // Exclusive creation prevents concurrent reports from both showing it.
    if std::fs::create_dir_all(dir).is_ok() && std::fs::File::create_new(marker).is_ok() {
        println!(
            "\nDid Kache help? Star it on GitHub.\n{}",
            env!("CARGO_PKG_REPOSITORY")
        );
    }
}

/// Lines for the recent prefetch sessions, including the heading.
/// Empty when there are no summaries, so a quiet window stays quiet.
fn prefetch_session_lines(summaries: &[crate::events::BuildSummaryEvent]) -> Vec<String> {
    if summaries.is_empty() {
        return Vec::new();
    }
    let mut lines = vec![String::new(), "Prefetch sessions".to_string()];
    let body: Vec<Vec<String>> = summaries
        .iter()
        .rev()
        .take(5)
        .map(|s| {
            vec![
                s.ts.to_zoned(jiff::tz::TimeZone::system())
                    .strftime("%m-%d %H:%M")
                    .to_string(),
                if s.session_id.is_empty() {
                    "legacy".to_string()
                } else {
                    s.session_id.clone()
                },
                format!(
                    "{}/{}",
                    term::count(s.downloaded_keys),
                    term::count(s.candidate_keys)
                ),
                term::bytes(s.downloaded_bytes),
                term::count(s.used_keys),
                format!(
                    "{}, {} demanded, {}{}",
                    s.plan_source,
                    s.demanded_keys,
                    s.closure_reason,
                    summary_status_suffix(s.cancelled, s.incomplete)
                ),
            ]
        })
        .collect();
    use term::Align::{Left, Right};
    lines.extend(term::table(
        &["WHEN", "SESSION", "FETCHED", "BYTES", "USED", "PLAN"],
        &[Left, Left, Right, Right, Right, Left],
        &body,
    ));
    lines
}

fn summary_status_suffix(cancelled: bool, incomplete: bool) -> &'static str {
    match (cancelled, incomplete) {
        (false, false) => "",
        (true, false) => ", CANCELLED",
        (false, true) => ", INCOMPLETE (partial totals)",
        (true, true) => ", CANCELLED, INCOMPLETE (partial totals)",
    }
}

/// `kache stats` rows for the machine's shared index and GC record: what the
/// cache costs the host beyond its artifacts, and whether GC keeps up. Pure,
/// like [`render_stats`].
fn machine_rows(machine: &crate::otel::MachineSnapshot) -> Vec<StatsRow> {
    let mut rows = Vec::new();
    if let Some(bytes) = machine.index_bytes {
        let mut notes = Vec::new();
        if let Some(wal) = machine.wal_bytes {
            notes.push(format!("WAL {}", term::bytes(wal)));
        }
        // Each table's largest rowid: it grows with every insert and
        // replacement, so it shows where the index churns, not a row count.
        let mut tables = machine.rowid_high_water.clone();
        tables.sort_by_key(|&(_, rows)| std::cmp::Reverse(rows));
        let top: Vec<String> = tables
            .iter()
            .take(3)
            .map(|(table, rows)| format!("{table} {}", term::count(*rows)))
            .collect();
        if !top.is_empty() {
            notes.push(format!("rowid high-water: {}", top.join(", ")));
        }
        rows.push(("Index", term::bytes(bytes), notes.join(" · ")));
    }
    if let Some(gc) = &machine.gc {
        let source = if gc.source.is_empty() {
            "daemon"
        } else {
            gc.source.as_str()
        };
        let local = |recorded: &str| {
            kache_protocol::time::parse_rfc3339(recorded)
                .map(|at| {
                    at.to_zoned(jiff::tz::TimeZone::system())
                        .strftime("%b %d %H:%M")
                        .to_string()
                })
                .unwrap_or_else(|| recorded.to_string())
        };
        let when = local(&gc.last_run);
        let mut note = format!(
            "{source}, {} evicted",
            term::count(gc.entries_evicted as u64)
        );
        if let Some(last) = &gc.last_eviction {
            note.push_str(&format!(
                " (last evicted {}, {}, {})",
                term::count(last.entries_evicted as u64),
                term::bytes(last.bytes_freed),
                local(&last.at)
            ));
        }
        if gc.entries_failed > 0 {
            note.push_str(&format!(
                ", {} failed ({} lost the index write lock)",
                gc.entries_failed, gc.entries_locked
            ));
        }
        if gc.evict_write_ms > 0 {
            note.push_str(&format!(", {} ms in index writes", gc.evict_write_ms));
        }
        rows.push(("Last GC", when, note));
    }
    rows
}

/// The incremental sessions kept for seeding, which the cache limit leaves out.
fn seed_store_row(bytes: u64) -> StatsRow {
    (
        "Incremental seeds",
        term::bytes(bytes),
        "incremental-seeds/, outside the cache limit".to_string(),
    )
}

/// One `label   value   note` row of `kache stats`.
pub(crate) type StatsRow = term::Row<'static>;

/// Rows `kache stats` adds to the snapshot's sections from its own reads.
#[derive(Default)]
pub(crate) struct StatsExtras {
    pub(crate) lifetime: Vec<StatsRow>,
    pub(crate) cache: Vec<StatsRow>,
    pub(crate) service: Vec<StatsRow>,
}

/// [`render_stats_with`] without extra rows.
#[cfg(test)]
pub(crate) fn render_stats(
    snap: &StatsSnapshot,
    config: &Config,
    window: SinceWindow,
) -> Vec<String> {
    render_stats_with(snap, config, window, &StatsExtras::default())
}

/// The `kache stats` summary: a title, then the build, cache and service
/// sections on shared columns.
pub(crate) fn render_stats_with(
    snap: &StatsSnapshot,
    config: &Config,
    window: SinceWindow,
    extras: &StatsExtras,
) -> Vec<String> {
    let mut cache = cache_rows(snap, config);
    cache.extend(extras.cache.iter().cloned());
    let mut service = service_rows(snap, config);
    service.extend(extras.service.iter().cloned());
    let mut lines = vec![
        term::heading(format!("kache · last {window}")),
        String::new(),
    ];
    lines.extend(term::named_sections(&[
        ("Builds", build_rows(snap)),
        ("Lifetime", extras.lifetime.clone()),
        ("Storage", cache),
        ("Services", service),
    ]));
    lines
}

/// The `kache stats` section on lifetime totals, after the window's rows.
/// A total that is still zero gets no row, and the section is empty when
/// every total is. Dates are local, like the `Last GC` row.
fn lifetime_rows(
    totals: Option<&crate::savings::Totals>,
    today: jiff::civil::Date,
) -> Vec<StatsRow> {
    let Some(totals) = totals else {
        return Vec::new();
    };
    let mut rows = Vec::new();
    if totals.hits > 0 {
        rows.push((
            "Time saved",
            term::duration_ms(totals.hit_compile_time_ms),
            format!(
                "compile work avoided over {} {}",
                term::count(totals.hits),
                if totals.hits == 1 { "hit" } else { "hits" }
            ),
        ));
    }
    if totals.zero_copy_bytes + totals.copied_bytes > 0 {
        rows.push((
            "No-copy",
            term::bytes(totals.zero_copy_bytes),
            format!(
                "restored without copying, {} copied",
                term::bytes(totals.copied_bytes)
            ),
        ));
    }
    if totals.pruned_bytes() > 0 {
        rows.push((
            "Pruned",
            term::bytes(totals.pruned_bytes()),
            format!(
                "{} automatically, {} on request",
                term::bytes(totals.pruned_automatic_bytes),
                term::bytes(totals.pruned_requested_bytes)
            ),
        ));
    }
    if rows.is_empty() {
        return rows;
    }
    let since = totals.since.to_zoned(jiff::tz::TimeZone::system()).date();
    rows.insert(0, ("Since", since_label(since, today), String::new()));
    rows
}

/// `Sep 12`, with the year when it is not this year's.
fn since_label(since: jiff::civil::Date, today: jiff::civil::Date) -> String {
    if since.year() == today.year() {
        since.strftime("%b %d").to_string()
    } else {
        since.strftime("%b %d %Y").to_string()
    }
}

/// How many local hits the read-only store served; empty when none did.
fn readonly_hits_note(readonly_hits: usize) -> String {
    if readonly_hits == 0 {
        return String::new();
    }
    format!(
        "{} of the local hits from the read-only store",
        term::count(readonly_hits as u64)
    )
}

/// Hit rate, source counts, weighted hit rate, time saved and miss time.
fn build_rows(snap: &StatsSnapshot) -> Vec<StatsRow> {
    let es = &snap.event_stats;
    let hits = es.local_hits + es.prefetch_hits + es.remote_hits;
    let total = hits + es.dups + es.misses;
    let from_cache = if total == 0 {
        "no builds in this window".to_string()
    } else {
        format!(
            "{} of {} from cache",
            term::count(hits as u64),
            term::counted(total as u64, "crate", "crates")
        )
    };
    let mut rows = vec![
        ("Hit rate", term::percent(count_hit_rate(es)), from_cache),
        (
            "Sources",
            format!(
                "local {} · prefetch {} · remote {} · dup {} · miss {}",
                term::count(es.local_hits as u64),
                term::count(es.prefetch_hits as u64),
                term::count(es.remote_hits as u64),
                term::count(es.dups as u64),
                term::count(es.misses as u64),
            ),
            readonly_hits_note(es.readonly_hits),
        ),
    ];
    if let Some(weighted) = compile_weighted_hit_rate(es) {
        rows.push((
            "By time",
            term::percent(weighted),
            "compile time served from cache".to_string(),
        ));
    }
    rows.push(if es.hit_compile_time_ms > 0 {
        (
            "Time saved",
            term::duration_ms(es.hit_compile_time_ms),
            "compile work avoided".to_string(),
        )
    } else {
        ("Time saved", "none yet".to_string(), String::new())
    });
    if es.total_elapsed_ms > 0 {
        let miss_share = (es.miss_elapsed_ms as f64 / es.total_elapsed_ms as f64) * 100.0;
        rows.push((
            "Miss time",
            term::duration_ms(es.miss_elapsed_ms),
            format!("{} of wrapper time", term::percent(miss_share)),
        ));
    }
    if let Some(wait) = &es.longest_scheduler_wait {
        rows.push((
            "Longest scheduler wait",
            term::duration_ms(wait.elapsed_ms()),
            crate::report::scheduler_wait_note(wait),
        ));
    }
    rows
}

/// Parenthetical for a cap that is the disk-share budget, matching
/// [`crate::config::describe_max_size`].
///
/// One store whose cap equals that budget says `5% of <disk>, floor 5.0 GiB,
/// cap 100.0 GiB`, or `default; disk size unknown` when the probe failed. Any
/// other cap, and a summary that covers more than one store, stays unlabeled.
fn cache_limit_note(
    store_count: usize,
    max_size: u64,
    filesystem_bytes: Option<u64>,
    share: Option<u64>,
) -> String {
    if store_count > 1 {
        return String::new();
    }
    let derived = crate::config::disk_share_budget_with(filesystem_bytes, share);
    if max_size != derived {
        return String::new();
    }
    match filesystem_bytes.filter(|&bytes| bytes > 0) {
        Some(total) => format!(" ({})", crate::config::disk_share_note_with(total, share)),
        None => " (default; disk size unknown)".to_string(),
    }
}

/// The store, each extra store, and content dedup.
fn cache_rows(snap: &StatsSnapshot, config: &Config) -> Vec<StatsRow> {
    let note = cache_limit_note(
        snap.stores.len(),
        snap.max_size,
        crate::cache_fs::probe(&config.cache_dir).total_bytes,
        config.max_share,
    );
    let mut rows = vec![
        (
            "Cache",
            term::bytes(
                snap.blob_stats
                    .as_ref()
                    .map_or(snap.total_size, |stats| stats.total_blob_size),
            ),
            format!(
                "{} · {}",
                if snap.blob_stats.is_some() {
                    "blob bytes"
                } else {
                    "logical (blob size unavailable)"
                },
                term::counted(snap.entry_count as u64, "entry", "entries")
            ),
        ),
        (
            "Limit",
            term::bytes(snap.max_size),
            format!("registered blob budget{note}"),
        ),
    ];
    for store in &snap.stores {
        if let Some(error) = &store.error {
            rows.push((
                "Store",
                "unavailable".to_string(),
                format!("{} ({error})", term::home_path(&store.path)),
            ));
        } else if snap.stores.len() > 1 {
            rows.push((
                "Store",
                term::bytes(
                    store
                        .blob_stats
                        .as_ref()
                        .map_or(store.bytes, |stats| stats.total_blob_size),
                ),
                format!(
                    "{} · of {} · {} · {}",
                    if store.blob_stats.is_some() {
                        "blob bytes"
                    } else {
                        "logical (blob size unavailable)"
                    },
                    term::bytes(store.max_size),
                    term::counted(store.entries as u64, "entry", "entries"),
                    term::home_path(&store.path)
                ),
            ));
        }
    }
    if let Some(blob_stats) = snap
        .blob_stats
        .as_ref()
        .filter(|stats| stats.total_blobs > 0 || stats.total_logical_size > 0)
    {
        let savings_pct = if blob_stats.total_logical_size > 0 {
            blob_stats.savings as f64 / blob_stats.total_logical_size as f64 * 100.0
        } else {
            0.0
        };
        rows.push((
            "Dedup",
            term::counted(blob_stats.total_blobs as u64, "blob", "blobs"),
            format!(
                "{} logical, {savings_pct:.1}% saved",
                term::bytes(blob_stats.total_logical_size)
            ),
        ));
    }
    rows
}

/// The daemon, the remote, and remote traffic when there is any.
fn service_rows(snap: &StatsSnapshot, config: &Config) -> Vec<StatsRow> {
    let mut rows: Vec<StatsRow> = Vec::new();
    // Daemon status
    if snap.daemon_connected {
        let mismatch =
            if crate::daemon::client_version_is_newer(crate::VERSION, &snap.daemon_version) {
                " · older release; upgrade available"
            } else {
                ""
            };
        // Name the config file the daemon loaded (#689): the store cap and
        // policy lines describe THAT file, which need not be the one this
        // invocation resolved.
        let config_note = snap
            .daemon_effective_config
            .as_ref()
            .map(|eff| {
                format!(
                    " · {}",
                    term::home_path(std::path::Path::new(&eff.config_path))
                )
            })
            .unwrap_or_default();
        rows.push((
            "Daemon",
            if snap.daemon_version.is_empty() {
                "release unknown".into()
            } else {
                format!("v{}", snap.daemon_version)
            },
            format!("running{config_note}{mismatch}"),
        ));
    } else {
        rows.push(("Daemon", "offline".to_string(), String::new()));
    }

    // Remote state belongs to the daemon just like the counters above it.
    // Fall back to this process only for an older daemon, and label the guess.
    let (remote_status, daemon_has_remote, remote_source) = match &snap.daemon_effective_config {
        Some(eff) => (
            remote_status(
                eff.remote_description.as_deref(),
                eff.local_only,
                eff.remote_error.as_deref(),
            ),
            eff.remote_description.is_some(),
            "",
        ),
        None => (
            remote_status(
                config
                    .remote
                    .as_ref()
                    .map(|remote| remote.describe())
                    .as_deref(),
                config.local_only,
                config.remote_error.as_deref(),
            ),
            config.remote.is_some(),
            if snap.daemon_connected {
                " [client config — daemon did not report its remote state]"
            } else {
                ""
            },
        ),
    };
    // A daemon keeps the read-only setting it started with, so its mode can
    // differ from this process's.
    let remote_readonly = match &snap.daemon_effective_config {
        Some(eff) => eff.remote_readonly == Some(true),
        None => config.remote_readonly,
    };
    // The Remote row stays the bare description: kache-action compares the
    // rest of that line with the remote it configured.
    rows.push((
        "Remote",
        format!("{remote_status}{remote_source}"),
        String::new(),
    ));
    if daemon_has_remote && remote_readonly {
        rows.push((
            "Uploads",
            "off".to_string(),
            "the daemon is read-only and skips remote writes".to_string(),
        ));
    }

    // Remote resilience (kunobi-ninja/kache#327, #564): breaker state and
    // negative-cache effectiveness (hits avoided vs. round trips paid). Shown
    // only once the daemon has remote-check traffic to report, so existing
    // output stays unchanged for quiet or local-only setups.
    if snap.daemon_connected && config.remote.is_some() && has_remote_resilience_activity(snap) {
        let degraded = if snap.remote_degraded {
            ", DEGRADED: reads suppressed, uploads deferred"
        } else {
            ""
        };
        rows.push((
            "Resilience",
            format!("{} round trips", term::count(snap.remote_check_roundtrips)),
            format!(
                "{} negative-cache hits ({} remembered), {} restores suppressed, {} uploads deferred{degraded}",
                term::count(snap.negative_hits),
                term::count(snap.negative_entries),
                term::count(snap.downloads_suppressed),
                term::count(snap.uploads_suppressed),
            ),
        ));
    }

    // Prefetch/planning baseline (#485 Phase 0). Shown only when the daemon
    // has something to report, so local-only output stays unchanged.
    let pf = &snap.prefetch;
    // The policy line states what the DAEMON is doing, so it renders the
    // daemon's effective policy (#652/#689) — this process's config may say
    // "disabled" while a long-lived daemon is still LISTing and planning.
    // Only a daemon too old to report a policy falls back to client config,
    // labeled, because then the line is a guess rather than a daemon fact.
    let (prefetch_enabled, prefetch_source) = match &snap.daemon_effective_config {
        Some(eff) => (eff.prefetch_enabled, ""),
        None => (
            config.prefetch_enabled,
            " [client config — daemon did not report its policy]",
        ),
    };
    let key_listing = match &snap.daemon_effective_config {
        Some(eff) => eff.remote_key_listing,
        None => config.remote_key_listing,
    };
    if snap.daemon_connected && daemon_has_remote && !key_listing {
        rows.push((
            "Listing",
            "off".to_string(),
            "reads need only GetObject; `remote_key_listing = true` lists keys".to_string(),
        ));
    }
    if snap.daemon_connected && daemon_has_remote && !prefetch_enabled {
        rows.push((
            "Prefetch",
            "disabled".to_string(),
            format!("exact remote lookup and uploads stay on{prefetch_source}"),
        ));
    } else if snap.daemon_connected
        && (pf.downloads_completed > 0
            || pf.plans_advisory + pf.plans_fallback > 0
            || pf.last_list_key_count > 0)
    {
        let used_pct = if pf.downloads_completed > 0 {
            (pf.keys_used as f64 / pf.downloads_completed as f64) * 100.0
        } else {
            0.0
        };
        let cancelled = if pf.cancelled { ", CANCELLED" } else { "" };
        rows.push((
            "Prefetch",
            format!("{} downloads", term::count(pf.downloads_completed)),
            format!(
                "{}, {} used ({used_pct:.0}%), {} cancelled{cancelled}",
                term::bytes(pf.bytes_downloaded),
                term::count(pf.keys_used),
                term::count(pf.keys_cancelled),
            ),
        ));
        rows.push((
            "Planning",
            format!("{} advisory", term::count(pf.plans_advisory)),
            format!(
                "{} fallback plans, last had {} candidates",
                term::count(pf.plans_fallback),
                term::count(pf.last_plan_candidates)
            ),
        ));
        if pf.pack_requests_total + pf.v3_requests_total > 0 {
            rows.push((
                "Transport",
                format!("{} pack requests", term::count(pf.pack_requests_total)),
                format!(
                    "{}; v3 {} requests, {}; {} validation failures, {} v3 fallbacks",
                    term::bytes(pf.pack_bytes_downloaded),
                    term::count(pf.v3_requests_total),
                    term::bytes(pf.v3_bytes_downloaded),
                    term::count(pf.pack_validation_failures),
                    term::count(pf.pack_fallback_entries),
                ),
            ));
        }
        if pf.last_plan_wall_ms > 0 {
            rows.push((
                "Plan time",
                format!("{} ms", pf.last_plan_wall_ms),
                format!("last plan; {} ms in all", pf.plan_wall_ms_total),
            ));
        }
        if pf.last_list_key_count > 0 {
            let (refresh_secs, refresh_source) = match &snap.daemon_effective_config {
                Some(eff) => (eff.remote_key_cache_refresh_secs, ""),
                None => (
                    config.remote_key_cache_refresh_secs,
                    "; client config — daemon did not report its cadence",
                ),
            };
            let refresh = if refresh_secs == 0 {
                "one initial population; periodic refresh disabled".to_string()
            } else {
                format!("refreshes every {refresh_secs}s")
            };
            rows.push((
                "Key LIST",
                term::counted(pf.last_list_key_count, "key", "keys"),
                format!(
                    "in {} ms ({refresh}{refresh_source})",
                    pf.last_list_duration_ms
                ),
            ));
        }
        // Cumulative LIST cost (#583 P0.5): the totals the P3 decision gate
        // reads. Rendered only once refreshes have happened.
        if pf.list_requests_total > 0 {
            rows.push((
                "LIST total",
                term::counted(pf.list_requests_total, "request", "requests"),
                format!(
                    "{} failed, {} ms, {} returned",
                    term::count(pf.list_failures_total),
                    pf.list_duration_ms_total,
                    term::counted(pf.list_keys_total, "key", "keys"),
                ),
            ));
        }
        if pf.dedup_join_waits > 0 {
            rows.push((
                "Join wait",
                format!("{} waits", term::count(pf.dedup_join_waits)),
                format!(
                    "{} ms in all, waiting on a download already in flight",
                    pf.dedup_join_wait_ms
                ),
            ));
        }
    }

    rows
}

fn has_remote_resilience_activity(snap: &StatsSnapshot) -> bool {
    snap.remote_check_roundtrips > 0
        || snap.negative_hits > 0
        || snap.downloads_suppressed > 0
        || snap.uploads_suppressed > 0
        || snap.remote_degraded
}

/// Credential-free remote state rendered by both the client config fallback
/// and the daemon's effective-config snapshot.
fn remote_status(
    remote_description: Option<&str>,
    local_only: bool,
    remote_error: Option<&str>,
) -> String {
    if let Some(remote) = remote_description {
        remote.to_string()
    } else if local_only {
        "local-only mode (remote + planner ignored)".to_string()
    } else if let Some(reason) = remote_error {
        format!("MISCONFIGURED — {reason}")
    } else {
        "not configured".to_string()
    }
}

/// One warning line per rendered stats field where this process's resolved
/// config disagrees with the daemon's effective config
/// (kunobi-ninja/kache#689). Each line names both values and both sources, so
/// "the daemon shows 50 GiB after I set 117 GiB" reads as the config-delivery
/// problem it is, never as "kache ignores config files". Empty when the two
/// agree. Config provenance is itself meaningful: different resolved paths
/// warn even when their current rendered values happen to match.
/// Pure (no I/O) so every divergence branch is unit-testable without a daemon.
pub(crate) fn config_mismatch_warnings(
    config: &Config,
    provenance: &crate::config::ConfigFileProvenance,
    eff: &daemon::EffectiveConfig,
) -> Vec<String> {
    let daemon_side = format!(
        "daemon (started {}, config {})",
        format_epoch_ms_utc(eff.started_at_ms),
        eff.config_path
    );
    let client_side = format!("this process's config ({})", provenance.path.display());
    let remedy = format!(
        "the daemon's value is in effect; edit its watched config ({}) and let it restart; \
         environment overrides require restarting it from an environment it inherits",
        eff.config_path
    );

    let mut warnings = Vec::new();
    if eff.config_path != provenance.path.display().to_string() {
        warnings.push(format!(
            "warning: daemon loaded config {}; this process resolved {} — values may diverge; \
             edit the daemon's watched config to apply persistent changes",
            eff.config_path,
            provenance.path.display(),
        ));
    } else if eff
        .config_fingerprint
        .as_deref()
        .is_some_and(|fingerprint| fingerprint != provenance.fingerprint)
    {
        warnings.push(format!(
            "warning: daemon and this process read different snapshots of config {} — the \
             daemon's loaded values remain in effect until its watched-file restart completes",
            eff.config_path,
        ));
    }
    if eff.max_size != config.max_size {
        warnings.push(format!(
            "warning: {daemon_side} has local_max_size={}; {client_side} says {} — {remedy}",
            ByteSize(eff.max_size),
            ByteSize(config.max_size),
        ));
    }
    if eff.cache_dir != config.cache_dir.display().to_string() {
        warnings.push(format!(
            "warning: {daemon_side} has local_store={}; {client_side} says {} — the daemon's \
             numbers describe ITS store; {remedy}",
            eff.cache_dir,
            config.cache_dir.display(),
        ));
    }
    if !eff.runtime_dir.is_empty() && eff.runtime_dir != config.runtime_dir.display().to_string() {
        warnings.push(format!(
            "warning: {daemon_side} has runtime_dir={}; {client_side} says {} — {remedy}",
            eff.runtime_dir,
            config.runtime_dir.display(),
        ));
    }
    if eff.prefetch_enabled != config.prefetch_enabled {
        warnings.push(format!(
            "warning: {daemon_side} has prefetch_enabled={}; {client_side} says {} — {remedy}",
            eff.prefetch_enabled, config.prefetch_enabled,
        ));
    }
    if eff.remote_key_listing != config.remote_key_listing {
        warnings.push(format!(
            "warning: {daemon_side} has remote_key_listing={}; {client_side} says {} — {remedy}",
            eff.remote_key_listing, config.remote_key_listing,
        ));
    }
    let daemon_remote = remote_status(
        eff.remote_description.as_deref(),
        eff.local_only,
        eff.remote_error.as_deref(),
    );
    let client_remote = remote_status(
        config
            .remote
            .as_ref()
            .map(|remote| remote.describe())
            .as_deref(),
        config.local_only,
        config.remote_error.as_deref(),
    );
    if daemon_remote != client_remote {
        warnings.push(format!(
            "warning: {daemon_side} has remote={daemon_remote}; {client_side} says \
             {client_remote} — {remedy}"
        ));
    }
    if (eff.remote_description.is_some() || config.remote.is_some())
        && eff.remote_key_cache_refresh_secs != config.remote_key_cache_refresh_secs
    {
        warnings.push(format!(
            "warning: {daemon_side} has remote_key_cache_refresh_secs={}; {client_side} says {} \
             — {remedy}",
            eff.remote_key_cache_refresh_secs, config.remote_key_cache_refresh_secs,
        ));
    }
    // Only this direction loses uploads: read-only clients never send any.
    if eff.remote_readonly == Some(true) && config.remote.is_some() && !config.remote_readonly {
        warnings.push(format!(
            "warning: {daemon_side} is read-only; {client_side} is writable, so the daemon skips \
             this process's uploads. Run `kache daemon restart` from this environment; an \
             installed service takes the setting from its own environment and config"
        ));
    }
    if let Some(limit) = eff.restore_max_size
        && limit != config.restore_max_size
    {
        warnings.push(format!(
            "warning: {daemon_side} has restore_max_size={}; {client_side} says {} — {remedy}",
            bytesize::ByteSize(limit),
            bytesize::ByteSize(config.restore_max_size)
        ));
    }
    if let Some(floor) = eff.auto_recover_min_free_bytes
        && floor != config.auto_recover_min_free_bytes
    {
        warnings.push(format!(
            "warning: {daemon_side} has auto_recover_min_free_bytes={floor}; {client_side} says {} — {remedy}",
            config.auto_recover_min_free_bytes
        ));
    }
    if let Some(targets) = eff.auto_recover_targets
        && targets != config.auto_recover_targets
    {
        warnings.push(format!(
            "warning: {daemon_side} has auto_recover_targets={targets}; {client_side} says {} — {remedy}",
            config.auto_recover_targets
        ));
    }
    warnings
}

/// Format a Unix-millisecond timestamp as a short UTC datetime for the
/// mismatch warnings; `0` (an old daemon's serde default) stays honest as
/// "unknown time" instead of claiming 1970.
fn format_epoch_ms_utc(ms: u64) -> String {
    if ms == 0 {
        return "unknown time".to_string();
    }
    jiff::Timestamp::from_millisecond(ms as i64)
        .map(|dt| dt.strftime("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|_| "unknown time".to_string())
}

// ── kache report ──────────────────────────────────────────────────────────

pub fn stats_last_build(
    config: &Config,
    root: Option<std::path::PathBuf>,
    json: bool,
) -> Result<()> {
    let filter = crate::report::ReportFilter {
        root,
        last_build: true,
    };
    let report =
        crate::report::generate_report_with_filter(config, SinceWindow::DEFAULT, 10, &filter)?;
    // `--record` takes the full-report path. This summary is what
    // `kache stats --last-build` prints, and a host that set
    // `record_sessions` still needs the session written.
    let recorded = if config.record_sessions {
        record_session(config, &report)
    } else {
        Ok(())
    };
    let printed = if json {
        #[derive(serde::Serialize)]
        struct Body {
            report: crate::report::BuildReport,
        }
        crate::machine::emit("stats", Body { report }, Vec::new())
    } else {
        println!("{}", crate::report::format_text(&report));
        suggest_github_star(report.summary.time_saved_ms);
        Ok(())
    };
    if let Err(error) = recorded {
        eprintln!("warning: this session was not recorded: {error:#}");
    }
    printed
}

/// The full build report's output formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum ReportFormat {
    Text,
    Json,
    #[value(alias = "md")]
    Markdown,
    #[value(alias = "gh")]
    Github,
    /// Perfetto / Chrome trace JSON
    #[value(aliases = ["perfetto", "chrome-trace"])]
    Trace,
}

impl ReportFormat {
    pub fn name(self) -> &'static str {
        match self {
            ReportFormat::Text => "text",
            ReportFormat::Json => "json",
            ReportFormat::Markdown => "markdown",
            ReportFormat::Github => "github",
            ReportFormat::Trace => "trace",
        }
    }
}

pub fn report(
    config: &Config,
    format: ReportFormat,
    window: SinceWindow,
    filter: crate::report::ReportFilter,
    output: Option<std::path::PathBuf>,
    top: usize,
    record: bool,
    redact: bool,
) -> Result<()> {
    let mut report = if filter.root.is_some() || filter.last_build {
        crate::report::generate_report_with_filter(config, window, top, &filter)?
    } else {
        crate::report::generate_report(config, window, top)?
    };

    // Record the unredacted report. Redaction is for the copy being shared.
    let recorded = if record || config.record_sessions {
        record_session(config, &report)
    } else {
        Ok(())
    };
    let terms = if redact {
        let home = dirs::home_dir().unwrap_or_default();
        let terms = crate::report::redaction_terms(&report, &[&config.cache_dir, &home]);
        crate::report::redact_report(&mut report);
        terms
    } else {
        Vec::new()
    };

    let text = match format {
        ReportFormat::Json => crate::report::format_json(&report)?,
        ReportFormat::Trace => crate::report::format_trace_json(&report)?,
        ReportFormat::Markdown => crate::report::format_markdown(&report),
        ReportFormat::Github => crate::report::format_github(&report),
        ReportFormat::Text => {
            let mut text = crate::report::format_text(&report);
            let mut machine = machine_snapshot(config);
            machine.gc = None;
            let diagnostics =
                term::named_sections(&[("Index diagnostics", machine_rows(&machine))]);
            if !diagnostics.is_empty() {
                text.push_str("\n\n");
                text.push_str(&diagnostics.join("\n"));
            }
            text
        }
    };
    let text = crate::report::scrub(&text, &terms);

    if let Some(path) = output {
        std::fs::write(&path, term::strip_sgr(&text))
            .with_context(|| format!("writing report to {}", path.display()))?;
        eprintln!("Report written to {}", path.display());
        if crate::machine::is_json() {
            #[derive(serde::Serialize)]
            struct Written {
                output: std::path::PathBuf,
                format: String,
            }
            crate::machine::emit(
                crate::machine::command(),
                Written {
                    output: path,
                    format: format.name().into(),
                },
                Vec::new(),
            )?;
        }
    } else if crate::machine::is_json() {
        // The standalone report already has schema_version. Keep all its
        // fields while adding the common command and success metadata.
        let mut body = serde_json::to_value(&report)?;
        body.as_object_mut()
            .context("report is not an object")?
            .remove("schema_version");
        crate::report::scrub_json(&mut body, &terms);
        crate::machine::emit(crate::machine::command(), body, Vec::new())?;
    } else {
        println!("{text}");
        if crate::machine::command() == "stats" && matches!(format, ReportFormat::Text) && !redact {
            suggest_github_star(report.summary.time_saved_ms);
        }
    }

    if let Err(e) = recorded {
        eprintln!("warning: this session was not recorded: {e:#}");
    }

    Ok(())
}

// ── kache why-miss ─────────────────────────────────────────────────────────

/// Format a SQLite datetime string (e.g. "2024-03-12 10:30:00") as a
/// human-readable relative time like "2h ago", "3d ago", etc.
fn format_relative_time(sqlite_dt: &str) -> String {
    let parsed = jiff::civil::DateTime::strptime("%Y-%m-%d %H:%M:%S", sqlite_dt)
        .ok()
        .and_then(|civil| civil.to_zoned(jiff::tz::TimeZone::UTC).ok())
        .map(|zoned| zoned.timestamp());

    match parsed {
        Some(dt) => {
            let dur = jiff::Timestamp::now().duration_since(dt);
            let secs = dur.as_secs().max(0);
            if secs < 60 {
                "just now".to_string()
            } else if secs < 3600 {
                format!("{}m ago", secs / 60)
            } else if secs < 86400 {
                format!("{}h ago", secs / 3600)
            } else {
                format!("{}d ago", secs / 86400)
            }
        }
        None => sqlite_dt.to_string(),
    }
}

/// Diagnose cache misses for a specific crate by inspecting the event log
/// and the local store.
/// The store-failure banner for [`why_miss`], or `None` when the compile was
/// stored normally (kunobi-ninja/kache#629).
///
/// A compile that ran and could not be stored answers the question outright, and
/// it outranks key comparisons: nothing was written for a later build to match.
/// The terminal keeps the established `NOT CACHED` heading for this failure.
fn store_failure_banner(miss: &crate::events::BuildEvent) -> Option<String> {
    if miss.store_error.is_empty() {
        return None;
    }
    Some(format!(
        "  NOT CACHED: this compile ran and its outputs failed to store, so the crate\n  \
         misses on every build until the cause is fixed.\n    \
         reason: {}",
        miss.store_error
    ))
}

/// The exact-key lookup-rejection diagnosis for [`why_miss`].
///
/// Without this persisted pre-compile reason, a replacement entry written
/// under the same key makes the current store look like a successful cold
/// population. With other entries present, the old fallback was worse: it
/// claimed a key mismatch even though lookup found the exact key (#655).
fn lookup_rejection_banner(
    miss: &crate::events::BuildEvent,
    same_key_present: bool,
) -> Option<String> {
    if miss.lookup_rejection.is_empty() {
        return None;
    }
    let replacement = if same_key_present {
        "currently present under the same key"
    } else {
        "not currently present in the local store"
    };
    Some(format!(
        "  matching key was found but rejected before restore\n    \
         reason: {}\n    \
         replacement: {replacement}",
        miss.lookup_rejection
    ))
}

/// Conservative fallback for events written before lookup rejections were
/// persisted. Seeing the same non-empty key earlier proves that the miss was
/// not caused by different inputs, but old logs cannot distinguish cleanup,
/// eviction, corruption, or rejection.
fn legacy_repeated_same_key_banner(
    miss: &crate::events::BuildEvent,
    prior_same_key_miss: bool,
) -> Option<&'static str> {
    if miss.schema >= 15 || !miss.lookup_rejection.is_empty() || !prior_same_key_miss {
        return None;
    }
    Some(
        "  repeated miss for the same cache key\n    \
         this older event did not record whether the entry was absent, evicted, invalid, or rejected\n    \
         the miss was not caused by a cache-key change",
    )
}

pub fn why_miss(config: &Config, crate_name: &str, json: bool) -> Result<()> {
    let all_events = events::read_events(&config.event_log_path())?;
    let crate_events: Vec<_> = all_events
        .iter()
        .filter(|e| e.crate_name == crate_name)
        .collect();

    if crate_events.is_empty() {
        if json {
            #[derive(serde::Serialize)]
            struct Body<'a> {
                crate_name: &'a str,
                diagnosis: &'static str,
            }
            return crate::machine::emit(
                "explain",
                Body {
                    crate_name,
                    diagnosis: "no_events",
                },
                vec![crate::machine::NextAction {
                    argv: vec![
                        "cargo".into(),
                        "build".into(),
                        "-p".into(),
                        crate_name.into(),
                    ],
                    why: "no wrapper events yet; build the crate first".into(),
                }],
            );
        }
        println!("No events for `{crate_name}` yet. Build it first: `cargo build -p {crate_name}`");
        return Ok(());
    }

    let inventory = crate::store_view::read(config, true, "name")?;
    let all_entries = inventory.entries;
    let stored: Vec<_> = all_entries
        .iter()
        .filter(|e| e.crate_name == crate_name)
        .collect();

    // ── Find last entry miss ───────────────────────────────────────────
    let last_miss = crate_events.iter().rev().find(|e| {
        matches!(
            e.result,
            events::EventResult::Dup | events::EventResult::Miss
        )
    });
    // The newest event decides: a compile kache passed through after the
    // last miss means the crate is not cached now, whatever that miss stored.
    let latest_uncached = latest_uncached_compile(&crate_events);

    if last_miss.is_none() {
        if json {
            #[derive(serde::Serialize)]
            struct Body<'a> {
                crate_name: &'a str,
                diagnosis: &'static str,
                stored_entries: usize,
                store_dirs: Vec<&'a std::path::Path>,
                stores: &'a [crate::store_view::StoreSummary],
                latest_uncached_compile: Option<UncachedCompile<'a>>,
            }
            return crate::machine::emit(
                "explain",
                Body {
                    crate_name,
                    diagnosis: if latest_uncached.is_some() {
                        "not_cached"
                    } else if crate_events.iter().any(|event| {
                        matches!(
                            event.result,
                            events::EventResult::LocalHit
                                | events::EventResult::RemoteHit
                                | events::EventResult::PrefetchHit
                        )
                    }) {
                        "all_hits"
                    } else {
                        "no_cache_lookups"
                    },
                    stored_entries: stored.len(),
                    store_dirs: stored
                        .iter()
                        .flat_map(|e| e.store_dirs.iter().map(std::path::PathBuf::as_path))
                        .collect(),
                    stores: &inventory.stores,
                    latest_uncached_compile: latest_uncached.map(UncachedCompile::of),
                },
                Vec::new(),
            );
        }
        for warning in unavailable_store_warnings(&inventory.stores) {
            eprintln!("{warning}");
        }
        let lines = match latest_uncached {
            Some(latest) => uncached_compile_lines(crate_name, latest, None, &crate_events),
            None => no_miss_lines(crate_name, &stored, &crate_events),
        };
        for line in lines {
            println!("{line}");
        }
        return Ok(());
    }

    let miss = last_miss.unwrap();
    let last_miss_index = crate_events
        .iter()
        .position(|event| std::ptr::eq(*event, *miss))
        .expect("last miss came from crate_events");
    let prior_same_key_miss = last_miss_index > 0 && !miss.cache_key.is_empty() && {
        let previous = crate_events[last_miss_index - 1];
        previous.cache_key == miss.cache_key
            && matches!(
                previous.result,
                events::EventResult::Dup | events::EventResult::Miss
            )
    };
    let same_key_present = stored.iter().any(|e| e.cache_key == miss.cache_key);
    let miss_index = all_events
        .iter()
        .position(|event| std::ptr::eq(event, *miss));
    let chain = miss_index.and_then(|index| crate::miss_chain::analyze(&all_events, index));
    let mut diagnosis = MissDiagnosis::new(
        miss,
        prior_same_key_miss,
        stored.len(),
        same_key_present,
        chain,
        config.explain_miss,
    );
    diagnosis.checkout =
        miss_index.and_then(|index| crate::miss_chain::compare_checkout(&all_events, index));
    if let Some(index) = miss_index {
        diagnosis.hints =
            miss_diagnosis::env_hints(&crate::miss_chain::changed_env_inputs(&all_events, index));
        diagnosis.hints.extend(
            crate::miss_chain::renamed_unit(&all_events, index)
                .as_ref()
                .map(miss_diagnosis::file_name_hint),
        );
        if !diagnosis.names_a_cause() {
            diagnosis.hints.extend(miss_diagnosis::cause_hint(
                &crate::tui_sessions::miss_cause(&all_events, index),
            ));
        }
    }
    diagnosis
        .hints
        .extend(crate::explain::checkout_hint(std::iter::once(*miss)));
    diagnosis.cause_known = diagnosis.names_a_cause() || crate::tui_sessions::is_c_compile(miss);
    diagnosis
        .hints
        .extend(miss_diagnosis::path_taint_hint(&miss.path_tainted_fields));
    let mut link_crates = std::collections::BTreeSet::new();
    if miss
        .key_diff
        .iter()
        .chain(diagnosis.checkout.iter().flat_map(|c| &c.groups))
        .any(|group| group == "link")
    {
        link_crates.insert(crate_name);
    }
    if let Some(chain) = &diagnosis.dependency_chain {
        for root in &chain.roots {
            if let crate::miss_chain::RootKind::Groups(groups) = &root.kind
                && groups.iter().any(|group| group == "link")
            {
                link_crates.insert(&root.crate_name);
            }
        }
    }
    for name in link_crates {
        diagnosis.hints.push(format!("Compare recorded link inputs with `kache key diff --link-trace {name} first.log second.log`. For each build, set KACHE_SEED_NEW_TARGETS=0, KACHE_LOG_FILE=kache::cache_key=trace and KACHE_LOG_FILE_PATH to a fresh absolute log path."));
    }
    if json {
        return why_miss_json(
            crate_name,
            miss,
            &stored,
            &inventory.stores,
            &diagnosis,
            latest_uncached,
        );
    }
    if let Some(latest) = latest_uncached {
        for line in uncached_compile_lines(crate_name, latest, Some(miss), &crate_events) {
            println!("{line}");
        }
        return Ok(());
    }

    for warning in unavailable_store_warnings(&inventory.stores) {
        eprintln!("{warning}");
    }

    let last_hit = crate_events.iter().rev().find(|e| {
        matches!(
            e.result,
            events::EventResult::LocalHit
                | events::EventResult::RemoteHit
                | events::EventResult::PrefetchHit
        )
    });
    // Metadata of the missed key, when the compile was stored after it.
    let miss_meta = missed_entry(&stored, &miss.cache_key).and_then(read_entry_meta);

    let mut lines = vec![
        term::heading(format!("kache · explain · {crate_name}")),
        String::new(),
    ];
    lines.extend(term::named_sections(&[(
        "Last miss",
        last_miss_rows(
            miss,
            miss_meta.as_ref(),
            last_hit.copied(),
            config.key_salt.as_deref(),
        ),
    )]));
    lines.extend(section(
        "Diagnosis",
        miss_diagnosis_lines(miss, miss_meta.as_ref(), &stored, &diagnosis),
    ));
    lines.extend(section("Other build tree", checkout_lines(&diagnosis)));
    lines.extend(section(
        "Dependency cascade",
        extern_chain_lines(&diagnosis),
    ));
    lines.extend(section(
        "Hints",
        diagnosis
            .hints
            .iter()
            .map(|hint| format!("  {hint}"))
            .collect(),
    ));
    lines.extend(section(
        &format!("Stored entries ({})", term::count(stored.len() as u64)),
        stored_entry_lines(Some(&miss.cache_key), &stored),
    ));
    lines.extend(section("Recent events", recent_event_lines(&crate_events)));
    lines.push(String::new());
    lines.push(format!(
        "Every key input: `KACHE_LOG=trace cargo build -p {crate_name} 2>&1 | grep '\\[key:{crate_name}\\]'`"
    ));
    for line in lines {
        println!("{line}");
    }
    Ok(())
}

/// A heading and its lines after a blank line, or nothing when `body` is
/// empty: the sections of `kache explain <crate>` after the first.
fn section(name: &str, body: Vec<String>) -> Vec<String> {
    if body.is_empty() {
        return body;
    }
    let mut lines = vec![String::new(), term::heading(name)];
    lines.extend(body);
    lines
}

/// One warning per store that could not be read, for stderr, so the report
/// still prints.
fn unavailable_store_warnings(stores: &[crate::store_view::StoreSummary]) -> Vec<String> {
    stores
        .iter()
        .filter_map(|store| {
            let error = store.error.as_ref()?;
            Some(format!(
                "warning: store {} is unavailable ({error})",
                term::home_path(&store.path)
            ))
        })
        .collect()
}

/// The stored entry under the missed key. A miss without a key matches none.
fn missed_entry<'a>(
    stored: &[&'a daemon::StatsEntry],
    key: &str,
) -> Option<&'a daemon::StatsEntry> {
    stored
        .iter()
        .copied()
        .find(|entry| !key.is_empty() && entry.cache_key == key)
}

fn read_entry_meta(entry: &daemon::StatsEntry) -> Option<crate::store::EntryMeta> {
    let content = std::fs::read_to_string(crate::store_view::entry_meta_path(entry)?).ok()?;
    serde_json::from_str(&content).ok()
}

/// The "Last miss" rows of `kache explain <crate>`: the miss, its key and
/// configuration, and the two things that change a key wholesale (a last
/// hit under another key, the key salt).
fn last_miss_rows(
    miss: &events::BuildEvent,
    meta: Option<&crate::store::EntryMeta>,
    last_hit: Option<&events::BuildEvent>,
    key_salt: Option<&str>,
) -> Vec<term::Row<'static>> {
    let mut rows = vec![
        (
            "Result",
            miss.result.to_string(),
            term::local_datetime(miss.ts),
        ),
        (
            "Key",
            if miss.cache_key.is_empty() {
                "none".to_string()
            } else {
                term::short_key(&miss.cache_key).to_string()
            },
            String::new(),
        ),
    ];
    if let Some(meta) = meta {
        for (label, value) in [
            ("Target", meta.target.clone()),
            ("Profile", meta.profile.clone()),
            ("Features", meta.features.join(", ")),
        ] {
            if !value.is_empty() {
                rows.push((label, value, String::new()));
            }
        }
    }
    if let Some(hit) = last_hit.filter(|hit| hit.cache_key != miss.cache_key && miss.ts > hit.ts) {
        rows.push((
            "Last hit",
            term::short_key(&hit.cache_key).to_string(),
            "under a different key".to_string(),
        ));
    }
    // The salt is folded into every key but isn't recorded per entry, so a
    // salt change can't be diffed against a stored entry: it shifts the key
    // wholesale and looks like a clean miss. A stray machine-global
    // `KACHE_KEY_SALT`, or a rotated salt, alone explains every miss here.
    if let Some(salt) = key_salt.filter(|salt| !salt.is_empty()) {
        rows.push((
            "Key salt",
            format!("{salt:?}"),
            "folded into every key; a change since the last hit alone explains the miss"
                .to_string(),
        ));
    }
    rows
}

/// The stored entries of the crate, newest first and at most ten. `missed`
/// marks the entry stored under the missed key.
fn stored_entry_lines(missed: Option<&str>, stored: &[&daemon::StatsEntry]) -> Vec<String> {
    if stored.is_empty() {
        return vec!["  none".to_string()];
    }
    let body: Vec<Vec<String>> = stored
        .iter()
        .rev()
        .take(10)
        .map(|entry| stored_entry_row(entry, read_entry_meta(entry).as_ref(), missed))
        .collect();
    let mut lines = term::table(
        &["KEY", "ACCESSED", "SIZE", "HITS", "STORE", "DETAILS"],
        &[
            term::Align::Left,
            term::Align::Left,
            term::Align::Right,
            term::Align::Right,
            term::Align::Left,
            term::Align::Left,
        ],
        &body,
    );
    let hidden = stored.len().saturating_sub(10);
    if hidden > 0 {
        lines.push(format!(
            "  and {}",
            term::counted(hidden as u64, "older entry", "older entries")
        ));
    }
    lines
}

/// One row of [`stored_entry_lines`]: key, last access, size, hits, store and
/// what sets the entry apart. Pure; `meta` is the entry's `meta.json`.
fn stored_entry_row(
    entry: &daemon::StatsEntry,
    meta: Option<&crate::store::EntryMeta>,
    missed: Option<&str>,
) -> Vec<String> {
    let mut details = Vec::new();
    if !entry.profile.is_empty() {
        details.push(format!("profile {}", entry.profile));
    }
    if !entry.crate_type.is_empty() {
        details.push(format!("type {}", entry.crate_type));
    }
    if let Some(meta) = meta {
        if !meta.target.is_empty() {
            details.push(format!("target {}", meta.target));
        }
        if !meta.features.is_empty() {
            details.push(format!("features [{}]", meta.features.join(", ")));
        }
    }
    if kache_format::is_checkout_key(&entry.cache_key) {
        details.push("local only (artifact contains a checkout path)".to_string());
    }
    if missed == Some(entry.cache_key.as_str()) {
        details.push("the missed key, stored after the compile".to_string());
    }
    vec![
        term::short_key(&entry.cache_key).to_string(),
        format_relative_time(&entry.last_accessed),
        term::bytes(entry.size),
        term::count(entry.hit_count),
        crate::store_view::entry_store_locations(entry),
        details.join(", "),
    ]
}

/// The crate's newest five events, oldest first, in local time.
fn recent_event_lines(crate_events: &[&events::BuildEvent]) -> Vec<String> {
    let body: Vec<Vec<String>> = crate_events
        .iter()
        .rev()
        .take(5)
        .rev()
        .map(|event| {
            vec![
                term::local_clock(event.ts),
                event.result.to_string(),
                term::short_key(&event.cache_key).to_string(),
                term::duration_ms(event.elapsed_ms),
                term::bytes(event.size),
            ]
        })
        .collect();
    term::table(
        &["TIME", "RESULT", "KEY", "ELAPSED", "SIZE"],
        &[
            term::Align::Left,
            term::Align::Left,
            term::Align::Left,
            term::Align::Right,
            term::Align::Right,
        ],
        &body,
    )
}

/// The comparison with another checkout, when the miss's own build tree had
/// no earlier build of the crate to compare with.
fn checkout_lines(diagnosis: &MissDiagnosis) -> Vec<String> {
    let Some(checkout) = &diagnosis.checkout else {
        return Vec::new();
    };
    // "Build tree", not "checkout": a registry crate built with the same
    // features and profile has one unit id in unrelated projects too.
    let mut lines = vec![
        format!("  no earlier build of this crate in {}", checkout.root),
        format!(
            "  compared with the same unit built in: {}",
            checkout.baseline_root
        ),
    ];
    lines.extend(
        checkout_comparison_lines(checkout)
            .into_iter()
            .map(|line| format!("  {line}")),
    );
    lines
}

fn checkout_comparison_lines(checkout: &crate::miss_chain::CheckoutComparison) -> Vec<String> {
    use crate::miss_chain::CheckoutVerdict;
    let dependencies = checkout
        .dependencies
        .iter()
        .map(|d| d.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let mut lines = Vec::new();
    match checkout.verdict {
        CheckoutVerdict::PathOnly => lines.push(
            "same cache key in both build trees: no key input differs, so the key is not why \
             this missed (the entry was evicted, not stored yet, or failed to store)"
                .to_string(),
        ),
        CheckoutVerdict::OwnInputs => {
            lines.push(format!("own inputs differ: {}", checkout.groups.join(", ")));
            if !checkout.dependencies.is_empty() {
                lines.push(format!("dependencies differ: {dependencies}"));
            }
            // `remap` is the one group that holds raw checkout paths on
            // purpose, so the normalization note would be wrong on its own.
            if checkout.groups.iter().any(|g| g != "remap") {
                lines.push(
                    "(input groups hash path-normalized inputs, so this is a real input \
                     difference or a path that escaped normalization)"
                        .to_string(),
                );
            }
            if checkout.groups.iter().any(|g| g == "remap") {
                lines.push(
                    "(remap: path remapping differs between the builds, or it is off and the key \
                     holds the checkout path)"
                        .to_string(),
                );
            }
        }
        CheckoutVerdict::Dependencies => lines.push(format!(
            "own inputs match after path normalization; dependencies differ: {dependencies}"
        )),
        CheckoutVerdict::Untraced => lines.push(
            "the keys differ, but no recorded input group or dependency explains the difference"
                .to_string(),
        ),
    }
    lines
}

/// The `extern:` cascade for a miss, when one is recorded (#609).
///
/// Empty when the miss is not downstream of a dependency change. When the
/// digests were never recorded, says how to turn them on rather than staying
/// silent about a diagnosis it could have given.
fn extern_chain_lines(diagnosis: &MissDiagnosis) -> Vec<String> {
    let Some(chain) = &diagnosis.dependency_chain else {
        if diagnosis.dependency_recording_missing {
            return vec![
                "  not analyzed: no per-dependency digests recorded".to_string(),
                "  set explain_miss = true under [cache], then rebuild".to_string(),
            ];
        }
        return Vec::new();
    };

    let direct: Vec<&str> = chain.direct.iter().map(|d| d.name.as_str()).collect();
    let mut lines = vec![format!(
        "  this miss is downstream of {} that changed ({})",
        if direct.len() == 1 {
            "a dependency".to_string()
        } else {
            format!("{} dependencies", direct.len())
        },
        direct.join(", ")
    )];

    for root in &chain.roots {
        let via = if root.branches > 1 {
            format!(" (reached by {} branches)", root.branches)
        } else {
            String::new()
        };
        let name = &root.crate_name;
        lines.push(match &root.kind {
            crate::miss_chain::RootKind::Groups(groups) => format!(
                "  root: {name}{via}, its own inputs changed: {}",
                crate::tui_sessions::group_names(groups)
            ),
            crate::miss_chain::RootKind::PathOnly => format!(
                "  root: {name}{via}, same key in both build trees but its artifact differs \
                 (its output is not reproducible across build trees)"
            ),
            crate::miss_chain::RootKind::NothingRecorded => format!(
                "  root: {name}{via}, dependencies stable and no traced input group changed \
                 (key salt or extra inputs?)"
            ),
            // Everything below is an unresolved endpoint, not a cause. Worded
            // so it can't be read as "this crate is why you missed".
            crate::miss_chain::RootKind::NoMissRecorded => format!(
                "  unresolved: {name}{via}, artifact differs but it has no compile recorded in \
                 this event window"
            ),
            crate::miss_chain::RootKind::NoBaseline => {
                format!("  unresolved: {name}{via}, nothing earlier to compare it against")
            }
            crate::miss_chain::RootKind::NoDiffableHistory => format!(
                "  unresolved: {name}{via}, its own dependency history is not comparable, so the \
                 cascade may continue below it"
            ),
            crate::miss_chain::RootKind::LimitReached => format!(
                "  unresolved: {name}{via}, still descending when the walk limit was reached"
            ),
        });
        if root.path.len() > 1 {
            let mut path: Vec<&str> = root.path.iter().map(|h| h.crate_name.as_str()).collect();
            path.push(name.as_str());
            lines.push(format!("    via: {}", path.join(" <- ")));
        }
        for group in &root.passthroughs {
            lines.push(format!(
                "    {}x uncached compile in {name}: {}",
                group.count, group.reason
            ));
        }
        if !root.passthroughs.is_empty() {
            lines.push(
                "    (uncached compiles make the artifact vary per checkout; attributed by \
                 package directory)"
                    .to_string(),
            );
        }
    }

    if !chain.has_resolved_root() {
        lines.push(
            "  note: no endpoint could be resolved; the recorded history does not explain \
             this miss"
                .to_string(),
        );
    }
    if let Some(reason) = chain.truncated {
        lines.push(format!("  note: the walk stopped early: {reason}"));
    }
    lines
}

/// The "Diagnosis" lines of `kache explain <crate>`. A failed store leads:
/// nothing was written for a later build to match, so it outranks any key
/// comparison (kunobi-ninja/kache#629).
fn miss_diagnosis_lines(
    miss: &events::BuildEvent,
    miss_meta: Option<&crate::store::EntryMeta>,
    stored: &[&daemon::StatsEntry],
    diagnosis: &MissDiagnosis,
) -> Vec<String> {
    let mut lines: Vec<String> = store_failure_banner(miss).into_iter().collect();
    match diagnosis.cause {
        Cause::NotCached => {}
        Cause::LookupRejected => {
            lines.extend(lookup_rejection_banner(miss, diagnosis.same_key_present));
        }
        Cause::RepeatedSameKey => {
            lines.extend(legacy_repeated_same_key_banner(miss, true).map(str::to_string));
        }
        Cause::NeverCached => lines.push("  never cached: first build of this crate".to_string()),
        Cause::FirstBuildNowCached => {
            lines.push("  first build with these inputs: the entry is now cached".to_string());
        }
        Cause::KeyMismatch => {
            lines.push(format!(
                "  key mismatch: key {} differs from {}",
                term::short_key(&miss.cache_key),
                term::counted(
                    diagnosis.other_entries as u64,
                    "other stored entry",
                    "other stored entries"
                ),
            ));
            if let Some(miss_meta) = miss_meta {
                let others: Vec<(String, crate::store::EntryMeta)> = stored
                    .iter()
                    .filter(|e| e.cache_key != miss.cache_key)
                    .filter_map(|e| {
                        Some((
                            term::short_key(&e.cache_key).to_string(),
                            read_entry_meta(e)?,
                        ))
                    })
                    .collect();
                lines.extend(difference_lines(miss_meta, &others, diagnosis.cause_known));
            }
        }
    }
    lines
}

/// What differs between the missed key's configuration and the other stored
/// entries': at most five lines, then how many more there were. Pure.
fn difference_lines(
    miss_meta: &crate::store::EntryMeta,
    others: &[(String, crate::store::EntryMeta)],
    cause_known: bool,
) -> Vec<String> {
    let (diffs, extra) = why_miss_diff_messages(
        miss_meta,
        others.iter().map(|(key, meta)| (key.as_str(), meta)),
        cause_known,
        5,
    );
    let mut lines: Vec<String> = diffs.iter().map(|diff| format!("    - {diff}")).collect();
    if extra > 0 {
        lines.push(format!("    and {extra} more"));
    }
    lines
}

fn why_miss_json(
    crate_name: &str,
    miss: &events::BuildEvent,
    stored: &[&daemon::StatsEntry],
    stores: &[crate::store_view::StoreSummary],
    diagnosis: &MissDiagnosis,
    latest_uncached: Option<&events::BuildEvent>,
) -> Result<()> {
    #[derive(serde::Serialize)]
    struct Body<'a> {
        crate_name: &'a str,
        diagnosis: Cause,
        last_result: String,
        cache_key: &'a str,
        store_error: &'a str,
        lookup_rejection: &'a str,
        stored_entries: usize,
        store_dirs: Vec<&'a std::path::Path>,
        stores: &'a [crate::store_view::StoreSummary],
        dependency_chain: &'a Option<crate::miss_chain::Chain>,
        dependency_recording_missing: bool,
        checkout_comparison: &'a Option<crate::miss_chain::CheckoutComparison>,
        hints: &'a [String],
        latest_uncached_compile: Option<UncachedCompile<'a>>,
    }

    crate::machine::emit(
        "explain",
        Body {
            crate_name,
            diagnosis: diagnosis.cause,
            last_result: miss.result.to_string(),
            cache_key: &miss.cache_key,
            store_error: &miss.store_error,
            lookup_rejection: &miss.lookup_rejection,
            stored_entries: stored.len(),
            store_dirs: stored
                .iter()
                .filter(|e| e.cache_key == miss.cache_key)
                .flat_map(|e| e.store_dirs.iter().map(std::path::PathBuf::as_path))
                .collect(),
            stores,
            dependency_chain: &diagnosis.dependency_chain,
            dependency_recording_missing: diagnosis.dependency_recording_missing,
            checkout_comparison: &diagnosis.checkout,
            hints: &diagnosis.hints,
            latest_uncached_compile: latest_uncached.map(UncachedCompile::of),
        },
        Vec::new(),
    )
}

/// A compile kache ran without caching, in `kache --json explain <crate>`.
#[derive(Debug, serde::Serialize)]
struct UncachedCompile<'a> {
    ts: String,
    /// `passthrough`, or `skipped` for a compile whose store kache declined.
    result: String,
    cache_key: &'a str,
    reason: &'a str,
    why: String,
}

impl<'a> UncachedCompile<'a> {
    fn of(event: &'a events::BuildEvent) -> Self {
        let reason = if matches!(event.result, events::EventResult::Skipped) {
            &event.skip_reason
        } else {
            &event.passthrough_reason
        };
        Self {
            ts: kache_protocol::time::rfc3339(event.ts),
            result: event.result.to_string(),
            cache_key: &event.cache_key,
            reason,
            why: crate::report::uncached_compile_words(event),
        }
    }
}

/// The crate's newest compile when kache ran it without storing it and no
/// lookup came after it. Probes, errors, fallback-wrapper runs and skips
/// without a recorded compile are not known compiles, so they never decide.
fn latest_uncached_compile<'a>(
    crate_events: &[&'a events::BuildEvent],
) -> Option<&'a events::BuildEvent> {
    use events::EventResult;
    crate_events
        .iter()
        .rev()
        .copied()
        .find(|event| {
            crate::report::ran_compiler_uncached(event)
                || matches!(
                    event.result,
                    EventResult::LocalHit
                        | EventResult::PrefetchHit
                        | EventResult::RemoteHit
                        | EventResult::Miss
                        | EventResult::Dup
                )
        })
        .filter(|event| crate::report::ran_compiler_uncached(event))
}

/// The first line of `kache explain <crate>` for a crate with no miss and no
/// uncached compile since its last lookup.
fn no_miss_headline(crate_name: &str, crate_events: &[&events::BuildEvent]) -> String {
    use events::EventResult;
    let hit = |event: &&events::BuildEvent| {
        matches!(
            event.result,
            EventResult::LocalHit | EventResult::PrefetchHit | EventResult::RemoteHit
        )
    };
    if crate_events.iter().all(hit) {
        format!("No misses for `{crate_name}`: all events are hits.")
    } else if crate_events.iter().any(hit) {
        format!("No misses for `{crate_name}`: its latest lookup hit the cache.")
    } else {
        format!("No misses or hits for `{crate_name}`.")
    }
}

/// `kache explain <crate>` for a crate with no miss and no uncached compile
/// since its last lookup.
fn no_miss_lines(
    crate_name: &str,
    stored: &[&daemon::StatsEntry],
    crate_events: &[&events::BuildEvent],
) -> Vec<String> {
    let mut lines = vec![
        term::heading(format!("kache · explain · {crate_name}")),
        String::new(),
        no_miss_headline(crate_name, crate_events),
    ];
    lines.extend(section(
        &format!("Stored entries ({})", term::count(stored.len() as u64)),
        stored_entry_lines(None, stored),
    ));
    lines.extend(section("Recent events", recent_event_lines(crate_events)));
    lines
}

/// `kache explain <crate>` when the crate's newest compile was not cached:
/// that compile, why it was not cached, and the miss before it if any.
fn uncached_compile_lines(
    crate_name: &str,
    latest: &events::BuildEvent,
    earlier_miss: Option<&events::BuildEvent>,
    crate_events: &[&events::BuildEvent],
) -> Vec<String> {
    let mut rows = vec![
        ("When", term::local_datetime(latest.ts), String::new()),
        (
            "Key",
            term::short_key(&latest.cache_key).to_string(),
            String::new(),
        ),
        (
            "Why",
            crate::report::uncached_compile_words(latest),
            String::new(),
        ),
    ];
    if let Some(miss) = earlier_miss {
        rows.push((
            "Earlier",
            miss.result.to_string(),
            format!(
                "{}, key {}",
                term::local_datetime(miss.ts),
                term::short_key(&miss.cache_key)
            ),
        ));
    }
    let mut lines = vec![
        term::heading(format!("kache · explain · {crate_name}")),
        String::new(),
        format!("`{crate_name}` was compiled, not cached."),
        String::new(),
    ];
    lines.extend(term::named_sections(&[("Latest compile", rows)]));
    lines.extend(section("Recent events", recent_event_lines(crate_events)));
    lines
}

/// What differs between the missed key's configuration and each other
/// stored entry's (target, profile, features, crate types), at most `limit`
/// lines and how many more there were. Entries with the same configuration get
/// a guess at the reason unless `cause_known`.
fn why_miss_diff_messages<'a, I>(
    miss_meta: &crate::store::EntryMeta,
    other_entries: I,
    cause_known: bool,
    limit: usize,
) -> (Vec<String>, usize)
where
    I: IntoIterator<Item = (&'a str, &'a crate::store::EntryMeta)>,
{
    // Every same-config entry says the same thing, so they share one line.
    let mut diffs: Vec<(Option<&'static str>, String)> = Vec::new();
    let mut push = |same_config: Option<&'static str>, message: String| {
        diffs.push((same_config, message));
    };
    for (ek, other) in other_entries {
        if miss_meta.target != other.target {
            push(
                None,
                format!(
                    "different target vs {ek}: \"{}\" vs \"{}\"",
                    miss_meta.target, other.target
                ),
            );
        }
        if miss_meta.profile != other.profile {
            push(
                None,
                format!(
                    "different profile vs {ek}: \"{}\" vs \"{}\"",
                    miss_meta.profile, other.profile
                ),
            );
        }
        if miss_meta.features != other.features {
            let miss_feats = if miss_meta.features.is_empty() {
                "(none)".to_string()
            } else {
                miss_meta.features.join(", ")
            };
            let other_feats = if other.features.is_empty() {
                "(none)".to_string()
            } else {
                other.features.join(", ")
            };
            push(
                None,
                format!("different features vs {ek}: [{miss_feats}] vs [{other_feats}]"),
            );
        }
        if miss_meta.crate_types != other.crate_types {
            push(
                None,
                format!(
                    "different crate types vs {ek}: {:?} vs {:?}",
                    miss_meta.crate_types, other.crate_types
                ),
            );
        }

        if miss_meta.target == other.target
            && miss_meta.profile == other.profile
            && miss_meta.features == other.features
            && miss_meta.crate_types == other.crate_types
        {
            let guess = if cause_known {
                ""
            } else {
                ": likely a source, dependency or rustc version change"
            };
            push(Some("same config"), format!("same config as {ek}{guess}"));
        }
    }

    let mut unique_diffs: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (same_config, diff) in diffs {
        if seen.insert(same_config.map_or_else(|| diff.clone(), str::to_string)) {
            unique_diffs.push(diff);
        }
    }

    let extra = unique_diffs.len().saturating_sub(limit);
    (unique_diffs.into_iter().take(limit).collect(), extra)
}

pub fn format_duration_ms(ms: u64) -> String {
    let secs = ms / 1000;
    if secs >= 3600 {
        format!("~{:.1}h", secs as f64 / 3600.0)
    } else if secs >= 60 {
        format!("~{:.0}min", secs as f64 / 60.0)
    } else if secs > 0 {
        format!("~{secs}s")
    } else {
        format!("~{ms}ms")
    }
}

/// ` (<size>)` after a count of held entries, when the sweep measured it.
fn held_bytes_note(bytes_held: u64) -> String {
    if bytes_held == 0 {
        String::new()
    } else {
        format!(" ({})", ByteSize(bytes_held))
    }
}

/// How an eviction sweep went, phrased so "0" is never left unexplained.
///
/// `kache gc` used to print a bare `evicted 0 entries` next to a store sitting
/// at 912% of its limit. That is correct behaviour reported terribly: every
/// candidate was within the idle grace, so the sweep deliberately left them. A
/// user who reads "0" beside "912%" concludes GC is broken and stops trying —
/// which is plausibly how #497 became a 113 GB bug report rather than a
/// self-service fix (kunobi-ninja/kache#509).
///
/// Pure so the phrasing is unit-testable without running a sweep.
pub(crate) fn describe_eviction(stats: &crate::store::GcStats, over_limit: bool) -> String {
    let grace = term::duration_ms(crate::store::EVICTION_IDLE_GRACE.as_millis() as u64);
    let plural = |n: usize| if n == 1 { "entry" } else { "entries" };
    let pinned_note = |n: usize| {
        format!(
            "\n  {n} more {} accessed within the last {grace} or awaiting a durable \
             remote upload and left in place; run it again once builds and uploads \
             are idle.",
            plural(n),
        )
    };

    if stats.entries_evicted > 0 {
        let mut msg = format!(
            "dropped {} {} from the store ({}).",
            stats.entries_evicted,
            plural(stats.entries_evicted),
            ByteSize(stats.bytes_freed)
        );
        msg.push_str(&format!(
            "\n  {} became free on disk.",
            ByteSize(stats.disk_bytes_reclaimed)
        ));
        let leftover = stats.bytes_freed.saturating_sub(stats.disk_bytes_reclaimed);
        if leftover > 0 {
            msg.push_str(&format!(
                "\n  {} is still held by clones in build outputs or by filesystem snapshots.",
                ByteSize(leftover)
            ));
        }
        if stats.entries_pinned > 0 {
            msg.push_str(&pinned_note(stats.entries_pinned));
        }
        if stats.entries_unreclaimable > 0 {
            msg.push_str(&format!(
                "\n  {} {}{} left in place because clones still hold their blocks. \
                 Inspect stale outputs with `kache clean --stale 14d --dry-run`, then run it again.",
                stats.entries_unreclaimable,
                plural(stats.entries_unreclaimable),
                held_bytes_note(stats.bytes_held),
            ));
        }
        return msg;
    }

    if stats.entries_unreclaimable > 0 {
        let mut msg = format!(
            "nothing reclaimable on disk.\n  {} {}{} cloned into build outputs \
             (same bytes as target/, not extra).\n  Remove stale outputs with \
             `kache clean --stale 14d --dry-run`, then run it again.",
            stats.entries_unreclaimable,
            plural(stats.entries_unreclaimable),
            held_bytes_note(stats.bytes_held),
        );
        if stats.entries_pinned > 0 {
            msg.push_str(&pinned_note(stats.entries_pinned));
        }
        return msg;
    }

    // Nothing evicted. Say why, because this is the case that reads as a bug.
    if stats.entries_pinned > 0 {
        return format!(
            "evicted 0 entries.\n  {} {} were selected but accessed within the last \
             {grace} or are awaiting a durable remote upload, so they were left in \
             place. Run it again once builds and uploads are idle.",
            stats.entries_pinned,
            plural(stats.entries_pinned),
        );
    }
    if over_limit {
        return format!(
            "evicted 0 entries.\n  The store is still over its limit but nothing was \
             eligible. Entries accessed within the last {grace} are never evicted; \
             if this persists with no builds running, `kache doctor --verify` will \
             report entries that cannot be removed."
        );
    }
    "evicted 0 entries (nothing to evict).".to_string()
}

/// Is the store over its configured budget after a sweep?
///
/// Pure, and split out of the two `gc` paths for the same reason
/// [`describe_eviction`] is: it decides which of the two "evicted 0" messages a
/// user sees, and that decision is worth testing without running a sweep. A
/// store whose size cannot be read is reported as within budget — the same
/// direction the callers already took, since claiming "over limit" on missing
/// data would send the user chasing an eviction problem they may not have.
pub(crate) fn store_over_limit(total_size: Option<u64>, max_size: u64) -> bool {
    total_size.is_some_and(|size| size > max_size)
}

// ── Project stats ──────────────────────────────────────────────────────────

#[derive(Default)]
struct ProjectStats {
    total_bytes: u64,
    cached_bytes: u64,
    /// Scan-time estimate of bytes returned if this whole target/ disappears.
    /// Unlike `cached_bytes`, this uses private extents and collapses hardlinks.
    estimated_reclaimable_bytes: u64,
    local_bytes: u64,
    local_files: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProjectBucket {
    Incremental,
    BuildScripts,
    Fingerprints,
    Binaries,
    Deps,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct FileIdentity {
    device: u64,
    inode: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HardlinkObservation {
    id: FileIdentity,
    total_links: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StorageObservation {
    sharing: crate::sharing::Sharing,
    hardlink: Option<HardlinkObservation>,
}

#[derive(Debug, Clone, Copy)]
struct HardlinkGroup {
    private_bytes: u64,
    links_seen: u64,
    total_links: u64,
}

/// Estimate physical reclaim without treating every shared file as wholly
/// unreclaimable. Reflinks contribute their private extents; hardlinked paths
/// are collapsed by inode and contribute once only when every link is inside
/// this target/. If another hardlink remains elsewhere, deleting this target/
/// cannot remove the inode and contributes zero.
#[derive(Default)]
struct ReclaimEstimator {
    single_link_private_bytes: u64,
    hardlinks: std::collections::HashMap<FileIdentity, HardlinkGroup>,
}

impl ReclaimEstimator {
    fn record(&mut self, size: u64, observation: StorageObservation) {
        let private_bytes = observation.sharing.private_bytes.min(size);
        if let Some(link) = observation.hardlink {
            let group = self.hardlinks.entry(link.id).or_insert(HardlinkGroup {
                private_bytes,
                links_seen: 0,
                total_links: link.total_links.max(1),
            });
            // Metadata can change while the scan runs. The minimum private-byte
            // answer and maximum link count are the conservative combination.
            group.private_bytes = group.private_bytes.min(private_bytes);
            group.links_seen = group.links_seen.saturating_add(1);
            group.total_links = group.total_links.max(link.total_links.max(1));
        } else {
            self.single_link_private_bytes =
                self.single_link_private_bytes.saturating_add(private_bytes);
        }
    }

    fn estimated_reclaimable_bytes(&self) -> u64 {
        self.hardlinks
            .values()
            .filter(|group| group.links_seen >= group.total_links)
            .fold(self.single_link_private_bytes, |total, group| {
                total.saturating_add(group.private_bytes)
            })
    }

    fn hardlink_has_external_ref(&self, id: FileIdentity) -> bool {
        self.hardlinks
            .get(&id)
            .is_some_and(|group| group.links_seen < group.total_links)
    }
}

#[derive(Debug, Clone, Copy)]
struct CacheCandidate {
    size: u64,
    bucket: ProjectBucket,
    reflink_shared: bool,
    hardlink_id: Option<FileIdentity>,
}

#[cfg(unix)]
fn clamp_private_bytes(size: u64, private_bytes: u64, allocated_bytes: Option<u64>) -> u64 {
    let private_bytes = private_bytes.min(size);
    allocated_bytes.map_or(private_bytes, |allocated| {
        private_bytes.min(allocated.min(size))
    })
}

#[cfg(unix)]
fn observe_storage(path: &std::path::Path, meta: &std::fs::Metadata) -> StorageObservation {
    let size = meta.len();
    let mut sharing = crate::sharing::probe(path, size);
    sharing.private_bytes = clamp_private_bytes(
        size,
        sharing.private_bytes,
        Some(meta.blocks().saturating_mul(512)),
    );
    let hardlink = (meta.nlink() > 1).then_some(HardlinkObservation {
        id: FileIdentity {
            device: meta.dev(),
            inode: meta.ino(),
        },
        total_links: meta.nlink(),
    });
    StorageObservation { sharing, hardlink }
}

/// Reconstruct Windows' 64-bit file index from the two DWORDs returned by
/// `GetFileInformationByHandle`. Kept platform-neutral so the Linux mutation
/// lane can exercise the packing rule that the Windows syscall wrapper uses.
#[cfg_attr(not(windows), allow(dead_code))]
fn windows_file_identity_from_parts(
    volume_serial: u32,
    file_index_high: u32,
    file_index_low: u32,
) -> FileIdentity {
    FileIdentity {
        device: u64::from(volume_serial),
        inode: (u64::from(file_index_high) << 32).saturating_add(u64::from(file_index_low)),
    }
}

/// Turn a successful or failed Windows identity query into conservative
/// reclaim evidence. This is pure so every link-count boundary remains covered
/// on the Linux mutation workers as well as by the hosted Windows tests.
#[cfg_attr(not(windows), allow(dead_code))]
fn windows_storage_observation(
    size: u64,
    identity: Option<(FileIdentity, u64)>,
) -> StorageObservation {
    match identity {
        Some((id, total_links)) => StorageObservation {
            sharing: crate::sharing::Sharing::unknown_for(size),
            hardlink: (total_links > 1).then_some(HardlinkObservation { id, total_links }),
        },
        None => StorageObservation {
            // Without a stable identity we cannot rule out an external
            // hardlink, so claiming the file's full length would overstate
            // physical reclaim. Omit it from the estimate instead.
            sharing: crate::sharing::Sharing {
                shared: false,
                private_bytes: 0,
                snapshot_bytes: 0,
            },
            hardlink: None,
        },
    }
}

#[cfg(windows)]
fn query_windows_file_identity(path: &std::path::Path) -> Option<(FileIdentity, u64)> {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS, GetFileInformationByHandle,
    };

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
        .ok()?;
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle() as _, &mut info) };
    (ok != 0).then_some((
        windows_file_identity_from_parts(
            info.dwVolumeSerialNumber,
            info.nFileIndexHigh,
            info.nFileIndexLow,
        ),
        u64::from(info.nNumberOfLinks),
    ))
}

#[cfg(windows)]
fn observe_storage_windows(path: &std::path::Path, meta: &std::fs::Metadata) -> StorageObservation {
    windows_storage_observation(meta.len(), query_windows_file_identity(path))
}

#[cfg(windows)]
use self::observe_storage_windows as observe_storage;

/// Conservative fallback for targets without a native sharing/identity probe.
/// The pure helper keeps the actual fallback value visible to Linux mutation
/// testing even though the platform wrapper itself is cfg-only.
#[cfg_attr(any(unix, windows), allow(dead_code))]
fn unsupported_storage_observation(size: u64) -> StorageObservation {
    StorageObservation {
        sharing: crate::sharing::Sharing::unknown_for(size),
        hardlink: None,
    }
}

#[cfg(not(any(unix, windows)))]
fn observe_storage_unsupported(
    _path: &std::path::Path,
    meta: &std::fs::Metadata,
) -> StorageObservation {
    unsupported_storage_observation(meta.len())
}

#[cfg(not(any(unix, windows)))]
use self::observe_storage_unsupported as observe_storage;

fn add_local_bytes(
    stats: &mut ProjectStats,
    breakdown: &mut CategoryBreakdown,
    bucket: ProjectBucket,
    size: u64,
) {
    stats.local_bytes = stats.local_bytes.saturating_add(size);
    stats.local_files = stats.local_files.saturating_add(1);
    match bucket {
        ProjectBucket::Incremental => {
            breakdown.incremental = breakdown.incremental.saturating_add(size)
        }
        ProjectBucket::BuildScripts => {
            breakdown.build_scripts = breakdown.build_scripts.saturating_add(size)
        }
        ProjectBucket::Fingerprints => {
            breakdown.fingerprints = breakdown.fingerprints.saturating_add(size)
        }
        ProjectBucket::Binaries => breakdown.binaries = breakdown.binaries.saturating_add(size),
        ProjectBucket::Deps => breakdown.deps_local = breakdown.deps_local.saturating_add(size),
        ProjectBucket::Other => breakdown.other = breakdown.other.saturating_add(size),
    }
}

fn record_scanned_file(
    stats: &mut ProjectStats,
    breakdown: &mut CategoryBreakdown,
    reclaim: &mut ReclaimEstimator,
    cache_candidates: &mut Vec<CacheCandidate>,
    size: u64,
    bucket: ProjectBucket,
    cache_eligible: bool,
    observation: StorageObservation,
) {
    stats.total_bytes = stats.total_bytes.saturating_add(size);
    reclaim.record(size, observation);
    if cache_eligible {
        cache_candidates.push(CacheCandidate {
            size,
            bucket,
            reflink_shared: observation.sharing.shared,
            hardlink_id: observation.hardlink.map(|link| link.id),
        });
    } else {
        add_local_bytes(stats, breakdown, bucket, size);
    }
}

fn finalize_cache_candidates(
    stats: &mut ProjectStats,
    breakdown: &mut CategoryBreakdown,
    reclaim: &ReclaimEstimator,
    candidates: &[CacheCandidate],
) {
    for candidate in candidates {
        // A hardlink is useful evidence of cache backing only when another link
        // survives outside this target/. Links wholly inside the target are a
        // local link group, not evidence that kache's store retains the inode.
        let cache_backed = candidate.reflink_shared
            || candidate
                .hardlink_id
                .is_some_and(|id| reclaim.hardlink_has_external_ref(id));
        if cache_backed {
            stats.cached_bytes = stats.cached_bytes.saturating_add(candidate.size);
        } else {
            add_local_bytes(stats, breakdown, candidate.bucket, candidate.size);
        }
    }
}

fn walk_project_dir(
    dir: &std::path::Path,
    bucket: ProjectBucket,
    cache_eligible: bool,
    stats: &mut ProjectStats,
    breakdown: &mut CategoryBreakdown,
    reclaim: &mut ReclaimEstimator,
    cache_candidates: &mut Vec<CacheCandidate>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        // Never follow a target/ symlink into storage that clean itself will
        // not recursively remove. Omitting the link's tiny allocation keeps the
        // estimate conservative and, more importantly, bounded to this tree.
        if file_type.is_symlink() {
            continue;
        }
        if file_type.is_dir() {
            walk_project_dir(
                &path,
                bucket,
                cache_eligible,
                stats,
                breakdown,
                reclaim,
                cache_candidates,
            );
            continue;
        }
        if !file_type.is_file() {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        let observation = observe_storage(&path, &meta);
        record_scanned_file(
            stats,
            breakdown,
            reclaim,
            cache_candidates,
            meta.len(),
            bucket,
            cache_eligible,
            observation,
        );
    }
}

/// Count a profile's `build` directory. Before Cargo 1.100 it holds build
/// scripts and their `OUT_DIR`s. From 1.100 it holds every unit as
/// `<pkg>/<hash>/`, with the unit's `fingerprint/`, the `out/` rustc or a
/// build script wrote, and a build-script run's `run/`. Anything else counts
/// as build scripts, as the whole directory did before.
fn walk_build_dir(
    dir: &std::path::Path,
    stats: &mut ProjectStats,
    breakdown: &mut CategoryBreakdown,
    reclaim: &mut ReclaimEstimator,
    cache_candidates: &mut Vec<CacheCandidate>,
) {
    for (package, is_dir) in real_entries(dir) {
        let name = package.file_name().unwrap_or_default().to_string_lossy();
        if !is_dir || crate::cargo_layout::legacy_unit_package(&name).is_some() {
            count_path(
                &package,
                is_dir,
                ProjectBucket::BuildScripts,
                false,
                stats,
                breakdown,
                reclaim,
                cache_candidates,
            );
            continue;
        }
        for (unit, is_dir) in real_entries(&package) {
            let name = unit.file_name().unwrap_or_default().to_string_lossy();
            if !is_dir || !crate::cargo_layout::is_unit_hash(&name) {
                count_path(
                    &unit,
                    is_dir,
                    ProjectBucket::BuildScripts,
                    false,
                    stats,
                    breakdown,
                    reclaim,
                    cache_candidates,
                );
                continue;
            }
            let out_bucket = per_unit_out_bucket(&unit);
            for (part, is_dir) in real_entries(&unit) {
                let (bucket, cache_eligible) = match part.file_name().and_then(|name| name.to_str())
                {
                    Some("fingerprint") => (ProjectBucket::Fingerprints, false),
                    Some("out") => out_bucket,
                    _ => (ProjectBucket::BuildScripts, false),
                };
                count_path(
                    &part,
                    is_dir,
                    bucket,
                    cache_eligible,
                    stats,
                    breakdown,
                    reclaim,
                    cache_candidates,
                );
            }
        }
    }
}

/// `dir`'s entries that are regular files or real directories, with whether
/// each is a directory. Symlinks are skipped, as [`walk_project_dir`] skips
/// them.
fn real_entries(dir: &std::path::Path) -> Vec<(std::path::PathBuf, bool)> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let kind = entry.file_type().ok()?;
            (kind.is_dir() || kind.is_file()).then(|| (entry.path(), kind.is_dir()))
        })
        .collect()
}

/// Count one file, or everything below one directory, in `bucket`.
#[allow(clippy::too_many_arguments)]
fn count_path(
    path: &std::path::Path,
    is_dir: bool,
    bucket: ProjectBucket,
    cache_eligible: bool,
    stats: &mut ProjectStats,
    breakdown: &mut CategoryBreakdown,
    reclaim: &mut ReclaimEstimator,
    cache_candidates: &mut Vec<CacheCandidate>,
) {
    if is_dir {
        walk_project_dir(
            path,
            bucket,
            cache_eligible,
            stats,
            breakdown,
            reclaim,
            cache_candidates,
        );
        return;
    }
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    let observation = observe_storage(path, &meta);
    record_scanned_file(
        stats,
        breakdown,
        reclaim,
        cache_candidates,
        meta.len(),
        bucket,
        cache_eligible,
        observation,
    );
}

/// The bucket a per-unit `out` counts in. A build script's binary and a
/// run's `OUT_DIR` count as build scripts, as they do in the legacy layout;
/// every other unit's outputs count as deps.
fn per_unit_out_bucket(unit_dir: &std::path::Path) -> (ProjectBucket, bool) {
    let compiled_build_script = std::fs::read_dir(unit_dir.join("out")).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("build_script_")
        })
    });
    if unit_dir.join("run").is_dir() || compiled_build_script {
        (ProjectBucket::BuildScripts, false)
    } else {
        (ProjectBucket::Deps, true)
    }
}

/// Analyze a project's target/ directory: which files share storage with kache's
/// store (reflinked or hardlinked) vs local-only, with per-category breakdown.
fn compute_project_stats(target_dir: &std::path::Path) -> (ProjectStats, CategoryBreakdown) {
    let mut stats = ProjectStats {
        total_bytes: 0,
        cached_bytes: 0,
        estimated_reclaimable_bytes: 0,
        local_bytes: 0,
        local_files: 0,
    };
    let mut breakdown = CategoryBreakdown::default();
    let mut reclaim = ReclaimEstimator::default();
    let mut cache_candidates = Vec::new();

    for (_, profile_dir) in profile_dirs(target_dir) {
        let Ok(entries) = std::fs::read_dir(&profile_dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };

            if file_type.is_symlink() {
                continue;
            }

            if file_type.is_dir() {
                match name_str.as_ref() {
                    "incremental" => {
                        walk_project_dir(
                            &path,
                            ProjectBucket::Incremental,
                            false,
                            &mut stats,
                            &mut breakdown,
                            &mut reclaim,
                            &mut cache_candidates,
                        );
                    }
                    ".fingerprint" => {
                        walk_project_dir(
                            &path,
                            ProjectBucket::Fingerprints,
                            false,
                            &mut stats,
                            &mut breakdown,
                            &mut reclaim,
                            &mut cache_candidates,
                        );
                    }
                    "build" => {
                        walk_build_dir(
                            &path,
                            &mut stats,
                            &mut breakdown,
                            &mut reclaim,
                            &mut cache_candidates,
                        );
                    }
                    "deps" => {
                        walk_project_dir(
                            &path,
                            ProjectBucket::Deps,
                            true,
                            &mut stats,
                            &mut breakdown,
                            &mut reclaim,
                            &mut cache_candidates,
                        );
                    }
                    _ => {
                        walk_project_dir(
                            &path,
                            ProjectBucket::Other,
                            false,
                            &mut stats,
                            &mut breakdown,
                            &mut reclaim,
                            &mut cache_candidates,
                        );
                    }
                }
            } else if file_type.is_file() {
                let Ok(meta) = std::fs::metadata(&path) else {
                    continue;
                };
                let size = meta.len();
                let binary = is_binary_artifact(&path);
                let bucket = if binary {
                    ProjectBucket::Binaries
                } else {
                    ProjectBucket::Other
                };
                let observation = observe_storage(&path, &meta);
                record_scanned_file(
                    &mut stats,
                    &mut breakdown,
                    &mut reclaim,
                    &mut cache_candidates,
                    size,
                    bucket,
                    !binary,
                    observation,
                );
            }
        }
    }

    // Files directly in target/ (CACHEDIR.TAG, .rustc_info.json, etc.)
    if let Ok(entries) = std::fs::read_dir(target_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if entry.file_type().is_ok_and(|file_type| file_type.is_file())
                && let Ok(meta) = std::fs::metadata(&path)
            {
                let observation = observe_storage(&path, &meta);
                record_scanned_file(
                    &mut stats,
                    &mut breakdown,
                    &mut reclaim,
                    &mut cache_candidates,
                    meta.len(),
                    ProjectBucket::Other,
                    false,
                    observation,
                );
            }
        }
    }

    finalize_cache_candidates(&mut stats, &mut breakdown, &reclaim, &cache_candidates);
    stats.estimated_reclaimable_bytes = reclaim.estimated_reclaimable_bytes();
    (stats, breakdown)
}

/// Physical-byte estimate used by daemon target recovery. The CLI's target
/// preview and the daemon must rank candidates from the same measurement.
pub(crate) fn target_reclaimable_bytes(target_dir: &std::path::Path) -> u64 {
    compute_project_stats(target_dir)
        .0
        .estimated_reclaimable_bytes
}

/// Whether a file in `target/` is a binary-shaped artifact (executable
/// or dynamic library) for stats bucketing purposes.
///
/// Delegates to [`crate::compiler::classify_by_filename`] so the rustc
/// extension table lives in one place. The extensionless case is treated
/// as a binary because in target/ scans (the only context this is called
/// from) the rustc convention is that bin output has no extension on Unix.
fn is_binary_artifact(path: &std::path::Path) -> bool {
    use crate::compiler::{ArtifactKind, classify_by_filename};
    use crate::link::LinkStrategy;

    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let kind = classify_by_filename(name);
    match kind {
        // Mutable runtime-loaded artifacts: bin, dylib, etc.
        kind if kind.link_strategy() == LinkStrategy::Copy => true,
        // Convention: extensionless file in target/ = bin output on Unix.
        ArtifactKind::Other("extensionless") => true,
        _ => false,
    }
}

/// List all cached entries, or show details for a specific crate.
pub fn list(
    config: &Config,
    crate_name: Option<&str>,
    sort_by: &str,
    no_pager: bool,
    json: bool,
) -> Result<()> {
    let inventory = crate::store_view::read(config, true, sort_by)?;

    if json {
        #[derive(serde::Serialize)]
        struct EntryBody<'a> {
            cache_key: &'a str,
            store_dirs: &'a [std::path::PathBuf],
            crate_name: &'a str,
            crate_type: &'a str,
            profile: &'a str,
            size: u64,
            hits: u64,
            created_at: &'a str,
            last_accessed: &'a str,
        }
        let entries = inventory.entries;
        let matching: Vec<&daemon::StatsEntry> = if let Some(name) = crate_name {
            entries
                .iter()
                .filter(|e| crate_name_matches(name, &e.crate_name))
                .collect()
        } else {
            entries.iter().collect()
        };
        let body: Vec<EntryBody> = matching
            .iter()
            .map(|e| EntryBody {
                cache_key: &e.cache_key,
                store_dirs: &e.store_dirs,
                crate_name: &e.crate_name,
                crate_type: &e.crate_type,
                profile: &e.profile,
                size: e.size,
                hits: e.hit_count,
                created_at: &e.created_at,
                last_accessed: &e.last_accessed,
            })
            .collect();
        #[derive(serde::Serialize)]
        struct Body<T> {
            entries: Vec<T>,
            stores: Vec<crate::store_view::StoreSummary>,
        }
        return crate::machine::emit(
            "list",
            Body {
                entries: body,
                stores: inventory.stores,
            },
            Vec::new(),
        );
    }

    for store in &inventory.stores {
        if let Some(error) = &store.error {
            eprintln!("Store {}: unavailable ({error})", store.path.display());
        }
    }
    if let Some(name) = crate_name {
        // Detail view for a specific crate
        let entries = inventory.entries;
        let matching: Vec<_> = entries.iter().filter(|e| e.crate_name == name).collect();

        if matching.is_empty() {
            println!("No cached entries for '{name}'.");
            return Ok(());
        }

        let mut lines = Vec::new();
        for entry in &matching {
            lines.extend(entry_detail_lines(entry));

            if let Some(meta_path) = crate::store_view::entry_meta_path(entry)
                && let Ok(content) = std::fs::read_to_string(&meta_path)
                && let Ok(meta) = serde_json::from_str::<crate::store::EntryMeta>(&content)
            {
                push_nonempty_detail(&mut lines, "  Features: ", &meta.features.join(", "));
                push_nonempty_detail(&mut lines, "  Target:   ", &meta.target);
                lines.push("  Files:".to_string());
                for file in &meta.files {
                    lines.push(format!("    {} ({})", file.name, ByteSize(file.size)));
                }
            }
            lines.push(String::new());
        }
        write_paged(&lines, no_pager);
    } else {
        // Summary view of all entries
        let entries = inventory.entries;

        if entries.is_empty() {
            println!("No cached entries.");
            return Ok(());
        }

        let mut lines = vec![term::heading("kache · entries"), String::new()];
        let mut body = Vec::new();
        for entry in &entries {
            let crate_type = if entry.crate_type.is_empty() {
                "-"
            } else {
                &entry.crate_type
            };
            let profile = if entry.profile.is_empty() {
                "-"
            } else {
                &entry.profile
            };
            body.push(vec![
                entry.crate_name.clone(),
                crate_type.into(),
                profile.into(),
                term::bytes(entry.size),
                term::count(entry.hit_count),
                local_store_date(&entry.created_at),
                local_store_date(&entry.last_accessed),
                crate::store_view::entry_store_locations(entry),
            ]);
        }
        use term::Align::{Left, Right};
        lines.extend(term::table(
            &[
                "CRATE", "TYPE", "PROFILE", "SIZE", "HITS", "CREATED", "ACCESSED", "STORES",
            ],
            &[Left, Left, Left, Right, Right, Left, Left, Left],
            &body,
        ));
        lines.push(String::new());
        lines.push(term::paint(
            term::counted(entries.len() as u64, "entry", "entries"),
            term::Style::Muted,
        ));
        write_paged(&lines, no_pager);
    }

    Ok(())
}

fn crate_name_matches(requested: &str, actual: &str) -> bool {
    requested == actual
}

/// The `kache sync --dry-run` plan, one line per artifact.
fn sync_plan_lines(to_pull: &[(String, String)], to_push: &[(String, String)]) -> Vec<String> {
    let pulls = to_pull
        .iter()
        .map(|(key, name)| format!("  pull  {} ({name})", term::short_key(key)));
    let pushes = to_push
        .iter()
        .map(|(key, name)| format!("  push  {} ({name})", term::short_key(key)));
    pulls.chain(pushes).collect()
}

/// The head of `kache list <crate>` for one entry, times in local time.
fn entry_detail_lines(entry: &daemon::StatsEntry) -> Vec<String> {
    let mut lines = vec![
        format!("Cache key: {}", term::short_key(&entry.cache_key)),
        format!("  Crate:    {}", entry.crate_name),
        format!(
            "  Stores:   {}",
            crate::store_view::entry_store_locations(entry)
        ),
    ];
    push_nonempty_detail(&mut lines, "  Type:     ", &entry.crate_type);
    push_nonempty_detail(&mut lines, "  Profile:  ", &entry.profile);
    lines.push(format!("  Size:     {}", ByteSize(entry.size)));
    lines.push(format!("  Hits:     {}", entry.hit_count));
    lines.push(format!(
        "  Created:  {}",
        term::local_store_time(&entry.created_at)
    ));
    lines.push(format!(
        "  Accessed: {}",
        term::local_store_time(&entry.last_accessed)
    ));
    lines
}

/// The local date of a store timestamp, `2026-10-14`.
fn local_store_date(utc: &str) -> String {
    term::local_store_time(utc).chars().take(10).collect()
}

fn push_nonempty_detail(lines: &mut Vec<String>, prefix: &str, value: &str) {
    if !value.is_empty() {
        lines.push(format!("{prefix}{value}"));
    }
}

/// Resolve the pager to a direct process argv. Quotes group whitespace but are
/// not shell syntax: there is no expansion, operator handling, or interpolation.
fn resolve_pager_argv(
    no_pager: bool,
    stdout_is_terminal: bool,
    kache_pager: Option<&str>,
    pager: Option<&str>,
    is_windows: bool,
) -> Option<Vec<String>> {
    if no_pager || !stdout_is_terminal {
        return None;
    }

    let command = match kache_pager {
        Some(command) => command,
        None => pager.unwrap_or(if is_windows { "more.com" } else { "less -FRX" }),
    };
    let argv = parse_pager_argv(command)?;
    if argv.first().is_none_or(|program| program.is_empty())
        || (argv.len() == 1 && argv[0] == "cat")
    {
        None
    } else {
        Some(argv)
    }
}

/// Split a pager command into argv without invoking a shell. Single and double
/// quotes may group whitespace and are removed; every other character remains
/// literal. An unmatched quote makes the command invalid.
fn parse_pager_argv(command: &str) -> Option<Vec<String>> {
    let mut argv = Vec::new();
    let mut word = String::new();
    let mut quote = None;
    let mut word_started = false;

    for character in command.chars() {
        if let Some(delimiter) = quote {
            if character == delimiter {
                quote = None;
            } else {
                word.push(character);
            }
            continue;
        }

        match character {
            '\'' | '"' => {
                quote = Some(character);
                word_started = true;
            }
            character if character.is_whitespace() => {
                if word_started {
                    argv.push(std::mem::take(&mut word));
                    word_started = false;
                }
            }
            character => {
                word.push(character);
                word_started = true;
            }
        }
    }

    if quote.is_some() {
        return None;
    }
    if word_started {
        argv.push(word);
    }
    Some(argv)
}

fn write_pager_lines<W: std::io::Write>(writer: &mut W, lines: &[String]) -> bool {
    for line in lines {
        if writer.write_all(line.as_bytes()).is_err() {
            return false;
        }
        if writer.write_all(b"\n").is_err() {
            return false;
        }
    }
    true
}

/// Write output lines to a pager when stdout is a terminal, else plain stdout.
/// `KACHE_PAGER` > `$PAGER` > platform default; `cat` or empty disables. Invalid
/// commands and spawn failures fall back to plain output. An early pager exit
/// stops further delivery without failing the command or reprinting the listing.
fn write_paged(lines: &[String], no_pager: bool) {
    let plain = || {
        for line in lines {
            println!("{line}");
        }
    };

    let kache_pager = std::env::var_os("KACHE_PAGER");
    let pager = std::env::var_os("PAGER");
    let Some(argv) = resolve_pager_argv(
        no_pager,
        std::io::stdout().is_terminal(),
        kache_pager
            .as_deref()
            .map(|value| value.to_str().unwrap_or("")),
        pager.as_deref().map(|value| value.to_str().unwrap_or("")),
        cfg!(windows),
    ) else {
        plain();
        return;
    };

    let mut argv = argv.into_iter();
    let Some(program) = argv.next() else {
        plain();
        return;
    };
    let mut child = match std::process::Command::new(program)
        .args(argv)
        .stdin(std::process::Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(_) => {
            plain();
            return;
        }
    };

    if let Some(stdin) = child.stdin.as_mut() {
        let _ = write_pager_lines(stdin, lines);
    }
    drop(child.stdin.take());
    let _ = child.wait();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcMode {
    Cli,
    /// A `kache gc --json` the daemon could not take: requested, but quiet.
    CliQuiet,
    Background,
}

impl GcMode {
    /// The detached worker a build spawned is automatic; a `kache gc` the
    /// user typed is not, and may evict what the remote just delivered.
    pub fn sweep_origin(self) -> crate::store::SweepOrigin {
        match self {
            GcMode::Cli | GcMode::CliQuiet => crate::store::SweepOrigin::Requested,
            GcMode::Background => crate::store::SweepOrigin::Automatic,
        }
    }

    pub fn from_env() -> Self {
        if std::env::var_os("KACHE_AUTO_GC_WORKER").is_some() {
            GcMode::Background
        } else {
            GcMode::Cli
        }
    }
}

/// How many entries one durability sweep flushes before yielding. The daemon
/// sweeps again two seconds later, so a long backlog drains in batches rather
/// than in one hold of the store.
pub(crate) const DURABILITY_FLUSH_BATCH: usize = 64;

/// Run garbage collection locally under `gc.lock`.
pub fn run_gc_local(config: &Config, mode: GcMode) -> Result<crate::store::GcStats> {
    let verbose = mode == GcMode::Cli;
    let store = Store::open(config)?;
    let _gc_lock = match store.try_gc_lock()? {
        Some(lock) => lock,
        None => {
            if verbose {
                println!("Another GC is already running; skipping.");
            }
            return Ok(skipped_gc_stats());
        }
    };
    // Entries stored without an fsync reach disk before anything is judged
    // by age or size; a flusher that never ran is caught up here.
    match store.flush_durability(usize::MAX) {
        Ok(0) => {}
        Ok(flushed) => tracing::info!("flushed {flushed} entries pending durability"),
        Err(error) => tracing::warn!("durability flush before gc failed: {error:#}"),
    }
    let mut combined = crate::store::GcStats::default();
    let started = std::time::Instant::now();

    if verbose {
        print!("Backfilling content hashes...");
        std::io::Write::flush(&mut std::io::stdout()).ok();
    }
    crate::wrapper::prune_session_markers(
        config,
        crate::wrapper::SESSION_MARKER_RETENTION,
        std::time::SystemTime::now(),
    );
    crate::build_script::sweep_hermetic_out_dirs_for_gc(&config.cache_dir);
    let backfilled = store.backfill_content_hashes().unwrap_or(0);
    if verbose {
        if backfilled > 0 {
            println!(
                " {} updated.",
                term::counted(backfilled as u64, "entry", "entries")
            );
        } else {
            println!(" up to date.");
        }
    }

    // Rebuild cost for pre-#594 entries; same sweep, same convergence.
    if verbose {
        print!("Backfilling compile times...");
        std::io::Write::flush(&mut std::io::stdout()).ok();
    }
    let costs = store.backfill_compile_times();
    if verbose {
        println!("{}", compile_time_backfill_message(costs));
    }

    // Entry→blob rows for pre-#608 entries; same sweep, same convergence.
    if verbose {
        print!("Backfilling entry blob maps...");
        std::io::Write::flush(&mut std::io::stdout()).ok();
    }
    let mapped = store.backfill_entry_blobs().unwrap_or(0);
    if verbose {
        if mapped > 0 {
            println!(
                " {} updated.",
                term::counted(mapped as u64, "entry", "entries")
            );
        } else {
            println!(" up to date.");
        }
    }

    // Automatic age retention runs first so later pressure policies observe
    // the reduced physical store. `0` keeps it disabled.
    if config.gc_max_age_hours > 0 {
        if verbose {
            print!(
                "Evicting entries older than {}h...",
                config.gc_max_age_hours
            );
            std::io::Write::flush(&mut std::io::stdout()).ok();
        }
        let age_stats = store.evict_older_than(config.gc_max_age_hours)?;
        add_gc_stats(&mut combined, &age_stats);
        if verbose {
            if age_stats.entries_evicted > 0 {
                println!(
                    " dropped {} from the store ({}); {} became free on disk.",
                    term::counted(age_stats.entries_evicted as u64, "entry", "entries"),
                    crate::report::format_bytes(age_stats.bytes_freed),
                    crate::report::format_bytes(age_stats.disk_bytes_reclaimed),
                );
            } else {
                println!(" none old enough.");
            }
        }
    }

    if verbose {
        print!("Deduplicating entries...");
        std::io::Write::flush(&mut std::io::stdout()).ok();
    }
    let dedup_stats = store
        .evict_duplicate_entries_for(mode.sweep_origin())
        .unwrap_or_default();
    add_gc_stats(&mut combined, &dedup_stats);
    if verbose {
        if dedup_stats.entries_evicted > 0 {
            println!(
                " removed {}.",
                term::counted(
                    dedup_stats.entries_evicted as u64,
                    "duplicate",
                    "duplicates"
                )
            );
        } else {
            println!(" no duplicates found.");
        }
    }

    if verbose {
        print!("Running eviction...");
        std::io::Write::flush(&mut std::io::stdout()).ok();
    }
    let evict_stats = store.evict_for(mode.sweep_origin())?;
    add_gc_stats(&mut combined, &evict_stats);
    if verbose {
        let over_limit = store_over_limit(
            store
                .physical_size()
                .ok()
                .map(|size| size.saturating_sub(evict_stats.bytes_held)),
            config.max_size,
        );
        println!(" {}", describe_eviction(&evict_stats, over_limit));
    }

    // Key lock files and input predictions grow with every distinct key and
    // eviction removes neither (#1126).
    let mut housekeeping = store.sweep_housekeeping();
    // Flight files grow the same way, one per missed key (scheduler/).
    if !store.is_read_only() {
        let flights = crate::scheduler::sweep_stale_flights(&config.cache_dir);
        housekeeping.flights_removed = flights.removed;
        housekeeping.flights_remaining = flights.remaining;
    }
    combined.housekeeping = Some(housekeeping);
    if verbose {
        println!(
            "Housekeeping: removed {} ({} remain), {} ({} remain), {}, {}.",
            term::counted(
                housekeeping.key_locks_removed as u64,
                "stale key lock",
                "stale key locks"
            ),
            housekeeping.key_locks_remaining,
            term::counted(
                housekeeping.flights_removed as u64,
                "stale flight",
                "stale flights"
            ),
            housekeeping.flights_remaining,
            term::counted(
                housekeeping.predictions_pruned as u64,
                "unused input prediction",
                "unused input predictions"
            ),
            term::counted(
                housekeeping.file_hashes_pruned as u64,
                "old file hash",
                "old file hashes"
            ),
        );
    }

    combined.duration_ms = started.elapsed().as_millis() as u64;
    // Still under gc.lock, so the record cannot race another driver.
    // The auto-GC worker used to discard this outcome entirely. A failed write
    // must not fail the sweep it describes.
    let source = if mode == GcMode::Background {
        "auto"
    } else {
        "manual"
    };
    if let Err(e) = crate::report::record_gc_run(config, source, mode.sweep_origin(), &combined) {
        tracing::debug!(
            "gc: could not record {}: {e:#}",
            crate::report::GC_STATS_FILE
        );
    }

    Ok(combined)
}

/// [`run_gc_local`] on the main store, then on each `[cache.volumes]` shard
/// under the shard's own `gc.lock` and budget (kunobi-ninja/kache#974).
/// Returns the main store's stats; a shard that fails is logged and skipped.
/// Each store's lock is its own, so a GC that finds the main store busy
/// still sweeps the shards that are not.
pub fn run_gc_local_with_shards(config: &Config, mode: GcMode) -> Result<crate::store::GcStats> {
    let main = run_gc_local(config, mode)?;
    crate::volume_gc::run_on_volume_shards(config, |shard| {
        if let Some(heading) = shard_sweep_heading(mode, &shard.cache_dir) {
            println!("{heading}");
        }
        run_gc_local(shard, mode)
    });
    Ok(main)
}

/// What `kache gc` prints before it sweeps a shard: nothing unless the sweep
/// itself prints its progress.
fn shard_sweep_heading(mode: GcMode, shard: &std::path::Path) -> Option<String> {
    (mode == GcMode::Cli).then(|| format!("Volume shard {}:", shard.display()))
}

/// The auto-GC worker for the main store, then for each `[cache.volumes]`
/// shard. Each store has its own trigger, budget, and backoff.
pub fn run_auto_gc_workers(config: &Config, retry_delay: std::time::Duration) {
    run_auto_gc_worker(config, retry_delay);
    crate::volume_gc::run_on_volume_shards(config, |shard| {
        run_auto_gc_worker(shard, retry_delay);
        Ok(())
    });
}

/// `kache gc --max-age` on each `[cache.volumes]` shard when the daemon could
/// not take it. A shard whose `gc.lock` is held is left to that GC.
fn evict_shards_older_than(config: &Config, hours: u64) -> Vec<crate::store::GcStats> {
    crate::volume_gc::run_on_volume_shards(config, |shard| {
        let store = Store::open(shard)?;
        let Some(_gc_lock) = store.try_gc_lock()? else {
            return Ok(skipped_gc_stats());
        };
        evict_older_than_recorded(&store, shard, hours)
    })
    .into_iter()
    .map(|(_, stats)| stats)
    .collect()
}

/// One line per `[cache.volumes]` shard for the summary `kache gc` prints.
/// Shards without an index are left out, as GC leaves them.
fn shard_store_lines(config: &Config) -> Vec<String> {
    crate::volume_gc::run_on_volume_shards(config, |shard| {
        let store = Store::open(shard)?;
        Ok(format!(
            "Volume shard {}: {}",
            shard.cache_dir.display(),
            gc_store_usage(
                &store,
                shard.max_size,
                crate::volume_gc::filesystem_bytes(&shard.cache_dir),
                shard.max_share,
            )?
        ))
    })
    .into_iter()
    .map(|(_, line)| line)
    .collect()
}

/// The detached worker the wrapper spawns under size pressure when no daemon
/// takes its hint: sweep, and if live builds pinned entries (or another
/// driver held `gc.lock`), wait `retry_delay` for them to age out and sweep
/// again. The worker exits afterwards, so this is its only later chance. It
/// then records where the store ended so every automatic driver backs off
/// while it stays over budget. A worker whose sweeps both lost `gc.lock`
/// leaves the backoff to the driver that held it.
pub fn run_auto_gc_worker(config: &Config, retry_delay: std::time::Duration) {
    let first = auto_gc_worker_sweep(config);
    let second = first
        .as_ref()
        .is_some_and(auto_gc_retry_wanted)
        .then(|| {
            std::thread::sleep(retry_delay);
            auto_gc_worker_sweep(config)
        })
        .flatten();
    // The later sweep's probe is the fresher account of what is held.
    let Some(last) = [second, first]
        .into_iter()
        .flatten()
        .find(|stats| !stats.skipped)
    else {
        return;
    };
    match Store::open(config).and_then(|store| store.physical_size()) {
        Ok(size) => crate::wrapper::record_auto_gc_outcome(config, size, &last),
        Err(e) => tracing::debug!("auto-gc: store size after the sweep unknown: {e:#}"),
    }
}

/// One worker sweep, if the shared trigger still calls for it. The wrapper
/// checked before spawning, but a daemon that acknowledged the hint too late
/// may have swept since, and the first sweep may have cleared the pressure.
fn auto_gc_worker_sweep(config: &Config) -> Option<crate::store::GcStats> {
    crate::disk_recovery::run(config);
    let size = Store::open(config)
        .and_then(|store| store.physical_size())
        .ok()?;
    if !crate::wrapper::auto_gc_sweep_due(config, size) {
        return None;
    }
    run_gc_local(config, GcMode::Background).ok()
}

/// Whether a second worker sweep can do better than the first: only when the
/// first left entries a live build pinned, or never got `gc.lock`.
fn auto_gc_retry_wanted(first: &crate::store::GcStats) -> bool {
    first.skipped || first.entries_pinned > 0
}

fn skipped_gc_stats() -> crate::store::GcStats {
    crate::store::GcStats {
        skipped: true,
        ..crate::store::GcStats::default()
    }
}

fn add_gc_stats(total: &mut crate::store::GcStats, part: &crate::store::GcStats) {
    total.entries_evicted = total.entries_evicted.saturating_add(part.entries_evicted);
    total.bytes_freed = total.bytes_freed.saturating_add(part.bytes_freed);
    total.blobs_removed = total.blobs_removed.saturating_add(part.blobs_removed);
    total.duration_ms = total.duration_ms.saturating_add(part.duration_ms);
    total.entries_pinned = total.entries_pinned.saturating_add(part.entries_pinned);
    total.entries_unreclaimable = total
        .entries_unreclaimable
        .saturating_add(part.entries_unreclaimable);
    total.disk_bytes_reclaimed = total
        .disk_bytes_reclaimed
        .saturating_add(part.disk_bytes_reclaimed);
    total.entries_failed = total.entries_failed.saturating_add(part.entries_failed);
    total.entries_locked = total.entries_locked.saturating_add(part.entries_locked);
    total.entries_busy_snapshot = total
        .entries_busy_snapshot
        .saturating_add(part.entries_busy_snapshot);
    total.entries_recent_prefiltered = total
        .entries_recent_prefiltered
        .saturating_add(part.entries_recent_prefiltered);
    total.entries_import_pinned = total
        .entries_import_pinned
        .saturating_add(part.entries_import_pinned);
    total.evict_write_ms = total.evict_write_ms.saturating_add(part.evict_write_ms);
    // A measurement of the store, not work done: two sweeps probing the same
    // held bytes must not add up to twice as many.
    total.bytes_held = total.bytes_held.max(part.bytes_held);
    total.skipped |= part.skipped;
}

fn compile_time_backfill_message(result: Result<usize>) -> String {
    match result {
        Ok(0) => " no positive costs recovered this pass.".to_owned(),
        Ok(count) => format!(
            " {} updated.",
            term::counted(count as u64, "entry", "entries")
        ),
        Err(error) => format!(" deferred: {error}"),
    }
}

fn gc_stats_from_breakdown(report: &crate::daemon::GcBreakdown) -> crate::store::GcStats {
    let mut total = crate::store::GcStats::default();
    for part in [&report.age, &report.duplicate, &report.size] {
        total.entries_evicted = total.entries_evicted.saturating_add(part.entries_evicted);
        total.bytes_freed = total.bytes_freed.saturating_add(part.bytes_freed);
        total.entries_pinned = total.entries_pinned.saturating_add(part.entries_pinned);
        total.disk_bytes_reclaimed = total
            .disk_bytes_reclaimed
            .saturating_add(part.disk_bytes_reclaimed);
        total.entries_unreclaimable = total
            .entries_unreclaimable
            .saturating_add(part.entries_unreclaimable);
        total.entries_failed = total.entries_failed.saturating_add(part.entries_failed);
        total.entries_locked = total.entries_locked.saturating_add(part.entries_locked);
        total.evict_write_ms = total.evict_write_ms.saturating_add(part.evict_write_ms);
        total.bytes_held = total.bytes_held.max(part.bytes_held);
    }
    total
}

fn human_gc_output(json: bool) -> bool {
    !json
}

fn gc_store_usage(
    store: &Store,
    max_size: u64,
    filesystem_bytes: Option<u64>,
    share: Option<u64>,
) -> Result<String> {
    Ok(format!(
        "{} / {} · {}",
        ByteSize(store.physical_size()?),
        crate::config::describe_max_size_with(max_size, filesystem_bytes, share),
        term::counted(store.entry_count()? as u64, "entry", "entries")
    ))
}

fn emit_gc_json(config: &Config, skipped: bool, stats: &crate::store::GcStats) -> Result<()> {
    let store = Store::open(config)?;
    let store_bytes = store.physical_size().unwrap_or(0);
    let disk = crate::machine::disk_view(&config.store_dir(), store_bytes, config.max_size);
    #[derive(serde::Serialize)]
    struct Body {
        skipped: bool,
        disk: crate::machine::DiskView,
        entries: usize,
        entries_dropped: usize,
        store_bytes_removed: u64,
        disk_bytes_reclaimed: u64,
        entries_pinned: usize,
        entries_unreclaimable: usize,
        entries_failed: usize,
    }
    let next = crate::machine::next_after_gc(
        &disk,
        stats.entries_unreclaimable,
        stats.disk_bytes_reclaimed,
        stats.bytes_freed,
    );
    // `kache clean --cache --stale` runs this too, and says `clean`.
    crate::machine::emit(
        crate::machine::command(),
        Body {
            skipped,
            disk,
            entries: store.entry_count().unwrap_or(0),
            entries_dropped: stats.entries_evicted,
            store_bytes_removed: stats.bytes_freed,
            disk_bytes_reclaimed: stats.disk_bytes_reclaimed,
            entries_pinned: stats.entries_pinned,
            entries_unreclaimable: stats.entries_unreclaimable,
            entries_failed: stats.entries_failed,
        },
        next,
    )
}

/// Record a GC run `kache gc` made itself. A failed write costs the record,
/// never the GC.
fn record_manual_gc_run(config: &Config, stats: &crate::store::GcStats) {
    if let Err(e) = crate::report::record_gc_run(
        config,
        "manual",
        crate::store::SweepOrigin::Requested,
        stats,
    ) {
        tracing::warn!("recording GC run: {e:#}");
    }
}

/// `kache gc --max-age` run locally because the daemon could not take it. The
/// caller holds gc.lock, so the recorded totals cannot race another driver.
fn evict_older_than_recorded(
    store: &Store,
    config: &Config,
    hours: u64,
) -> Result<crate::store::GcStats> {
    let started = std::time::Instant::now();
    let mut stats = store.evict_older_than(hours)?;
    stats.duration_ms = started.elapsed().as_millis() as u64;
    record_manual_gc_run(config, &stats);
    Ok(stats)
}

/// Run garbage collection via the daemon.
pub fn gc(
    config: &Config,
    max_age_hours: Option<u64>,
    stale_schema: bool,
    json: bool,
) -> Result<()> {
    if stale_schema {
        let store = Store::open(config)?;
        let _gc_lock = match store.try_gc_lock()? {
            Some(lock) => lock,
            None => {
                if json {
                    return emit_gc_json(config, true, &crate::store::GcStats::default());
                }
                println!("Another GC is already running; skipping.");
                return Ok(());
            }
        };
        let started = std::time::Instant::now();
        let mut stats = store.evict_stale_key_schemas(crate::cache_key::CACHE_KEY_VERSION)?;
        stats.duration_ms = started.elapsed().as_millis() as u64;
        record_manual_gc_run(config, &stats);
        if json {
            return emit_gc_json(config, false, &stats);
        }
        println!(
            "Stale-schema GC: {}\nCurrent key schema: {}.",
            describe_eviction(&stats, false),
            crate::cache_key::CACHE_KEY_VERSION,
        );
        let total_size = store.physical_size()?;
        let entry_count = store.entry_count()?;
        println!(
            "Store: {} · {}",
            ByteSize(total_size),
            term::counted(entry_count as u64, "entry", "entries")
        );
        return Ok(());
    }

    let mode = GcMode::from_env();
    if mode == GcMode::Background {
        let sleep_secs = std::env::var("KACHE_AUTO_GC_RETRY_DELAY_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(121);

        run_auto_gc_workers(config, std::time::Duration::from_secs(sleep_secs));
        return Ok(());
    }

    let mut combined = crate::store::GcStats::default();
    let request = {
        let _ticker = term::Ticker::start("Running GC");
        crate::daemon::send_gc_request(config, max_age_hours)
    };
    match request {
        Ok(outcome) if outcome.skipped => {
            if json {
                return emit_gc_json(config, true, &combined);
            }
            println!("Another GC is already running; skipping.");
        }
        Ok(outcome) => {
            if let Some(report) = outcome.breakdown.as_ref() {
                combined = gc_stats_from_breakdown(report);
                if human_gc_output(json) {
                    if let Some(hours) = max_age_hours {
                        println!("Age GC ({hours}h):");
                    } else {
                        println!(
                            "GC complete: age {}, duplicates {}, size {}.",
                            report.age.entries_evicted,
                            report.duplicate.entries_evicted,
                            report.size.entries_evicted,
                        );
                    }
                    let store = Store::open(config)?;
                    let over_limit = store_over_limit(
                        store
                            .physical_size()
                            .ok()
                            .map(|size| size.saturating_sub(combined.bytes_held)),
                        config.max_size,
                    );
                    println!("Eviction: {}", describe_eviction(&combined, over_limit));
                }
            } else if human_gc_output(json) {
                if let Some(hours) = max_age_hours {
                    println!(
                        "Evicted {} older than {hours}h.",
                        term::counted(outcome.evicted.unwrap_or(0) as u64, "entry", "entries")
                    );
                } else {
                    println!(
                        "Evicted {} (daemon returned no per-policy breakdown).",
                        term::counted(outcome.evicted.unwrap_or(0) as u64, "entry", "entries")
                    );
                }
                combined.entries_evicted = outcome.evicted.unwrap_or(0);
            }
        }
        Err(e) => {
            if human_gc_output(json) {
                println!("Daemon GC failed ({e}), running locally...");
            }
            if let Some(hours) = max_age_hours {
                let store = Store::open(config)?;
                let _gc_lock = match store.try_gc_lock()? {
                    Some(lock) => lock,
                    None => {
                        if json {
                            return emit_gc_json(config, true, &combined);
                        }
                        println!("Another GC is already running; skipping.");
                        return Ok(());
                    }
                };
                if human_gc_output(json) {
                    print!("Running eviction...");
                    std::io::Write::flush(&mut std::io::stdout()).ok();
                }
                let evict_stats = evict_older_than_recorded(&store, config, hours)?;
                drop(_gc_lock);
                evict_shards_older_than(config, hours);
                combined = evict_stats.clone();
                if human_gc_output(json) {
                    let over_limit = store_over_limit(
                        store
                            .physical_size()
                            .ok()
                            .map(|size| size.saturating_sub(evict_stats.bytes_held)),
                        config.max_size,
                    );
                    println!(" {}", describe_eviction(&evict_stats, over_limit));
                }
            } else {
                combined = run_gc_local_with_shards(
                    config,
                    if json { GcMode::CliQuiet } else { GcMode::Cli },
                )?;
            }
        }
    }

    if json {
        return emit_gc_json(config, false, &combined);
    }

    let store = Store::open(config)?;
    println!(
        "Store: {}",
        gc_store_usage(
            &store,
            config.max_size,
            crate::cache_fs::probe(&config.cache_dir).total_bytes,
            config.max_share,
        )?
    );
    for line in shard_store_lines(config) {
        println!("{line}");
    }

    Ok(())
}

/// Wipe the entire cache or entries for a specific crate.
/// What `kache clean --cache` says about seeds a running compile kept.
fn held_seeds_message(held: usize) -> Option<String> {
    (held > 0).then(|| format!("Kept {held} incremental seed(s) a running compile is using."))
}

pub fn purge(config: &Config, crate_filter: Option<&str>) -> Result<()> {
    let store = Store::open(config)?;

    // Purge is a bulk mutation like a GC sweep, so it holds the same
    // cross-process lock every GC driver takes: a sweep either finishes
    // before the purge starts or sees the store only after the purge is
    // done, never a half-wiped one. Per-blob safety against concurrent
    // builds still comes from the delete-row-first transactional gates.
    let _gc_lock = store.acquire_gc_lock().context("locking GC for purge")?;

    if let Some(name) = crate_filter {
        let entries = store.list_entries("name")?;
        let mut removed = 0;
        let mut skipped = 0;
        for entry in &entries {
            if entry.crate_name == name {
                // A corrupt entry (unloadable meta.json) refuses removal to
                // avoid leaking blob refcounts (#276); report it and keep going.
                if let Err(e) = store.remove_entry(&entry.cache_key) {
                    eprintln!("  skipped {}: {e:#}", entry.cache_key);
                    skipped += 1;
                    continue;
                }
                removed += 1;
            }
        }
        println!(
            "Removed {} for '{name}'.",
            term::counted(removed as u64, "entry", "entries")
        );
        if skipped > 0 {
            println!(
                "Skipped {skipped} corrupt entr{} (see warnings above).",
                if skipped == 1 { "y" } else { "ies" }
            );
        }
    } else {
        store.clear()?;
        println!("Cleared entire local store.");
        let held = crate::incremental_policy::clear_seed_store(&config.cache_dir)
            .context("removing incremental seeds")?;
        if let Some(message) = held_seeds_message(held) {
            println!("{message}");
        }
        // Runs a target directory still links to stay: removing them would
        // break its next build.
        let sweep = crate::build_script::sweep_hermetic_out_dirs(
            &config.cache_dir,
            std::time::Duration::ZERO,
        )?;
        println!(
            "Removed {} build-script runs; kept {} that target directories link to.",
            sweep.removed, sweep.kept
        );
    }

    Ok(())
}

/// Outcome of one key press in the interactive `clean` selector.
#[derive(Debug, PartialEq, Eq)]
enum CleanStep {
    /// Stay in the loop (cursor/selection may have changed).
    Continue,
    /// Quit without deleting.
    Cancel,
    /// Delete the currently-selected targets.
    Confirm,
}

/// Apply one key press to the `clean` selector state. Pure (mutates the passed
/// `selected`/`cursor`), so the navigation/selection logic is unit-testable
/// without a terminal.
fn clean_handle_key(
    code: crossterm::event::KeyCode,
    selected: &mut [bool],
    cursor: &mut usize,
    len: usize,
) -> CleanStep {
    use crossterm::event::KeyCode;
    match code {
        KeyCode::Char('q') | KeyCode::Esc => return CleanStep::Cancel,
        KeyCode::Up => *cursor = cursor.saturating_sub(1),
        KeyCode::Down if *cursor + 1 < len => *cursor += 1,
        KeyCode::Char(' ') if *cursor < selected.len() => {
            selected[*cursor] = !selected[*cursor];
            if *cursor + 1 < len {
                *cursor += 1;
            }
        }
        KeyCode::Char('a') => {
            for s in selected.iter_mut() {
                *s = true;
            }
        }
        KeyCode::Char('n') => {
            for s in selected.iter_mut() {
                *s = false;
            }
        }
        KeyCode::Enter => return CleanStep::Confirm,
        _ => {}
    }
    CleanStep::Continue
}

/// Ignore key-repeat/release notifications: one physical key press must apply
/// exactly one selector action on terminals that report all key event kinds.
fn clean_handle_event(
    event: crossterm::event::Event,
    selected: &mut [bool],
    cursor: &mut usize,
    len: usize,
) -> CleanStep {
    use crossterm::event::{Event, KeyEventKind};
    match event {
        Event::Key(key) if key.kind == KeyEventKind::Press => {
            clean_handle_key(key.code, selected, cursor, len)
        }
        _ => CleanStep::Continue,
    }
}

/// Render one frame of the interactive `clean` selector. Extracted from the
/// event loop so it can be unit-tested against a ratatui `TestBackend` with a
/// fixed `targets`/`selected`/`cursor` state (the real loop owns the terminal).
fn draw_clean(
    frame: &mut ratatui::Frame,
    targets: &[TargetEntry],
    selected: &[bool],
    cursor: usize,
    root: &std::path::Path,
) {
    use ratatui::prelude::*;
    use ratatui::widgets::*;

    // Keep the raw per-row/header totals, but label the selection's scan-time
    // physical-reclaim estimate explicitly. It is not the cached-file total:
    // partial reflinks and hardlink groups need extent/link-aware accounting.
    let selected_size: u64 = targets
        .iter()
        .zip(selected.iter())
        .filter(|(_, s)| **s)
        .map(|(t, _)| t.estimated_reclaimable_bytes)
        .sum();
    let selected_count = selected.iter().filter(|s| **s).count();
    let total_size: u64 = targets.iter().map(|t| t.size).sum();
    let total_cached: u64 = targets.iter().map(|t| t.cached_bytes).sum();

    let area = frame.area();

    let chunks = Layout::vertical([
        Constraint::Length(3), // Header
        Constraint::Min(5),    // Table
        Constraint::Length(4), // Detail panel
        Constraint::Length(3), // Help
    ])
    .split(area);

    // Header
    let header = Paragraph::new(format!(
        " {} dirs ({} total, {} cached)    Selected: {} (est. {})",
        targets.len(),
        ByteSize(total_size),
        ByteSize(total_cached),
        selected_count,
        ByteSize(selected_size),
    ))
    .block(Block::bordered().title(" kache clean "));
    frame.render_widget(header, chunks[0]);

    // List
    let rows: Vec<Row> = targets
        .iter()
        .zip(selected.iter())
        .enumerate()
        .map(|(i, (t, sel))| {
            let rel = t.path.strip_prefix(root).unwrap_or(&t.path);
            let checkbox = if *sel { "[x]" } else { "[ ]" };
            let profile_str = if t.profiles.is_empty() {
                String::new()
            } else {
                format!("[{}]", t.profiles.join(", "))
            };
            let style = if i == cursor {
                Style::default().add_modifier(Modifier::REVERSED)
            } else if *sel {
                Style::default().fg(Color::Red)
            } else {
                Style::default()
            };
            Row::new(vec![
                Cell::from(format!(" {checkbox}")),
                Cell::from(format!("{}", rel.display())),
                Cell::from(format!("{:>10}", ByteSize(t.size))),
                Cell::from(format!("{:>10}", ByteSize(t.cached_bytes))),
                Cell::from(profile_str),
            ])
            .style(style)
        })
        .collect();

    let widths = [
        Constraint::Length(5),
        Constraint::Min(20),
        Constraint::Length(10),
        Constraint::Length(10),
        Constraint::Length(16),
    ];

    let table =
        Table::new(rows, widths).block(Block::bordered().title(" Select directories to remove "));
    frame.render_widget(table, chunks[1]);

    // Detail panel — breakdown for cursor row
    let current = &targets[cursor];
    let b = &current.breakdown;
    let rel = current.path.strip_prefix(root).unwrap_or(&current.path);
    let cached_pct = if current.size > 0 {
        (current.cached_bytes as f64 / current.size as f64) * 100.0
    } else {
        0.0
    };
    let detail_title = format!(
        " {} — {} total, {} cached ({:.0}%) ",
        rel.display(),
        ByteSize(current.size),
        ByteSize(current.cached_bytes),
        cached_pct,
    );
    let detail_lines = vec![
        Line::from(vec![
            Span::styled("  incremental: ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{:>10}", ByteSize(b.incremental))),
            Span::raw("   "),
            Span::styled("build: ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{:>10}", ByteSize(b.build_scripts))),
            Span::raw("   "),
            Span::styled("deps (local): ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{:>10}", ByteSize(b.deps_local))),
        ]),
        Line::from(vec![
            Span::styled("  fingerprint: ", Style::default().fg(Color::DarkGray)),
            Span::raw(format!("{:>10}", ByteSize(b.fingerprints))),
            Span::raw("   "),
            Span::styled("binaries: ", Style::default().fg(Color::DarkGray)),
            Span::raw(format!("{:>7}", ByteSize(b.binaries))),
            Span::raw("   "),
            Span::styled("other: ", Style::default().fg(Color::DarkGray)),
            Span::raw(format!("{:>17}", ByteSize(b.other))),
        ]),
    ];
    let detail = Paragraph::new(detail_lines).block(Block::bordered().title(detail_title));
    frame.render_widget(detail, chunks[2]);

    // Help bar
    let help = Paragraph::new(
        " space: toggle  a: select all  n: select none  enter: delete selected  q: cancel",
    )
    .style(Style::default().fg(Color::DarkGray))
    .block(Block::bordered());
    frame.render_widget(help, chunks[3]);
}

#[derive(Debug, Clone, serde::Serialize)]
struct CleanSkipped {
    path: String,
    reason: String,
    /// The directory no longer exists, so there is nothing to measure; its
    /// registry entry is forgotten.
    missing: bool,
}

#[derive(Debug, Clone, serde::Serialize)]
struct CleanFailed {
    path: String,
    reason: String,
}

impl CleanFailed {
    fn new(path: &std::path::Path, reason: &str) -> Self {
        Self {
            path: path.display().to_string(),
            reason: reason.to_string(),
        }
    }
}

pub(crate) const DEFAULT_TRACKED_STALE_HOURS: u64 = 336;

/// Which target directories `kache clean` looks at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CleanScope {
    /// The ones kache tracks, filtered.
    Tracked(TrackedSelection),
    /// `target/` directories found under this directory.
    Scan(std::path::PathBuf),
}

/// `14d`, `36h`: a window in whole days when it is one.
fn window_label(hours: u64) -> String {
    if hours > 0 && hours.is_multiple_of(24) {
        format!("{}d", hours / 24)
    } else {
        format!("{hours}h")
    }
}

/// The window a tracked clean can widen to, when it selects less than that.
const WIDER_STALE_HOURS: u64 = 7 * 24;

/// Whether `--stale 7d` would select more than `selection` does.
fn can_widen(selection: TrackedSelection) -> bool {
    match selection {
        TrackedSelection::Orphaned => true,
        TrackedSelection::StaleOrOrphaned(hours) => hours > WIDER_STALE_HOURS,
    }
}

/// How a tracked clean preview ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanEnd {
    /// `--dry-run`: names the command that removes what it selected.
    DryRun,
    /// Only previously interrupted deletions finished.
    Recovered,
    /// A clean that found nothing to remove.
    NothingRemoved,
}

fn plan_end(dry_run: bool, recovered: &[std::path::PathBuf]) -> PlanEnd {
    if dry_run {
        PlanEnd::DryRun
    } else if recovered.is_empty() {
        PlanEnd::NothingRemoved
    } else {
        PlanEnd::Recovered
    }
}

/// The text for interrupted removals. JSON output lists them itself.
fn interrupted_lines(json: bool, preview: bool, paths: &[std::path::PathBuf]) -> Vec<String> {
    if json {
        return Vec::new();
    }
    let action = if preview {
        "Would finish removing"
    } else {
        "Finished removing"
    };
    paths
        .iter()
        .map(|path| format!("{action} {}", path.display()))
        .collect()
}

/// Whether a tracked clean reads every target kache knows. A preview, or a
/// clean that selected nothing, shows what it keeps, so it answers "what is
/// using my disk" too; a clean that removes something does not need it.
fn builds_plan(preview: bool, selected: usize) -> bool {
    preview || selected == 0
}

/// The tracked selection a clean builds its plan for, if it builds one: a
/// scan of a named directory has none.
fn plan_selection(
    selection: Option<TrackedSelection>,
    preview: bool,
    selected: usize,
) -> Option<TrackedSelection> {
    selection.filter(|_| builds_plan(preview, selected))
}

/// Whether that view is printed as text: `--dry-run`, or a clean with
/// nothing to remove. JSON prints the same plan; otherwise the selector runs.
fn prints_plan(json: bool, dry_run: bool, selected: usize) -> bool {
    !json && (dry_run || selected == 0)
}

/// What `kache clean --cache` or `--crate` removes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CacheClean {
    /// Entries older than this many hours.
    OlderThan(u64),
    /// Entries from old or unrecorded cache-key schemas.
    StaleSchema,
    /// Every entry.
    All,
    /// One crate's entries.
    Crate(String),
}

/// `kache clean --cache` and its hidden forms. Eviction by age runs at once,
/// as the daemon would. Removing everything, or a whole crate, asks first
/// unless `yes` is set.
pub fn clean_cache(
    config: &Config,
    what: CacheClean,
    dry_run: bool,
    yes: bool,
    json: bool,
) -> Result<()> {
    let (entries, bytes) = cache_counts(&Store::open(config)?, &what)?;
    let seed_notice = matches!(what, CacheClean::All)
        .then(|| crate::incremental_policy::seed_store_bytes(&config.cache_dir))
        .flatten()
        .map(seed_store_notice);
    let notice = join_notices(cache_quarantine_notice(config, &what)?, seed_notice);
    let action = cache_action(what, entries, bytes, dry_run, json)?;
    if let Some(notice) = notice.as_ref().filter(|_| !json) {
        println!("{notice}");
    }
    match action {
        CacheAction::Say(message) if json => {
            #[derive(serde::Serialize)]
            struct Body {
                preview: bool,
                entries: usize,
                bytes: u64,
                message: String,
                #[serde(skip_serializing_if = "Option::is_none")]
                notice: Option<String>,
            }
            crate::machine::emit(
                "clean",
                Body {
                    preview: dry_run,
                    entries,
                    bytes,
                    message,
                    notice,
                },
                Vec::new(),
            )
        }
        CacheAction::Say(text) => {
            println!("{text}");
            Ok(())
        }
        CacheAction::Gc {
            max_age_hours,
            stale_schema,
        } => gc(config, max_age_hours, stale_schema, json),
        CacheAction::Purge {
            crate_name,
            question,
        } => {
            let terminal = std::io::stdin().is_terminal();
            if !confirm_removal_with(&question, yes, terminal, |question| {
                prompt_yes_no(question, false, false)
            })? {
                println!("Nothing removed.");
                return Ok(());
            }
            purge(config, crate_name.as_deref())
        }
    }
}

/// Full cache removal also deletes the incremental sessions kept for seeding,
/// which the entry count and size leave out.
fn seed_store_notice(bytes: u64) -> String {
    format!(
        "Full cache removal also deletes {} of incremental sessions kept for seeding, except any a running compile is using.",
        term::bytes(bytes)
    )
}

/// One notice from two, on separate lines.
fn join_notices(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(first), Some(second)) => Some(format!("{first}\n{second}")),
        (first, second) => first.or(second),
    }
}

/// Full cache removal includes forensic copies; show this before confirmation.
fn cache_quarantine_notice(config: &Config, what: &CacheClean) -> Result<Option<String>> {
    if !matches!(what, CacheClean::All) {
        return Ok(None);
    }
    let files = crate::store::quarantined_index_files(&config.index_db_path())?;
    if files.is_empty() {
        return Ok(None);
    }
    let bytes: u64 = files.iter().map(|file| file.bytes).sum();
    Ok(Some(format!(
        "Full cache removal also deletes {} quarantined index files ({}). Save these copies first if needed for investigation.",
        files.len(),
        term::bytes(bytes)
    )))
}

/// The entries a cache clean is about, and their bytes: one crate's, or
/// the whole cache's.
fn cache_counts(store: &Store, what: &CacheClean) -> Result<(usize, u64)> {
    match what {
        CacheClean::Crate(name) => crate_entries(store, name),
        _ => Ok((store.entry_count()?, store.physical_size()?)),
    }
}

/// What a cache clean does.
#[derive(Debug, PartialEq, Eq)]
enum CacheAction {
    /// Print this and stop: a preview, or nothing to remove.
    Say(String),
    Gc {
        max_age_hours: Option<u64>,
        stale_schema: bool,
    },
    /// Ask `question`, then remove one crate's entries or all of them.
    Purge {
        crate_name: Option<String>,
        question: String,
    },
}

/// Decide a cache clean from what it is about. Pure.
fn cache_action(
    what: CacheClean,
    entries: usize,
    bytes: u64,
    dry_run: bool,
    json: bool,
) -> Result<CacheAction> {
    if dry_run {
        return Ok(CacheAction::Say(cache_preview(&what, entries, bytes)));
    }
    Ok(match what {
        CacheClean::OlderThan(hours) => CacheAction::Gc {
            max_age_hours: Some(hours),
            stale_schema: false,
        },
        CacheClean::StaleSchema => CacheAction::Gc {
            max_age_hours: None,
            stale_schema: true,
        },
        CacheClean::All | CacheClean::Crate(_) if json => anyhow::bail!(
            "removing cache entries this way has no JSON form yet; run it without `--json`."
        ),
        CacheClean::Crate(name) if entries == 0 => {
            CacheAction::Say(format!("No cache entries for '{name}'."))
        }
        what => {
            let question = format!("Remove {}?", removal_words(&what, entries, bytes));
            CacheAction::Purge {
                crate_name: match what {
                    CacheClean::Crate(name) => Some(name),
                    _ => None,
                },
                question,
            }
        }
    })
}

/// How many of the cache's entries belong to `name`, and their bytes.
fn crate_entries(store: &Store, name: &str) -> Result<(usize, u64)> {
    let matching: Vec<_> = store
        .list_entries("name")?
        .into_iter()
        .filter(|entry| entry.crate_name == name)
        .collect();
    Ok((
        matching.len(),
        matching.iter().map(|entry| entry.size).sum(),
    ))
}

/// `all 4 cache entries (6.8 MiB)`, `2 cache entries for 'serde' (957 KiB)`.
fn removal_words(what: &CacheClean, entries: usize, bytes: u64) -> String {
    let plural = if entries == 1 { "y" } else { "ies" };
    match what {
        CacheClean::Crate(name) => format!(
            "{} cache entr{plural} for '{name}' ({})",
            term::count(entries as u64),
            term::bytes(bytes)
        ),
        _ => format!(
            "all {} cache entr{plural} ({})",
            term::count(entries as u64),
            term::bytes(bytes)
        ),
    }
}

/// What a cache clean would do, for `--dry-run`. Pure.
fn cache_preview(what: &CacheClean, entries: usize, bytes: u64) -> String {
    match what {
        CacheClean::OlderThan(hours) => format!(
            "Cache is {} in {}. This would evict the entries older than {}.",
            term::bytes(bytes),
            term::counted(entries as u64, "entry", "entries"),
            window_label(*hours)
        ),
        CacheClean::StaleSchema => format!(
            "This would remove the entries not keyed by schema {}.",
            crate::cache_key::CACHE_KEY_VERSION
        ),
        CacheClean::Crate(name) if entries == 0 => format!("No cache entries for '{name}'."),
        what => format!("Would remove {}.", removal_words(what, entries, bytes)),
    }
}

/// `--yes`, or a yes at `prompt` when `terminal`. Without a terminal and
/// without `--yes` nothing is removed and the command fails with
/// [`no_terminal`].
fn confirm_removal_with(
    question: &str,
    yes: bool,
    terminal: bool,
    prompt: impl FnOnce(&str) -> Result<bool>,
) -> Result<bool> {
    if yes {
        return Ok(true);
    }
    if !terminal {
        return Err(no_terminal("nothing removed", &command_args(), true));
    }
    prompt(question)
}

/// `argv` as one line the platform's shell reads back as the same words:
/// [`shell_line`] for a POSIX shell, double quotes for cmd and PowerShell.
fn command_line(argv: &[String], windows: bool) -> String {
    if !windows {
        return shell_line(argv);
    }
    let plain = |word: &str| {
        !word.is_empty()
            && word
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_./:=@+,\\~".contains(c))
    };
    argv.iter()
        .map(|word| {
            if plain(word) {
                word.clone()
            } else {
                format!("\"{}\"", word.replace('"', "\\\""))
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The arguments this process was started with, after the program name.
pub(crate) fn command_args() -> Vec<String> {
    kache_client::engine_entry(std::env::args_os().collect(), crate::VERSION)
        .map(|entry| {
            entry
                .args
                .into_iter()
                .skip(1)
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default()
}

/// The error a command that asks first gives when there is no terminal and
/// no `--yes`: `outcome`, then the same command line with `--yes`, and
/// `--dry-run` when `preview` says the command has one.
pub(crate) fn no_terminal(outcome: &str, args: &[String], preview: bool) -> anyhow::Error {
    retry_with_yes(outcome, "there is no terminal to ask", args, preview)
}

/// [`no_terminal`] with another reason nobody answered.
fn retry_with_yes(outcome: &str, why: &str, args: &[String], preview: bool) -> anyhow::Error {
    let mut argv = vec!["kache".to_string()];
    argv.extend(args.iter().cloned());
    argv.push("--yes".to_string());
    let preview = if preview {
        ", or --dry-run to preview"
    } else {
        ""
    };
    anyhow::anyhow!(
        "{outcome}: {why}. Run `{}` to go ahead without asking{preview}.",
        command_line(&argv, cfg!(windows))
    )
}

/// Whether nothing is at `path` any more. A lookup that fails another way,
/// such as a permission error, does not say the directory is gone.
fn path_was_removed(path: &std::path::Path) -> bool {
    std::fs::symlink_metadata(path).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

#[derive(serde::Serialize)]
struct UnitCleanRow {
    path: String,
    workspace: String,
    plan: crate::target_liveness::Plan,
    /// Units of dependency versions the workspace's `Cargo.lock` no longer
    /// lists, and units built on them ([`crate::unit_outdated`]).
    outdated: crate::unit_prune::Pruned,
    removed: crate::unit_prune::Pruned,
}

fn unit_target_matches(
    root: &crate::store::TrackedTargetRoot,
    selected: Option<&std::path::Path>,
) -> bool {
    selected.is_none_or(|path| path == root.path || path == root.workspace_root)
}

fn unit_target_intact(root: &crate::store::TrackedTargetRoot) -> bool {
    root.workspace_root.is_dir()
        && crate::machine::target_root_is_safe(&root.path, &root.workspace_root)
        && crate::machine::directory_identity(&root.path) == Some(root.identity)
}

fn unit_cleanup_roots(
    roots: Vec<crate::store::TrackedTargetRoot>,
    selected: Option<&std::path::Path>,
) -> Vec<crate::store::TrackedTargetRoot> {
    roots
        .into_iter()
        .filter(|root| unit_target_matches(root, selected) && unit_target_intact(root))
        .collect()
}

fn unit_cleanup_ready(
    root: &crate::store::TrackedTargetRoot,
    plan: &crate::target_liveness::Plan,
) -> bool {
    plan.status == "ready" && unit_target_intact(root)
}

fn unit_preview(dry_run: bool, yes: bool, json: bool) -> bool {
    dry_run || (json && !yes)
}

fn unit_cleanup_needs_confirmation(preview: bool, units: usize) -> bool {
    !preview && units > 0
}

fn render_unit_plan(path: &str, plan: &crate::target_liveness::Plan) -> String {
    if plan.status == "ready" {
        format!(
            "{path}: {} ({}), {} live and {} unknown units kept",
            term::counted(plan.units as u64, "obsolete unit", "obsolete units"),
            ByteSize(plan.bytes),
            plan.protected,
            plan.unknown
        )
    } else {
        format!(
            "{path}: {}; everything kept. Capture a receipt with KACHE_TARGET_LIVENESS=1 kache cargo check",
            plan.status
        )
    }
}

/// Whether a confirmed clean removes `root`'s outdated units: some were
/// found, and the target is still the one recorded.
fn outdated_cleanup_ready(
    root: &crate::store::TrackedTargetRoot,
    outdated: &crate::unit_prune::Pruned,
) -> bool {
    outdated.units > 0 && unit_target_intact(root)
}

/// What the outdated-unit check found in one target, `None` when nothing.
fn render_outdated_units(path: &str, outdated: &crate::unit_prune::Pruned) -> Option<String> {
    (outdated.units > 0).then(|| {
        format!(
            "{path}: {} ({}) of dependency versions Cargo.lock no longer lists",
            term::counted(outdated.units as u64, "outdated unit", "outdated units"),
            ByteSize(outdated.bytes)
        )
    })
}

/// Remove units excluded by an intact receipt for the recorded Cargo command,
/// and units of dependency versions the workspace's lockfile no longer lists.
pub(crate) fn clean_units(
    config: &Config,
    path: Option<std::path::PathBuf>,
    dry_run: bool,
    yes: bool,
    json: bool,
) -> Result<()> {
    clean_units_with_output(config, path, dry_run, yes, json, &mut |line| {
        println!("{line}")
    })
}

fn clean_units_with_output(
    config: &Config,
    path: Option<std::path::PathBuf>,
    dry_run: bool,
    yes: bool,
    json: bool,
    human_output: &mut impl FnMut(String),
) -> Result<()> {
    let selected = path
        .map(|path| {
            std::fs::canonicalize(&path)
                .with_context(|| format!("cannot select {}", path.display()))
        })
        .transpose()?;
    let store = Store::open(config)?;
    let roots = unit_cleanup_roots(store.tracked_target_roots(0)?, selected.as_deref());
    let mut rows: Vec<_> = roots
        .iter()
        .map(|root| UnitCleanRow {
            path: root.path.display().to_string(),
            workspace: root.workspace_root.display().to_string(),
            plan: crate::target_liveness::preview(config, &root.path, &root.workspace_root),
            outdated: crate::unit_outdated::preview(&root.path, &root.workspace_root),
            removed: Default::default(),
        })
        .collect();
    let units: usize = rows
        .iter()
        .map(|row| row.plan.units + row.outdated.units)
        .sum();
    let preview = unit_preview(dry_run, yes, json);
    if !json {
        if rows.is_empty() {
            human_output("No intact tracked target matches. Capture one with KACHE_TARGET_LIVENESS=1 kache cargo check.".into());
        }
        for row in &rows {
            human_output(render_unit_plan(&row.path, &row.plan));
            if let Some(line) = render_outdated_units(&row.path, &row.outdated) {
                human_output(line);
            }
        }
    }
    let answer = if unit_cleanup_needs_confirmation(preview, units) {
        Some(confirm_removal_with(
            &format!("Remove {units} obsolete build units?"),
            yes,
            std::io::stdin().is_terminal(),
            |question| prompt_yes_no(question, false, false),
        )?)
    } else {
        None
    };
    if answer == Some(true) {
        for (root, row) in roots.iter().zip(&mut rows) {
            if unit_cleanup_ready(root, &row.plan) {
                row.removed = crate::target_liveness::prune(
                    config,
                    &root.path,
                    &root.workspace_root,
                    None,
                    std::time::SystemTime::now(),
                )?;
            }
            // After the receipt's cleanup, which checks the target is as it
            // recorded it.
            if outdated_cleanup_ready(root, &row.outdated) {
                row.removed = row.removed
                    + crate::unit_outdated::prune(
                        &config.cache_dir,
                        &root.path,
                        &root.workspace_root,
                    );
            }
        }
    }
    if json {
        #[derive(serde::Serialize)]
        struct Body {
            preview: bool,
            targets: Vec<UnitCleanRow>,
        }
        return crate::machine::emit(
            "clean",
            Body {
                preview,
                targets: rows,
            },
            Vec::new(),
        );
    }
    let removed: usize = rows.iter().map(|row| row.removed.units).sum();
    let bytes: u64 = rows.iter().map(|row| row.removed.bytes).sum();
    if let Some(line) = unit_clean_summary(preview, answer, removed, bytes) {
        human_output(line);
    }
    Ok(())
}

/// The last line of a unit clean, after the answer to its question if it
/// asked one: none for a preview.
fn unit_clean_summary(
    preview: bool,
    answer: Option<bool>,
    removed: usize,
    bytes: u64,
) -> Option<String> {
    if preview {
        return None;
    }
    if answer == Some(false) {
        return Some("Nothing removed.".into());
    }
    Some(format!(
        "Removed {} ({}).",
        term::counted(removed as u64, "obsolete unit", "obsolete units"),
        ByteSize(bytes)
    ))
}

/// Find and remove target directories, either below cwd or from the bounded
/// machine-local registry populated by the compiler wrapper.
pub fn clean(
    config: &Config,
    dry_run: bool,
    yes: bool,
    json: bool,
    scope: CleanScope,
) -> Result<()> {
    let terminal = std::io::stdout().is_terminal();
    clean_with_terminal(config, dry_run, yes, json, scope, terminal)
}

fn clean_with_terminal(
    config: &Config,
    dry_run: bool,
    yes: bool,
    json: bool,
    scope: CleanScope,
    terminal: bool,
) -> Result<()> {
    use crossterm::event;
    use ratatui::prelude::*;
    use std::io::stdout;

    // The selector needs a terminal: refuse before scanning or forgetting
    // anything.
    if !dry_run && !yes && !json && !terminal {
        return Err(no_terminal("nothing removed", &command_args(), true));
    }
    let (root, selection) = match &scope {
        CleanScope::Scan(dir) => {
            if !dir.is_dir() {
                anyhow::bail!("{} is not a directory", dir.display());
            }
            (std::path::absolute(dir)?, None)
        }
        CleanScope::Tracked(selection) => (std::env::current_dir()?, Some(*selection)),
    };
    let preview = dry_run || (json && !yes);
    let interrupted =
        if matches!(selection, Some(TrackedSelection::StaleOrOrphaned(_))) && (preview || yes) {
            crate::target_cleanup::pending::finish(&config.cache_dir, preview)
        } else {
            Vec::new()
        };
    for line in interrupted_lines(json, preview, &interrupted) {
        println!("{line}");
    }
    let (mut targets, skipped, orphans) = {
        let _ticker = term::Ticker::start("Measuring target directories");
        if let Some(selection) = selection {
            tracked_target_entries(config, selection, preview)?
        } else {
            let mut targets = Vec::new();
            find_target_dirs_in(&root, &mut targets);
            (targets, Vec::new(), std::collections::HashSet::new())
        }
    };
    // Sort by size descending
    targets.sort_by_key(|entry| std::cmp::Reverse(entry.size));

    let shown = prints_plan(json, dry_run, targets.len());
    let plan = plan_selection(selection, preview, targets.len())
        .map(|selection| {
            let now = kache_store::markers::now_epoch_secs() as i64;
            TrackedPlan::new(config, selection, &targets, (preview, shown), now)
        })
        .transpose()?;
    if let Some(plan) = plan.as_ref().filter(|_| shown) {
        let end = plan_end(dry_run, &interrupted);
        let notes = if dry_run {
            let paths: Vec<&std::path::Path> = plan
                .removed
                .iter()
                .map(|row| std::path::Path::new(&row.path))
                .collect();
            removal_notes(&config.cache_dir, &paths)
        } else {
            Vec::new()
        };
        for line in plan_lines(plan, &skipped, &notes, end) {
            println!("{line}");
        }
        return Ok(());
    }
    if targets.is_empty() && !json {
        println!("No target/ directories under {}.", root.display());
        return Ok(());
    }

    let emit_clean_json = |targets: &[TargetEntry],
                           skipped: &[CleanSkipped],
                           waiting: &[crate::target_use::Holder],
                           failed: &[CleanFailed],
                           removed_paths: Vec<String>,
                           reclaimed: u64| {
        #[derive(serde::Serialize)]
        struct TargetBody {
            path: String,
            apparent_bytes: u64,
            cached_bytes: u64,
            estimated_reclaimable_bytes: u64,
            /// The workspace this target was built from no longer exists.
            orphaned: bool,
        }
        #[derive(serde::Serialize)]
        struct Body<'a> {
            targets: Vec<TargetBody>,
            #[serde(skip_serializing_if = "Vec::is_empty")]
            interrupted_removals: Vec<String>,
            /// Tracked targets this clean leaves, in a preview or when it
            /// removes nothing: the rows the text shows under Keep.
            #[serde(skip_serializing_if = "Option::is_none")]
            kept: Option<&'a [TargetRow]>,
            skipped: Vec<CleanSkipped>,
            /// Running commands that keep clean from deleting now.
            #[serde(skip_serializing_if = "Vec::is_empty")]
            waiting_for: Vec<WaitingFor>,
            /// Targets this clean tried and failed to remove.
            failed: Vec<CleanFailed>,
            removed_paths: Vec<String>,
            changed: bool,
            estimated_reclaimed_bytes: u64,
        }
        #[derive(serde::Serialize)]
        struct WaitingFor {
            pid: u32,
            command: String,
            running_seconds: u64,
        }
        let now = kache_store::markers::now_epoch_secs();
        let body = Body {
            interrupted_removals: interrupted
                .iter()
                .map(|path| path.display().to_string())
                .collect(),
            kept: plan.as_ref().map(|plan| plan.kept.as_slice()),
            targets: targets
                .iter()
                .map(|t| TargetBody {
                    path: t.path.display().to_string(),
                    apparent_bytes: t.size,
                    cached_bytes: t.cached_bytes,
                    estimated_reclaimable_bytes: t.estimated_reclaimable_bytes,
                    orphaned: orphans.contains(&t.path),
                })
                .collect(),
            skipped: skipped.to_vec(),
            waiting_for: waiting
                .iter()
                .map(|holder| WaitingFor {
                    pid: holder.process.pid(),
                    command: holder.what.clone(),
                    running_seconds: now.saturating_sub(holder.since),
                })
                .collect(),
            failed: failed.to_vec(),
            changed: !removed_paths.is_empty(),
            removed_paths,
            estimated_reclaimed_bytes: reclaimed,
        };
        let next = plan
            .as_ref()
            .map(|plan| plan.next.clone())
            .unwrap_or_default();
        crate::machine::emit_outcome("clean", removal_failure(failed).as_deref(), body, next)
    };

    // `--json` without `--yes`, or with `--dry-run`, is a preview. Agents
    // should not enter the TUI.
    if json && preview {
        let paths: Vec<&std::path::Path> = targets.iter().map(|t| t.path.as_path()).collect();
        let waiting = waiting_for(&config.cache_dir, &paths);
        return emit_clean_json(&targets, &skipped, &waiting, &[], Vec::new(), 0);
    }

    // `--dry-run` takes precedence over `--yes`: preview only, never delete.
    if dry_run {
        for line in render_clean_dry_run(&targets, &root, &orphans) {
            println!("{line}");
        }
        let paths: Vec<&std::path::Path> = targets.iter().map(|t| t.path.as_path()).collect();
        for note in removal_notes(&config.cache_dir, &paths) {
            println!("{note}");
        }
        for item in &skipped {
            println!("Skipped {}: {}", item.path, item.reason);
        }
        return Ok(());
    }

    // `--yes`: non-interactive, remove every discovered target/ dir. Meant for
    // scripts and cron where the interactive selector cannot run.
    if yes {
        let to_remove: Vec<_> = targets.iter().map(RemovalTarget::from_entry).collect();
        let mut skipped = skipped.clone();
        let mut waiting = Vec::new();
        let mut failed = Vec::new();
        let (removed, estimated_reclaimed, apparent_gap) = remove_targets(
            &to_remove,
            &root,
            &config.cache_dir,
            json,
            &mut skipped,
            &mut waiting,
            &mut failed,
        );
        let removed_paths: Vec<String> = deleted_targets(&to_remove, &failed, &skipped)
            .map(|target| target.path.display().to_string())
            .chain(interrupted.iter().map(|path| path.display().to_string()))
            .collect();
        forget_removed_targets(config, &to_remove, &failed, &skipped)?;
        if json {
            emit_clean_json(
                &targets,
                &skipped,
                &waiting,
                &failed,
                removed_paths,
                estimated_reclaimed,
            )?;
            return removal_outcome(&failed);
        }
        println!(
            "\n{}",
            removal_summary(removed, estimated_reclaimed, apparent_gap)
        );
        return removal_outcome(&failed);
    }

    // TUI mode — interactive selection
    let mut selected: Vec<bool> = vec![false; targets.len()];
    let mut cursor: usize = 0;

    // Scoped so the guard restores the terminal before the post-TUI
    // summary prints to the real screen.
    let result = {
        let _terminal_mode = crate::tui::TerminalModeGuard::enter()?;
        let backend = CrosstermBackend::new(stdout());
        let mut terminal = Terminal::new(backend)?;

        loop {
            terminal.draw(|frame| draw_clean(frame, &targets, &selected, cursor, &root))?;

            if event::poll(std::time::Duration::from_millis(100))? {
                match clean_handle_event(event::read()?, &mut selected, &mut cursor, targets.len())
                {
                    CleanStep::Cancel => break None,
                    CleanStep::Confirm => {
                        let to_remove: Vec<_> = targets
                            .iter()
                            .zip(selected.iter())
                            .filter(|(_, s)| **s)
                            .map(|(t, _)| RemovalTarget::from_entry(t))
                            .collect();
                        break Some(to_remove);
                    }
                    CleanStep::Continue => {}
                }
            }
        }
    };

    // Process deletions outside TUI
    match result {
        None => {
            println!("Cancelled.");
        }
        Some(to_remove) if to_remove.is_empty() => {
            println!("Nothing selected.");
        }
        Some(to_remove) => {
            let mut skipped = Vec::new();
            let mut failed = Vec::new();
            let (removed, estimated_reclaimed, apparent_gap) = remove_targets(
                &to_remove,
                &root,
                &config.cache_dir,
                false,
                &mut skipped,
                &mut Vec::new(),
                &mut failed,
            );
            forget_removed_targets(config, &to_remove, &failed, &skipped)?;
            println!(
                "\n{}",
                removal_summary(removed, estimated_reclaimed, apparent_gap)
            );
            return removal_outcome(&failed);
        }
    }

    Ok(())
}

/// Forget the registry rows of the targets that are gone, whether this
/// clean found them through the registry or under a directory. A row goes
/// only while it records the directory this clean removed: a build may
/// have recorded a new one at the same path since.
/// The targets this clean deleted: gone now, and neither skipped nor failed.
/// A target that failed or was skipped but is gone was moved by someone else.
fn deleted_targets<'a>(
    to_remove: &'a [RemovalTarget],
    failed: &'a [CleanFailed],
    skipped: &'a [CleanSkipped],
) -> impl Iterator<Item = &'a RemovalTarget> {
    to_remove.iter().filter(move |target| {
        let path = target.path.display().to_string();
        path_was_removed(&target.path)
            && !failed.iter().any(|item| item.path == path)
            && !skipped.iter().any(|item| item.path == path)
    })
}

fn forget_removed_targets(
    config: &Config,
    to_remove: &[RemovalTarget],
    failed: &[CleanFailed],
    skipped: &[CleanSkipped],
) -> Result<()> {
    let mut removed = deleted_targets(to_remove, failed, skipped)
        .filter_map(|target| target.scanned_identity)
        .peekable();
    if removed.peek().is_none() {
        return Ok(());
    }
    let store = Store::open(config)?;
    for identity in removed {
        store.forget_target_roots_with_identity(identity)?;
    }
    Ok(())
}

/// `could not remove 2 target directories`, when any removal failed.
fn removal_failure(failed: &[CleanFailed]) -> Option<String> {
    (!failed.is_empty()).then(|| {
        format!(
            "could not remove {} target director{}",
            failed.len(),
            if failed.len() == 1 { "y" } else { "ies" }
        )
    })
}

/// A clean that failed to remove a target fails, after saying what it did.
fn removal_outcome(failed: &[CleanFailed]) -> Result<()> {
    match removal_failure(failed) {
        Some(message) => Err(crate::machine::Reported(message).into()),
        None => Ok(()),
    }
}

#[derive(Debug)]
struct RemovalTarget {
    path: std::path::PathBuf,
    scanned_identity: Option<PathIdentity>,
    estimated_reclaimable: u64,
    apparent_gap: u64,
}

impl RemovalTarget {
    fn from_entry(entry: &TargetEntry) -> Self {
        Self {
            path: entry.path.clone(),
            scanned_identity: entry.scan_identity,
            estimated_reclaimable: entry.estimated_reclaimable_bytes,
            apparent_gap: entry.size.saturating_sub(entry.estimated_reclaimable_bytes),
        }
    }
}

/// Delete each validated target/ dir,
/// printing a per-directory `removed` / `failed` line (paths shown relative to
/// `root`). A failure on one directory is reported and skipped, never aborting
/// the rest. Returns the scan-time estimates only for directories whose
/// `remove_dir_all` completed successfully. The actual filesystem delta can
/// differ after a concurrent change or a partially-completed failed removal.
fn remove_targets(
    to_remove: &[RemovalTarget],
    root: &std::path::Path,
    cache_dir: &std::path::Path,
    quiet: bool,
    skipped: &mut Vec<CleanSkipped>,
    waiting: &mut Vec<crate::target_use::Holder>,
    failed: &mut Vec<CleanFailed>,
) -> (usize, u64, u64) {
    let mut estimated_reclaimed = 0u64;
    let programs = crate::target_processes::ActivePrograms::default();
    let mut apparent_gap = 0u64;
    let mut removed = 0usize;
    // Each distinct wait, said once for all the targets it holds back.
    let mut held = std::collections::BTreeSet::new();
    for target in to_remove {
        let rel = target.path.strip_prefix(root).unwrap_or(&target.path);
        let reservation =
            crate::target_use::try_exclusive(cache_dir, &target.path).unwrap_or_else(|error| {
                tracing::warn!("cannot check running Cargo commands before clean: {error}");
                None
            });
        let current_identity = directory_identity(&target.path);
        if target.scanned_identity.is_none() || current_identity != target.scanned_identity {
            const CHANGED: &str = "directory changed since scan; refusing to remove";
            if human_clean_output(quiet) {
                println!("  failed  {} — {CHANGED}", rel.display());
            }
            failed.push(CleanFailed::new(&target.path, CHANGED));
            continue;
        }
        let Some(_reservation) = reservation else {
            let holders = crate::target_use::holders_covering(cache_dir, &target.path);
            let reason = held_reason(&holders, kache_store::markers::now_epoch_secs());
            for holder in holders {
                if !waiting.contains(&holder) {
                    waiting.push(holder);
                }
            }
            held.insert(reason.clone());
            skipped.push(CleanSkipped {
                path: target.path.display().to_string(),
                reason,
                missing: false,
            });
            continue;
        };
        if target_in_use(&target.path) || programs.uses(&target.path) {
            if human_clean_output(quiet) {
                println!("  skipped {} — {TARGET_IN_USE}", rel.display());
            }
            skipped.push(CleanSkipped {
                path: target.path.display().to_string(),
                reason: TARGET_IN_USE.to_string(),
                missing: false,
            });
            continue;
        }
        let removal = {
            let _ticker = human_clean_output(quiet)
                .then(|| term::Ticker::start(format!("Removing {}", rel.display())));
            std::fs::remove_dir_all(&target.path)
        };
        match removal {
            Ok(()) => {
                estimated_reclaimed =
                    estimated_reclaimed.saturating_add(target.estimated_reclaimable);
                apparent_gap = apparent_gap.saturating_add(target.apparent_gap);
                removed += 1;
                if human_clean_output(quiet) {
                    println!("  removed {}", rel.display());
                }
            }
            Err(e) => {
                if human_clean_output(quiet) {
                    println!("  failed  {} — {e}", rel.display());
                }
                failed.push(CleanFailed::new(&target.path, &e.to_string()));
            }
        }
    }
    for reason in &held {
        if let Some(line) =
            held_summary(Some(reason), skipped).filter(|_| human_clean_output(quiet))
        {
            println!("{line}");
        }
    }
    crate::target_use::prune_locks(cache_dir);
    (removed, estimated_reclaimed, apparent_gap)
}

/// The line `--yes` prints for the targets it skipped because running
/// commands held their locks: those in `skipped` with `held` as their reason.
fn held_summary(held: Option<&str>, skipped: &[CleanSkipped]) -> Option<String> {
    let held = held?;
    let count = skipped.iter().filter(|item| item.reason == held).count();
    (count > 0).then(|| format!("  skipped {} — {held}", target_count(count)))
}

/// Why clean skips a target now: the commands whose leases cover it, by
/// name and how long they have run, or a plain reason when none left a
/// record.
fn held_reason(holders: &[crate::target_use::Holder], now: u64) -> String {
    let named: Vec<String> = holders
        .iter()
        .map(|holder| {
            let running = now.saturating_sub(holder.since).saturating_mul(1000);
            format!(
                "`{}` (pid {}, running {})",
                holder.what,
                holder.process.pid(),
                term::duration_ms(running)
            )
        })
        .collect();
    match named.as_slice() {
        [] => {
            "another kache cleanup or a running Cargo command holds kache's target lock".to_owned()
        }
        [one] => format!("waiting for {one} to exit"),
        [rest @ .., last] => format!("waiting for {} and {last} to exit", rest.join(", ")),
    }
}

/// What a dry run adds under the targets it would remove when `--yes` could
/// not remove them right now, so the preview matches the real run.
fn removal_notes(cache_dir: &std::path::Path, paths: &[&std::path::Path]) -> Vec<String> {
    if paths.is_empty() {
        return Vec::new();
    }
    let now = kache_store::markers::now_epoch_secs();
    let mut held: Vec<(String, usize)> = Vec::new();
    let mut free = Vec::new();
    for path in paths {
        let Some(holders) = crate::target_use::blockers(cache_dir, path) else {
            free.push(*path);
            continue;
        };
        let reason = held_reason(&holders, now);
        match held.iter_mut().find(|(known, _)| *known == reason) {
            Some((_, count)) => *count += 1,
            None => held.push((reason, 1)),
        }
    }
    let mut notes: Vec<String> = held
        .into_iter()
        .map(|(reason, count)| {
            format!(
                "Not now: {reason}; until then `kache clean --yes` skips {}.",
                target_count(count)
            )
        })
        .collect();
    let programs = crate::target_processes::ActivePrograms::default();
    let in_use = free
        .iter()
        .filter(|path| target_in_use(path) || programs.uses(path))
        .count();
    if in_use > 0 {
        notes.push(format!(
            "Not now: {} {TARGET_IN_USE}.",
            target_count(in_use)
        ));
    }
    notes
}

/// Every command that keeps clean from removing one of `paths` now.
fn waiting_for(
    cache_dir: &std::path::Path,
    paths: &[&std::path::Path],
) -> Vec<crate::target_use::Holder> {
    let mut waiting = Vec::new();
    for holder in paths
        .iter()
        .filter_map(|path| crate::target_use::blockers(cache_dir, path))
        .flatten()
    {
        if !waiting.contains(&holder) {
            waiting.push(holder);
        }
    }
    waiting
}

fn human_clean_output(quiet: bool) -> bool {
    !quiet
}

const TARGET_IN_USE: &str = "in use by a running command or program";

/// Whether a profile's `.cargo-lock` is held. The exclusive probe detects
/// both older Cargo's exclusive lock and Cargo 1.100's shared lock. Cargo
/// 1.100 takes `.cargo-build-lock` and `.cargo-artifact-lock` exclusively.
pub(crate) fn target_in_use(target: &std::path::Path) -> bool {
    cargo_lock_files(target, 3)
        .iter()
        .any(|lock| std::fs::File::open(lock).is_ok_and(|file| held_elsewhere(&file)))
}

/// Whether someone else holds `file`'s lock. A lock the probe takes is
/// released explicitly: closing alone leaves it held while a child forked
/// meanwhile still has the descriptor, and the next probe or Cargo itself
/// would find it taken.
fn held_elsewhere(file: &std::fs::File) -> bool {
    match file.try_lock() {
        Ok(()) => {
            let _ = file.unlock();
            false
        }
        Err(std::fs::TryLockError::WouldBlock) => true,
        Err(std::fs::TryLockError::Error(_)) => false,
    }
}

/// `.cargo-lock` files at most `depth` directories below `dir`. Symlinks
/// are not followed.
fn cargo_lock_files(dir: &std::path::Path, depth: usize) -> Vec<std::path::PathBuf> {
    let mut locks = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return locks;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_file() && entry.file_name() == ".cargo-lock" {
            locks.push(entry.path());
        } else if file_type.is_dir() && depth > 0 {
            locks.extend(cargo_lock_files(&entry.path(), depth - 1));
        }
    }
    locks
}

/// Explain the gap between apparent size and estimated physical reclaim without
/// pretending every shared extent belongs to kache or survives the selected
/// deletion set. The gap can also contain sparse holes and duplicate hardlinks.
/// `Removed 2 target directories, about 1.2 GiB freed.`
fn removal_summary(removed: usize, freed: u64, apparent_gap: u64) -> String {
    format!(
        "Removed {removed} target director{}, about {} freed.{}",
        if removed == 1 { "y" } else { "ies" },
        term::bytes(freed),
        if apparent_gap > 0 {
            format!(
                " Another {} of their size was shared, sparse, or duplicate.",
                term::bytes(apparent_gap)
            )
        } else {
            String::new()
        }
    )
}

fn render_clean_dry_run(
    targets: &[TargetEntry],
    root: &std::path::Path,
    orphans: &std::collections::HashSet<std::path::PathBuf>,
) -> Vec<String> {
    use term::Align::{Left, Right};
    let total_size: u64 = targets.iter().map(|t| t.size).sum();
    let estimated_reclaimable: u64 = targets.iter().map(|t| t.estimated_reclaimable_bytes).sum();
    let mut lines = vec![format!(
        "Remove   {} target director{} under {} · {} on disk · {} freeable",
        targets.len(),
        if targets.len() == 1 { "y" } else { "ies" },
        term::home_path(root),
        term::bytes(total_size),
        term::bytes(estimated_reclaimable),
    )];
    let body: Vec<Vec<String>> = targets
        .iter()
        .map(|t| {
            let mut path = t
                .path
                .strip_prefix(root)
                .unwrap_or(&t.path)
                .display()
                .to_string();
            if !t.profiles.is_empty() {
                path.push_str(&format!("  [{}]", t.profiles.join(", ")));
            }
            if orphans.contains(&t.path) {
                path.push_str("  (worktree deleted)");
            }
            vec![
                term::bytes(t.estimated_reclaimable_bytes),
                term::bytes(t.size),
                term::bytes(t.cached_bytes),
                path,
            ]
        })
        .collect();
    lines.extend(term::table(
        &["FREEABLE", "ON DISK", "CACHED", "PATH"],
        &[Right, Right, Right, Left],
        &body,
    ));
    lines.push(String::new());
    lines.push(format!(
        "Dry run, nothing removed. `kache clean {} --yes` removes them.",
        term::home_path(root)
    ));
    lines
}

#[derive(Default)]
pub(crate) struct CategoryBreakdown {
    pub incremental: u64,
    pub build_scripts: u64,
    pub fingerprints: u64,
    pub binaries: u64,
    pub deps_local: u64,
    pub other: u64,
}

pub(crate) struct TargetEntry {
    pub path: std::path::PathBuf,
    pub size: u64,
    pub cached_bytes: u64,
    pub estimated_reclaimable_bytes: u64,
    pub(crate) scan_identity: Option<PathIdentity>,
    pub profiles: Vec<String>,
    pub breakdown: CategoryBreakdown,
    /// Marked true when a rescan starts; cleared when fresh data arrives.
    pub stale: bool,
}

/// Whether the worktree a tracked target was built from is still there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TargetState {
    Live,
    WorktreeDeleted,
}

/// One tracked target directory, as `kache targets` reports it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct TargetRow {
    path: String,
    workspace: String,
    state: TargetState,
    /// Seconds since a build last used it, unknown for Git discoveries.
    idle_seconds: Option<u64>,
    /// Git found this target, but kache has not observed a build using it.
    discovered: bool,
    /// What the daemon's next quiet pass would do to this target.
    next_pass: crate::target_cleanup::Plan,
    unit_cleanup: crate::target_liveness::Plan,
    profiles: Vec<String>,
    /// Bytes its files add up to, counting shared blocks in full.
    apparent_bytes: u64,
    /// Estimated bytes deleting it would give back: its private extents,
    /// with hardlinks and blocks shared with the store left out.
    reclaimable_bytes: u64,
    /// Bytes restored from kache's store.
    cached_bytes: u64,
}

/// Every tracked target directory that still exists, the most freeable
/// first. Missing ones are left for `kache clean --tracked` to forget.
fn target_rows(config: &Config, now: i64) -> Result<Vec<TargetRow>> {
    let store = Store::open(config)?;
    let tracked: Vec<_> = store
        .tracked_target_roots(0)?
        .into_iter()
        .filter(|tracked| {
            tracked.path.is_dir()
                && crate::machine::directory_identity(&tracked.path) == Some(tracked.identity)
        })
        .collect();
    // Each scan walks a whole target and probes extents; they are independent
    // and bound by the filesystem, so run several at once.
    let workers = std::thread::available_parallelism()
        .map_or(4, std::num::NonZeroUsize::get)
        .clamp(1, 8);
    let next = std::sync::atomic::AtomicUsize::new(0);
    let scanned = std::sync::Mutex::new(Vec::with_capacity(tracked.len()));
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(root) = tracked.get(index) else {
                        break;
                    };
                    let stats = compute_project_stats(&root.path).0;
                    let profiles = detect_profiles(&root.path);
                    let plan = crate::target_cleanup::plan(config, root, now.max(0) as u64);
                    if let Ok(mut scanned) = scanned.lock() {
                        scanned.push((index, stats, profiles, plan));
                    }
                }
            });
        }
    });
    let scanned = scanned
        .into_inner()
        .unwrap_or_else(|error| error.into_inner());
    let mut rows = Vec::with_capacity(scanned.len());
    for (index, stats, profiles, next_pass) in scanned {
        let tracked = &tracked[index];
        rows.push(TargetRow {
            path: tracked.path.display().to_string(),
            workspace: tracked.workspace_root.display().to_string(),
            state: if workspace_is_gone(&tracked.workspace_root) {
                TargetState::WorktreeDeleted
            } else {
                TargetState::Live
            },
            idle_seconds: crate::target_cleanup::idle_secs(config, tracked, now)
                .map(|idle| idle as u64),
            discovered: tracked.discovered,
            next_pass,
            // Receipts exist only for builds with target_liveness on, and
            // validating one reads every fingerprint, so skip it otherwise.
            unit_cleanup: if config.target_liveness {
                crate::target_liveness::preview(config, &tracked.path, &tracked.workspace_root)
            } else {
                crate::target_liveness::Plan {
                    status: "off".into(),
                    ..Default::default()
                }
            },
            profiles,
            apparent_bytes: stats.total_bytes,
            reclaimable_bytes: stats.estimated_reclaimable_bytes,
            cached_bytes: stats.cached_bytes,
        });
    }
    sort_target_rows(&mut rows);
    Ok(rows)
}

fn sort_target_rows(rows: &mut [TargetRow]) {
    rows.sort_by_key(|row| std::cmp::Reverse(row.reclaimable_bytes));
}

/// `3d`, `5h`, `12m`, `40s`: the largest whole unit.
fn format_idle(seconds: u64) -> String {
    match seconds {
        s if s >= 86_400 => format!("{}d", s / 86_400),
        s if s >= 3_600 => format!("{}h", s / 3_600),
        s if s >= 60 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

fn unit_cleanup_note(plan: &crate::target_liveness::Plan) -> String {
    match plan.status.as_str() {
        "" | "off" => String::new(),
        "ready" if plan.units > 0 => format!(
            "  ({}: `kache clean --units --dry-run`)",
            term::counted(plan.units as u64, "obsolete unit", "obsolete units")
        ),
        "ready" => String::new(),
        status => format!("  (unit cleanup: {status})"),
    }
}

fn render_targets(rows: &[TargetRow], auto_orphans: bool) -> Vec<String> {
    let apparent: u64 = rows.iter().map(|row| row.apparent_bytes).sum();
    let reclaimable: u64 = rows.iter().map(|row| row.reclaimable_bytes).sum();
    let mut lines = vec![format!(
        "{} tracked target director{}: {} on disk, {} freeable\n",
        rows.len(),
        if rows.len() == 1 { "y" } else { "ies" },
        ByteSize(apparent),
        ByteSize(reclaimable)
    )];
    lines.push(format!(
        "  {:>10}  {:>10}  {:>5}  TARGET",
        "FREEABLE", "ON DISK", "IDLE"
    ));
    for row in rows {
        let deleted = if row.state == TargetState::WorktreeDeleted {
            "  (worktree deleted)"
        } else {
            ""
        };
        let discovered = if row.discovered {
            "  (found through Git)"
        } else {
            ""
        };
        let next_pass = next_pass_note(&row.next_pass);
        let units = unit_cleanup_note(&row.unit_cleanup);
        lines.push(format!(
            "  {:>10}  {:>10}  {:>5}  {}{deleted}{discovered}{next_pass}{units}",
            ByteSize(row.reclaimable_bytes).to_string(),
            ByteSize(row.apparent_bytes).to_string(),
            row.idle_seconds
                .map(format_idle)
                .unwrap_or_else(|| "?".into()),
            // The target, not its workspace: one workspace can hold several.
            term::home_path(std::path::Path::new(&row.path))
        ));
    }
    let orphans = recorded_orphans(rows);
    if orphans > 0 {
        let them = if orphans == 1 { "it" } else { "them" };
        let when = if auto_orphans { " now" } else { "" };
        lines.push(format!(
            "\n{}. To remove {them}{when}: `kache clean --orphans --yes`",
            orphan_note(orphans, auto_orphans)
        ));
    }
    lines
}

/// Targets a build recorded whose worktree is gone: the ones the daemon's
/// orphan rule and `kache clean --orphans` act on.
fn recorded_orphans(rows: &[TargetRow]) -> usize {
    rows.iter()
        .filter(|row| !row.discovered && row.state == TargetState::WorktreeDeleted)
        .count()
}

/// `2 targets belong to deleted worktrees; the daemon removes them a day
/// after their last build`, or only the first half when `auto` (the
/// `auto_clean_orphaned_targets` setting) is off.
fn orphan_note(orphans: usize, auto: bool) -> String {
    let (subject, them, their) = if orphans == 1 {
        (
            "1 target belongs to a deleted worktree".to_string(),
            "it",
            "its",
        )
    } else {
        (
            format!(
                "{} targets belong to deleted worktrees",
                term::count(orphans as u64)
            ),
            "them",
            "their",
        )
    };
    if auto {
        format!("{subject}; the daemon removes {them} a day after {their} last build")
    } else {
        subject
    }
}

/// A tracked clean's view of every target kache knows: the ones it removes,
/// the ones it keeps with what the daemon will do to them, the cache, and
/// what to run next. The text preview and the JSON report both read it, so
/// they show the same facts.
struct TrackedPlan {
    selection: TrackedSelection,
    /// Tracked targets this clean removes.
    removed: Vec<TargetRow>,
    /// Tracked targets it leaves.
    kept: Vec<TargetRow>,
    cache: CacheLine,
    /// The commands it suggests, in the order the text shows them.
    next: Vec<crate::machine::NextAction>,
}

impl TrackedPlan {
    /// Reads the registry and the store; removes nothing. Probes what holds
    /// a cache over its limit only when the plan is `shown`.
    fn new(
        config: &Config,
        selection: TrackedSelection,
        remove: &[TargetEntry],
        (preview, shown): (bool, bool),
        now: i64,
    ) -> Result<Self> {
        let rows = target_rows(config, now)?;
        let store = Store::open(config)?;
        let bytes = store.physical_size()?;
        let limit = config.max_size;
        let cache = CacheLine {
            bytes,
            limit,
            entries: store.entry_count()? as u64,
            // A probe that fails costs the note, not the preview.
            over_note: (shown && store_over_limit(Some(bytes), limit))
                .then(|| store.held_bytes().ok())
                .flatten()
                .map(|held| over_limit_note(bytes, held, limit, config.held_bytes_budget)),
        };
        let remove: std::collections::HashSet<String> = remove
            .iter()
            .map(|entry| entry.path.display().to_string())
            .collect();
        Ok(Self::from_parts(
            selection,
            rows,
            &remove,
            preview,
            cache,
            &names_its_target,
        ))
    }

    /// The plan from its parts. Pure apart from `nameable`, which says
    /// whether naming a row's workspace reaches its target.
    fn from_parts(
        selection: TrackedSelection,
        rows: Vec<TargetRow>,
        remove: &std::collections::HashSet<String>,
        preview: bool,
        cache: CacheLine,
        nameable: &dyn Fn(&TargetRow) -> bool,
    ) -> Self {
        let (removed, kept): (Vec<TargetRow>, Vec<TargetRow>) =
            rows.into_iter().partition(|row| remove.contains(&row.path));
        let next = clean_next_actions(selection, preview, removed.len(), &kept, nameable);
        Self {
            selection,
            removed,
            kept,
            cache,
            next,
        }
    }
}

/// What a tracked clean suggests next: the command that removes what a
/// preview selected, a wider window when nothing matched, and, for targets
/// found through Git, which no rule removes, a preview of the largest one.
fn clean_next_actions(
    selection: TrackedSelection,
    preview: bool,
    removable: usize,
    kept: &[TargetRow],
    nameable: &dyn Fn(&TargetRow) -> bool,
) -> Vec<crate::machine::NextAction> {
    let argv = |args: &[&str]| args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>();
    let mut next = Vec::new();
    if preview && removable > 0 {
        next.push(crate::machine::NextAction {
            argv: clean_argv(selection),
            why: format!("removes the {} above", target_count(removable)),
        });
    }
    if removable == 0 && can_widen(selection) {
        next.push(crate::machine::NextAction {
            argv: argv(&["kache", "clean", "--stale", "7d", "--dry-run"]),
            why: "also selects targets no build used for 7 days".to_string(),
        });
    }
    let found: Vec<&TargetRow> = kept
        .iter()
        .filter(|row| row.discovered && row.reclaimable_bytes > 0)
        .collect();
    if let Some(largest) = found
        .iter()
        .filter(|row| nameable(row))
        .max_by_key(|row| row.reclaimable_bytes)
    {
        next.push(crate::machine::NextAction {
            argv: argv(&["kache", "clean", &largest.workspace, "--dry-run"]),
            why: format!(
                "previews the largest of {} found through Git ({} freeable). kache never saw a build use them, so it removes one only when you name it",
                target_count(found.len()),
                term::bytes(found.iter().map(|row| row.reclaimable_bytes).sum())
            ),
        });
    }
    next
}

/// Whether `kache clean <workspace>` reaches `row`'s target: naming a
/// directory finds the `target/` beside a Cargo.toml, nothing else.
fn names_its_target(row: &TargetRow) -> bool {
    let workspace = std::path::Path::new(&row.workspace);
    std::path::Path::new(&row.path) == workspace.join("target")
        && workspace.join("Cargo.toml").is_file()
}

/// `argv` as one line a POSIX shell reads back as the same words.
fn shell_line(argv: &[String]) -> String {
    let plain = |word: &str| {
        !word.is_empty()
            && word
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_./:=@%+,".contains(c))
    };
    argv.iter()
        .map(|word| {
            if plain(word) {
                word.clone()
            } else {
                format!("'{}'", word.replace('\'', r"'\''"))
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// `1 target`, `2 targets`.
fn target_count(n: usize) -> String {
    format!("{n} target{}", if n == 1 { "" } else { "s" })
}

/// The cache's size for the last line of a clean preview.
struct CacheLine {
    bytes: u64,
    limit: u64,
    entries: u64,
    /// [`over_limit_note`], when a shown plan's cache is over its limit and
    /// could be probed.
    over_note: Option<String>,
}

/// What a tracked clean selects, in words.
fn selection_words(selection: TrackedSelection) -> String {
    match selection {
        TrackedSelection::Orphaned => "worktree gone".to_string(),
        TrackedSelection::StaleOrOrphaned(hours) => {
            format!("worktree gone, or no build in {}", window_label(hours))
        }
    }
}

/// The command that removes what a tracked preview selected.
fn clean_argv(selection: TrackedSelection) -> Vec<String> {
    let mut argv = vec!["kache".to_string(), "clean".to_string()];
    match selection {
        TrackedSelection::Orphaned => argv.push("--orphans".to_string()),
        TrackedSelection::StaleOrOrphaned(DEFAULT_TRACKED_STALE_HOURS) => {}
        TrackedSelection::StaleOrOrphaned(hours) => {
            argv.extend(["--stale".to_string(), window_label(hours)]);
        }
    }
    argv.push("--yes".to_string());
    argv
}

/// The tracked clean view, from its plan. Pure.
fn plan_lines(
    plan: &TrackedPlan,
    skipped: &[CleanSkipped],
    notes: &[String],
    end: PlanEnd,
) -> Vec<String> {
    let selection = plan.selection;
    let removed: Vec<&TargetRow> = plan.removed.iter().collect();
    let kept: Vec<&TargetRow> = plan.kept.iter().collect();
    let cache = &plan.cache;
    let freeable = |rows: &[&TargetRow]| rows.iter().map(|row| row.reclaimable_bytes).sum::<u64>();
    let count = target_count;
    let mut lines = Vec::new();
    if removed.is_empty() {
        lines.push(format!(
            "Remove   nothing: no target matches ({})",
            selection_words(selection)
        ));
    } else {
        lines.push(format!(
            "Remove   {} · {} freeable · {}",
            count(removed.len()),
            term::bytes(freeable(&removed)),
            selection_words(selection)
        ));
        lines.extend(target_table(&removed));
        lines.extend(notes.iter().map(|note| format!("  {note}")));
    }
    if !kept.is_empty() {
        let (listed, empty): (Vec<&TargetRow>, Vec<&TargetRow>) =
            kept.iter().partition(|row| row.reclaimable_bytes > 0);
        lines.push(String::new());
        lines.push(format!(
            "Keep     {} · {} freeable",
            count(kept.len()),
            term::bytes(freeable(&kept))
        ));
        if !listed.is_empty() {
            lines.extend(target_table(&listed));
        }
        if !empty.is_empty() {
            lines.push(format!("  + {} more with nothing to free", empty.len()));
        }
    }
    // A directory that no longer exists has nothing to show but its path:
    // count those, and list the skips that say something.
    let (missing, other): (Vec<&CleanSkipped>, Vec<&CleanSkipped>) =
        skipped.iter().partition(|item| item.missing);
    if !other.is_empty() {
        lines.push(String::new());
        lines.push("Skipped".to_string());
        for item in other {
            lines.push(format!(
                "  {}   {}",
                term::home_path(std::path::Path::new(&item.path)),
                item.reason
            ));
        }
    }
    if !missing.is_empty() {
        let entries = format!(
            "{} registry entr{} for directories that no longer exist",
            missing.len(),
            if missing.len() == 1 { "y" } else { "ies" }
        );
        lines.push(String::new());
        lines.push(match end {
            PlanEnd::DryRun => format!("Forget   {entries} (`kache clean` forgets them)"),
            PlanEnd::Recovered | PlanEnd::NothingRemoved => format!("Forgot   {entries}"),
        });
    }
    lines.push(String::new());
    lines.push(format!(
        "Cache    {} of {} · {} · {}; `kache clean --cache` empties it",
        term::bytes(cache.bytes),
        term::bytes(cache.limit),
        term::counted(cache.entries, "entry", "entries"),
        if store_over_limit(Some(cache.bytes), cache.limit) {
            format!(
                "{} over its limit",
                term::bytes(cache.bytes.saturating_sub(cache.limit))
            )
        } else {
            "within its limit".to_string()
        }
    ));
    lines.extend(
        cache
            .over_note
            .iter()
            .map(|note| format!("  Over the limit: {note}.")),
    );
    lines.push(String::new());
    lines.push(match end {
        PlanEnd::DryRun => "Dry run, nothing removed.".to_string(),
        PlanEnd::Recovered => "No other targets removed.".to_string(),
        PlanEnd::NothingRemoved => "Nothing removed.".to_string(),
    });
    for action in &plan.next {
        lines.push(format!("`{}` {}.", shell_line(&action.argv), action.why));
    }
    lines
}

/// FREEABLE, ON DISK, IDLE and PATH for tracked targets, with what makes a
/// row special after its path.
fn target_table(rows: &[&TargetRow]) -> Vec<String> {
    use term::Align::{Left, Right};
    let body: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            let mut path = term::home_path(std::path::Path::new(&row.path));
            if row.state == TargetState::WorktreeDeleted {
                path.push_str("  (worktree deleted)");
            }
            if row.discovered {
                path.push_str("  (found through Git)");
            }
            path.push_str(&next_pass_note(&row.next_pass));
            vec![
                term::bytes(row.reclaimable_bytes),
                term::bytes(row.apparent_bytes),
                row.idle_seconds
                    .map(format_idle)
                    .unwrap_or_else(|| "?".into()),
                path,
            ]
        })
        .collect();
    term::table(
        &["FREEABLE", "ON DISK", "IDLE", "PATH"],
        &[Right, Right, Right, Left],
        &body,
    )
}

/// What the daemon's next quiet pass would do to a target, as a suffix.
fn next_pass_note(plan: &crate::target_cleanup::Plan) -> String {
    let mut steps = Vec::new();
    if plan.units.units > 0 {
        steps.push(format!(
            "prunes {} unused unit{} ({})",
            plan.units.units,
            if plan.units.units == 1 { "" } else { "s" },
            ByteSize(plan.units.bytes)
        ));
    }
    match plan.remove {
        Some(crate::target_cleanup::Reason::Pressure) => {
            steps.push("removes it if the volume is still below the free-space floor".into());
        }
        Some(reason) => steps.push(format!("removes it: {}", reason.describe())),
        None => {}
    }
    if steps.is_empty() {
        return String::new();
    }
    format!("  (next pass {})", steps.join(", then "))
}

/// The clean that removes deleted worktrees' targets, when there are any.
fn targets_next_actions(rows: &[TargetRow], auto_orphans: bool) -> Vec<crate::machine::NextAction> {
    let orphans = recorded_orphans(rows);
    if orphans == 0 {
        return Vec::new();
    }
    let note = orphan_note(orphans, auto_orphans);
    let them = if orphans == 1 { "it" } else { "them" };
    vec![crate::machine::NextAction {
        argv: ["kache", "clean", "--orphans", "--yes"]
            .map(String::from)
            .to_vec(),
        why: if auto_orphans {
            format!("{note}. This removes {them} now")
        } else {
            format!("{note}; automatic removal is off")
        },
    }]
}

/// Show every tracked target directory with what deleting it would free
/// and whether its worktree still exists.
pub fn targets(config: &Config, json: bool) -> Result<()> {
    let rows = target_rows(config, kache_store::markers::now_epoch_secs() as i64)?;
    if json {
        #[derive(serde::Serialize)]
        struct Body {
            targets: Vec<TargetRow>,
            apparent_bytes: u64,
            reclaimable_bytes: u64,
        }
        let next = targets_next_actions(&rows, config.auto_clean_orphaned_targets);
        return crate::machine::emit(
            "targets",
            Body {
                apparent_bytes: rows.iter().map(|row| row.apparent_bytes).sum(),
                reclaimable_bytes: rows.iter().map(|row| row.reclaimable_bytes).sum(),
                targets: rows,
            },
            next,
        );
    }
    if rows.is_empty() {
        println!("No tracked target directories. Builds through kache register theirs.");
        return Ok(());
    }
    for line in render_targets(&rows, config.auto_clean_orphaned_targets) {
        println!("{line}");
    }
    Ok(())
}

/// Which tracked targets a clean considers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TrackedSelection {
    /// Not seen for this many hours, or orphaned.
    StaleOrOrphaned(u64),
    /// Only targets whose workspace is gone.
    Orphaned,
}

impl TrackedSelection {
    fn includes(self, orphaned: bool, idle_seconds: i64) -> bool {
        match self {
            Self::Orphaned => orphaned,
            Self::StaleOrOrphaned(hours) => {
                orphaned || idle_seconds >= hours.saturating_mul(3600).min(i64::MAX as u64) as i64
            }
        }
    }
}

/// A workspace is gone when looking it up finds nothing while the
/// directory holding it still exists. The parent check keeps an unmounted
/// volume or a network share that is offline from reading as a deleted
/// worktree.
pub(crate) fn workspace_is_gone(workspace_root: &std::path::Path) -> bool {
    // Only a lookup that finds nothing counts: a permission or I/O error on
    // a network share is not a deleted worktree.
    let missing = std::fs::symlink_metadata(workspace_root)
        .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound);
    missing && workspace_root.parent().is_some_and(std::path::Path::is_dir)
}

fn tracked_target_entries(
    config: &Config,
    selection: TrackedSelection,
    preview: bool,
) -> Result<(
    Vec<TargetEntry>,
    Vec<CleanSkipped>,
    std::collections::HashSet<std::path::PathBuf>,
)> {
    let store = Store::open(config)?;
    // Both explicit dry runs and JSON previews keep registry rows.
    let forget = |path: &std::path::Path| {
        if preview {
            Ok(())
        } else {
            store.forget_target_root(path)
        }
    };
    let registry_action = if preview {
        "would be removed"
    } else {
        "removed"
    };
    // Every tracked root: an orphan qualifies however recently it was seen.
    let tracked = store.tracked_target_roots(0)?;
    let now = kache_store::markers::now_epoch_secs() as i64;
    let cwd = std::env::current_dir()?;
    let mut targets = Vec::new();
    let mut skipped = Vec::new();
    let mut orphans = std::collections::HashSet::new();

    for tracked in tracked {
        let display = tracked.path.display().to_string();
        let skip = |reason: &str| CleanSkipped {
            path: display.clone(),
            reason: reason.to_string(),
            missing: false,
        };
        // A directory that is gone has nothing left to remove, whatever the
        // selection; a build, or Git discovery, records it again if it
        // comes back.
        if std::fs::symlink_metadata(&tracked.path)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            skipped.push(CleanSkipped {
                missing: true,
                ..skip(&format!(
                    "path no longer exists; registry entry {registry_action}"
                ))
            });
            // A build that recreated it since the registry was read keeps its
            // new row, which records another directory.
            if !preview {
                store.forget_target_root_with_identity(&tracked.path, tracked.identity)?;
            }
            continue;
        }
        let orphaned = workspace_is_gone(&tracked.workspace_root);
        if !selection.includes(orphaned, now.saturating_sub(tracked.last_seen)) {
            continue;
        }
        if tracked.discovered {
            skipped.push(skip(
                "found through Git: kache never saw a build use it, so it removes it only when you name it",
            ));
            continue;
        }
        if cwd.starts_with(&tracked.workspace_root) {
            skipped.push(skip("belongs to the current workspace"));
            continue;
        }
        if !crate::machine::target_root_is_safe(&tracked.path, &tracked.workspace_root) {
            skipped.push(skip("path is no longer a safe derived target directory"));
            forget(&tracked.path)?;
            continue;
        }
        if crate::machine::directory_identity(&tracked.path) != Some(tracked.identity) {
            skipped.push(skip(&format!(
                "directory identity changed; registry entry {registry_action}"
            )));
            forget(&tracked.path)?;
            continue;
        }

        let Some(scan_identity) = directory_identity(&tracked.path) else {
            skipped.push(skip("directory identity is unavailable"));
            continue;
        };
        let (stats, breakdown) = compute_project_stats(&tracked.path);
        if directory_identity(&tracked.path) != Some(scan_identity) {
            skipped.push(skip("directory changed while it was scanned"));
            continue;
        }
        let profiles = detect_profiles(&tracked.path);
        if orphaned {
            orphans.insert(tracked.path.clone());
        }
        targets.push(TargetEntry {
            path: tracked.path,
            size: stats.total_bytes,
            cached_bytes: stats.cached_bytes,
            estimated_reclaimable_bytes: stats.estimated_reclaimable_bytes,
            scan_identity: Some(scan_identity),
            profiles,
            breakdown,
            stale: false,
        });
    }

    Ok((targets, skipped, orphans))
}

/// Returns true if `path` is under a macOS directory that would trigger a TCC
/// (Transparency, Consent, Control) permission prompt or is a system path that
/// never contains Rust projects.  The check uses full-path prefix matching so it
/// works at any recursion depth and regardless of the starting scan directory.
///
/// Called *before* `read_dir` so the prompt is never triggered.
#[cfg(target_os = "macos")]
fn is_macos_protected(path: &std::path::Path) -> bool {
    use std::sync::OnceLock;

    static PREFIXES: OnceLock<Vec<std::path::PathBuf>> = OnceLock::new();

    let prefixes = PREFIXES.get_or_init(|| {
        let mut v: Vec<std::path::PathBuf> = vec![
            "/System".into(),
            "/Library".into(),
            "/private".into(),
            "/Applications".into(),
            "/Volumes".into(),
            "/Network".into(),
        ];
        if let Some(home) = dirs::home_dir() {
            for name in [
                "Desktop",
                "Documents",
                "Downloads",
                "Library",
                "Pictures",
                "Music",
                "Movies",
                "Applications",
                "Public",
            ] {
                v.push(home.join(name));
            }
        }
        v
    });

    prefixes.iter().any(|p| path.starts_with(p))
}

#[cfg(not(target_os = "macos"))]
fn is_macos_protected(_path: &std::path::Path) -> bool {
    false
}

/// Walk directories to find Cargo.toml + target/ pairs.
/// Hidden directories that hold worktrees, scanned for targets anyway.
const WORKTREE_CONTAINERS: [&str; 2] = [".worktrees", ".claude"];

pub(crate) fn find_target_dirs(dir: &std::path::Path, results: &mut Vec<TargetEntry>) {
    walk_target_dirs(dir, results, true);
}

/// [`find_target_dirs`] for a directory the user named. macOS-protected
/// locations under it are read too: the user asked for this one.
pub(crate) fn find_target_dirs_in(dir: &std::path::Path, results: &mut Vec<TargetEntry>) {
    walk_target_dirs(dir, results, false);
}

fn walk_target_dirs(dir: &std::path::Path, results: &mut Vec<TargetEntry>, protect: bool) {
    // Check *before* read_dir to avoid triggering macOS TCC permission prompts.
    if protect && is_macos_protected(dir) {
        return;
    }

    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };

    let mut has_cargo_toml = false;
    let mut subdirs = Vec::new();

    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();

        // Skip hidden dirs, node_modules, .git. `.worktrees` and `.claude`
        // are where worktree tools and coding agents put their checkouts.
        if (name_str.starts_with('.') && !WORKTREE_CONTAINERS.contains(&name_str.as_ref()))
            || name_str == "node_modules"
        {
            continue;
        }

        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if name_str == "Cargo.toml" && file_type.is_file() {
            has_cargo_toml = true;
        }

        if file_type.is_dir() {
            subdirs.push((name_str.to_string(), entry.path()));
        }
    }

    if has_cargo_toml
        && let Some(target) = subdirs.iter().find(|(n, _)| n == "target")
        && let Some(scan_identity) = directory_identity(&target.1)
    {
        let (ps, breakdown) = compute_project_stats(&target.1);
        // Do not publish estimates for a directory that was replaced while
        // it was being scanned. Deletion checks the same identity again.
        if ps.total_bytes > 0 && directory_identity(&target.1) == Some(scan_identity) {
            let profiles = detect_profiles(&target.1);
            results.push(TargetEntry {
                path: target.1.clone(),
                size: ps.total_bytes,
                cached_bytes: ps.cached_bytes,
                estimated_reclaimable_bytes: ps.estimated_reclaimable_bytes,
                scan_identity: Some(scan_identity),
                profiles,
                breakdown,
                stale: false,
            });
        }
    }

    // Recurse into subdirs (but not into target/ itself)
    for (name, path) in &subdirs {
        if name != "target" {
            walk_target_dirs(path, results, protect);
        }
    }
}

/// Detect which build profiles exist in a target/ directory.
fn detect_profiles(target_dir: &std::path::Path) -> Vec<String> {
    profile_dirs(target_dir)
        .into_iter()
        .map(|(label, _)| label)
        .collect()
}

/// Profile names every Cargo target directory can hold, recognised even
/// before Cargo has written into them.
const KNOWN_PROFILES: [&str; 4] = ["debug", "release", "profiling", "coverage"];

/// The profile directories of a target directory, labelled by their path
/// below it: a known profile name, any directory Cargo has built a profile
/// into (custom `[profile.ci]`), and `<triple>/<profile>` when `--target`
/// was given. Symlinks are never followed.
fn profile_dirs(target_dir: &std::path::Path) -> Vec<(String, std::path::PathBuf)> {
    fn real_dirs(dir: &std::path::Path) -> Vec<(String, std::path::PathBuf)> {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return Vec::new();
        };
        let mut dirs: Vec<_> = entries
            .flatten()
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .map(|entry| {
                (
                    entry.file_name().to_string_lossy().into_owned(),
                    entry.path(),
                )
            })
            .collect();
        dirs.sort();
        dirs
    }
    fn is_profile(name: &str, dir: &std::path::Path) -> bool {
        KNOWN_PROFILES.contains(&name)
            || [".cargo-lock", ".fingerprint", "deps"]
                .iter()
                .any(|marker| std::fs::symlink_metadata(dir.join(marker)).is_ok())
    }
    let mut profiles = Vec::new();
    for (name, path) in real_dirs(target_dir) {
        if is_profile(&name, &path) {
            profiles.push((name, path));
            continue;
        }
        for (inner, inner_path) in real_dirs(&path) {
            if is_profile(&inner, &inner_path) {
                profiles.push((format!("{name}/{inner}"), inner_path));
            }
        }
    }
    // Known profiles first, in their usual order, then the rest by name.
    profiles.sort_by_key(|(label, _)| {
        (
            KNOWN_PROFILES
                .iter()
                .position(|known| known == label)
                .unwrap_or(KNOWN_PROFILES.len()),
            label.clone(),
        )
    });
    profiles
}

fn fallback_is_sccache(config: Option<&crate::config::Config>) -> bool {
    config
        .and_then(|cfg| cfg.fallback.as_deref())
        .is_some_and(is_sccache_program)
}

fn is_sccache_program(value: &str) -> bool {
    let name = std::path::Path::new(value)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(value);
    name.eq_ignore_ascii_case("sccache") || name.eq_ignore_ascii_case("sccache.exe")
}

fn active_sccache_migration_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    !trimmed.starts_with('#') && trimmed.contains("sccache") && !trimmed.contains("KACHE_FALLBACK")
}

/// Check environment for sccache and configuration issues.
/// When `fix` is true, also run the sccache→kache migration after diagnostics.
/// The daemon is only needed when remote work happens: async uploads, remote
/// checks, or planner prefetch. When neither a remote cache nor a planner is
/// configured (including strict local-only mode, which suppresses both), the
/// daemon is optional and `kache doctor` should not flag its absence as a problem.
fn daemon_needed(remote_configured: bool, planner_configured: bool) -> bool {
    remote_configured || planner_configured
}

fn daemon_service_check(
    installed: bool,
    healthy_daemon_reachable: bool,
) -> (bool, Option<&'static str>) {
    let pass = installed || healthy_daemon_reachable;
    (pass, (!pass).then_some("kache daemon install"))
}

/// Whether a `doctor` check counts toward the "N issue(s) found" total. Checks
/// downgraded to informational (`optional`) never count, even when they fail.
fn is_doctor_issue(pass: bool, optional: bool) -> bool {
    !pass && !optional
}

/// Who repairs a Cargo `rustc-wrapper` that is not kache: `Some(true)` for
/// `doctor --fix` (an sccache wrapper in $CARGO_HOME), `Some(false)` for
/// `kache init` (unset or another wrapper there), `None` for a project
/// config, which neither edits.
fn cargo_wrapper_repair(
    value: &str,
    path: &std::path::Path,
    cargo_home: &std::path::Path,
) -> Option<bool> {
    let dir = path.parent()?;
    let same = dir == cargo_home
        || matches!(
            (dir.canonicalize(), cargo_home.canonicalize()),
            (Ok(dir), Ok(home)) if dir == home
        );
    same.then(|| is_sccache_program(value))
}

/// [`cargo_wrapper_repair`] for the resolved wrapper: `kache init` sets an
/// unset one, and neither command edits `RUSTC_WRAPPER` in the environment.
fn wrapper_setting_repair(
    setting: Option<&crate::wrapper_config::WrapperSetting>,
    cargo_home: &std::path::Path,
) -> Option<bool> {
    match setting {
        Some(crate::wrapper_config::WrapperSetting::Environment { .. }) => None,
        Some(crate::wrapper_config::WrapperSetting::CargoConfig { value, path }) => {
            cargo_wrapper_repair(value, path, cargo_home)
        }
        None => Some(false),
    }
}

/// Doctor's one check of the wrapper Cargo uses, as `(pass, detail, fix)`.
/// `repair` is [`wrapper_setting_repair`]'s answer; `cargo_config` is the
/// file `kache init` would edit.
fn wrapper_check(
    setting: Option<&crate::wrapper_config::WrapperSetting>,
    repair: Option<bool>,
    cargo_config: &std::path::Path,
) -> (bool, String, Option<String>) {
    use crate::wrapper_config::{WrapperSetting, display_path};
    match setting {
        Some(WrapperSetting::Environment { value }) if value.contains("kache") => {
            (true, "kache via env".into(), None)
        }
        Some(WrapperSetting::Environment { value }) => (
            false,
            if value.contains("sccache") {
                format!("sccache ({value})")
            } else {
                format!("{value} (not kache)")
            },
            Some("export RUSTC_WRAPPER=kache, or unset it and run `kache init`".into()),
        ),
        Some(WrapperSetting::CargoConfig { value, path }) if value.contains("kache") => {
            (true, format!("kache via {}", display_path(path)), None)
        }
        Some(WrapperSetting::CargoConfig { value, path }) => (
            false,
            format!("{value} in {}", display_path(path)),
            Some(match repair {
                Some(true) => {
                    "run `kache doctor --fix` or `kache init` to replace it with kache".to_string()
                }
                Some(false) => "run `kache init` to replace it with kache".to_string(),
                None => format!(
                    "replace `rustc-wrapper = \"{value}\"` with `rustc-wrapper = \"kache\"` in {}",
                    path.display()
                ),
            }),
        ),
        None => (
            false,
            "not set".into(),
            Some(format!(
                "run `kache init` to set it in {}, or export RUSTC_WRAPPER=kache",
                display_path(cargo_config)
            )),
        ),
    }
}

/// Doctor's fix when `kache` is not on PATH: add the directory of the
/// binary that is running.
fn binary_fix(on_path: bool, running_dir: Option<&std::path::Path>) -> Option<String> {
    if on_path {
        return None;
    }
    Some(match running_dir {
        Some(dir) => format!("add {} to PATH", dir.display()),
        None => "add the directory that holds kache to PATH".to_string(),
    })
}

/// File `label` under the command that repairs it, if any.
fn note_repair(
    label: &'static str,
    by_fix: Option<bool>,
    fix_repairs: &mut Vec<&'static str>,
    init_repairs: &mut Vec<&'static str>,
) {
    match by_fix {
        Some(true) => fix_repairs.push(label),
        Some(false) => init_repairs.push(label),
        None => {}
    }
}

/// The JSON `next` for doctor: `doctor --fix` only when it repairs one of the
/// failing checks, `kache init` when init does.
fn doctor_next_actions(
    failed: &[&str],
    fix_repairs: &[&str],
    init_repairs: &[&str],
) -> Vec<crate::machine::NextAction> {
    let repaired_by = |repairs: &[&str]| {
        failed
            .iter()
            .copied()
            .filter(|label| repairs.contains(label))
            .collect::<Vec<_>>()
    };
    let mut next = Vec::new();
    let by_fix = repaired_by(fix_repairs);
    if !by_fix.is_empty() {
        next.push(crate::machine::NextAction {
            argv: vec!["kache".into(), "doctor".into(), "--fix".into()],
            why: format!("repairs: {}", by_fix.join(", ")),
        });
    }
    let by_init = repaired_by(init_repairs);
    if !by_init.is_empty() {
        next.push(crate::machine::NextAction {
            argv: vec!["kache".into(), "init".into()],
            why: format!("sets up: {}", by_init.join(", ")),
        });
    }
    next
}

/// Wording for the "Config file" check, as `(pass, detail, fix hint)`.
fn doctor_config_file_check(
    path: &std::path::Path,
    exists: bool,
    problem: Option<&str>,
) -> (bool, String, Option<String>) {
    let shown = crate::wrapper_config::display_path(path);
    match problem {
        Some(reason) => (
            false,
            format!("{shown} is ignored: {reason}"),
            Some("fix the file; until then every kache command uses the defaults".into()),
        ),
        None if exists => (true, shown, None),
        None => (true, format!("{shown} (not created; defaults apply)"), None),
    }
}

/// Labels of the daemon-related checks that become informational when the
/// daemon is optional. Kept in sync with the check constructions in
/// [`doctor`]; module-level so the disposition logic below is unit-testable.
const DAEMON_CHECK_LABELS: [&str; 4] = [
    "Daemon version",
    "Daemon service",
    "Service exe",
    "Daemon config",
];

/// The host config path `kache stats` names, only when the host file is
/// actually merged in: absent, disabled or unusable files are not in effect.
fn host_config_in_effect(status: &crate::config::HostConfigStatus) -> Option<String> {
    match status {
        crate::config::HostConfigStatus::Present { path, .. } => Some(path.display().to_string()),
        _ => None,
    }
}

/// Wording for the "Host config" and "User config" checks, as `(pass, detail,
/// fix hint)`. Pure, so each state is testable without either file.
fn doctor_host_config_check(
    status: &crate::config::HostConfigStatus,
) -> (bool, String, Option<String>) {
    use crate::config::{HostConfigStatus, HostKeySource};
    match status {
        HostConfigStatus::Disabled => (true, "off (KACHE_HOST_CONFIG is empty)".to_string(), None),
        HostConfigStatus::Absent { path } => (true, format!("none at {}", path.display()), None),
        HostConfigStatus::Invalid { path, error } => (
            false,
            format!("{} is ignored: {error}", path.display()),
            Some(format!("fix or remove {}", path.display())),
        ),
        HostConfigStatus::Present { path, keys } => {
            let keys = if keys.is_empty() {
                "sets nothing".to_string()
            } else {
                keys.iter()
                    .map(|entry| match &entry.source {
                        HostKeySource::Host => entry.key.clone(),
                        HostKeySource::ChosenFile(file) => {
                            format!("{} (overridden by {})", entry.key, file.display())
                        }
                        HostKeySource::Env(var) => format!("{} (overridden by {var})", entry.key),
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            (true, format!("{}: {keys}", path.display()), None)
        }
    }
}

/// Whether a failing doctor check is informational rather than an issue:
/// daemon checks when no remote/planner needs a daemon (#443), the
/// compiler probe when there is no `cc` at all to diagnose (#626),
/// C/C++ shims (PATH masquerade is opt-in), and an install path that an
/// upgrade may break, which only matters once something records it.
fn doctor_check_is_optional(label: &str, daemon_optional: bool, probe_no_compiler: bool) -> bool {
    (daemon_optional && DAEMON_CHECK_LABELS.contains(&label))
        || (label == "Compiler probe" && probe_no_compiler)
        || label == "C/C++ shims"
        || label == "Install path"
        || label == "Compiler execution"
        || label == OTHER_CHECKOUTS
        || label == doctor_keys::FILE_HASH_MEMO
        || label == doctor_keys::KEY_TIME
        || label == "Store warning history"
        || label == "Store file limits"
        || label == "Store volume probe"
        || label == "Daemon process"
}

const OTHER_CHECKOUTS: &str = "Other checkouts";

/// Only native Linux links key their linker, and without a `cc` there is no
/// driver to ask.
fn doctor_shows_native_linker(linux: bool, no_compiler: bool) -> bool {
    linux && !no_compiler
}

/// Doctor's "Native linker" check: the linker a native Linux link runs with
/// this shell's `RUSTFLAGS`, placed the way its cache key places it.
fn native_linker_check(env: &crate::invocation::InvocationEnv) -> Check {
    let mut argv: Vec<String> = ["rustc", "--crate-type", "bin", "main.rs"]
        .into_iter()
        .map(str::to_string)
        .collect();
    argv.extend(
        env.var("RUSTFLAGS")
            .unwrap_or_default()
            .split_whitespace()
            .map(str::to_string),
    );
    let placed = crate::args::RustcArgs::parse_for(&argv, env).and_then(|args| {
        let rustc_version =
            crate::cache_key::get_rustc_version_for(&args.rustc, env).unwrap_or_default();
        let driver = std::path::Path::new(args.get_codegen_opt("linker").unwrap_or("cc"));
        crate::cache_key::native_linker_for(&args, &rustc_version, driver, None, env)
    });
    match placed {
        Ok(linker) => Check {
            label: "Native linker",
            pass: true,
            detail: match crate::native_link_key::linker_banner(&linker, env) {
                Some(banner) => format!("{} ({banner})", linker.display()),
                None => linker.display().to_string(),
            },
            fix: None,
        },
        Err(error) => Check {
            label: "Native linker",
            pass: false,
            detail: format!("{error:#}"),
            fix: Some(
                "install the linker that `cc` and RUSTFLAGS select; native Linux links \
                 are not cached until it resolves"
                    .into(),
            ),
        },
    }
}

/// Whether the latest recorded build missed crates that another checkout of
/// the project had built, for a reason `kache explain` can name. `None` when
/// there is no recorded build to look at.
fn doctor_checkout_check(event_log: &std::path::Path) -> Option<Check> {
    let events = crate::events::read_events(event_log).ok()?;
    let sessions = crate::tui_sessions::group(
        &events,
        std::time::Duration::from_secs(crate::wrapper::BUILD_SESSION_SECS),
    );
    let builds = crate::explain::latest_builds(&sessions, None)?;
    let (count, baseline) =
        crate::tui_sessions::other_checkout_misses(&events, &builds.latest.events);
    Some(checkout_check(
        &builds.latest.root,
        count,
        baseline.as_deref(),
    ))
}

/// Wording for the "Other checkouts" check. Informational: the misses are
/// real, but whether to normalize paths is the user's call.
fn checkout_check(root: &str, count: usize, baseline: Option<&str>) -> Check {
    if count == 0 {
        return Check {
            label: OTHER_CHECKOUTS,
            pass: true,
            detail: "no miss in the latest build traces to another checkout".into(),
            fix: None,
        };
    }
    let other = baseline.map_or_else(
        || "other checkouts".to_string(),
        |path| crate::term::home_path(std::path::Path::new(path)),
    );
    Check {
        label: OTHER_CHECKOUTS,
        pass: false,
        detail: format!(
            "{} {} in {} differ{} from the build in {other}",
            count,
            if count == 1 { "miss" } else { "misses" },
            crate::term::home_path(std::path::Path::new(root)),
            if count == 1 { "s" } else { "" },
        ),
        fix: Some("`kache explain` says what differs and what can help".into()),
    }
}

/// Wording for the "Install path" check, as `(pass, detail, fix hint)`:
/// the path shims and the service record, the installer, and whether the
/// path survives an upgrade.
fn doctor_install_path_check(
    selection: &Result<kache_shims::Selection, kache_shims::Error>,
) -> (bool, String, Option<String>) {
    match selection {
        Ok(selection) => {
            let survives = selection.stability.survives_upgrade();
            let detail = format!(
                "{} ({}, {}): {}",
                selection.path.display(),
                selection.kind,
                selection.stability,
                selection.reason
            );
            let fix = (!survives).then(|| {
                "rerun kache init --shims and kache daemon install after each upgrade".to_string()
            });
            (survives, detail, fix)
        }
        Err(error) => (false, error.to_string(), None),
    }
}

/// The daemon footnote prints when at least one daemon check failed but was
/// downgraded to informational; other downgrades (the compiler probe) carry
/// self-explanatory detail lines and get no footnote.
fn daemon_footnote_needed(daemon_optional: bool, results: &[(&str, bool)]) -> bool {
    daemon_optional
        && results
            .iter()
            .any(|(label, pass)| !pass && DAEMON_CHECK_LABELS.contains(label))
}

/// Only doctor --fix may replace an older daemon release.
fn should_restart_stale_daemon(fix_requested: bool, daemon_is_stale: bool) -> bool {
    fix_requested && daemon_is_stale
}

/// What `doctor --fix` prints after trying to replace a stale daemon, or `None`
/// when it came up and the check below will say so.
///
/// A restart that did not finish must not be reported as one that is still
/// finishing: `Ok(false)` means the replacement was spawned but had not bound its
/// socket in time, while `Err` means the handoff failed outright and there may be
/// no replacement at all. Claiming "still coming up in the background" for both
/// invites the reader to ignore a real failure.
fn stale_restart_note(outcome: &anyhow::Result<bool>) -> Option<String> {
    match outcome {
        Ok(true) => None,
        Ok(false) => Some(
            "\x1b[2mthe replacement did not bind its socket within the startup \
             timeout\x1b[0m"
                .into(),
        ),
        Err(error) => Some(format!("\x1b[31mrestart failed: {error:#}\x1b[0m")),
    }
}

/// Report the daemon release without inferring order from build timestamps.
fn daemon_version_check(
    daemon: Option<&str>,
    starting: bool,
    my_version: &str,
    startup_log: &str,
) -> (bool, String, Option<String>) {
    use std::cmp::Ordering;
    match daemon {
        Some(version) => match crate::daemon::compare_daemon_version(my_version, version) {
            Some(Ordering::Equal) => (true, format!("v{version}"), None),
            Some(Ordering::Greater) => (
                false,
                format!("daemon v{version} predates binary v{my_version}; it remains active"),
                Some("`kache doctor --fix` or `kache daemon start` to upgrade".into()),
            ),
            Some(Ordering::Less) => (
                true,
                format!("daemon v{version} is newer than binary v{my_version}"),
                None,
            ),
            None => (
                true,
                format!("daemon release unknown ({version}); automatic upgrade disabled"),
                None,
            ),
        },
        None if starting => (
            true,
            "a daemon is starting; release not yet reported".into(),
            None,
        ),
        None => (
            false,
            "daemon not reachable".into(),
            Some(format!(
                "start daemon with `kache daemon start` or `kache daemon install`; if it does not start, the reason is in {startup_log}"
            )),
        ),
    }
}

pub(crate) struct Check {
    label: &'static str,
    pub(crate) pass: bool,
    pub(crate) detail: String,
    fix: Option<String>,
}

/// Why this process cannot upload, when more than a read-only setting says so.
/// An anonymous remote comes first: no CI event makes it writable.
fn readonly_reason(remote: &crate::config::RemoteConfig, forced: Option<String>) -> Option<String> {
    if remote.is_anonymous() {
        return Some("cache.remote.anonymous = true sends unsigned requests".to_string());
    }
    forced
}

/// Doctor's "Remote writes" check. A daemon keeps the write mode it started
/// with, so it can skip the uploads of a writable process; the daemon is asked
/// only when this process could upload.
fn remote_writes_check(
    forced_reason: Option<String>,
    remote_readonly: bool,
    daemon_readonly: impl FnOnce() -> Option<bool>,
) -> Check {
    let daemon_skips_uploads = !remote_readonly && daemon_readonly() == Some(true);
    let detail = if let Some(reason) = forced_reason {
        format!("read-only — {reason}")
    } else if remote_readonly {
        "read-only (KACHE_REMOTE_READONLY or cache.remote_readonly)".to_string()
    } else if daemon_skips_uploads {
        "read-write here, but the daemon is read-only and skips uploads".to_string()
    } else {
        "read-write".to_string()
    };
    Check {
        label: "Remote writes",
        pass: !daemon_skips_uploads,
        detail,
        fix: daemon_skips_uploads.then(|| {
            "run `kache daemon restart` from this environment; an installed service takes the \
             setting from its own environment and config"
                .to_string()
        }),
    }
}

pub(crate) fn doctor_shards(config: &Config) -> Vec<Check> {
    crate::store_view::shard_configs(config)
        .iter()
        .map(|shard| {
            let path = shard.cache_dir.display();
            if !crate::volume_gc::shard_has_index(&shard.cache_dir) {
                return Check {
                    label: "Volume store",
                    pass: false,
                    detail: format!("{path}: no index (not initialized or volume unavailable)"),
                    fix: Some(
                        "check the volume is mounted and the configured shard path is correct"
                            .into(),
                    ),
                };
            }
            let result = Store::open(shard)
                .and_then(|store| Ok((store.entry_count()?, store.blob_stats()?)));
            match result {
                Ok((entries, blobs)) => {
                    let fs = crate::cache_fs::advisory_for(
                        &crate::cache_fs::probe(&shard.cache_dir),
                        &shard.cache_dir,
                    );
                    let drift = blobs.total_blob_size > blobs.total_logical_size;
                    Check {
                        label: "Volume store",
                        pass: fs.is_none() && !drift,
                        detail: format!(
                            "{path}: {}, {} / {}{}",
                            term::counted(entries as u64, "entry", "entries"),
                            ByteSize(blobs.total_blob_size),
                            ByteSize(shard.max_size),
                            if drift {
                                "; blob accounting needs repair"
                            } else {
                                ""
                            }
                        ),
                        fix: fs.or_else(|| {
                            drift.then(|| "run `kache doctor --verify --repair`".into())
                        }),
                    }
                }
                Err(error) => Check {
                    label: "Volume store",
                    pass: false,
                    detail: format!("{path}: {error}"),
                    fix: Some("check the shard's storage and permissions".into()),
                },
            }
        })
        .collect()
}

/// The directory a build of the current working directory writes its artifacts
/// to: the target dir Cargo would choose for it, or the build dir when Cargo
/// splits the two.
///
/// `kache doctor` probes this rather than the working directory. What the store
/// hardlinks into is the build tree, never the source tree, so probing the
/// working directory reports EXDEV for a project whose `build.target-dir` sits
/// on the store's mount, and a pass for one whose artifacts get copied.
fn cargo_output_dir() -> Option<std::path::PathBuf> {
    cargo_output_dir_from(&std::env::current_dir().ok()?, &CargoEnvironment::capture())
}

/// The environment Cargo resolves the output directory from, passed in so the
/// search can be tested without mutating the one the suite shares.
#[derive(Default)]
struct CargoEnvironment {
    /// `CARGO_TARGET_DIR`, which names the target dir directly.
    target_dir: Option<std::ffi::OsString>,
    /// `CARGO_BUILD_TARGET_DIR`, the environment name of `build.target-dir`.
    build_target_dir: Option<std::ffi::OsString>,
    /// `CARGO_BUILD_BUILD_DIR`, the environment name of `build.build-dir`.
    build_dir: Option<std::ffi::OsString>,
    /// `CARGO_HOME`.
    cargo_home: Option<std::ffi::OsString>,
    /// The platform's home directory, empty when the platform has none.
    home: std::path::PathBuf,
}

impl CargoEnvironment {
    fn capture() -> Self {
        Self {
            target_dir: std::env::var_os("CARGO_TARGET_DIR"),
            build_target_dir: std::env::var_os("CARGO_BUILD_TARGET_DIR"),
            build_dir: std::env::var_os("CARGO_BUILD_BUILD_DIR"),
            cargo_home: std::env::var_os("CARGO_HOME"),
            home: dirs::home_dir().unwrap_or_default(),
        }
    }
}

/// [`cargo_output_dir`] with the environment passed in, so the search can be
/// tested without mutating the one the suite shares.
fn cargo_output_dir_from(
    cwd: &std::path::Path,
    env: &CargoEnvironment,
) -> Option<std::path::PathBuf> {
    let workspace = cargo_workspace_root(cwd)?;
    let cargo_home = cargo_home_dir_from(env, cwd);
    let output = crate::target_seed::configured_output_dir(
        cwd,
        &workspace,
        &cargo_home,
        env.target_dir
            .as_deref()
            .or(env.build_target_dir.as_deref()),
        env.build_dir.as_deref(),
        &crate::invocation::InvocationEnv::capture(),
    )?;
    closest_existing(output)
}

/// Where a Rust build's key inputs live: the workspace, Cargo's registry
/// sources, and the output directory dependencies are read from.
fn doctor_memo_roots(
    cwd: &std::path::Path,
    env: &CargoEnvironment,
    output_dir: Option<std::path::PathBuf>,
) -> Vec<(&'static str, std::path::PathBuf)> {
    let mut roots: Vec<_> = cargo_workspace_root(cwd)
        .map(|path| ("workspace", path))
        .into_iter()
        .collect();
    roots.push(("Cargo home", cargo_home_dir_from(env, cwd)));
    roots.extend(output_dir.map(|path| ("target directory", path)));
    roots
}

/// `$CARGO_HOME`, falling back to the platform's home directory (cargo's
/// documented default), the way [`cargo_home_dir`] does.
fn cargo_home_dir_from(env: &CargoEnvironment, cwd: &std::path::Path) -> std::path::PathBuf {
    match env.cargo_home.as_deref().filter(|value| !value.is_empty()) {
        Some(cargo_home) => {
            let cargo_home = std::path::PathBuf::from(cargo_home);
            if cargo_home.is_absolute() {
                cargo_home
            } else {
                cwd.join(cargo_home)
            }
        }
        None => env.home.join(".cargo"),
    }
}

/// The directory Cargo would put the default `target` dir under: the
/// workspace root, or the package root for a package outside a workspace.
///
/// Cargo reads the workspace from the manifest rather than from the lockfile,
/// so a workspace that has not been built yet still resolves.
pub(crate) fn cargo_workspace_root(cwd: &std::path::Path) -> Option<std::path::PathBuf> {
    let mut package = None;
    for dir in cwd.ancestors() {
        let manifest = dir.join("Cargo.toml");
        if !manifest.is_file() {
            continue;
        }
        let table = std::fs::read_to_string(&manifest)
            .ok()?
            .parse::<toml::Table>()
            .ok()?;
        if let Some(workspace) = table
            .get("package")
            .and_then(toml::Value::as_table)
            .and_then(|package| package.get("workspace"))
        {
            let root = dir.join(workspace.as_str()?).canonicalize().ok()?;
            return cargo_manifest_is_workspace(&root.join("Cargo.toml")).then_some(root);
        }
        package.get_or_insert(dir);
        if table.get("workspace").is_some_and(toml::Value::is_table) {
            return Some(dir.to_path_buf());
        }
    }
    Some(package.map_or_else(|| cwd.to_path_buf(), std::path::Path::to_path_buf))
}

/// Whether the manifest at `path` declares a workspace.
fn cargo_manifest_is_workspace(manifest: &std::path::Path) -> bool {
    let Ok(text) = std::fs::read_to_string(manifest) else {
        return false;
    };
    let Ok(table) = text.parse::<toml::Table>() else {
        return false;
    };
    table.get("workspace").is_some_and(toml::Value::is_table)
}

/// Probe the first existing directory on the output path. An existing file
/// cannot hold build artifacts, and a missing volume has no directory to probe.
fn closest_existing(path: std::path::PathBuf) -> Option<std::path::PathBuf> {
    let existing = path.ancestors().find(|candidate| candidate.exists())?;
    existing.is_dir().then(|| existing.to_path_buf())
}

fn doctor_link_layout(config: &Config, build_dir: &std::path::Path) -> Check {
    let routed = config.routed_for_path(build_dir);
    let staging = routed.store_dir().join("staging");
    if routed.cache_dir != config.cache_dir && !crate::volume_gc::shard_has_index(&routed.cache_dir)
    {
        return Check {
            label: "Link layout",
            pass: false,
            detail: format!(
                "mapped store {} is unavailable; link probe skipped",
                routed.cache_dir.display()
            ),
            fix: None,
        };
    }
    let probe = crate::link_probe::probe_link_layout(build_dir, &staging);
    Check {
        label: "Link layout", pass: probe.hardlink_supported,
        detail: format!("{} (build: {}, staging: {})", crate::link_probe::format_probe_detail(&probe), crate::link_probe::shown_path(build_dir), crate::link_probe::shown_path(&staging)),
        fix: (!probe.hardlink_supported).then(|| "put the cache and build tree on the SAME mount for zero-copy sharing; if this layout is intentional, expect copies (see `kache report` copy reasons)".into()),
    }
}

fn doctor_index_quarantines(config: &Config) -> Check {
    match crate::store::quarantined_index_files(&config.index_db_path()) {
        Ok(files) if files.is_empty() => Check {
            label: "Store quarantine",
            pass: true,
            detail: "no retained corrupt index files".to_string(),
            fix: None,
        },
        Ok(files) => Check {
            label: "Store quarantine",
            pass: false,
            detail: format!(
                "{} ({}) retained in {} after index corruption",
                term::counted(files.len() as u64, "file", "files"),
                ByteSize(files.iter().map(|file| file.bytes).sum::<u64>()),
                term::home_path(&config.cache_dir)
            ),
            fix: Some("save the index.db.corrupt-* files if needed for investigation; `kache clean --cache` removes them along with all cached artifacts".to_string()),
        },
        Err(error) => Check {
            label: "Store quarantine",
            pass: false,
            detail: format!("could not inspect retained corrupt index files: {error}"),
            fix: Some(format!("ensure {} is readable", config.cache_dir.display())),
        },
    }
}

fn doctor_section(label: &str) -> &'static str {
    if label.starts_with("Daemon")
        || label.starts_with("Service")
        || label.starts_with("Remote")
        || label == "Compiler execution"
    {
        "Services"
    } else if label.starts_with("Cache")
        || label.starts_with("Store")
        || label.starts_with("Shard")
        || label.starts_with("Link")
        || label.starts_with("Volume")
    {
        "Storage"
    } else {
        "Setup"
    }
}

pub fn repair_build_scripts(target: &std::path::Path) -> Result<()> {
    #[cfg(unix)]
    {
        let config = crate::config::Config::load()?;
        let changed = crate::build_script::repair::run(&config, target)?;
        println!(
            "Refreshed {changed} build-script launchers in {}. Rerun Cargo.",
            target.display()
        );
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = target;
        anyhow::bail!("build-script runtime pin repair is only supported on Linux and macOS")
    }
}

pub fn doctor(
    fix: bool,
    purge_sccache: bool,
    verify: bool,
    checksums: bool,
    repair: bool,
    probe: bool,
    json: bool,
) -> Result<()> {
    let home = dirs::home_dir().unwrap_or_default();
    let (config, provenance) = crate::config::Config::load_with_provenance()
        .map_or((None, None), |(config, provenance)| {
            (Some(config), Some(provenance))
        });
    let sccache_is_fallback = fallback_is_sccache(config.as_ref());

    // The daemon only matters when remote work is configured (cache remote or a
    // planner endpoint). When neither is set — including strict local-only mode,
    // which suppresses both — the daemon is optional (see README), so its checks
    // are shown for diagnostics but never counted as issues. See #443.
    let daemon_optional = !daemon_needed(
        config.as_ref().is_some_and(|c| c.remote.is_some()),
        crate::config::Config::load_planner_config().is_some(),
    );

    // Live compiler probe (#626): a toolchain whose `cc -###` resolves no
    // compile line makes every probe-keyed C/C++ flag refuse to cache —
    // builds stay correct but silently lose caching, with zero signal. Run
    // here so the check below reports the live compiler, and so a host with
    // no `cc` at all downgrades to informational instead of failing doctor.
    let probe_diag = crate::probe::live_probe_diagnostic();
    let probe_no_compiler = matches!(probe_diag, crate::probe::LiveProbeDiagnostic::NoCompiler);

    let check_is_optional =
        |label: &str| doctor_check_is_optional(label, daemon_optional, probe_no_compiler);

    let mut checks: Vec<Check> = Vec::new();

    // 1. Binary on PATH
    let which_cmd = if cfg!(windows) { "where" } else { "which" };
    let (bin_pass, bin_detail) = if let Ok(output) =
        std::process::Command::new(which_cmd).arg("kache").output()
        && output.status.success()
    {
        let path = String::from_utf8_lossy(&output.stdout)
            .lines()
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        (true, path)
    } else {
        (false, "not found".into())
    };
    let running = crate::platform::frontend_executable().ok();
    checks.push(Check {
        label: "Binary",
        pass: bin_pass,
        detail: bin_detail,
        fix: binary_fix(
            bin_pass,
            running.as_deref().and_then(std::path::Path::parent),
        ),
    });

    // Checks `doctor --fix` and `kache init` repair when they fail, for the
    // JSON `next` suggestion. A passing check listed here suggests nothing.
    let mut fix_repairs: Vec<&'static str> = Vec::new();
    let mut init_repairs: Vec<&'static str> = vec!["cargo doc"];
    let cargo_home = cargo_home_dir();

    // 2. RUSTC_WRAPPER
    let wrapper_setting = crate::wrapper_config::resolve_wrapper_setting();
    note_repair(
        "RUSTC_WRAPPER",
        wrapper_setting_repair(wrapper_setting.as_ref(), &cargo_home),
        &mut fix_repairs,
        &mut init_repairs,
    );
    let (wrapper_pass, wrapper_detail, wrapper_fix) = wrapper_check(
        wrapper_setting.as_ref(),
        wrapper_setting_repair(wrapper_setting.as_ref(), &cargo_home),
        &cargo_config_target_path(),
    );
    checks.push(Check {
        label: "RUSTC_WRAPPER",
        pass: wrapper_pass,
        detail: wrapper_detail,
        fix: wrapper_fix,
    });

    let rustdoc_setting = crate::wrapper_config::cargo_rustdoc_setting();
    let rustdoc_value = rustdoc_setting.as_ref().map(|(value, _)| value.as_str());
    #[cfg(unix)]
    let rustdoc_path_ok = rustdoc_value.is_some_and(rustdoc_shim_path_ok);
    #[cfg(not(unix))]
    let rustdoc_path_ok = false;
    let (doc_pass, doc_class) = rustdoc_doctor_fields(cfg!(unix), rustdoc_value, rustdoc_path_ok);
    checks.push(Check {
        label: "cargo doc",
        pass: doc_pass,
        detail: doc_class.to_string(),
        fix: rustdoc_doctor_fix(doc_pass),
    });
    checks.extend(
        crate::shim_diagnostics::inspect(
            &crate::invocation::InvocationEnv::capture(),
            rustdoc_path_ok,
        )
        .into_iter()
        .map(|check| Check {
            label: check.label,
            pass: check.pass,
            detail: check.detail,
            fix: check.fix,
        }),
    );

    // 3a. The kache config file. One that does not parse is ignored
    // everywhere, so every command runs on defaults.
    let config_path = crate::config::resolve_config_path();
    let (config_pass, config_detail, config_fix) = doctor_config_file_check(
        &config_path,
        config_path.exists(),
        crate::config::unusable_config_file()
            .map(|(_, reason)| reason)
            .as_deref(),
    );
    checks.push(Check {
        label: "Config file",
        pass: config_pass,
        detail: config_detail,
        fix: config_fix,
    });

    // 3b. Host config layer
    let (host_pass, host_detail, host_fix) =
        doctor_host_config_check(&crate::config::host_config_status());
    checks.push(Check {
        label: "Host config",
        pass: host_pass,
        detail: host_detail,
        fix: host_fix,
    });

    // 3c. The user config, when the project file inherits it
    let invocation = crate::invocation::InvocationEnv::capture();
    if let Some(status) = crate::config::inherited_config_status(&invocation) {
        let (pass, detail, fix) = doctor_host_config_check(&status);
        checks.push(Check {
            label: "User config",
            pass,
            detail,
            fix,
        });
    }

    // 4. Cache directory
    if let Some(ref cfg) = config {
        let exists = cfg.cache_dir.exists();
        checks.push(Check {
            label: "Cache dir",
            pass: true,
            detail: if exists {
                cfg.cache_dir.display().to_string()
            } else {
                format!(
                    "{} (will be created on first build)",
                    cfg.cache_dir.display()
                )
            },
            fix: None,
        });

        // 4b. Is that directory on storage the WAL index can actually live on?
        // A shared or network mount is the #412 corruption case, and `doctor` is
        // where a user looks when they suspect their setup — so report it here
        // as a real issue rather than only as a build-time advisory (#415).
        let fs_probe = crate::cache_fs::probe(&cfg.cache_dir);
        checks.push(match crate::cache_fs::classify(&fs_probe) {
            crate::cache_fs::CacheFsVerdict::NotLocal { name } => Check {
                label: "Cache FS",
                pass: false,
                detail: format!("{name} — not host-local storage"),
                fix: Some(
                    "the cache index is a WAL SQLite database and can be corrupted on a \
                     shared or network mount: set `cache.local_store`/`KACHE_CACHE_DIR` to a \
                     local, single-machine path. To share artifacts between machines, \
                     configure a remote cache instead of a shared cache directory"
                        .to_string(),
                ),
            },
            // Local, or unrecognised. Informational either way — worth printing
            // because it is the first thing to ask about in a corruption report.
            verdict => Check {
                label: "Cache FS",
                pass: true,
                detail: match (&fs_probe.name, &verdict) {
                    (Some(name), crate::cache_fs::CacheFsVerdict::Local) => {
                        format!("{name} (local)")
                    }
                    (Some(name), _) => format!("{name} (locality unknown)"),
                    (None, _) => "could not determine filesystem".to_string(),
                },
                fix: None,
            },
        });

        match Store::open(cfg) {
            Ok(_) => checks.push(Check {
                label: "Store DB",
                pass: true,
                detail: cfg.index_db_path().display().to_string(),
                fix: None,
            }),
            Err(e) => checks.push(Check {
                label: "Store DB",
                pass: false,
                detail: format!("{} ({e:#})", cfg.index_db_path().display()),
                fix: Some(format!(
                    "ensure {} is writable; if builds run in a sandboxed or ephemeral env, move `cache.local_store`/`KACHE_CACHE_DIR` to a stable local directory",
                    cfg.cache_dir.display()
                )),
            }),
        }

        let output_dir = cargo_output_dir();
        checks.extend(doctor_storage::checks(cfg));
        checks.extend(doctor_storage::disk_checks(
            cfg,
            output_dir.as_deref(),
            &std::env::temp_dir(),
        ));
        checks.push(doctor_index_quarantines(cfg));
        checks.extend(doctor_storage::unit_pruning_check(
            cfg.auto_clean_unused_units_days,
            cfg.target_liveness,
            output_dir.as_deref(),
        ));
        if cfg!(windows) {
            checks.push(doctor_keys::memo_volume_check(&doctor_memo_roots(
                &std::env::current_dir().unwrap_or_default(),
                &CargoEnvironment::capture(),
                output_dir.clone(),
            )));
        }

        if let Ok(view) = crate::store_view::read(cfg, false, "name") {
            checks.push(Check {
                label: "Store totals",
                pass: view.stores.iter().all(|s| s.error.is_none()),
                detail: format!(
                    "{}, {} stored across {}",
                    term::counted(view.entry_count as u64, "unique entry", "unique entries"),
                    ByteSize(view.total_size),
                    term::counted(
                        view.stores.len() as u64,
                        "configured store",
                        "configured stores"
                    )
                ),
                fix: None,
            });
        }
        checks.extend(doctor_shards(cfg));
        checks.push(match output_dir {
            Some(build_dir) => doctor_link_layout(cfg, &build_dir),
            None => Check {
                label: "Link layout",
                pass: false,
                detail: "Cargo output directory could not be resolved; link probe skipped".into(),
                fix: Some(
                    "check Cargo's output-directory settings from an existing project directory"
                        .into(),
                ),
            },
        });
    }

    // 5. Remote cache
    if let Some(ref cfg) = config
        && let Some(ref remote) = cfg.remote
    {
        checks.push(Check {
            label: "Remote",
            pass: true,
            detail: remote.describe(),
            fix: None,
        });
        checks.push(remote_writes_check(
            readonly_reason(
                remote,
                crate::policy::forced_remote_readonly().map(|forced| forced.reason),
            ),
            cfg.remote_readonly,
            || crate::daemon::daemon_remote_readonly(cfg),
        ));
        let access = remote_access_check(remote, cfg.s3_pool_idle_secs);
        checks.push(Check {
            label: "Remote access",
            pass: access.pass,
            detail: access.detail,
            fix: access.fix,
        });
        if let crate::config::RemoteBackendConfig::S3(s3) = &remote.backend
            && let Some(endpoint) = crate::remote_backend::s3_endpoint(s3)
            && crate::remote_backend::plain_http_remote_endpoint(&endpoint)
        {
            checks.push(Check {
                label: "Remote endpoint",
                pass: false,
                detail: format!("{endpoint} uses plain http"),
                fix: Some(crate::remote_backend::PLAIN_HTTP_ENDPOINT.to_string()),
            });
        }
    } else if let Some(ref cfg) = config
        && cfg.local_only
    {
        // Strict local-only mode (#221): make the hermetic state explicit so a
        // suppressed remote/planner doesn't read as a misconfiguration.
        checks.push(Check {
            label: "Remote",
            pass: true,
            detail: "local-only mode — remote + planner ignored (KACHE_LOCAL_ONLY)".to_string(),
            fix: None,
        });
    }

    // 6. Shell rc sccache remnants
    let mut rc_issues = Vec::new();
    for rc in [".zshrc", ".bashrc", ".bash_profile", ".profile"] {
        let rc_path = home.join(rc);
        if let Ok(content) = std::fs::read_to_string(&rc_path)
            && content.contains("sccache")
        {
            let has_active = content.lines().any(active_sccache_migration_line);
            if has_active {
                rc_issues.push(format!("~/{rc}"));
            }
        }
    }
    if !rc_issues.is_empty() {
        checks.push(Check {
            label: "Shell config",
            pass: false,
            detail: format!("sccache references in {}", rc_issues.join(", ")),
            fix: Some("update or remove those lines; `kache doctor --fix` lists them".into()),
        });
    }

    // 7. sccache daemon running
    if let Ok(output) = std::process::Command::new("pgrep")
        .args(["-x", "sccache"])
        .output()
        && output.status.success()
    {
        if sccache_is_fallback {
            checks.push(Check {
                label: "sccache",
                pass: true,
                detail: "daemon is running as fallback wrapper".into(),
                fix: None,
            });
        } else {
            fix_repairs.push("sccache");
            checks.push(Check {
                label: "sccache",
                pass: false,
                detail: "daemon is running".into(),
                fix: Some("sccache --stop-server".into()),
            });
        }
    }

    // 8. Daemon version match
    //
    // `send_stats_request_without_restart` skips the client-side stale-daemon
    // restart that `send_stats_request` performs, so an upgrade left half-applied
    // is described in the report instead of stalling it for the 8s the
    // replacement takes to bind its socket (kunobi-ninja/kache#720). `--fix` opts
    // into that wait below.
    let my_version = crate::VERSION;
    let mut healthy_daemon_reachable = false;
    if let Some(ref cfg) = config {
        let mut stats = crate::daemon::send_stats_request_without_restart(cfg, false).ok();

        let is_stale = |stats: &Option<crate::daemon::StatsResponse>| {
            stats
                .as_ref()
                .is_some_and(|s| crate::daemon::client_version_is_newer(my_version, &s.version))
        };

        if should_restart_stale_daemon(fix, is_stale(&stats)) {
            // Attributed rather than silent: this is where doctor's runtime goes
            // when it is slow, so say what it is waiting for.
            println!("  Restarting daemon left over from before the upgrade...");
            let outcome = crate::daemon::restart_daemon_for_stale_client(cfg);
            if let Some(note) = stale_restart_note(&outcome) {
                println!("  {note}");
            }
            // Re-read either way: the outgoing daemon is gone now, so the report
            // should describe what is there, not what answered a moment ago.
            stats = crate::daemon::send_stats_request_without_restart(cfg, false).ok();
        }

        healthy_daemon_reachable = stats.is_some();
        if let Some(stats) = &stats {
            checks.extend(doctor_daemon::checks(
                cfg,
                provenance.as_ref().expect("loaded config has provenance"),
                stats.effective_config.as_ref(),
            ));
        }

        let (pass, detail, fix_hint) = daemon_version_check(
            stats.as_ref().map(|s| s.version.as_str()),
            crate::daemon::starting_daemon_epoch(cfg).is_some(),
            my_version,
            &crate::service::startup_log(cfg).to_string(),
        );
        if is_stale(&stats) {
            fix_repairs.push("Daemon version");
        }
        checks.push(Check {
            label: "Daemon version",
            pass,
            detail,
            fix: fix_hint,
        });
        if healthy_daemon_reachable {
            checks.push(match crate::daemon::compiler_execution_status(cfg) {
                Ok(status) => Check {
                    label: "Compiler execution",
                    pass: status.eligible,
                    detail: status.detail,
                    fix: None,
                },
                Err(error) => Check {
                    label: "Compiler execution",
                    pass: false,
                    detail: error.to_string(),
                    fix: Some("kache daemon restart".into()),
                },
            });
        }
    }

    // 9. Daemon service installed
    if let Some(service_path) = crate::service::service_file_path() {
        let installed = service_path.exists();
        let (pass, fix) = daemon_service_check(installed, healthy_daemon_reachable);
        checks.push(Check {
            label: "Daemon service",
            pass,
            detail: if installed {
                term::home_path(&service_path)
            } else if healthy_daemon_reachable {
                "not installed; healthy on-demand daemon is reachable".into()
            } else {
                "not installed".into()
            },
            fix: fix.map(str::to_string),
        });
    }

    // Multiple cache instances may each own a daemon. Readiness above checks
    // this instance; a machine-wide process count cannot diagnose its health.

    // Startup and ownership locks are persistent. Never unlink their inodes,
    // even while idle: another process may already have opened the same file.

    // 12. The binary the service runs. After an upgrade removes the version
    //     it recorded, launchd or systemd has nothing to start.
    if let Some(service_path) = crate::service::service_file_path()
        && service_path.exists()
        && let Some(problem) = crate::service::service_exe_problem(&service_path)
    {
        checks.push(Check {
            label: "Service exe",
            pass: false,
            detail: problem.detail(),
            fix: Some("kache daemon install".into()),
        });
    }

    // Informational: the path shims and the service record for this binary,
    // and whether it outlives an upgrade.
    let (pass, detail, hint) = doctor_install_path_check(&crate::platform::frontend_selection());
    checks.push(Check {
        label: "Install path",
        pass,
        detail,
        fix: hint,
    });

    // Informational: rust-only setups skip the farm, so a miss here is not
    // an issue. Failures tell Make/PKGBUILD users why gcc is not kache.
    let shim_status = crate::compiler::shim::live_shim_status();
    checks.push(Check {
        label: "C/C++ shims",
        pass: shim_status.is_active(),
        detail: shim_status.detail(&|path| term::home_path(path)),
        fix: shim_status.fix(
            crate::compiler::shim::default_shim_dir().as_deref(),
            &|path| term::shell_home_path(path),
        ),
    });
    #[cfg(unix)]
    if let Some(dir) = crate::compiler::shim::default_shim_dir()
        && let Some(check) = stale_shims_check(&dir, &std::env::var_os("PATH").unwrap_or_default())
    {
        checks.push(check);
    }

    if let Some(ref cfg) = config
        && let Some(check) = doctor_checkout_check(&cfg.event_log_path())
    {
        checks.push(check);
    }
    if let Some(ref cfg) = config
        && let Some(check) = doctor_keys::key_time_check(&cfg.event_log_path())
    {
        checks.push(check);
    }

    // Compiler probe (#626): reported from the live toolchain, bypassing the
    // probe cache, so a stale stored "unresolved" record can't mask a fixed
    // toolchain — or a fresh breakage.
    checks.push(match probe_diag {
        crate::probe::LiveProbeDiagnostic::Resolved { version_line } => Check {
            label: "Compiler probe",
            pass: true,
            detail: format!("cc -### resolves ({version_line})"),
            fix: None,
        },
        crate::probe::LiveProbeDiagnostic::NoCompiler => Check {
            label: "Compiler probe",
            pass: false,
            detail: "no `cc` on PATH; configured or cross compilers were not checked".into(),
            fix: None,
        },
        crate::probe::LiveProbeDiagnostic::ProbeError { detail } => Check {
            label: "Compiler probe",
            pass: false,
            detail,
            fix: Some("fix the compiler diagnostic failure and rerun `kache doctor`".into()),
        },
        crate::probe::LiveProbeDiagnostic::Unresolved {
            version_line,
            stderr_head,
        } => Check {
            label: "Compiler probe",
            pass: false,
            detail: format!("`cc -###` resolved no compile line ({version_line})"),
            fix: Some(format!(
                "probe-keyed C/C++ flags will refuse to cache on this toolchain; \
                 report the `-###` output below\n{}",
                if stderr_head.is_empty() {
                    "(no -### stderr)"
                } else {
                    &stderr_head
                }
            )),
        },
    });

    // Native linker (#1663): a native Linux link keys the linker its driver
    // runs, so show the one this shell's `cc` and RUSTFLAGS select.
    if doctor_shows_native_linker(cfg!(target_os = "linux"), probe_no_compiler) {
        checks.push(native_linker_check(
            &crate::invocation::InvocationEnv::capture(),
        ));
    }

    if probe {
        checks.push(doctor_probe::check());
    }

    // Print
    let version = crate::VERSION;
    let rustc_version = std::process::Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|| "unknown".to_string());

    let issues = checks
        .iter()
        .filter(|c| is_doctor_issue(c.pass, check_is_optional(c.label)))
        .count();

    if json {
        #[derive(serde::Serialize)]
        struct CheckBody {
            label: &'static str,
            pass: bool,
            optional: bool,
            detail: String,
            fix: Option<String>,
        }
        #[derive(serde::Serialize)]
        struct Body {
            version: &'static str,
            rustc: String,
            issues: usize,
            checks: Vec<CheckBody>,
        }
        let failed: Vec<&str> = checks
            .iter()
            .filter(|c| is_doctor_issue(c.pass, check_is_optional(c.label)))
            .map(|c| c.label)
            .collect();
        let next = doctor_next_actions(&failed, &fix_repairs, &init_repairs);
        crate::machine::emit(
            "doctor",
            Body {
                version,
                rustc: rustc_version,
                issues,
                checks: checks
                    .iter()
                    .map(|c| CheckBody {
                        label: c.label,
                        pass: c.pass,
                        optional: check_is_optional(c.label),
                        detail: c.detail.clone(),
                        fix: c.fix.clone(),
                    })
                    .collect(),
            },
            next,
        )?;
        if fix {
            migrate(purge_sccache)?;
        }
        if verify && let Some(ref cfg) = config {
            let outcome = self::verify(cfg, checksums, repair)?;
            if doctor_has_issues(outcome.unresolved_integrity_findings()) {
                std::process::exit(1);
            }
        }
        return Ok(());
    }

    println!("{}", term::heading("kache · doctor"));
    println!(
        "{}\n",
        term::paint(
            format!("  v{version} · {rustc_version}"),
            term::Style::Muted
        )
    );

    let check_results: Vec<(&str, bool)> = checks.iter().map(|c| (c.label, c.pass)).collect();
    let downgraded_daemon = daemon_footnote_needed(daemon_optional, &check_results);
    for section in ["Setup", "Storage", "Services"] {
        let mut rows = Vec::new();
        for check in checks
            .iter()
            .filter(|check| doctor_section(check.label) == section)
        {
            let (icon, style) = if check.pass {
                ("✓", term::Style::Success)
            } else if check_is_optional(check.label) {
                ("•", term::Style::Muted)
            } else {
                ("✗", term::Style::Error)
            };
            rows.push((check.label, term::paint(icon, style), check.detail.clone()));
            if let Some(fix) = &check.fix {
                rows.push(("", term::paint("→", term::Style::Warning), fix.clone()));
            }
        }
        for line in term::named_sections(&[(section, rows)]) {
            println!("{line}");
        }
        println!();
    }

    println!();
    if issues == 0 {
        println!("  \x1b[32mAll checks passed.\x1b[0m");
    } else {
        println!(
            "  \x1b[31m{} found.\x1b[0m",
            term::counted(issues as u64, "issue", "issues")
        );
    }
    if downgraded_daemon {
        println!(
            "  \x1b[2mDaemon checks are informational: no remote cache or planner \
             configured (the daemon is optional for local-only use).\x1b[0m"
        );
    }
    println!();

    if fix {
        println!("Running migration...\n");
        migrate(purge_sccache)?;
    }

    // Cache integrity verification. Unresolved integrity findings make the
    // process exit non-zero so a scheduled `kache doctor --verify` can gate
    // a CI job (kunobi-ninja/kache#176). Orphan blobs are deliberately NOT
    // part of that condition: they are reclaimable space, not wrong bytes,
    // and GC clears them without anyone's intervention.
    if verify {
        if let Some(ref cfg) = config {
            println!();
            let outcome = self::verify(cfg, checksums, repair)?;
            let unresolved = outcome.unresolved_integrity_findings();
            if unresolved > 0 {
                anyhow::bail!(
                    "cache integrity check failed: {unresolved} corrupted \
                     {} remain{} (missing blobs: {}, checksum failures: {}){}",
                    if unresolved == 1 { "entry" } else { "entries" },
                    if unresolved == 1 { "s" } else { "" },
                    outcome.missing_blobs,
                    outcome.checksum_failures,
                    if repair {
                        " — `--repair` could not remove them"
                    } else {
                        " — rerun with `--repair` to remove them"
                    },
                );
            }
        } else {
            println!("  Cannot verify: no valid config found");
        }
    }

    Ok(())
}

/// Outcome of probing the remote from `kache doctor`.
#[derive(Debug, PartialEq)]
struct RemoteAccess {
    pass: bool,
    detail: String,
    fix: Option<String>,
}

/// How long `kache doctor` waits for the remote to answer.
const REMOTE_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Probe the remote with a GET for a key that is never written. A miss means
/// the store answered and the credentials were accepted; unlike a HEAD, a
/// refused GET carries the store's reason.
fn remote_access_check(remote: &crate::config::RemoteConfig, pool_idle_secs: u64) -> RemoteAccess {
    let region = match &remote.backend {
        crate::config::RemoteBackendConfig::S3(s3) => Some(s3.region.clone()),
        crate::config::RemoteBackendConfig::Filesystem(_)
        | crate::config::RemoteBackendConfig::Oci(_)
        | crate::config::RemoteBackendConfig::Gcs(_) => None,
    };
    let key = crate::config::join_remote_key(&remote.prefix, "kache-doctor-probe");
    let mut credentials = None;
    let result = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")
        .and_then(|runtime| {
            runtime.block_on(async {
                let backend = crate::remote_backend::create_backend(remote, pool_idle_secs).await?;
                let probe = probe_remote(backend.as_ref(), &key, REMOTE_PROBE_TIMEOUT).await;
                credentials = backend.credential_source();
                probe
            })
        });
    remote_access_from(
        result,
        region.as_deref(),
        credentials.as_deref(),
        remote.is_anonymous(),
    )
}

async fn probe_remote(
    backend: &dyn crate::remote_backend::RemoteBackend,
    key: &str,
    timeout: std::time::Duration,
) -> Result<()> {
    tokio::time::timeout(timeout, backend.get(key, Some(1024)))
        .await
        .map_err(|_| anyhow::anyhow!("no answer within {} s", timeout.as_secs()))?
        .map(drop)
}

/// `credentials` names where the probe's credentials came from, when the
/// backend knows. An `anonymous` probe carried none.
fn remote_access_from(
    result: Result<()>,
    region: Option<&str>,
    credentials: Option<&str>,
    anonymous: bool,
) -> RemoteAccess {
    match result {
        Ok(()) => RemoteAccess {
            pass: true,
            detail: match credentials {
                _ if anonymous => {
                    "reachable; requests are unsigned, and a refused read counts as a miss"
                        .to_string()
                }
                Some(source) => format!("reachable; credentials from {source} accepted"),
                None => "reachable; credentials accepted".to_string(),
            },
            fix: None,
        },
        Err(error) => RemoteAccess {
            pass: false,
            // The chain stopped before the probe was sent, so the transport's
            // part of the error adds nothing.
            detail: match error.downcast_ref::<crate::remote_backend::CredentialFailure>() {
                Some(failure) => failure.to_string(),
                None => format!("{error:#}"),
            },
            fix: Some(
                crate::remote_backend::explain_remote_failure(&error, region).unwrap_or_else(
                    || {
                        if anonymous {
                            "check the endpoint, bucket and region".to_string()
                        } else {
                            "check the endpoint, bucket, region and credentials".to_string()
                        }
                    },
                ),
            ),
        },
    }
}

fn doctor_has_issues(issues: usize) -> bool {
    issues > 0
}

/// Replace an sccache `build.rustc-wrapper` in the Cargo config at `path`
/// with kache, as `kache init` writes it, after backing the file up. Nothing
/// else in the file changes. Returns the wrapper it replaced.
fn migrate_cargo_wrapper(path: &std::path::Path) -> Result<Option<String>> {
    if !path.exists() {
        return Ok(None);
    }
    let plan = plan_cargo_wrapper_edit(path)?;
    let CargoWrapperPlan::Replace(old) = &plan else {
        return Ok(None);
    };
    if !is_sccache_program(old) {
        return Ok(None);
    }
    let existing = std::fs::read_to_string(path)?;
    let updated = apply_cargo_wrapper_edit(&existing, &plan);
    ensure_cargo_wrapper_is_kache(&updated, path)?;
    back_up_cargo_config(path, &existing)?;
    std::fs::write(path, updated).with_context(|| format!("writing {}", path.display()))?;
    Ok(Some(old.clone()))
}

/// Migrate from sccache to kache (called by `doctor --fix`).
fn migrate(purge_sccache: bool) -> Result<()> {
    let home = dirs::home_dir().unwrap_or_default();
    let mut actions: Vec<String> = Vec::new();

    // 1. Stop sccache daemon if running
    if let Ok(output) = std::process::Command::new("pgrep")
        .args(["-x", "sccache"])
        .output()
        && output.status.success()
    {
        println!("Stopping sccache daemon...");
        let _ = std::process::Command::new("sccache")
            .arg("--stop-server")
            .status();
        actions.push("Stopped sccache daemon".into());
    }

    // 2. Point an sccache `build.rustc-wrapper` in $CARGO_HOME at kache.
    let cargo_dir = cargo_home_dir();
    for name in ["config.toml", "config"] {
        let cargo_config = cargo_dir.join(name);
        match migrate_cargo_wrapper(&cargo_config) {
            Ok(Some(old)) => actions.push(format!(
                "Replaced rustc-wrapper {old} with kache in {}",
                cargo_config.display()
            )),
            Ok(None) => {}
            Err(error) => println!("  Could not update {}: {error:#}", cargo_config.display()),
        }
    }

    // 3. Show what to change in shell rc
    let mut rc_changes: Vec<(String, Vec<(usize, String)>)> = Vec::new();
    for rc in [".zshrc", ".bashrc", ".bash_profile", ".profile"] {
        let rc_path = home.join(rc);
        if let Ok(content) = std::fs::read_to_string(&rc_path) {
            let sccache_lines: Vec<_> = content
                .lines()
                .enumerate()
                .filter(|(_, l)| l.contains("sccache") && !l.trim_start().starts_with('#'))
                .map(|(n, l)| (n + 1, l.to_string()))
                .collect();
            if !sccache_lines.is_empty() {
                rc_changes.push((rc.to_string(), sccache_lines));
            }
        }
    }

    // 4. Purge sccache cache and binary if requested
    if purge_sccache {
        // Remove sccache local cache
        let sccache_cache_dirs = [
            home.join("Library/Caches/Mozilla.sccache"), // macOS
            home.join(".cache/sccache"),                 // Linux
        ];
        for cache_dir in &sccache_cache_dirs {
            if cache_dir.exists() {
                let size = dir_size(cache_dir);
                std::fs::remove_dir_all(cache_dir)?;
                actions.push(format!(
                    "Removed sccache cache {} ({})",
                    cache_dir.display(),
                    ByteSize(size)
                ));
            }
        }

        // Uninstall sccache binary if cargo-installed
        if let Ok(output) =
            std::process::Command::new(if cfg!(windows) { "where" } else { "which" })
                .arg("sccache")
                .output()
            && output.status.success()
        {
            let path = String::from_utf8_lossy(&output.stdout).trim().to_string();
            let sccache_path = std::path::PathBuf::from(&path);
            let cargo_bin = cargo_dir.join("bin");
            let resolved_sccache = sccache_path.canonicalize().unwrap_or(sccache_path);
            let resolved_cargo_bin = cargo_bin.canonicalize().unwrap_or(cargo_bin);

            if resolved_sccache.starts_with(resolved_cargo_bin) {
                println!("Uninstalling sccache via cargo...");
                let status = std::process::Command::new("cargo")
                    .args(["uninstall", "sccache"])
                    .status();
                if status.map(|s| s.success()).unwrap_or(false) {
                    actions.push("Uninstalled sccache (cargo uninstall)".into());
                }
            } else {
                actions.push(format!(
                    "sccache at {path} not cargo-installed — remove manually if desired"
                ));
            }
        }
    }

    print!(
        "{}",
        migration_summary(&actions, &rc_changes, purge_sccache)
    );
    Ok(())
}

/// What `doctor --fix` did and what is left for the user, as printed text.
fn migration_summary(
    actions: &[String],
    rc_changes: &[(String, Vec<(usize, String)>)],
    purge_sccache: bool,
) -> String {
    use std::fmt::Write;
    let mut out = String::from("\nMigration summary:\n");
    if actions.is_empty() && rc_changes.is_empty() {
        out.push_str("  No sccache configuration found. Nothing to migrate.\n");
        out.push_str("\n  If Cargo is not using kache yet, run `kache init`.\n");
        return out;
    }

    for action in actions {
        let _ = writeln!(out, "  ✓ {action}");
    }

    if !rc_changes.is_empty() {
        out.push_str("\n  Manual changes needed in shell rc files:\n");
        for (rc, lines) in rc_changes {
            let _ = writeln!(out, "\n  ~/{rc}:");
            for (line_num, line) in lines {
                let trimmed = line.trim();
                if trimmed.starts_with("export RUSTC_WRAPPER") {
                    // RUSTC_WRAPPER line → replace with kache
                    let _ = writeln!(out, "    line {line_num}:\n      - {line}");
                    out.push_str("      + export RUSTC_WRAPPER=kache\n");
                } else if trimmed.starts_with("export SCCACHE_") {
                    // SCCACHE_* env vars → remove (not relevant to kache)
                    let _ = writeln!(out, "    line {line_num}: (remove)\n      - {line}");
                } else {
                    // Other sccache references → flag for manual review
                    let _ = writeln!(out, "    line {line_num}: (review)\n      {line}");
                }
            }
        }
        out.push_str("\n  After editing, open a new terminal so the changes apply.\n");
    }

    if !purge_sccache {
        out.push_str(
            "\n  To also remove the sccache cache and binary, run `kache doctor --fix --purge-sccache`.\n",
        );
    }

    out.push_str("\n  Then verify with `kache doctor`.\n");
    out
}

/// Synchronize the local cache with its remote: pull missing artifacts, push new ones.
///
/// Works directly against the remote (no daemon required). Safe to run alongside the daemon —
/// downloads use atomic extraction, imports use INSERT OR REPLACE, and uploads are idempotent.
#[allow(clippy::too_many_arguments)]
pub fn sync(
    config: &Config,
    manifest_path: Option<&str>,
    pull_only: bool,
    push_only: bool,
    dry_run: bool,
    pull_all: bool,
    pull_workspace: bool,
    allow_partial: bool,
    prefer_manifest: bool,
) -> Result<()> {
    let remote = config.require_remote()?;

    // Another bulk sync must not replace extracted files before this one imports them.
    let sync_lock_path = config.cache_dir.join("sync.lock");
    let _sync_lock = StoreLock::acquire(&sync_lock_path).context("locking cache sync")?;
    let store = Store::open(config)?;
    let scope = if pull_only && pull_all {
        sync_scope::Scope {
            workspace: None,
            pull: None,
            lock: None,
        }
    } else {
        sync_scope::resolve(
            manifest_path,
            !pull_all && !pull_workspace && !push_only,
            config.build_script_image.as_deref(),
        )?
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;

    rt.block_on(sync_inner(
        config,
        &store,
        remote,
        scope.workspace.as_ref(),
        pull_only,
        push_only,
        dry_run,
        pull_all,
        scope.pull.as_ref(),
        pull_workspace,
        allow_partial,
        scope.lock.as_deref().filter(|_| prefer_manifest),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn sync_inner(
    config: &Config,
    store: &Store,
    remote: &crate::config::RemoteConfig,
    workspace_crates: Option<&std::collections::HashSet<String>>,
    pull_only: bool,
    push_only: bool,
    dry_run: bool,
    pull_all: bool,
    lock_crates: Option<&std::collections::HashSet<String>>,
    pull_workspace: bool,
    allow_partial: bool,
    lock_path: Option<&std::path::Path>,
) -> Result<()> {
    // Validate `--workspace` BEFORE connecting: `create_backend` resolves
    // credentials, which can launch a `credential_process` or block on an SSO
    // prompt. Failing after that for a reason knowable up front wastes the user's
    // time and can leave an interactive prompt hanging.
    if pull_workspace && workspace_crates.is_none_or(|crates| crates.is_empty()) {
        anyhow::bail!(
            "--workspace: no workspace members resolved (cargo metadata failed or this is not a \
             Cargo workspace); refusing to fall back to a full remote scan"
        );
    }

    let backend = crate::remote_backend::create_backend_for(
        remote,
        config.pull_request_prefix.as_deref(),
        config.s3_pool_idle_secs,
        config.remote_upload_timeout_secs,
    )
    .await
    .context("connecting to the remote — check its configuration and access")?;
    let v3 = Arc::new(
        crate::cache_remote::V3Remote::new(backend, remote.clone())
            .with_upload_memory(config.remote_upload_memory_bytes),
    );
    let manifest = match lock_path {
        Some(lock_path) => {
            pull_build_manifest(
                v3.as_ref(),
                lock_path,
                crate::identity::profile_from_env().as_deref(),
            )
            .await
        }
        None => None,
    };
    let remote_cache: Arc<dyn crate::cache_remote::CacheRemote> = v3;
    sync_with_client_planned(
        remote_cache.as_ref(),
        config,
        store,
        workspace_crates,
        pull_only,
        push_only,
        dry_run,
        pull_all,
        lock_crates,
        pull_workspace,
        allow_partial,
        manifest,
    )
    .await
}

/// Consult git history only after a miss for the current lockfile.
async fn pull_build_manifest(
    remote: &dyn crate::cache_remote::V3Prefetch,
    lock_path: &std::path::Path,
    profile: Option<&str>,
) -> Option<(String, crate::remote::BuildManifest)> {
    let identity =
        crate::identity::identity_key(lock_path, &crate::identity::host_target_triple(), profile?)?;
    if let Some(found) = first_build_manifest(remote, std::slice::from_ref(&identity)).await {
        return Some(found);
    }
    let previous = crate::identity::previous_identity_keys(lock_path, &identity).await;
    first_build_manifest(remote, &previous).await
}

/// The keys a manifest-driven pull fetches: the manifest's entries for crates
/// in `Cargo.lock`, as `cache key -> crate name`.
fn manifest_pull_keys(
    manifest: crate::remote::BuildManifest,
    lock_crates: Option<&std::collections::HashSet<String>>,
) -> std::collections::HashMap<String, String> {
    manifest
        .entries
        .into_iter()
        .filter(|entry| lock_crates.is_none_or(|crates| crates.contains(&entry.crate_name)))
        .map(|entry| (entry.cache_key, entry.crate_name))
        .collect()
}

fn usable_pull_manifest(key: &str, manifest: &crate::remote::BuildManifest) -> bool {
    manifest.version == 3
        && manifest.manifest_key == key
        && !manifest.entries.is_empty()
        && manifest.entries.iter().all(|entry| {
            crate::cache_key::is_valid_cache_key(&entry.cache_key)
                && crate::cache_key::is_valid_crate_name(&entry.crate_name)
        })
}

/// The first of `keys` with a build manifest on the remote. A failed read
/// counts as absent: the caller then lists the remote as before.
async fn first_build_manifest(
    remote_cache: &dyn crate::cache_remote::V3Prefetch,
    keys: &[String],
) -> Option<(String, crate::remote::BuildManifest)> {
    for key in keys {
        match remote_cache.get_build_manifest(key).await {
            Ok(Some(manifest)) if usable_pull_manifest(key, &manifest) => {
                return Some((key.clone(), manifest));
            }
            Ok(_) => {}
            Err(error) => tracing::debug!("sync: build manifest '{key}': {error:#}"),
        }
    }
    None
}

/// In-flight sync transfers. The daemon's `s3_concurrency` permit pool is a
/// separate limit and must not shrink this one.
const SYNC_TRANSFER_JOBS: usize = 32;

/// How many sync uploads or downloads may run at once.
///
/// A daemon pool below [`SYNC_TRANSFER_JOBS`] does not lower the result. A
/// larger pool is honored.
fn sync_transfer_jobs(daemon_pool: u32) -> usize {
    SYNC_TRANSFER_JOBS.max(daemon_pool as usize)
}

/// List the requested crate prefixes, overlapping up to `concurrency` listings.
async fn list_remote_crates(
    remote: &dyn crate::cache_remote::CacheRemote,
    crates: &std::collections::HashSet<String>,
    concurrency: u32,
) -> Result<std::collections::HashMap<String, String>> {
    use futures::{StreamExt, TryStreamExt};

    futures::stream::iter(crates.iter().map(|crate_name| async move {
        remote
            .list_keys_for_crates(&std::collections::HashSet::from([crate_name.clone()]))
            .await
    }))
    .buffer_unordered((concurrency as usize).max(1))
    .try_fold(std::collections::HashMap::new(), |mut keys, listed| async {
        keys.extend(listed);
        Ok(keys)
    })
    .await
}

/// Whether the remote can list one crate without reading every key. An OCI
/// registry walks its whole tag list for each prefix.
fn lists_by_prefix(backend: &crate::config::RemoteBackendConfig) -> bool {
    use crate::config::RemoteBackendConfig as Backend;
    match backend {
        Backend::S3(_) | Backend::Gcs(_) | Backend::Filesystem(_) => true,
        Backend::Oci(_) => false,
    }
}

/// The `candidates` of a push-only sync that the remote lacks. With no
/// candidates it sends no request.
///
/// A push `scoped` to a workspace lists only its candidates' crates, on a
/// remote that can. Any other push lists every key once.
async fn missing_from_remote(
    remote_cache: &dyn crate::cache_remote::CacheRemote,
    config: &Config,
    store: &Store,
    scoped: bool,
    mut candidates: Vec<(String, String)>,
) -> Result<Vec<(String, String)>> {
    if candidates.is_empty() {
        return Ok(candidates);
    }
    let by_prefix = config
        .remote
        .as_ref()
        .is_some_and(|remote| lists_by_prefix(&remote.backend));
    let keys = if scoped && by_prefix {
        let crates: std::collections::HashSet<String> =
            candidates.iter().map(|(_, name)| name.clone()).collect();
        eprint!(
            "Listing remote keys for {}...",
            term::counted(crates.len() as u64, "crate", "crates")
        );
        list_remote_crates(remote_cache, &crates, config.s3_concurrency)
            .await
            .context("listing remote keys for crates to push")?
    } else {
        eprint!("Listing remote keys...");
        remote_cache
            .list_keys()
            .await
            .context("listing remote keys")?
    };
    eprintln!(" {}", term::counted(keys.len() as u64, "key", "keys"));
    // The listing can take a while. An entry evicted meanwhile is not a failed upload.
    candidates.retain(|(key, _)| !keys.contains_key(key) && store.entry_dir(key).exists());
    Ok(candidates)
}

fn flush_standalone_sync(config: &Config, store: &Store) {
    if crate::transport::is_reachable(&config.socket_path()) {
        return;
    }
    let flushed = (|| -> Result<usize> {
        let Some(_lock) = store.try_durability_flush_lock()? else {
            return Ok(0);
        };
        store.flush_durability(usize::MAX)
    })();
    if let Err(error) = flushed {
        tracing::debug!("durability flush after sync failed: {error:#}");
    }
}

/// [`sync_with_client_planned`] without build manifests.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn sync_with_client(
    remote_cache: &dyn crate::cache_remote::CacheRemote,
    config: &Config,
    store: &Store,
    workspace_crates: Option<&std::collections::HashSet<String>>,
    pull_only: bool,
    push_only: bool,
    dry_run: bool,
    pull_all: bool,
    lock_crates: Option<&std::collections::HashSet<String>>,
    pull_workspace: bool,
    allow_partial: bool,
) -> Result<()> {
    sync_with_client_planned(
        remote_cache,
        config,
        store,
        workspace_crates,
        pull_only,
        push_only,
        dry_run,
        pull_all,
        lock_crates,
        pull_workspace,
        allow_partial,
        None,
    )
    .await
}

/// The remote-driven body of `sync`, with the backend injected so tests can
/// drive it against a mock. Lists remote keys, diffs against the local store,
/// then (unless `dry_run`) pulls missing artifacts and pushes local-only ones.
///
/// A pull-only sync scoped to `Cargo.lock` follows `manifest`, the build
/// manifest found for it, instead of listing each crate. A push-only sync
/// reads the local store first and lists through [`missing_from_remote`].
#[allow(clippy::too_many_arguments)]
async fn sync_with_client_planned(
    remote_cache: &dyn crate::cache_remote::CacheRemote,
    config: &Config,
    store: &Store,
    workspace_crates: Option<&std::collections::HashSet<String>>,
    pull_only: bool,
    push_only: bool,
    dry_run: bool,
    pull_all: bool,
    lock_crates: Option<&std::collections::HashSet<String>>,
    pull_workspace: bool,
    allow_partial: bool,
    manifest: Option<(String, crate::remote::BuildManifest)>,
) -> Result<()> {
    // For pull: scope the remote key listing to crate prefixes when possible (one
    // LIST per crate). `--workspace` narrows that to workspace members only;
    // otherwise it's the Cargo.lock dep set; `--all` (or no filter) lists the
    // whole bucket.
    let image_namespace = config
        .build_script_image
        .as_deref()
        .map(crate::build_script::image::namespace);
    let allowed = |name: &str| {
        name != crate::build_script::CRATE_NAME
            && (!crate::build_script::image::reserved(name)
                || image_namespace
                    .as_deref()
                    .is_some_and(|prefix| name.starts_with(prefix)))
    };
    let manifest = manifest.filter(|(_, manifest)| {
        pull_only
            && !pull_all
            && !pull_workspace
            && manifest
                .entries
                .iter()
                .any(|entry| lock_crates.is_some_and(|names| names.contains(&entry.crate_name)))
    });
    let s3_keys = if let Some((manifest_key, manifest)) = manifest {
        // A manifest lists one build's keys for this lockfile, target and
        // profile. Listing each crate instead finds every key any build
        // stored under it, for every target and commit.
        let mut keys = manifest_pull_keys(manifest, lock_crates);
        eprintln!(
            "Following build manifest {manifest_key}: {}",
            term::counted(keys.len() as u64, "key", "keys")
        );
        // Build-script runs are not in manifests. Image-scoped runs are found
        // by listing their own names only.
        let image_crates: std::collections::HashSet<String> = match &image_namespace {
            Some(prefix) => lock_crates
                .into_iter()
                .flatten()
                .filter(|name| name.starts_with(prefix.as_str()))
                .cloned()
                .collect(),
            None => std::collections::HashSet::new(),
        };
        if !image_crates.is_empty() {
            eprint!(
                "Listing remote build-script runs for {}...",
                term::counted(image_crates.len() as u64, "package", "packages")
            );
            let listed = list_remote_crates(remote_cache, &image_crates, config.s3_concurrency)
                .await
                .context("listing remote build-script runs")?;
            eprintln!(" {}", term::counted(listed.len() as u64, "key", "keys"));
            keys.extend(listed);
        }
        keys
    } else if !push_only {
        if pull_workspace {
            // `--workspace` must resolve to a non-empty workspace set. If cargo
            // metadata failed or this isn't a Cargo workspace, refuse to fall
            // back to a full-remote scan — that's the exact opposite of what the
            // flag asks for (and `lock_crates` is None here, so the dep path
            // can't catch it either).
            let crates = workspace_crates.filter(|c| !c.is_empty()).ok_or_else(|| {
                anyhow::anyhow!(
                    "--workspace: no workspace members resolved (cargo metadata failed or this is not a \
             Cargo workspace); refusing to fall back to a full remote scan"
                )
            })?;
            eprint!(
                "Listing remote keys for {}...",
                term::counted(crates.len() as u64, "workspace crate", "workspace crates")
            );
            let keys = list_remote_crates(remote_cache, crates, config.s3_concurrency)
                .await
                .context("listing remote keys for workspace crates")?;
            eprintln!(" {}", term::counted(keys.len() as u64, "key", "keys"));
            keys
        } else if !pull_all
            && let Some(crates) = lock_crates
            && !crates.is_empty()
        {
            eprint!(
                "Listing remote keys for {}...",
                term::counted(crates.len() as u64, "crate", "crates")
            );
            let keys = list_remote_crates(remote_cache, crates, config.s3_concurrency)
                .await
                .context("listing remote keys for dependency crates")?;
            eprintln!(" {}", term::counted(keys.len() as u64, "key", "keys"));
            keys
        } else {
            eprint!("Listing remote keys...");
            let keys = remote_cache
                .list_keys()
                .await
                .context("listing remote keys")?;
            eprintln!(" {}", term::counted(keys.len() as u64, "key", "keys"));
            keys
        }
    } else {
        // A push-only sync lists below, once it knows what it could upload.
        std::collections::HashMap::new()
    };

    let local_entries = store.list_entries("name")?;

    // to_pull: remote keys not committed locally — (cache_key, crate_name).
    let to_pull: Vec<(String, String)> = if !push_only {
        s3_keys
            .iter()
            .filter(|(key, name)| allowed(name) && !store.contains(key))
            .map(|(k, cn)| (k.clone(), cn.clone()))
            .collect()
    } else {
        Vec::new()
    };

    // to_push: local entries on disk but not in the remote, filtered by workspace.
    // Includes (cache_key, crate_name) for crate-prefixed uploads.
    let to_push: Vec<(String, String)> = if !pull_only && !config.remote_readonly {
        local_entries
            .iter()
            // Host probes and outputs that name this checkout stay local.
            .filter(|e| allowed(&e.crate_name) && !kache_format::is_checkout_key(&e.cache_key))
            .filter(|e| {
                if let Some(ws) = workspace_crates {
                    ws.contains(&e.crate_name)
                        || (crate::build_script::image::reserved(&e.crate_name)
                            && !pull_workspace
                            && lock_crates.is_some_and(|packages| packages.contains(&e.crate_name)))
                } else {
                    true
                }
            })
            .filter(|e| {
                let entry_dir = store.entry_dir(&e.cache_key);
                entry_dir.exists() && !s3_keys.contains_key(&e.cache_key)
            })
            .map(|e| (e.cache_key.clone(), e.crate_name.clone()))
            .collect()
    } else {
        Vec::new()
    };
    let to_push = if push_only {
        let scoped = workspace_crates.is_some();
        missing_from_remote(remote_cache, config, store, scoped, to_push).await?
    } else {
        to_push
    };

    if to_pull.is_empty() && to_push.is_empty() {
        if !dry_run {
            flush_standalone_sync(config, store);
        }
        println!("Nothing to sync.");
        return Ok(());
    }

    println!(
        "Plan: pull {} artifact{}, push {} artifact{}",
        to_pull.len(),
        if to_pull.len() == 1 { "" } else { "s" },
        to_push.len(),
        if to_push.len() == 1 { "" } else { "s" },
    );

    if dry_run {
        for line in sync_plan_lines(&to_pull, &to_push) {
            println!("{line}");
        }
        return Ok(());
    }

    let max_concurrent = sync_transfer_jobs(config.s3_concurrency);
    let mut total_failed = 0;

    // ── Pull phase ──────────────────────────────────────────────
    if !to_pull.is_empty() {
        let total = to_pull.len();
        let ok = std::sync::atomic::AtomicUsize::new(0);
        let fail = std::sync::atomic::AtomicUsize::new(0);
        let mut in_flight = futures::stream::FuturesUnordered::new();

        for (key, crate_name) in to_pull {
            // Bounded concurrency: wait for a slot
            while in_flight.len() >= max_concurrent {
                use futures::StreamExt;
                let finished = in_flight.next().await;
                debug_assert!(finished.is_some(), "sync transfer wait made no progress");
                eprint!(
                    "\r  Downloading: {}/{}",
                    ok.load(std::sync::atomic::Ordering::Relaxed)
                        + fail.load(std::sync::atomic::Ordering::Relaxed),
                    total,
                );
            }

            let cfg = config.clone();
            let ok_ref = &ok;
            let fail_ref = &fail;

            // We do NOT tokio::spawn — FuturesUnordered polls futures cooperatively
            // on the current thread. This avoids Send requirements for Store.
            in_flight.push(async move {
                // Extraction alone does not commit an entry for local consumers.
                if store.contains(&key) {
                    ok_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return;
                }

                let entry_dir = cfg.store_dir().join(&key);
                let blobs_dir = cfg.store_dir().join("blobs");
                let result = remote_cache
                    .download_entry(&key, &crate_name, &entry_dir, &blobs_dir, None)
                    .await;
                match result {
                    Ok(_bytes) => {
                        // Import into index — opens a fresh Store (cheap with WAL).
                        // INSERT OR REPLACE is idempotent if daemon also imported.
                        let mut imported = false;
                        match Store::open(&cfg) {
                            Ok(s) => match if crate::build_script::image::reserved(&crate_name) {
                                cfg.build_script_image
                                    .as_deref()
                                    .context("missing build-script image")
                                    .and_then(|image| {
                                        crate::build_script::image::import(&s, &key, image)
                                    })
                            } else {
                                s.import_restored_entry(&key)
                            } {
                                Ok(_) => {
                                    imported = true;
                                }
                                Err(e) => {
                                    eprintln!("\n  error: import {}: {e}", term::short_key(&key));
                                }
                            },
                            Err(e) => {
                                eprintln!(
                                    "\n  error: open store for import {}: {e}",
                                    term::short_key(&key)
                                );
                            }
                        }
                        if imported {
                            ok_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        } else {
                            fail_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                    Err(e) => {
                        eprintln!("\n  error: pull {}: {e}", term::short_key(&key));
                        fail_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
        }

        // Drain remaining
        use futures::StreamExt;
        while in_flight.next().await.is_some() {
            eprint!(
                "\r  Downloading: {}/{}",
                ok.load(std::sync::atomic::Ordering::Relaxed)
                    + fail.load(std::sync::atomic::Ordering::Relaxed),
                total,
            );
        }
        let ok_count = ok.load(std::sync::atomic::Ordering::Relaxed);
        let fail_count = fail.load(std::sync::atomic::Ordering::Relaxed);
        total_failed += fail_count;
        eprintln!(
            "\r  Downloaded:  {ok_count}/{total}{}",
            if fail_count > 0 {
                format!(" ({fail_count} failed)")
            } else {
                String::new()
            },
        );
    }
    // Retry earlier pending work even when this sync did not pull anything.
    flush_standalone_sync(config, store);

    // ── Push phase ──────────────────────────────────────────────
    if !to_push.is_empty() {
        let total = to_push.len();
        let ok = std::sync::atomic::AtomicUsize::new(0);
        let fail = std::sync::atomic::AtomicUsize::new(0);
        let mut in_flight = futures::stream::FuturesUnordered::new();

        for (key, crate_name) in to_push {
            while in_flight.len() >= max_concurrent {
                use futures::StreamExt;
                let finished = in_flight.next().await;
                debug_assert!(finished.is_some(), "sync transfer wait made no progress");
                eprint!(
                    "\r  Uploading: {}/{}",
                    ok.load(std::sync::atomic::Ordering::Relaxed)
                        + fail.load(std::sync::atomic::Ordering::Relaxed),
                    total,
                );
            }

            let cfg = config.clone();
            let ok_ref = &ok;
            let fail_ref = &fail;

            in_flight.push(async move {
                let entry_dir = cfg.store_dir().join(&key);
                if !entry_dir.exists() {
                    // Entry disappeared (GC or purge) — record failure
                    eprintln!(
                        "\n  error: push {}: local entry disappeared before upload",
                        term::short_key(&key)
                    );
                    fail_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return;
                }

                let blobs_dir = cfg.store_dir().join("blobs");
                match remote_cache
                    .upload_entry(
                        &key,
                        &crate_name,
                        &entry_dir,
                        &blobs_dir,
                        cfg.compression_level,
                        None,
                    )
                    .await
                {
                    Ok(_bytes) => {
                        ok_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    Err(e) => {
                        eprintln!("\n  error: push {}: {e}", term::short_key(&key));
                        fail_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
        }

        use futures::StreamExt;
        while in_flight.next().await.is_some() {
            eprint!(
                "\r  Uploading: {}/{}",
                ok.load(std::sync::atomic::Ordering::Relaxed)
                    + fail.load(std::sync::atomic::Ordering::Relaxed),
                total,
            );
        }
        let ok_count = ok.load(std::sync::atomic::Ordering::Relaxed);
        let fail_count = fail.load(std::sync::atomic::Ordering::Relaxed);
        total_failed += fail_count;
        eprintln!(
            "\r  Uploaded:  {ok_count}/{total}{}",
            if fail_count > 0 {
                format!(" ({fail_count} failed)")
            } else {
                String::new()
            },
        );
    }

    if total_failed > 0 && !allow_partial {
        anyhow::bail!("{total_failed} transfer(s) or import(s) failed during sync");
    }

    Ok(())
}

/// Save a build manifest recording which cache keys were used with their cost data.
///
/// Reads events.jsonl to collect cache keys, compile times, and artifact sizes,
/// then uploads to `{prefix}/_manifests/{manifest_key}.json`.
///
/// When `namespace` is provided and Cargo.lock exists, also computes and uploads
/// content-addressed shards to `{prefix}/_manifests/v3/{namespace}/shards/{hash}.json`.
pub fn save_manifest(
    config: &Config,
    manifest_key: Option<&str>,
    namespace: Option<&str>,
) -> Result<()> {
    let published = save_manifest_impl(config, manifest_key, namespace, None, true, true)?;
    if let Some(warning) = readonly_daemon_warning(config, published, || {
        crate::daemon::daemon_remote_readonly(config)
    }) {
        eprintln!("{warning}");
    }
    Ok(())
}

/// The end-of-job warning for a writable job that published a manifest while
/// its daemon is read-only: the daemon skipped the job's uploads, so the
/// manifest can list artifacts the remote lacks. Only then is the daemon asked.
fn readonly_daemon_warning(
    config: &Config,
    published: bool,
    daemon_readonly: impl FnOnce() -> Option<bool>,
) -> Option<&'static str> {
    (published
        && config.remote.is_some()
        && !config.remote_readonly
        && daemon_readonly() == Some(true))
    .then_some(
        "warning: the kache daemon is read-only and skips this job's uploads, so the remote \
             may lack artifacts this manifest lists. Run `kache daemon restart` from this \
             environment; an installed service takes the setting from its own environment and \
             config.",
    )
}

pub(crate) fn save_manifest_auto_for_session(
    config: &Config,
    manifest_key: &str,
    session_id: &str,
) -> Result<()> {
    // The daemon does not own the calling workspace's Cargo.lock or namespace.
    // Publish the exact session manifest only; explicit save-manifest calls own
    // shard publication because they run from the workspace.
    save_manifest_impl(
        config,
        Some(manifest_key),
        None,
        Some(session_id),
        false,
        false,
    )
    .map(|_| ())
}

/// Shards are content-addressed under the first published key only. Later
/// keys (legacy host triple, extra aliases) get the JSON manifest without
/// duplicating shard objects.
fn shard_namespace_for_publish_key(index: usize, namespace: Option<&str>) -> Option<&str> {
    if index == 0 { namespace } else { None }
}

/// `true` when a manifest was published.
fn save_manifest_impl(
    config: &Config,
    manifest_key: Option<&str>,
    namespace: Option<&str>,
    session_id: Option<&str>,
    announce: bool,
    allow_env_namespace: bool,
) -> Result<bool> {
    if config.remote_readonly {
        tracing::debug!("skipping manifest save (read-only mode)");
        return Ok(false);
    }

    let remote = config
        .remote
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("no remote configured"))?;

    let events = crate::events::read_events(&config.event_log_path())?;
    let entries = manifest_entries_from_events(&events, session_id);

    if entries.is_empty() {
        if announce {
            eprintln!("No build events found, skipping manifest save");
        }
        return Ok(false);
    }

    let keys = match manifest_key {
        Some(key) => vec![key.to_string()],
        None => {
            crate::identity::manifest_publish_keys(std::path::Path::new("Cargo.lock"), None, None)
        }
    };
    let env_namespace = allow_env_namespace
        .then(|| std::env::var("KACHE_NAMESPACE").ok())
        .flatten()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let effective_namespace = namespace
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(String::from)
        .or(env_namespace);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;

    // The daemon's auto-publish runs in the daemon's environment, which may
    // belong to an earlier job, so only a publish from the job itself names
    // the commit.
    let commit = manifest_commit(session_id, |name| std::env::var(name).ok());

    let pool_idle_secs = config.s3_pool_idle_secs;
    let entry_count = entries.len();
    let published = keys.clone();
    rt.block_on(async {
        let backend = crate::remote_backend::create_backend_for(
            remote,
            config.pull_request_prefix.as_deref(),
            pool_idle_secs,
            config.remote_upload_timeout_secs,
        )
        .await?;
        let remote_cache = Arc::new(crate::cache_remote::V3Remote::new(backend, remote.clone()));
        for (index, key) in keys.iter().enumerate() {
            let shard_namespace =
                shard_namespace_for_publish_key(index, effective_namespace.as_deref());
            upload_manifest_and_shards(
                &remote_cache,
                key,
                shard_namespace,
                std::path::Path::new("Cargo.lock"),
                entries.clone(),
                commit.as_deref(),
            )
            .await?;
        }
        Ok::<(), anyhow::Error>(())
    })?;

    if announce {
        eprintln!(
            "Saved manifest: {} for '{}'",
            term::counted(entry_count as u64, "entry", "entries"),
            published.join("', '")
        );
    }
    Ok(true)
}

/// Collapse build events into deduplicated manifest entries.
///
/// Only cacheable outcomes (hits/dup/miss with a non-empty key) contribute, and
/// when a crate appears under one cache_key multiple times the entry with the
/// largest compile time wins (cargo may invoke rustc repeatedly with differing
/// flags). Pure — extracted so the dedup logic is unit-testable without S3.
/// The commit to record with a published manifest: GitHub Actions'
/// `GITHUB_SHA`, else GitLab's `CI_COMMIT_SHA`, blank values counting as
/// unset. `None` for the daemon's per-session publish (`session_id` set),
/// whose environment may belong to an earlier job.
fn manifest_commit(
    session_id: Option<&str>,
    lookup: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    if session_id.is_some() {
        return None;
    }
    ["GITHUB_SHA", "CI_COMMIT_SHA"]
        .into_iter()
        .filter_map(lookup)
        .map(|value| value.trim().to_string())
        .find(|value| !value.is_empty())
}

fn manifest_entries_from_events(
    events: &[crate::events::BuildEvent],
    session_id: Option<&str>,
) -> Vec<crate::remote::ManifestEntry> {
    let mut by_key = std::collections::HashMap::<String, crate::remote::ManifestEntry>::new();
    let mut order = Vec::new();
    for e in events {
        if session_id.is_some_and(|session_id| e.session_id != session_id) {
            continue;
        }
        // Omit keys that sync leaves in the local store.
        if e.cache_key.is_empty()
            || e.crate_name == crate::build_script::CRATE_NAME
            || kache_format::is_checkout_key(&e.cache_key)
        {
            continue;
        }
        match e.result {
            crate::events::EventResult::LocalHit
            | crate::events::EventResult::PrefetchHit
            | crate::events::EventResult::RemoteHit
            | crate::events::EventResult::Dup
            | crate::events::EventResult::Miss => {}
            _ => continue,
        }
        let entry = crate::remote::ManifestEntry {
            cache_key: e.cache_key.clone(),
            crate_name: e.crate_name.clone(),
            compile_time_ms: if e.compile_time_ms > 0 {
                e.compile_time_ms
            } else {
                e.elapsed_ms
            },
            artifact_size: e.size,
        };
        if let Some(existing) = by_key.get_mut(&e.cache_key) {
            if entry.compile_time_ms > existing.compile_time_ms {
                *existing = entry;
            }
        } else {
            order.push(e.cache_key.clone());
            by_key.insert(e.cache_key.clone(), entry);
        }
    }
    order
        .into_iter()
        .filter_map(|key| by_key.remove(&key))
        .collect()
}

/// Upload the monolithic build manifest and, when a namespace is given and a
/// `Cargo.lock` exists at `lock_path`, the content-addressed shard indexes.
///
/// Takes the remote cache by reference so tests can drive it against a mock
/// (the production caller injects a real one from `create_backend`).
async fn upload_manifest_and_shards(
    remote_cache: &Arc<crate::cache_remote::V3Remote>,
    key: &str,
    namespace: Option<&str>,
    lock_path: &std::path::Path,
    entries: Vec<crate::remote::ManifestEntry>,
    commit: Option<&str>,
) -> Result<()> {
    let manifest = crate::remote::BuildManifest {
        version: 3,
        created: kache_protocol::time::rfc3339(jiff::Timestamp::now()),
        manifest_key: key.to_string(),
        entries: entries.clone(),
    };

    // Always upload the monolithic build manifest.
    remote_cache
        .put_build_manifest(key, &manifest, commit)
        .await?;

    // Upload sharded build-manifest indexes if a namespace is provided and Cargo.lock exists.
    if let Some(ns) = namespace {
        if lock_path.exists() {
            let shard_count = upload_shards(remote_cache, ns, lock_path, &entries, commit).await?;
            eprintln!("Uploaded {shard_count} shards for namespace '{ns}'");
        } else {
            eprintln!("No Cargo.lock found, skipping shard upload");
        }
    } else {
        eprintln!("No namespace provided, skipping shard upload");
    }

    Ok(())
}

/// Compute and upload content-addressed shards from Cargo.lock deps + build events.
///
/// Returns the number of shards uploaded.
async fn upload_shards(
    remote_cache: &Arc<crate::cache_remote::V3Remote>,
    namespace: &str,
    lock_path: &std::path::Path,
    entries: &[crate::remote::ManifestEntry],
    commit: Option<&str>,
) -> Result<usize> {
    let deps = crate::shards::parse_cargo_lock(lock_path)?;
    let shard_set = crate::shards::compute_shards(&deps);

    // crate_name -> its manifest entry (keep the first match per crate). The
    // whole entry, not just the cache key: shards now persist compile cost and
    // artifact size so the planner can rank by them (kunobi-ninja/kache#617).
    let mut crate_to_entry =
        std::collections::HashMap::<&str, &crate::remote::ManifestEntry>::new();
    for e in entries {
        crate_to_entry.entry(&e.crate_name).or_insert(e);
    }

    // Build Shard objects, skipping crates that have no build event
    let mut uploads = Vec::new();
    for (shard_hash, shard_deps) in &shard_set.shards {
        let shard_entries: Vec<crate::remote::ShardEntry> = shard_deps
            .iter()
            .filter_map(|(name, _version)| {
                crate_to_entry
                    .get(name.as_str())
                    .map(|&entry| crate::remote::ShardEntry {
                        cache_key: entry.cache_key.clone(),
                        crate_name: name.clone(),
                        compile_time_ms: Some(entry.compile_time_ms),
                        artifact_size: Some(entry.artifact_size),
                    })
            })
            .collect();

        if shard_entries.is_empty() {
            continue;
        }

        let shard = crate::remote::Shard {
            version: 3,
            entries: shard_entries,
        };
        uploads.push((shard_hash.clone(), shard));
    }

    // Upload shards in parallel (up to 16 concurrent)
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(16));
    let mut handles = Vec::new();
    for (hash, shard) in uploads {
        let remote_cache = Arc::clone(remote_cache);
        let namespace = namespace.to_string();
        let commit = commit.map(str::to_string);
        let permit = sem.clone().acquire_owned().await?;
        handles.push(tokio::spawn(async move {
            let result = remote_cache
                .put_shard(&namespace, &hash, &shard, commit.as_deref())
                .await;
            drop(permit);
            result
        }));
    }

    let mut uploaded = 0;
    for handle in handles {
        handle.await.context("shard upload task panicked")??;
        uploaded += 1;
    }

    Ok(uploaded)
}

/// Build a workspace crate name filter from Cargo.toml metadata.
/// Returns None if no manifest is found (= no filtering, include everything).
fn parse_cargo_lock_crate_names_from(
    lock_path: &std::path::Path,
) -> Option<std::collections::HashSet<String>> {
    if !lock_path.exists() {
        return None;
    }
    let content = std::fs::read_to_string(lock_path).ok()?;
    let lock: toml::Value = toml::from_str(&content).ok()?;
    let packages = lock.get("package")?.as_array()?;
    let names: std::collections::HashSet<String> = packages
        .iter()
        .filter_map(|p| p.get("name")?.as_str().map(|name| name.replace('-', "_")))
        .collect();
    Some(names)
}

fn dir_size(path: &std::path::Path) -> u64 {
    let mut size = 0;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                size += dir_size(&p);
            } else if let Ok(meta) = p.metadata() {
                size += meta.len();
            }
        }
    }
    size
}

/// Verify cache integrity: check all entries and blobs for consistency.
/// Outcome of a store integrity verification pass (kunobi-ninja/kache#176).
///
/// Separates **integrity** findings — a store that can serve broken or lost
/// data — from **reclaimable** ones (orphan blobs are wasted space, never
/// wrong bytes), because only the former should fail a CI run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VerifyOutcome {
    pub total_entries: usize,
    pub valid_entries: usize,
    /// Entries whose metadata or blobs did not check out.
    pub corrupted_entries: usize,
    /// Referenced blob files absent from the store.
    pub missing_blobs: usize,
    /// Blobs whose bytes no longer match their content address.
    pub checksum_failures: usize,
    /// On-disk blobs no entry references — space, not corruption.
    pub orphaned_blobs: usize,
    /// Corrupted entries `--repair` actually removed.
    pub corrupted_removed: usize,
    /// Derived blob-index rows that disagree with committed entry metadata.
    pub index_drift: usize,
}

impl VerifyOutcome {
    /// Integrity problems still present when the pass finished — what a CI
    /// run must fail on. Repair removes corrupted entries, so anything it
    /// could not remove still counts (kunobi-ninja/kache#176).
    pub fn unresolved_integrity_findings(&self) -> usize {
        self.corrupted_entries - self.corrupted_removed + self.index_drift
    }
}

fn reconciled_index_message(drift: crate::store::BlobIndexDrift) -> Option<String> {
    (drift.total() != 0).then(|| {
        format!(
            "Repairing: reconciled {} entry mappings and {} blob rows.",
            drift.entry_mappings, drift.blobs
        )
    })
}

fn should_print_repair_tip(
    corrupted_entries: usize,
    orphaned_blobs: usize,
    index_drift: usize,
    repair: bool,
) -> bool {
    let findings = corrupted_entries
        .saturating_add(orphaned_blobs)
        .saturating_add(index_drift);
    !repair && findings != 0
}

/// Hash each unique blob **once**, streaming, across a bounded worker pool,
/// and return the hashes whose bytes no longer match their content address
/// (kunobi-ninja/kache#176).
///
/// The previous scrub read every blob with `fs::read` once per *referencing
/// entry*: a blob shared by N entries was fully buffered and hashed N times,
/// serially — the dedup that makes the store cheap made verification
/// quadratic in exactly the stores that need it most. Streaming keeps RSS
/// flat on multi-hundred-MB rlibs, and the work is embarrassingly parallel.
///
/// Unreadable blobs are reported as failures: a blob that cannot be read is
/// as unusable as one that hashes wrong.
fn scrub_blob_checksums(
    blobs: &[(String, std::path::PathBuf)],
) -> std::collections::HashSet<String> {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    if blobs.is_empty() {
        return std::collections::HashSet::new();
    }
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .min(8)
        .min(blobs.len());
    let cursor = AtomicUsize::new(0);
    let failures = Mutex::new(std::collections::HashSet::new());

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let idx = cursor.fetch_add(1, Ordering::Relaxed);
                    let Some((hash, path)) = blobs.get(idx) else {
                        return;
                    };
                    let computed = std::fs::File::open(path).and_then(|file| {
                        let mut hasher = blake3::Hasher::new();
                        hasher.update_reader(file)?;
                        Ok(hasher.finalize().to_hex().to_string())
                    });
                    match computed {
                        Ok(computed) if &computed == hash => {}
                        Ok(computed) => {
                            tracing::warn!(
                                "blob {} checksum mismatch (computed {})",
                                &hash[..16.min(hash.len())],
                                &computed[..16.min(computed.len())]
                            );
                            failures.lock().expect("scrub mutex").insert(hash.clone());
                        }
                        Err(e) => {
                            tracing::warn!("blob {} unreadable: {e}", &hash[..16.min(hash.len())]);
                            failures.lock().expect("scrub mutex").insert(hash.clone());
                        }
                    }
                }
            });
        }
    });

    failures.into_inner().expect("scrub mutex")
}

pub fn verify(config: &Config, checksums: bool, repair: bool) -> Result<VerifyOutcome> {
    let mut total = verify_store(config, checksums, repair)?;
    for shard in crate::store_view::shard_configs(config) {
        anyhow::ensure!(
            crate::volume_gc::shard_has_index(&shard.cache_dir),
            "cannot verify volume store {}: no index (not initialized or volume unavailable)",
            shard.cache_dir.display()
        );
        println!("\nVolume store: {}", shard.cache_dir.display());
        let outcome = verify_store(&shard, checksums, repair)?;
        total.total_entries += outcome.total_entries;
        total.valid_entries += outcome.valid_entries;
        total.corrupted_entries += outcome.corrupted_entries;
        total.missing_blobs += outcome.missing_blobs;
        total.checksum_failures += outcome.checksum_failures;
        total.orphaned_blobs += outcome.orphaned_blobs;
        total.corrupted_removed += outcome.corrupted_removed;
        total.index_drift += outcome.index_drift;
    }
    Ok(total)
}

fn verify_store(config: &Config, checksums: bool, repair: bool) -> Result<VerifyOutcome> {
    let store = Store::open(config)?;

    // Adopt entries the index doesn't know about before verifying it (#415).
    // `verify` walks the *index*, so an index that lost its rows (quarantined
    // after corruption, or deleted) looks empty and clean while a full store of
    // artifacts sits on disk unreferenced. Rebuilding first is what makes
    // `--repair` able to fix the corruption case rather than just describe it.
    if repair {
        match store.rebuild_index_from_store() {
            Ok(stats) if stats.entries_rebuilt > 0 => println!(
                "Adopted {} unreferenced cache {} from the store ({} blob references).",
                stats.entries_rebuilt,
                if stats.entries_rebuilt == 1 {
                    "entry"
                } else {
                    "entries"
                },
                stats.blobs_registered,
            ),
            Ok(_) => {}
            Err(e) => eprintln!("warning: could not rebuild index rows from the store: {e:#}"),
        }
    }

    let entries = store.list_entries("name")?;
    let store_dir = config.store_dir();
    let blobs_dir = store_dir.join("blobs");

    let mut total_entries: usize = 0;
    let mut valid_entries: usize = 0;
    let mut corrupted_entries: usize = 0;
    let mut missing_blobs: usize = 0;
    let mut corrupted_keys: Vec<String> = Vec::new();
    // Unique blobs to checksum, and which entries reference each — collected
    // during the walk so the scrub hashes every blob ONCE regardless of how
    // many entries share it (kunobi-ninja/kache#176).
    let mut blobs_to_scrub: std::collections::HashMap<String, std::path::PathBuf> =
        std::collections::HashMap::new();
    let mut entries_by_blob: std::collections::HashMap<String, Vec<usize>> =
        std::collections::HashMap::new();
    // Per-entry state, resolved after the scrub.
    let mut entry_keys: Vec<String> = Vec::new();
    let mut entry_ok_flags: Vec<bool> = Vec::new();

    // Track all blob hashes referenced by valid entries
    let mut referenced_blobs: std::collections::HashSet<String> = std::collections::HashSet::new();

    println!("Verifying {} cache entries...", entries.len());

    for (entry_index, entry) in entries.iter().enumerate() {
        total_entries += 1;
        entry_keys.push(entry.cache_key.clone());
        entry_ok_flags.push(true);

        let entry_dir = store.entry_dir(&entry.cache_key);
        let meta_path = entry_dir.join("meta.json");

        // Check metadata file exists and parses
        let meta = match std::fs::read_to_string(&meta_path) {
            Ok(content) => match serde_json::from_str::<crate::store::EntryMeta>(&content) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(
                        "entry {} has invalid meta.json: {e}",
                        &entry.cache_key[..16.min(entry.cache_key.len())]
                    );
                    corrupted_entries += 1;
                    corrupted_keys.push(entry.cache_key.clone());
                    continue;
                }
            },
            Err(e) => {
                tracing::warn!(
                    "entry {} missing meta.json: {e}",
                    &entry.cache_key[..16.min(entry.cache_key.len())]
                );
                corrupted_entries += 1;
                corrupted_keys.push(entry.cache_key.clone());
                continue;
            }
        };

        // Check all referenced blob files exist and optionally verify checksums
        let mut entry_ok = true;
        for cached_file in &meta.files {
            let blob_path = store.blob_path(&cached_file.hash);

            if !blob_path.is_file() {
                tracing::warn!(
                    "entry {} missing blob {} (file: {})",
                    &entry.cache_key[..16.min(entry.cache_key.len())],
                    &cached_file.hash[..16.min(cached_file.hash.len())],
                    cached_file.name
                );
                missing_blobs += 1;
                entry_ok = false;
                continue;
            }

            // Size check
            if let Ok(file_meta) = std::fs::metadata(&blob_path)
                && file_meta.len() != cached_file.size
            {
                tracing::warn!(
                    "entry {} blob {} size mismatch (expected {}, got {})",
                    &entry.cache_key[..16.min(entry.cache_key.len())],
                    &cached_file.hash[..16.min(cached_file.hash.len())],
                    cached_file.size,
                    file_meta.len()
                );
                entry_ok = false;
                continue;
            }

            // Checksums are deferred to one deduplicated, parallel,
            // streaming pass after the walk (kunobi-ninja/kache#176) — here
            // we only record which unique blobs to scrub and who references
            // them.
            if checksums {
                blobs_to_scrub
                    .entry(cached_file.hash.clone())
                    .or_insert_with(|| blob_path.clone());
                entries_by_blob
                    .entry(cached_file.hash.clone())
                    .or_default()
                    .push(entry_index);
            }

            referenced_blobs.insert(cached_file.hash.clone());
        }

        if !entry_ok {
            entry_ok_flags[entry_index] = false;
        }
    }

    // One deduplicated, streaming, bounded-parallel scrub of every unique
    // blob, then attribute each failure back to the entries referencing it
    // (kunobi-ninja/kache#176).
    // Scrub whatever the walk collected. Deliberately UNGUARDED: the walk
    // only collects when `--checksums` asked for it, so a second `if
    // checksums` here would be redundant — and two guards on one condition
    // make each individually unobservable, which is how a mutation gate
    // reports an "equivalent" mutant that is really a missing test.
    let work: Vec<(String, std::path::PathBuf)> = blobs_to_scrub.into_iter().collect();
    let blobs_scrubbed = work.len();
    let failed = scrub_blob_checksums(&work);
    let checksum_failures = failed.len();
    for hash in &failed {
        for idx in entries_by_blob.get(hash).into_iter().flatten() {
            entry_ok_flags[*idx] = false;
        }
    }

    for (idx, ok) in entry_ok_flags.iter().enumerate() {
        if *ok {
            valid_entries += 1;
        } else {
            corrupted_entries += 1;
            corrupted_keys.push(entry_keys[idx].clone());
        }
    }

    // Scan for orphaned blobs (on-disk blobs not referenced by any entry)
    let mut total_blobs_on_disk: usize = 0;
    let mut orphaned_blobs: usize = 0;

    if blobs_dir.exists()
        && let Ok(prefix_dirs) = std::fs::read_dir(&blobs_dir)
    {
        for prefix_entry in prefix_dirs.flatten() {
            if !prefix_entry.path().is_dir() {
                continue;
            }
            if let Ok(blob_files) = std::fs::read_dir(prefix_entry.path()) {
                for blob_entry in blob_files.flatten() {
                    let path = blob_entry.path();
                    if !path.is_file() {
                        continue;
                    }
                    total_blobs_on_disk += 1;
                    if let Some(name) = path.file_name().and_then(|n| n.to_str())
                        && !referenced_blobs.contains(name)
                    {
                        orphaned_blobs += 1;
                    }
                }
            }
        }
    }

    // Repair: remove corrupted entries. Count what actually went: an entry
    // repair could not remove is still an unresolved finding, and the exit
    // status must say so (kunobi-ninja/kache#176).
    let mut corrupted_removed: usize = 0;
    if repair && !corrupted_keys.is_empty() {
        println!(
            "Repairing: removing {} corrupted entries...",
            corrupted_keys.len()
        );
        for key in &corrupted_keys {
            match store.remove_entry(key) {
                Ok(()) => corrupted_removed += 1,
                Err(e) => tracing::warn!(
                    "failed to remove corrupted entry {}: {e}",
                    &key[..16.min(key.len())]
                ),
            }
        }
    }

    // `entries` plus each committed meta.json are authoritative; `blobs` and
    // `entry_blobs` are derived acceleration structures. Compare them under
    // the store write lock so a concurrent publisher/remover cannot create a
    // transient mismatch, and rebuild them atomically when requested (#819).
    let index_drift = if repair {
        // Dropping, not strict: corrupt metadata without an entry_blobs
        // mapping still makes `remove_entry` refuse removal (#276), and a
        // strict rebuild would then refuse the whole store because of it.
        match store.reconcile_blob_index_dropping_unverifiable() {
            Ok((drift, dropped)) => {
                // A corrupted entry `remove_entry` refused is gone now too.
                corrupted_removed += dropped
                    .iter()
                    .filter(|key| corrupted_keys.contains(key))
                    .count();
                if !dropped.is_empty() {
                    println!(
                        "Repairing: removed {} that failed verification.",
                        term::counted(dropped.len() as u64, "entry", "entries")
                    );
                }
                if let Some(message) = reconciled_index_message(drift) {
                    println!("{message}");
                }
                0
            }
            Err(e) => {
                tracing::warn!("blob index reconciliation failed: {e:#}");
                1
            }
        }
    } else if corrupted_entries == 0 {
        match store.blob_index_drift() {
            Ok(drift) => drift.total(),
            Err(e) => {
                tracing::warn!("blob index verification failed: {e:#}");
                1
            }
        }
    } else {
        // Corrupt metadata is already an unresolved integrity finding and
        // cannot safely serve as the source of truth for a graph comparison.
        0
    };

    // Repair: reclaim orphaned blob files (counted above). These are never
    // reclaimed by normal GC, so without this they leak invisibly to
    // size-based eviction. A small grace leaves any blob a concurrent build
    // is materializing untouched.
    if repair && orphaned_blobs > 0 {
        match store.sweep_orphan_blobs(std::time::Duration::from_secs(60)) {
            Ok(swept) => println!(
                "Repairing: reclaimed {} orphan blobs ({})",
                swept.removed,
                ByteSize(swept.bytes_reclaimed)
            ),
            Err(e) => tracing::warn!("orphan-blob sweep failed: {e}"),
        }
    }

    // Repair: reclaim put-phase staging snapshots abandoned by a crash
    // between staging and publish (review finding #3). Reported even when
    // empty so the repair narrative always accounts for every reclaim pass.
    //
    // The grace matches the daemon's GC sweep deliberately: a staging file
    // belonging to a put running in ANOTHER process is indistinguishable
    // from a crash leftover, and unlinking one fails that put at publish
    // time. An hour is long enough that only a dead process's snapshot is
    // ever old enough to reclaim.
    if repair {
        let swept_staging = store.sweep_stale_staging(STAGING_SWEEP_GRACE);
        println!(
            "Repairing: reclaimed {} stale staging files ({})",
            swept_staging.removed,
            ByteSize(swept_staging.bytes_reclaimed)
        );
        println!(
            "Repairing: removed {} items left in the eviction trash",
            store.sweep_evicted_trash()
        );
        let handoffs = crate::daemon_publish::sweep_orphaned_handoffs(config, STAGING_SWEEP_GRACE);
        println!(
            "Repairing: reclaimed {} abandoned cc handoffs ({})",
            handoffs.removed,
            ByteSize(handoffs.bytes_reclaimed)
        );
        let memos = store.file_hash_cache();
        match memos.prune_cc_preprocess_memos() {
            Ok((removed, inputs)) if removed + inputs > 0 => println!(
                "Repairing: removed {removed} stale C/C++ memos and {inputs} unreferenced inputs"
            ),
            Ok(_) => {}
            Err(error) => eprintln!("warning: could not prune C/C++ memos: {error}"),
        }
        match memos.prune_input_predictions() {
            Ok(removed) => println!("Repairing: removed {removed} unused input predictions"),
            Err(error) => eprintln!("warning: could not prune input predictions: {error}"),
        }
        match memos.prune_file_hashes() {
            Ok(removed) => println!("Repairing: removed {removed} old file hashes"),
            Err(error) => eprintln!("warning: could not prune file hashes: {error}"),
        }
        match memos.compact_sparse_index() {
            Ok(Some((before, after))) => println!(
                "Repairing: compacted index file from {} to {}",
                ByteSize(before),
                ByteSize(after)
            ),
            Ok(None) => {}
            Err(error) => eprintln!("warning: index compaction deferred: {error:#}"),
        }
    }

    // Compute store size
    let store_size = store.total_size().unwrap_or(0);

    println!();
    println!("Cache verification complete");
    println!(
        "  Entries: {} total, {} valid, {} corrupted",
        total_entries, valid_entries, corrupted_entries
    );
    println!(
        "  Blobs: {} total, {} orphaned, {} missing, {} scrubbed, {} checksum failures",
        total_blobs_on_disk, orphaned_blobs, missing_blobs, blobs_scrubbed, checksum_failures
    );
    println!("  Blob index drift: {index_drift}");
    println!("  Store size: {}", ByteSize(store_size));

    if should_print_repair_tip(corrupted_entries, orphaned_blobs, index_drift, repair) {
        println!();
        println!(
            "Run `kache doctor --repair` to remove corrupted entries, reconcile the blob index, and reclaim orphaned blobs."
        );
    }

    Ok(VerifyOutcome {
        total_entries,
        valid_entries,
        corrupted_entries,
        missing_blobs,
        checksum_failures,
        orphaned_blobs,
        corrupted_removed,
        index_drift,
    })
}

#[cfg(test)]
mod tests;

// ── Init ──────────────────────────────────────────────────────────────────
//
// Interactive setup that resolves the common doctor issues:
//   1. Writes `build.rustc-wrapper = "kache"` to $CARGO_HOME/config.toml
//      (fallback to ~/.cargo/config.toml)
//   1b. Adds HOST_CC / HOST_CXX / CC_KNOWN_WRAPPER_CUSTOM under `[env]`
//       when those keys are absent. Never sets CC or CXX.
//   1c. Unix: offers compiler-name shims in ~/.local/lib/kache/shims.
//       Saves shell PATH setup after confirmation; activation needs a new terminal.
//   1d. Unix: offers CARGO_TARGET_<HOST>_RUNNER="kache test-runner" in the
//       same startup files, so test binaries share the scheduler's slots.
//   2. Installs the daemon as a login service (launchd/systemd)
//   3. Starts the daemon
//
// Each step is skipped if already satisfied, so re-running is safe.

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CargoWrapperPlan {
    /// File doesn't exist — create it with a fresh `[build]` section.
    Create,
    /// File exists but has a different wrapper (e.g. sccache) — replace the value.
    Replace(String),
    /// File has a `[build]` section but no `rustc-wrapper` — insert the key.
    AddUnderBuild,
    /// File exists with no `[build]` section — append one.
    AppendSection,
    /// Already set to kache.
    AlreadySet,
}

pub(crate) fn plan_cargo_wrapper_edit(path: &std::path::Path) -> Result<CargoWrapperPlan> {
    if !path.exists() {
        return Ok(CargoWrapperPlan::Create);
    }
    let content =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let parsed: toml::Value =
        toml::from_str(&content).with_context(|| format!("parsing {}", path.display()))?;
    let current = parsed
        .get("build")
        .and_then(|b| b.get("rustc-wrapper"))
        .and_then(|v| v.as_str());
    match current {
        Some("kache") => Ok(CargoWrapperPlan::AlreadySet),
        Some(other) => Ok(CargoWrapperPlan::Replace(other.to_string())),
        None if parsed.get("build").is_some() => Ok(CargoWrapperPlan::AddUnderBuild),
        None => Ok(CargoWrapperPlan::AppendSection),
    }
}

pub(crate) fn apply_cargo_wrapper_edit(existing: &str, plan: &CargoWrapperPlan) -> String {
    match plan {
        CargoWrapperPlan::AlreadySet => existing.to_string(),
        CargoWrapperPlan::Create => "[build]\nrustc-wrapper = \"kache\"\n".into(),
        CargoWrapperPlan::Replace(old) => {
            // Try each quoting style; fall back to just single-line textual replace.
            let candidates = [
                format!("rustc-wrapper = \"{old}\""),
                format!("rustc-wrapper = '{old}'"),
                format!("rustc-wrapper=\"{old}\""),
            ];
            for cand in &candidates {
                if existing.contains(cand) {
                    return existing.replacen(cand, "rustc-wrapper = \"kache\"", 1);
                }
            }
            existing.to_string()
        }
        CargoWrapperPlan::AddUnderBuild => {
            let mut out = String::with_capacity(existing.len() + 32);
            let mut inserted = false;
            for line in existing.lines() {
                out.push_str(line);
                out.push('\n');
                if !inserted && line.trim() == "[build]" {
                    out.push_str("rustc-wrapper = \"kache\"\n");
                    inserted = true;
                }
            }
            if !inserted {
                if !out.ends_with('\n') {
                    out.push('\n');
                }
                out.push_str("\n[build]\nrustc-wrapper = \"kache\"\n");
            }
            out
        }
        CargoWrapperPlan::AppendSection => {
            let mut out = existing.to_string();
            if !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str("[build]\nrustc-wrapper = \"kache\"\n");
            out
        }
    }
}

/// Install the login service without failing init. A machine that cannot
/// register one (Task Scheduler without admin rights on Windows, a Linux host
/// whose systemd refuses the unit) still gets the daemon started by the next
/// init step (#1080).
fn install_login_service() -> bool {
    match crate::service::install() {
        Ok(()) => true,
        Err(error) => {
            println!("  • Login service: not installed ({error:#})");
            false
        }
    }
}

/// Set when a prompt found stdin closed, so `init` can tell "declined" apart
/// from "nobody was there to answer" (#1080).
static PROMPT_HAD_NO_INPUT: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

fn prompt_yes_no(question: &str, default_yes: bool, auto_yes: bool) -> Result<bool> {
    use std::io::{BufRead, Write};

    if auto_yes {
        return Ok(true);
    }
    let suffix = if default_yes { "[Y/n]" } else { "[y/N]" };
    print!("  {} {suffix} ", term::paint(question, term::Style::Value));
    std::io::stdout().flush().ok();

    let stdin = std::io::stdin();
    let mut line = String::new();
    if stdin.lock().read_line(&mut line)? == 0 {
        println!("no answer");
        PROMPT_HAD_NO_INPUT.store(true, std::sync::atomic::Ordering::Relaxed);
        return Ok(false);
    }
    let trimmed = line.trim().to_ascii_lowercase();
    if !stdin.is_terminal() {
        println!();
    }
    if trimmed.is_empty() {
        return Ok(default_yes);
    }
    Ok(matches!(trimmed.as_str(), "y" | "yes"))
}

/// `$CARGO_HOME`, falling back to `~/.cargo` (cargo's documented default).
pub(crate) fn cargo_home_dir() -> std::path::PathBuf {
    if let Some(cargo_home) = std::env::var_os("CARGO_HOME").filter(|value| !value.is_empty()) {
        let cargo_home = std::path::PathBuf::from(cargo_home);
        if cargo_home.is_absolute() {
            cargo_home
        } else {
            std::env::current_dir().unwrap_or_default().join(cargo_home)
        }
    } else {
        dirs::home_dir().unwrap_or_default().join(".cargo")
    }
}

fn cargo_config_target_path() -> std::path::PathBuf {
    let cargo_dir = cargo_home_dir();
    let with_ext = cargo_dir.join("config.toml");
    let legacy = cargo_dir.join("config");
    // Prefer the file that already exists; fall back to the canonical name.
    if legacy.exists() && !with_ext.exists() {
        legacy
    } else {
        with_ext
    }
}

/// `build.rustdoc` assignment, not `rustdoc-extra` and not a comment.
#[cfg(any(test, unix))]
pub(crate) fn is_rustdoc_assignment(line: &str) -> bool {
    let Some(rest) = line.trim().strip_prefix("rustdoc") else {
        return false;
    };
    rest.trim_start().starts_with('=')
}

#[cfg(any(test, unix))]
fn closes_toml_table(trimmed: &str) -> bool {
    trimmed.starts_with('[') && toml::from_str::<toml::Table>(trimmed).is_ok()
}

#[cfg(any(test, unix))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RustdocEdit {
    Skip,
    Already,
    Leave,
    Write,
}

#[cfg(any(test, unix))]
pub(crate) fn rustdoc_edit_decision(
    wrapper: Option<&str>,
    current: Option<&str>,
    shim: &str,
) -> RustdocEdit {
    if wrapper != Some("kache") {
        return RustdocEdit::Skip;
    }
    match current {
        None => RustdocEdit::Write,
        Some(value) if value == shim => RustdocEdit::Already,
        Some(_) => RustdocEdit::Leave,
    }
}

/// Insert or replace `build.rustdoc`. A line that already names `shim_path`
/// is returned unchanged. `rustdoc-extra` and comments are left in place.
#[cfg(any(test, unix))]
pub(crate) fn apply_rustdoc_edit(existing: &str, shim_path: &str) -> String {
    let assignment = format!("rustdoc = \"{shim_path}\"");
    if existing.trim().is_empty() {
        return format!("[build]\n{assignment}\n");
    }
    let lines: Vec<&str> = existing.lines().collect();
    let mut build_header = None;
    let mut assignments = Vec::new();
    let mut in_build = false;
    for (index, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        if trimmed.starts_with("[build]") {
            in_build = true;
            if build_header.is_none() {
                build_header = Some(index);
            }
        } else if closes_toml_table(trimmed) {
            in_build = false;
        } else if in_build && is_rustdoc_assignment(trimmed) {
            assignments.push(index);
        }
    }
    if assignments.len() == 1 && lines[assignments[0]].trim() == assignment {
        return existing.to_string();
    }
    let mut out = String::new();
    if let Some(header) = build_header {
        let mut placed = false;
        for (index, line) in lines.iter().enumerate() {
            if assignments.contains(&index) {
                if !placed {
                    out.push_str(&assignment);
                    out.push('\n');
                    placed = true;
                }
                continue;
            }
            out.push_str(line);
            out.push('\n');
            if index == header && assignments.is_empty() && !placed {
                out.push_str(&assignment);
                out.push('\n');
                placed = true;
            }
        }
        assert!(
            placed,
            "a [build] section must gain exactly one rustdoc assignment"
        );
        return out;
    }
    for line in &lines {
        out.push_str(line);
        out.push('\n');
    }
    if !lines.is_empty() {
        out.push('\n');
    }
    out.push_str("[build]\n");
    out.push_str(&assignment);
    out.push('\n');
    out
}

/// Check that the text edit changed only the intended Cargo setting.
#[cfg(any(test, unix))]
fn checked_rustdoc_edit(existing: &str, shim_path: &str) -> Result<String> {
    let updated = apply_rustdoc_edit(existing, shim_path);
    let mut expected: toml::Value = toml::from_str(existing)?;
    let build = expected
        .get_mut("build")
        .and_then(toml::Value::as_table_mut)
        .context("Cargo config has no build table")?;
    build.insert(
        "rustdoc".to_string(),
        toml::Value::String(shim_path.to_string()),
    );
    let actual: toml::Value = toml::from_str(&updated)?;
    anyhow::ensure!(
        actual == expected,
        "could not safely set build.rustdoc; edit Cargo config manually"
    );
    Ok(updated)
}

/// Absolute path whose filename is `rustdoc`.
#[cfg(any(test, unix))]
pub(crate) fn rustdoc_shim_path_shape(value: &str) -> bool {
    let path = std::path::Path::new(value);
    path.is_absolute() && path.file_name().and_then(|name| name.to_str()) == Some("rustdoc")
}

/// A rustdoc shim: the path is an absolute `rustdoc` file, and it is a kache
/// shim. The directory marker counts, and so does a link that resolves to this
/// kache or to a binary named `kache`. The real toolchain `rustdoc` is neither.
#[cfg(any(test, unix))]
pub(crate) fn rustdoc_shim_path_ok(value: &str) -> bool {
    if !rustdoc_shim_path_shape(value) {
        return false;
    }
    let path = std::path::Path::new(value);
    if !path.is_file() {
        return false;
    }
    if path.parent().is_some_and(kache_shims::farm::has_marker) {
        return true;
    }
    let self_real = crate::platform::frontend_executable()
        .ok()
        .and_then(|exe| std::fs::canonicalize(exe).ok());
    kache_shims::farm::resolves_to_kache(path, self_real.as_deref(), &|candidate| {
        std::fs::canonicalize(candidate).ok()
    })
}

pub(crate) fn rustdoc_doctor_fix(pass: bool) -> Option<String> {
    (!pass).then(|| "point build.rustdoc at the rustdoc shim from kache init".to_string())
}

pub(crate) fn rustdoc_doctor_fields(
    unix_shims: bool,
    configured: Option<&str>,
    path_ok: bool,
) -> (bool, &'static str) {
    if !unix_shims {
        return (true, "not cached on Windows");
    }
    if configured.is_none() {
        return (true, "not set");
    }
    if path_ok {
        (true, "shim")
    } else {
        (false, "not a rustdoc shim")
    }
}

/// Refuse an edit that did not leave `build.rustc-wrapper = "kache"`: the
/// formatting-preserving editor cannot replace every way of writing the old
/// value.
fn ensure_cargo_wrapper_is_kache(updated: &str, cargo_path: &std::path::Path) -> Result<()> {
    let parsed: toml::Value = toml::from_str(updated)?;
    anyhow::ensure!(
        parsed
            .get("build")
            .and_then(|v| v.get("rustc-wrapper"))
            .and_then(toml::Value::as_str)
            == Some("kache"),
        "could not update Cargo's existing wrapper; edit {} manually",
        cargo_path.display()
    );
    Ok(())
}

/// Keep a copy of the Cargo config beside it before init edits it.
fn back_up_cargo_config(cargo_path: &std::path::Path, existing: &str) -> Result<()> {
    use std::io::Write;
    let mut backup = tempfile::Builder::new()
        .prefix(".kache-cargo-backup-")
        .tempfile_in(cargo_path.parent().context("Cargo config has no parent")?)?;
    backup.write_all(existing.as_bytes())?;
    backup.as_file().sync_all()?;
    let (_, backup) = backup.keep()?;
    println!(
        "    Backup: {}",
        crate::wrapper_config::display_path(&backup)
    );
    Ok(())
}

/// What `build.rustdoc` needs, read from the Cargo config now. In a
/// preview, `shim_coming` and `wrapper_coming` stand for the shim and the
/// `rustc-wrapper` edit this run would make first. `None` when there is no
/// shim to point at.
#[cfg(unix)]
fn plan_cargo_rustdoc(
    shim_coming: bool,
    wrapper_coming: bool,
) -> Option<(RustdocEdit, std::path::PathBuf)> {
    let shim = crate::compiler::shim::default_shim_dir()?.join("rustdoc");
    if !shim_coming && !shim.is_file() {
        return None;
    }
    let shim_path = shim.to_str()?;
    let existing = std::fs::read_to_string(cargo_config_target_path()).unwrap_or_default();
    let parsed: Option<toml::Value> = toml::from_str(&existing).ok();
    let build = parsed.as_ref().and_then(|value| value.get("build"));
    let setting = |key: &str| build.and_then(|build| build.get(key))?.as_str();
    let wrapper = if wrapper_coming {
        Some("kache")
    } else {
        setting("rustc-wrapper")
    };
    let edit = rustdoc_edit_decision(wrapper, setting("rustdoc"), shim_path);
    Some((edit, shim))
}

/// Point `build.rustdoc` at the rustdoc shim with a backup,
/// like the `rustc-wrapper` edit. Only a config whose wrapper is already
/// `kache`, or is about to be in a preview, is edited. A config in
/// `created`, which this run made itself, gets no backup. Returns the
/// `rustdoc` step's action: what a preview would do, or what a run did.
#[cfg(unix)]
fn configure_cargo_rustdoc(
    check: bool,
    shim_coming: bool,
    wrapper_coming: bool,
    created: &mut Vec<std::path::PathBuf>,
) -> Result<Option<&'static str>> {
    let Some((edit, shim)) = plan_cargo_rustdoc(shim_coming, wrapper_coming) else {
        return Ok(None);
    };
    match edit {
        RustdocEdit::Write => {}
        RustdocEdit::Leave => {
            println!("  • cargo doc: build.rustdoc is already set");
            return Ok(rustdoc_action(edit));
        }
        RustdocEdit::Skip | RustdocEdit::Already => return Ok(rustdoc_action(edit)),
    }
    let cargo_path = cargo_config_target_path();
    let existing = std::fs::read_to_string(&cargo_path).unwrap_or_default();
    // A preview runs before the wrapper step writes `[build]`, so it can only
    // check the edit when that step has nothing to add.
    if check && wrapper_coming {
        println!("    Would set build.rustdoc to {}", shim.display());
        return Ok(rustdoc_action(edit));
    }
    let updated = match checked_rustdoc_edit(&existing, &shim.to_string_lossy()) {
        Ok(updated) => updated,
        Err(error) => {
            println!(
                "  • cargo doc: could not safely set build.rustdoc in {} ({error}); set it to {} manually",
                cargo_path.display(),
                shim.display()
            );
            return Ok(Some("manual"));
        }
    };
    if check {
        println!("    Would set build.rustdoc to {}", shim.display());
        return Ok(rustdoc_action(edit));
    }
    if backup_step(created, &cargo_path, true).is_some() {
        back_up_cargo_config(&cargo_path, &existing)?;
    }
    if let Err(error) = std::fs::write(&cargo_path, updated) {
        println!("  • cargo doc: could not set build.rustdoc ({error})");
        return Ok(Some("failed"));
    }
    println!("  ✓ cargo doc: build.rustdoc set");
    Ok(rustdoc_action(edit))
}

#[derive(Debug, Clone, serde::Serialize)]
struct SetupStep {
    component: &'static str,
    action: &'static str,
    paths: Vec<std::path::PathBuf>,
}

impl SetupStep {
    fn new(component: &'static str, action: &'static str, paths: Vec<std::path::PathBuf>) -> Self {
        Self {
            component,
            action,
            paths,
        }
    }
}

#[derive(serde::Serialize)]
struct SetupResult {
    preview: bool,
    steps: Vec<SetupStep>,
    cargo_configured: bool,
    shell_activation_required: bool,
    test_activation_required: bool,
    service_installed: bool,
    daemon_running: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compiler_execution: Option<kache_protocol::execution::ExecutionStatus>,
}

/// What `kache init` found before it changes anything, or what a run did,
/// for [`setup_steps`].
#[derive(Clone)]
struct SetupFacts {
    cargo_path: std::path::PathBuf,
    /// `keep`, `configure`, or `skip` when the replacement was declined.
    cargo: &'static str,
    cargo_exists: bool,
    /// The `shell` step, and the startup files it changes with whether each
    /// exists now.
    shell: Option<SetupStep>,
    shell_changes: Vec<(std::path::PathBuf, bool)>,
    /// The `rustdoc` step's action.
    rustdoc: Option<&'static str>,
    test_runner: Option<SetupStep>,
    test_changes: Vec<(std::path::PathBuf, bool)>,
    completions: Option<SetupStep>,
    completion_changes: Vec<(std::path::PathBuf, bool)>,
    /// The `free_space_recovery` step's action.
    recovery: &'static str,
    recovery_path: std::path::PathBuf,
    /// The `login_service` step's action; `None` with `--no-service`.
    service: Option<&'static str>,
    service_path: Option<std::path::PathBuf>,
}

/// The JSON `steps` of `kache init`, in the order init takes them, each
/// edit of an existing file after its backup step. Pure.
fn setup_steps(facts: &SetupFacts) -> Vec<SetupStep> {
    let facts = facts.clone();
    let mut created = Vec::new();
    let mut steps = vec![SetupStep::new(
        "cargo",
        facts.cargo,
        vec![facts.cargo_path.clone()],
    )];
    if step_changes(facts.cargo) {
        steps.extend(backup_step(
            &mut created,
            &facts.cargo_path,
            facts.cargo_exists,
        ));
    }
    steps.extend(facts.shell);
    for (path, exists) in &facts.shell_changes {
        steps.extend(backup_step(&mut created, path, *exists));
    }
    if let Some(action) = facts.rustdoc {
        steps.push(SetupStep::new(
            "rustdoc",
            action,
            vec![facts.cargo_path.clone()],
        ));
        // A failed write still made its backup first.
        if step_changes(action) || action == "failed" {
            steps.extend(backup_step(&mut created, &facts.cargo_path, true));
        }
    }
    steps.extend(facts.test_runner);
    for (path, exists) in &facts.test_changes {
        steps.extend(backup_step(&mut created, path, *exists));
    }
    steps.extend(facts.completions);
    for (path, exists) in &facts.completion_changes {
        steps.extend(backup_step(&mut created, path, *exists));
    }
    steps.push(SetupStep::new(
        "free_space_recovery",
        facts.recovery,
        vec![facts.recovery_path],
    ));
    if let Some(action) = facts.service {
        steps.push(SetupStep::new(
            "login_service",
            action,
            facts.service_path.into_iter().collect(),
        ));
    }
    steps.push(SetupStep::new("daemon", "ensure_running", Vec::new()));
    steps
}

/// What the `build.rustdoc` planner may take as done, as (shims, wrapper):
/// a preview has made neither the shims nor the `rustc-wrapper` edit it
/// describes, so it stands in for them; a run reads what is on disk, which
/// leaves out a declined wrapper replacement. Pure.
#[cfg(any(test, unix))]
fn rustdoc_assumes(check: bool, installs_shims: bool, wrapper_coming: bool) -> (bool, bool) {
    (check && installs_shims, check && wrapper_coming)
}

/// What a run did, against the plan it started from.
struct RunOutcome {
    /// Whether the Cargo edit was made; false when it was declined.
    cargo_applied: bool,
    rustdoc: Option<&'static str>,
    /// The test-runner step as planned after the compiler setup, which may
    /// have written the same startup files.
    test_runner: Option<SetupStep>,
    test_changes: Vec<(std::path::PathBuf, bool)>,
    completions: Option<SetupStep>,
    completion_changes: Vec<(std::path::PathBuf, bool)>,
    recovery: &'static str,
    /// Whether the login service was installed or updated now.
    service_installed_now: bool,
}

/// [`SetupFacts`] for what a run did: a declined or failed step is not
/// reported as done. Pure.
fn run_facts(plan: &SetupFacts, outcome: RunOutcome) -> SetupFacts {
    let cargo = match plan.cargo {
        "configure" if !outcome.cargo_applied => "skip",
        planned => planned,
    };
    let service = match plan.service {
        Some("configure" | "update") if !outcome.service_installed_now => Some("failed"),
        planned => planned,
    };
    SetupFacts {
        cargo,
        rustdoc: outcome.rustdoc,
        test_runner: outcome.test_runner,
        test_changes: outcome.test_changes,
        completions: outcome.completions,
        completion_changes: outcome.completion_changes,
        recovery: outcome.recovery,
        service,
        ..plan.clone()
    }
}

/// Whether a step with this action changes files or services.
fn step_changes(action: &str) -> bool {
    matches!(action, "configure" | "update")
}

/// `configure` when an edit would change a file or `extra_change` is set,
/// such as missing shims; else `keep`.
#[cfg(any(test, unix))]
fn edit_action(changes_a_file: bool, extra_change: bool) -> &'static str {
    if extra_change || changes_a_file {
        "configure"
    } else {
        "keep"
    }
}

/// `kache init` with the flags that change what it sets up, for the line
/// that ends a preview.
fn init_command(no_service: bool, no_shell: bool, yes: bool) -> String {
    let mut argv = vec!["kache", "init"];
    for (set, flag) in [
        (no_service, "--no-service"),
        (no_shell, "--no-shell"),
        (yes, "--yes"),
    ] {
        if set {
            argv.push(flag);
        }
    }
    argv.join(" ")
}

/// What the login-service step does: `None` with `--no-service`.
fn service_action(
    no_service: bool,
    available: bool,
    installed: bool,
    runs_another_binary: bool,
) -> Option<&'static str> {
    if no_service {
        None
    } else if !available {
        Some("unavailable")
    } else if runs_another_binary {
        Some("update")
    } else if installed {
        Some("keep")
    } else {
        Some("configure")
    }
}

/// `init`'s offer to let free-space recovery remove idle target directories
/// too, not only cache entries. It concerns the user's own config file (see
/// [`crate::config::user_config_path`]): the one a login daemon reads. The
/// decision is [`recovery_offer`] and the write [`save_target_recovery`];
/// this only reads the process's environment and stdin, and prints. A
/// preview says it would ask instead of asking. Returns the
/// `free_space_recovery` step's action.
fn offer_target_recovery(yes: bool, check: bool) -> Result<&'static str> {
    let (offer, path, existing) = target_recovery_offer(yes)?;
    let mut action = recovery_action(&offer);
    match offer {
        RecoveryOffer::Nothing => {}
        RecoveryOffer::FromEnv(on) => println!(
            "  • Free-space recovery: KACHE_AUTO_RECOVER_TARGETS {} idle targets",
            if on { "includes" } else { "leaves out" }
        ),
        RecoveryOffer::Explain(floor) => println!(
            "  • Free-space recovery: cache entries below {} free; `auto_recover_targets = true` adds idle targets",
            term::bytes(floor)
        ),
        RecoveryOffer::Ask(floor) if check => println!(
            "  → Free-space recovery: would ask whether targets no build used for a day go too below {} free",
            term::bytes(floor)
        ),
        RecoveryOffer::Ask(floor) => {
            action = "keep";
            let question = format!(
                "Below {} free, also remove target directories no build used for a day?",
                term::bytes(floor)
            );
            if !prompt_yes_no(&question, false, false)? {
                println!("  • Free-space recovery: cache entries only");
            } else if save_target_recovery(&path, &existing)? {
                action = "configure";
                println!(
                    "  ✓ Free-space recovery: cache entries and idle targets ({})",
                    term::home_path(&path)
                );
            } else {
                println!(
                    "  → Free-space recovery: add `auto_recover_targets = true` under [cache] in {}",
                    term::home_path(&path)
                );
            }
        }
    }
    Ok(action)
}

/// The `free_space_recovery` step for an offer: `ask` when init asks.
fn recovery_action(offer: &RecoveryOffer) -> &'static str {
    match offer {
        RecoveryOffer::Ask(_) => "ask",
        _ => "keep",
    }
}

/// [`recovery_offer`] for this process, with the user config file it is
/// about and that file's text. `--check` does not count as unattended: a
/// preview reports the question an interactive run would ask.
fn target_recovery_offer(yes: bool) -> Result<(RecoveryOffer, std::path::PathBuf, String)> {
    let path = crate::config::user_config_path();
    let existing = read_config_text(&path)?;
    let env = |name: &str| std::env::var(name).ok();
    let settings = RecoverySettings::of(&existing, &env, crate::policy::running_in_ci_with(env));
    let unattended = yes || !std::io::stdin().is_terminal();
    Ok((recovery_offer(&settings, unattended), path, existing))
}

/// What `init` does about target recovery.
#[derive(Debug, PartialEq, Eq)]
enum RecoveryOffer {
    /// The file already decides, or recovery is off.
    Nothing,
    /// `KACHE_AUTO_RECOVER_TARGETS` decides, on or off.
    FromEnv(bool),
    /// Nobody to ask: say what the default does below this floor.
    Explain(u64),
    /// Ask whether idle targets go too below this floor.
    Ask(u64),
}

/// The offer for `settings`; `unattended` when `--yes` or a script runs
/// `init`, which keep the default rather than turn it on.
fn recovery_offer(settings: &RecoverySettings, unattended: bool) -> RecoveryOffer {
    if let Some(on) = settings.targets_from_env {
        return RecoveryOffer::FromEnv(on);
    }
    if settings.file_decides_targets || settings.floor == 0 {
        return RecoveryOffer::Nothing;
    }
    if unattended {
        RecoveryOffer::Explain(settings.floor)
    } else {
        RecoveryOffer::Ask(settings.floor)
    }
}

/// A config file's text, empty when there is none yet.
fn read_config_text(path: &std::path::Path) -> Result<String> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(error) => Err(error).context("read kache configuration"),
    }
}

/// Turn target recovery on in the file at `path`, which read as `existing`
/// before the question. `false`, writing nothing, when the file changed
/// meanwhile or its `[cache]` table cannot be edited safely. The file is
/// replaced atomically and keeps its permissions.
fn save_target_recovery(path: &std::path::Path, existing: &str) -> Result<bool> {
    let Some(updated) = enable_target_recovery(existing) else {
        return Ok(false);
    };
    if read_config_text(path)? != existing {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let permissions = std::fs::metadata(path).ok().map(|meta| meta.permissions());
    crate::atomic::atomic_replace(path, updated.as_bytes()).context("save kache configuration")?;
    if let Some(permissions) = permissions {
        std::fs::set_permissions(path, permissions)
            .context("keep the configuration's permissions")?;
    }
    Ok(true)
}

/// What a user config file, with the environment, says about recovery.
#[derive(Debug, PartialEq, Eq)]
struct RecoverySettings {
    /// The floor in effect: the environment's, the file's, or the default.
    floor: u64,
    /// `KACHE_AUTO_RECOVER_TARGETS`, when it overrides the file.
    targets_from_env: Option<bool>,
    /// The file sets `auto_recover_targets` either way.
    file_decides_targets: bool,
}

impl RecoverySettings {
    fn of(text: &str, env: &dyn Fn(&str) -> Option<String>, in_ci: bool) -> Self {
        let cache = toml::from_str::<toml::Value>(text)
            .ok()
            .and_then(|value| value.get("cache").cloned());
        let file = |key: &str| cache.as_ref().and_then(|cache| cache.get(key).cloned());
        let ignore_env = file("ignore_env").and_then(|value| value.as_bool()) == Some(true);
        let env = |name: &str| if ignore_env { None } else { env(name) };
        let floor = env("KACHE_AUTO_RECOVER_MIN_FREE_BYTES")
            .and_then(|value| crate::config::parse_size(&value))
            .or_else(|| match file("auto_recover_min_free_bytes")? {
                toml::Value::Integer(bytes) => bytes.try_into().ok(),
                toml::Value::String(size) => crate::config::parse_size(&size),
                _ => None,
            })
            .unwrap_or_else(|| crate::config::default_recovery_floor(in_ci));
        Self {
            floor,
            targets_from_env: env("KACHE_AUTO_RECOVER_TARGETS")
                .map(|value| value == "1" || value.eq_ignore_ascii_case("true")),
            file_decides_targets: sets_target_recovery(text),
        }
    }
}

/// Whether `text` sets `auto_recover_targets` in its `[cache]` table, either
/// way: then the choice is already made.
fn sets_target_recovery(text: &str) -> bool {
    toml::from_str::<toml::Value>(text).is_ok_and(|value| {
        value
            .get("cache")
            .and_then(|cache| cache.get("auto_recover_targets"))
            .is_some()
    })
}

/// `text` with `[cache] auto_recover_targets = true` added and everything
/// else kept as written: under an existing `[cache]` header, or in a new
/// table at the end. `None` when the result would not parse to exactly that,
/// as when the table is spelled some other way.
fn enable_target_recovery(text: &str) -> Option<String> {
    const LINE: &str = "auto_recover_targets = true";
    let updated = match text.lines().position(|line| line.trim() == "[cache]") {
        Some(header) => {
            let mut lines: Vec<&str> = text.lines().collect();
            lines.insert(header + 1, LINE);
            let mut updated = lines.join("\n");
            if text.ends_with('\n') {
                updated.push('\n');
            }
            updated
        }
        None => {
            let mut updated = text.to_string();
            if !updated.is_empty() {
                if !updated.ends_with('\n') {
                    updated.push('\n');
                }
                updated.push('\n');
            }
            updated.push_str(&format!("[cache]\n{LINE}\n"));
            updated
        }
    };
    let parsed: toml::Value = toml::from_str(&updated).ok()?;
    (parsed.get("cache")?.get("auto_recover_targets")?.as_bool() == Some(true)).then_some(updated)
}

pub fn init(yes: bool, no_service: bool, no_shell: bool, check: bool) -> Result<()> {
    println!("{}\n", term::heading("kache · setup"));

    let cargo_path = cargo_config_target_path();
    let plan = plan_cargo_wrapper_edit(&cargo_path)?;
    let existing = if plan == CargoWrapperPlan::Create {
        String::new()
    } else {
        std::fs::read_to_string(&cargo_path).context("read Cargo configuration")?
    };
    let env_missing = crate::cargo_env::missing_assignments_from_path(&cargo_path)?;
    let mut cargo_ready = plan == CargoWrapperPlan::AlreadySet && env_missing.is_empty();
    let wrapper_coming = plan != CargoWrapperPlan::AlreadySet;

    // Plan every step before asking, so the plan, the preview and the JSON
    // steps all describe what this run does.
    let existing_paths = |paths: Vec<std::path::PathBuf>| {
        paths
            .into_iter()
            .map(|path| {
                let exists = path.exists();
                (path, exists)
            })
            .collect::<Vec<_>>()
    };
    #[cfg(unix)]
    let compiler = plan_compiler_setup(no_shell)?;
    #[cfg(unix)]
    let tests = plan_test_runner(no_shell)?;
    #[cfg(unix)]
    let completions = plan_completions(no_shell)?;
    #[cfg(unix)]
    let shell_facts = (
        compiler.step(),
        existing_paths(compiler.changed_paths()),
        (!no_shell)
            .then(|| plan_cargo_rustdoc(compiler.installs_shims(), wrapper_coming))
            .flatten()
            .and_then(|(edit, _)| rustdoc_action(edit)),
        tests.step(),
        existing_paths(tests.changed_paths()),
    );
    #[cfg(not(unix))]
    let shell_facts = {
        let _ = (no_shell, wrapper_coming, existing_paths);
        (None, Vec::new(), None, None, Vec::new())
    };
    let (shell, shell_changes, rustdoc, test_runner, test_changes) = shell_facts;
    #[cfg(unix)]
    let completion_facts = (
        completions.step(),
        existing_paths(completions.changed_paths()),
        completions.activation_required(),
    );
    #[cfg(not(unix))]
    let completion_facts = (None, Vec::new(), false);
    let (completion_step, completion_changes, completion_activation) = completion_facts;
    let (recovery, recovery_path, _) = target_recovery_offer(yes)?;
    // Asking runs the service manager, which --no-service must not touch.
    let service_available = !no_service && crate::service::login_service_available();
    let service_path = crate::service::service_file_path();
    let service_installed = service_path.as_ref().is_some_and(|p| p.exists());
    let service_problem = service_path
        .as_deref()
        .filter(|p| p.exists())
        .and_then(crate::service::service_exe_problem);
    let plan_facts = SetupFacts {
        cargo: if cargo_ready { "keep" } else { "configure" },
        cargo_exists: cargo_path.exists(),
        cargo_path: cargo_path.clone(),
        shell,
        shell_changes,
        rustdoc,
        test_runner,
        test_changes,
        completions: completion_step,
        completion_changes,
        recovery: recovery_action(&recovery),
        recovery_path,
        service: service_action(
            no_service,
            service_available,
            service_installed,
            service_problem.is_some(),
        ),
        service_path: service_path.clone(),
    };
    let steps = setup_steps(&plan_facts);
    #[cfg(unix)]
    let (shell_supported, shell_activation, test_activation) = (
        compiler.supported(),
        compiler.activation_required(),
        tests.activation_required(),
    );
    #[cfg(not(unix))]
    let (shell_supported, shell_activation, test_activation) = (false, false, false);
    let changes = steps.iter().any(|step| step_changes(step.action));

    if !check {
        let mut plan_rows = vec![
            (
                "Cargo",
                "caching".into(),
                "Rust and native dependencies".into(),
            ),
            ("Config", term::home_path(&cargo_path), String::new()),
        ];
        if !no_shell && shell_supported {
            plan_rows.push((
                "Completions",
                "tab completion".into(),
                "kache commands and flags".into(),
            ));
            plan_rows.push((
                "Shell",
                "new terminals".into(),
                "C/C++ caching, Cargo target protection and test pacing".into(),
            ));
            plan_rows.push((
                "Docs",
                "caching".into(),
                "cargo doc when build.rustdoc is unset".into(),
            ));
            for step in steps.iter().filter(|step| step.component == "shell") {
                for path in &step.paths {
                    plan_rows.push(("Shell file", term::home_path(path), String::new()));
                }
            }
        }
        if !no_service {
            plan_rows.push((
                "Service",
                "login".into(),
                "start kache at login when a login service is available".into(),
            ));
        }
        plan_rows.push((
            "Daemon",
            "background".into(),
            "start or restart the cache if needed".into(),
        ));
        for line in term::named_sections(&[("Setup plan", plan_rows)]) {
            println!("{line}");
        }
        println!();
        if !prompt_yes_no("Apply this setup?", true, yes)? {
            if PROMPT_HAD_NO_INPUT.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(retry_with_yes(
                    "init changed nothing",
                    "stdin had no answers",
                    &command_args(),
                    true,
                ));
            }
            println!("  Setup cancelled. No changes made.");
            return Ok(());
        }
    }
    println!(
        "{}",
        term::heading(if check && changes {
            "Proposed changes"
        } else {
            "Setup"
        })
    );
    // Files this run created: no backup of those.
    let mut created = Vec::new();
    let mut cargo_applied = false;
    if cargo_ready {
        println!("  ✓ Cargo caching: configured");
    } else {
        println!("  Cargo caching: Rust and native dependencies");
        println!(
            "    Config: {}",
            crate::wrapper_config::display_path(&cargo_path)
        );
        if check {
            println!("    Would configure Cargo. Existing compiler choices are preserved.");
            if let CargoWrapperPlan::Replace(old) = &plan {
                println!("    Would replace {old} with kache for Cargo builds.");
            }
        } else if match &plan {
            CargoWrapperPlan::Replace(old) => prompt_yes_no(
                &format!("Replace {old} with kache for Cargo builds?"),
                true,
                yes,
            )?,
            _ => true,
        } {
            let wrapped = apply_cargo_wrapper_edit(&existing, &plan);
            let updated = crate::cargo_env::apply_cargo_env_edit(&wrapped, &env_missing);
            ensure_cargo_wrapper_is_kache(&updated, &cargo_path)?;
            if let Some(parent) = cargo_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            if backup_step(&mut created, &cargo_path, cargo_path.exists()).is_some() {
                back_up_cargo_config(&cargo_path, &existing)?;
            }
            std::fs::write(&cargo_path, updated).context("save Cargo configuration")?;
            cargo_ready = true;
            cargo_applied = true;
            println!("  ✓ Cargo caching: configured");
        } else {
            println!("  • Cargo caching: skipped");
        }
    }

    #[cfg(unix)]
    let (shell_pending, rustdoc_done) = {
        let (shims_coming, wrapper_coming) =
            rustdoc_assumes(check, compiler.installs_shims(), wrapper_coming);
        let pending = init_compiler_setup(compiler, check, &mut created)?;
        let rustdoc = if no_shell {
            None
        } else {
            configure_cargo_rustdoc(check, shims_coming, wrapper_coming, &mut created)?
        };
        (pending, rustdoc)
    };
    #[cfg(unix)]
    let (tests_pending, tests_done, tests_changes) = {
        // The compiler setup may have just written the same startup files.
        let tests = if check {
            tests
        } else {
            plan_test_runner(no_shell)?
        };
        let step = tests.step();
        let changes = existing_paths(tests.changed_paths());
        (init_test_runner(tests, check, &mut created)?, step, changes)
    };
    #[cfg(not(unix))]
    let (shell_pending, tests_pending, rustdoc_done, tests_done, tests_changes) =
        (false, false, None, None, Vec::new());

    #[cfg(unix)]
    let (completions_pending, completions_done, completion_changes) = {
        let completions = if check {
            completions
        } else {
            plan_completions(no_shell)?
        };
        let step = completions.step();
        let changes = existing_paths(completions.changed_paths());
        (
            init_completions(completions, check, &mut created)?,
            step,
            changes,
        )
    };
    #[cfg(not(unix))]
    let (completions_pending, completions_done, completion_changes) = (false, None, Vec::new());

    let recovery_done = offer_target_recovery(yes, check)?;

    // ── Step 2: daemon service ───────────────────────────────────
    let mut service_action_taken = false;

    if no_service {
        println!("  \x1b[33m→\x1b[0m Login service: skipped (--no-service)");
    } else if !service_available {
        // Containers and CI runners have no systemd user manager. Installing
        // the unit would fail, so start the daemon directly below (#1080).
        println!("  • Login service: unavailable (no systemd user session)");
    } else if let Some(problem) = service_problem {
        println!("  \x1b[33m→\x1b[0m Background service: update to this kache binary");
        println!("    {}", problem.detail());
        if !check {
            service_action_taken = install_login_service();
        }
    } else if service_installed {
        println!(
            "  \x1b[32m✓\x1b[0m Login service: configured ({})",
            service_path.as_ref().unwrap().display()
        );
    } else {
        println!("  \x1b[33m→\x1b[0m Background service: start kache when you log in");
        if !check {
            service_action_taken = install_login_service();
        }
    }

    // ── Step 3: daemon running ───────────────────────────────────
    // service::install() on macOS/Linux also starts the daemon, so skip the
    // manual start if we just installed it.
    if check {
        println!("  Background cache: would check and start if needed.");
        println!("\n  {}\n", preview_end(changes, no_service, no_shell, yes));
        if crate::machine::is_json() {
            crate::machine::emit(
                "init",
                SetupResult {
                    preview: true,
                    steps,
                    cargo_configured: cargo_ready,
                    shell_activation_required: shell_activation || completion_activation,
                    test_activation_required: test_activation,
                    service_installed,
                    daemon_running: None,
                    compiler_execution: None,
                },
                Vec::new(),
            )?;
        }
        return Ok(());
    }
    let config = crate::config::Config::load().ok();
    let is_daemon_reachable = |cfg: &Option<crate::config::Config>| {
        cfg.as_ref()
            .is_some_and(|c| crate::daemon::send_health_request(c).is_ok())
    };

    let mut daemon_step_failed = false;

    if is_daemon_reachable(&config) {
        println!("  \x1b[32m✓\x1b[0m Background cache: running");
    } else if service_action_taken {
        // Registration is not readiness. Wait through the same coordinator
        // used by `daemon start`, including a service still opening its store.
        let cfg = config.as_ref().context("loading daemon configuration")?;
        if crate::daemon::start(cfg)?.is_ready() {
            println!("  \x1b[32m✓\x1b[0m Background cache: started");
        } else {
            println!("  \x1b[31m✗\x1b[0m daemon did not start within timeout");
            daemon_step_failed = true;
        }
    } else if service_installed {
        // Service is installed (from a previous run) but daemon isn't reachable.
        // The shared coordinator drains this instance and uses its installed
        // manager only when that manager owns the configured runtime path.
        println!("  \x1b[33m→\x1b[0m Background cache: needs restart");
        if let Some(ref cfg) = config {
            match crate::daemon::restart(cfg)? {
                true => println!("    \x1b[32m✓\x1b[0m Background cache: running"),
                false => {
                    println!("    \x1b[31m✗\x1b[0m daemon did not restart — see `kache doctor`");
                    daemon_step_failed = true;
                }
            }
        }
    } else {
        println!("  \x1b[33m→\x1b[0m Background cache: not running");
        match crate::daemon::start_daemon_background()? {
            true => println!("    \x1b[32m✓\x1b[0m Background cache: running"),
            false => {
                println!("    \x1b[31m✗\x1b[0m daemon did not start within timeout");
                daemon_step_failed = true;
            }
        }
    }

    println!();
    if daemon_step_failed {
        println!("  Background cache setup failed. Run kache doctor for details.\n");
        anyhow::bail!("init did not complete: daemon not reachable");
    }
    let compiler_execution = config
        .as_ref()
        .and_then(|config| crate::daemon::compiler_execution_status(config).ok());

    if let Some(status) = &compiler_execution {
        println!("  Compiler execution: {}", status.detail);
    }
    if cargo_ready {
        println!("  Ready for Cargo builds. Use cargo as usual.");
        let env = crate::invocation::InvocationEnv::capture();
        if crate::blaze::installed(&env).is_some() {
            println!(
                "  Blaze detected. Opt in per project: kache config set --project cache.blaze true"
            );
        }
    }
    if shell_pending {
        println!("  Open a new terminal to activate C/C++ caching.");
    }
    if tests_pending {
        println!("  Open a new terminal to pace test binaries.");
    }
    if completions_pending {
        println!("  Open a new terminal to activate shell completions.");
    }
    println!("  Run kache doctor to check this terminal.\n");
    if crate::machine::is_json() {
        crate::machine::emit(
            "init",
            SetupResult {
                preview: false,
                steps: setup_steps(&run_facts(
                    &plan_facts,
                    RunOutcome {
                        cargo_applied,
                        rustdoc: rustdoc_done,
                        test_runner: tests_done,
                        test_changes: tests_changes,
                        completions: completions_done,
                        completion_changes,
                        recovery: recovery_done,
                        service_installed_now: service_action_taken,
                    },
                )),
                cargo_configured: cargo_ready,
                shell_activation_required: shell_pending || completions_pending,
                test_activation_required: tests_pending,
                service_installed: login_service_configured(
                    service_installed,
                    service_action_taken,
                ),
                daemon_running: Some(is_daemon_reachable(&config)),
                compiler_execution,
            },
            Vec::new(),
        )?;
    }
    Ok(())
}

fn login_service_configured(already_installed: bool, installed_now: bool) -> bool {
    already_installed || installed_now
}

/// The line that ends `init --check`: the command that applies the preview,
/// with the flags given, or that there is nothing to apply.
fn preview_end(changes: bool, no_service: bool, no_shell: bool, yes: bool) -> String {
    if changes {
        format!(
            "Preview only. Run {} to apply.",
            init_command(no_service, no_shell, yes)
        )
    } else {
        "Nothing to change.".to_string()
    }
}

/// The `rustdoc` step for an edit, `None` when there is nothing to say.
#[cfg(any(test, unix))]
fn rustdoc_action(edit: RustdocEdit) -> Option<&'static str> {
    match edit {
        RustdocEdit::Write => Some("configure"),
        RustdocEdit::Already | RustdocEdit::Leave => Some("keep"),
        RustdocEdit::Skip => None,
    }
}

/// The backup a run makes before it changes `path`, which `exists` before
/// the change: none for a file in `created`, which the run made itself. A
/// file that does not exist yet is created by the change and joins `created`.
fn backup_step(
    created: &mut Vec<std::path::PathBuf>,
    path: &std::path::Path,
    exists: bool,
) -> Option<SetupStep> {
    let made_here = created.iter().any(|made| made == path);
    if !exists && !made_here {
        created.push(path.to_owned());
    }
    (exists && !made_here).then(|| SetupStep::new("backup", "create", vec![path.to_owned()]))
}

/// What `kache init` plans for Cargo target protection and C/C++ caching:
/// the compiler shims and the shell block that puts them first on PATH.
#[cfg(unix)]
enum CompilerPlan {
    /// `--no-shell`.
    Skipped,
    NoHome,
    /// A login shell init cannot set up; the shim directory to use instead.
    Unsupported(std::path::PathBuf),
    /// A startup file init must not edit, and why.
    Manual(String),
    Ready {
        shell: crate::init_shell::Shell,
        shim_dir: std::path::PathBuf,
        edits: Vec<crate::init_shell::Edit>,
        extra: Vec<String>,
        shims_ready: bool,
    },
}

#[cfg(unix)]
impl CompilerPlan {
    /// The `shell` step; none with `--no-shell`.
    fn step(&self) -> Option<SetupStep> {
        let (action, paths) = match self {
            Self::Skipped => return None,
            Self::NoHome => ("unavailable", Vec::new()),
            Self::Unsupported(_) => ("unsupported", Vec::new()),
            Self::Manual(_) => ("manual", Vec::new()),
            Self::Ready {
                edits, shims_ready, ..
            } => (
                edit_action(edits.iter().any(|edit| edit.changed()), !shims_ready),
                edits.iter().map(|edit| edit.path.clone()).collect(),
            ),
        };
        Some(SetupStep::new("shell", action, paths))
    }

    /// The startup files a run changes.
    fn changed_paths(&self) -> Vec<std::path::PathBuf> {
        match self {
            Self::Ready { edits, .. } => edits
                .iter()
                .filter(|edit| edit.changed())
                .map(|edit| edit.path.clone())
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Whether init knows this shell's startup files.
    fn supported(&self) -> bool {
        matches!(self, Self::Manual(_) | Self::Ready { .. })
    }

    /// Whether the shims exist once the plan is applied.
    fn installs_shims(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    /// Whether this terminal needs replacing once the plan is applied.
    fn activation_required(&self) -> bool {
        self.installs_shims() && !crate::compiler::shim::live_shim_status().is_active()
    }
}

#[cfg(unix)]
fn plan_compiler_setup(no_shell: bool) -> Result<CompilerPlan> {
    use crate::init_shell::Edit;
    if no_shell {
        return Ok(CompilerPlan::Skipped);
    }
    let Some(shim_dir) = crate::compiler::shim::default_shim_dir() else {
        return Ok(CompilerPlan::NoHome);
    };
    let Some((shell, paths)) = shell_startup_files()? else {
        return Ok(CompilerPlan::Unsupported(shim_dir));
    };
    let activation = shell.activation(&shim_dir)?;
    let edits = paths
        .into_iter()
        .map(|path| Edit::plan(path, &activation))
        .collect::<Result<Vec<_>>>();
    let edits = match edits {
        Ok(edits) => edits,
        Err(error) => return Ok(CompilerPlan::Manual(error.to_string())),
    };
    let path = std::env::var_os("PATH").unwrap_or_default();
    let extra = crate::compiler::shim::names_on_path(&path, false);
    let shims_ready = shim_dir_is_ready(&shim_dir, &extra);
    Ok(CompilerPlan::Ready {
        shell,
        shim_dir,
        edits,
        extra,
        shims_ready,
    })
}

/// Apply `plan`, or describe it when `check`. Startup files this run
/// creates go into `created`. True when a new terminal is needed.
#[cfg(unix)]
fn init_compiler_setup(
    plan: CompilerPlan,
    check: bool,
    created: &mut Vec<std::path::PathBuf>,
) -> Result<bool> {
    let (shell, shim_dir, edits, extra, shims_ready) = match plan {
        CompilerPlan::Skipped => {
            println!("  • Cargo target protection and C/C++ caching: skipped (--no-shell)");
            return Ok(false);
        }
        CompilerPlan::NoHome => {
            println!("  • Cargo target protection and C/C++ caching: skipped (no home directory)");
            return Ok(false);
        }
        CompilerPlan::Unsupported(shim_dir) => {
            println!(
                "  • Cargo target protection and C/C++ caching: shell not supported for automatic setup"
            );
            println!(
                "    Use kache init --shims, then add {} to your shell's PATH.",
                shim_dir.display()
            );
            return Ok(false);
        }
        CompilerPlan::Manual(error) => {
            println!(
                "  • Cargo target protection and C/C++ caching: shell config needs manual attention"
            );
            println!("    {error}");
            println!("    No shell files were changed.");
            return Ok(false);
        }
        CompilerPlan::Ready {
            shell,
            shim_dir,
            edits,
            extra,
            shims_ready,
        } => (shell, shim_dir, edits, extra, shims_ready),
    };
    let needs_edit = edits.iter().any(|edit| edit.changed());
    if !shims_ready || needs_edit {
        println!("  Cargo target protection and C/C++ caching in new terminals");
        for edit in edits.iter().filter(|edit| edit.changed()) {
            println!(
                "    Shell config: {}",
                crate::wrapper_config::display_path(&edit.path)
            );
        }
        if check {
            println!("    Would install Cargo and compiler links and save the shell setup.");
            return Ok(false);
        }
        if !shims_ready {
            install_shims_named_with_output(&shim_dir, false, &extra, false)?;
            anyhow::ensure!(
                shim_dir_is_ready(&shim_dir, &extra),
                "existing files in {} prevent compiler setup; inspect them before using kache init --shims --force",
                shim_dir.display()
            );
        }
        apply_shell_edits(&edits, created)?;
    }
    crate::shim_diagnostics::validate_init(&shim_dir)?;
    if crate::compiler::shim::live_shim_status().is_active() {
        println!("  ✓ Cargo target protection and C/C++ caching: active");
        Ok(false)
    } else {
        println!("  ✓ Cargo target protection and C/C++ caching: configured for new terminals");
        println!("    For this terminal, run:");
        println!("    {}", shell.command(&shim_dir)?);
        Ok(true)
    }
}

/// Write the startup file `edits` that change something, backing up each
/// one that exists and is not in `created`; each file they create joins it.
#[cfg(unix)]
fn apply_shell_edits(
    edits: &[crate::init_shell::Edit],
    created: &mut Vec<std::path::PathBuf>,
) -> Result<()> {
    for edit in edits.iter().filter(|edit| edit.changed()) {
        let back_up = backup_step(created, &edit.path, !edit.creates()).is_some();
        if let Some(backup) = edit.apply_keeping(back_up)? {
            println!(
                "    Backup: {}",
                crate::wrapper_config::display_path(&backup)
            );
        }
    }
    Ok(())
}

/// The login shell and the startup files `kache init` edits for it. `None`
/// for a shell it cannot set up.
#[cfg(unix)]
fn shell_startup_files() -> Result<Option<(crate::init_shell::Shell, Vec<std::path::PathBuf>)>> {
    let home = dirs::home_dir().context("could not find your home directory")?;
    let shell = std::env::var_os("SHELL")
        .as_deref()
        .and_then(|shell| crate::init_shell::Shell::detect(std::path::Path::new(shell)));
    let Some(shell) = shell else {
        return Ok(None);
    };
    let zdotdir = std::env::var_os("ZDOTDIR")
        .filter(|v| !v.is_empty())
        .map(std::path::PathBuf::from);
    let xdg = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(std::path::PathBuf::from);
    let paths = shell.paths(&home, zdotdir.as_deref(), xdg.as_deref())?;
    Ok(Some((shell, paths)))
}

#[cfg(unix)]
enum CompletionsPlan {
    Skipped,
    Unsupported,
    Manual(String),
    Ready(crate::init_completions::Plan),
}

#[cfg(unix)]
impl CompletionsPlan {
    fn step(&self) -> Option<SetupStep> {
        let (action, paths) = match self {
            Self::Skipped => return None,
            Self::Unsupported => ("unsupported", Vec::new()),
            Self::Manual(_) => ("manual", Vec::new()),
            Self::Ready(plan) => (
                edit_action(self.activation_required(), false),
                plan.edits.iter().map(|edit| edit.path.clone()).collect(),
            ),
        };
        Some(SetupStep::new("completions", action, paths))
    }

    fn changed_paths(&self) -> Vec<std::path::PathBuf> {
        match self {
            Self::Ready(plan) => plan
                .edits
                .iter()
                .filter(|edit| edit.changed())
                .map(|edit| edit.path.clone())
                .collect(),
            _ => Vec::new(),
        }
    }

    fn activation_required(&self) -> bool {
        matches!(self, Self::Ready(plan) if plan.edits.iter().any(|edit| edit.changed()))
    }
}

#[cfg(unix)]
fn plan_completions(no_shell: bool) -> Result<CompletionsPlan> {
    if no_shell {
        return Ok(CompletionsPlan::Skipped);
    }
    let Some((shell, paths)) = shell_startup_files()? else {
        return Ok(CompletionsPlan::Unsupported);
    };
    let home = dirs::home_dir().context("could not find your home directory")?;
    let path_var = |name| {
        std::env::var_os(name)
            .filter(|value| !value.is_empty())
            .map(std::path::PathBuf::from)
    };
    let config = path_var("XDG_CONFIG_HOME");
    let data = path_var("XDG_DATA_HOME");
    Ok(
        match crate::init_completions::plan(shell, paths, &home, config.as_deref(), data.as_deref())
        {
            Ok(plan) => CompletionsPlan::Ready(plan),
            Err(error) => CompletionsPlan::Manual(error.to_string()),
        },
    )
}

#[cfg(unix)]
fn init_completions(
    plan: CompletionsPlan,
    check: bool,
    created: &mut Vec<std::path::PathBuf>,
) -> Result<bool> {
    let plan = match plan {
        CompletionsPlan::Skipped => {
            println!("  • Shell completions: skipped (--no-shell)");
            return Ok(false);
        }
        CompletionsPlan::Unsupported => {
            println!("  • Shell completions: run kache completions <shell> for manual setup");
            return Ok(false);
        }
        CompletionsPlan::Manual(error) => {
            println!("  • Shell completions need manual setup: {error}");
            return Ok(false);
        }
        CompletionsPlan::Ready(plan) => plan,
    };
    let changed = plan.edits.iter().any(|edit| edit.changed());
    if check {
        println!(
            "  Shell completions: {} ({})",
            if changed {
                "would configure"
            } else {
                "configured"
            },
            crate::wrapper_config::display_path(&plan.script)
        );
        return Ok(false);
    }
    apply_shell_edits(&plan.edits, created)?;
    println!(
        "  ✓ Shell completions: configured ({})",
        crate::wrapper_config::display_path(&plan.script)
    );
    Ok(changed)
}

/// What `kache init` sets as Cargo's runner for the host target.
#[cfg(unix)]
const TEST_RUNNER: &str = "kache test-runner";

/// The host triple of the `rustc` Cargo would use here.
#[cfg(unix)]
fn rustc_host() -> Option<String> {
    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let output = std::process::Command::new(rustc)
        .arg("-vV")
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let host = crate::cache_key::rustc_host_triple(&stdout)?;
    output.status.success().then(|| host.to_owned())
}

/// What `init` says about test pacing once the startup files are set up.
#[cfg(unix)]
#[derive(Debug, PartialEq, Eq)]
enum TestPacing {
    /// This terminal already runs tests through kache.
    Active,
    /// This terminal sets another runner, which the saved block leaves alone.
    Overridden(String),
    /// New terminals will run tests through kache.
    Pending,
}

#[cfg(unix)]
fn test_pacing(current: Option<&str>) -> TestPacing {
    match current {
        Some(TEST_RUNNER) => TestPacing::Active,
        Some(value) if !value.is_empty() => TestPacing::Overridden(value.to_owned()),
        _ => TestPacing::Pending,
    }
}

/// What `kache init` plans for test pacing: an export of
/// `CARGO_TARGET_<HOST>_RUNNER="kache test-runner"` in the shell startup
/// files.
#[cfg(unix)]
enum TestPlan {
    /// `--no-shell`.
    Skipped,
    /// rustc did not report its host target.
    NoHost,
    /// A login shell init cannot set up; the variable to export instead.
    Unsupported(String),
    /// A startup file init must not edit, and why.
    Manual(String),
    Ready {
        var: String,
        edits: Vec<crate::init_shell::Edit>,
    },
}

#[cfg(unix)]
impl TestPlan {
    /// The `test_runner` step; none with `--no-shell`.
    fn step(&self) -> Option<SetupStep> {
        let (action, paths) = match self {
            Self::Skipped => return None,
            Self::NoHost => ("unavailable", Vec::new()),
            Self::Unsupported(_) => ("unsupported", Vec::new()),
            Self::Manual(_) => ("manual", Vec::new()),
            Self::Ready { edits, .. } => (
                edit_action(edits.iter().any(|edit| edit.changed()), false),
                edits.iter().map(|edit| edit.path.clone()).collect(),
            ),
        };
        Some(SetupStep::new("test_runner", action, paths))
    }

    /// The startup files a run changes.
    fn changed_paths(&self) -> Vec<std::path::PathBuf> {
        match self {
            Self::Ready { edits, .. } => edits
                .iter()
                .filter(|edit| edit.changed())
                .map(|edit| edit.path.clone())
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Whether this terminal needs replacing once the plan is applied.
    fn activation_required(&self) -> bool {
        match self {
            Self::Ready { var, .. } => {
                test_pacing(std::env::var(var).ok().as_deref()) == TestPacing::Pending
            }
            _ => false,
        }
    }
}

#[cfg(unix)]
fn plan_test_runner(no_shell: bool) -> Result<TestPlan> {
    use crate::init_shell::{Edit, TEST_RUNNER_BLOCK};
    if no_shell {
        return Ok(TestPlan::Skipped);
    }
    let Some(host) = rustc_host() else {
        return Ok(TestPlan::NoHost);
    };
    let var = crate::test_runner::runner_var(&host);
    let Some((shell, paths)) = shell_startup_files()? else {
        return Ok(TestPlan::Unsupported(var));
    };
    let export = shell.export_unless_set(&var, TEST_RUNNER)?;
    let edits = paths
        .into_iter()
        .map(|path| Edit::plan_block(path, TEST_RUNNER_BLOCK, &export))
        .collect::<Result<Vec<_>>>();
    Ok(match edits {
        Ok(edits) => TestPlan::Ready { var, edits },
        Err(error) => TestPlan::Manual(error.to_string()),
    })
}

/// Export `CARGO_TARGET_<HOST>_RUNNER="kache test-runner"` from the shell
/// startup files, so `cargo test` in any project paces its test binaries.
/// Cargo ranks the variable above a project's own runner; `kache
/// test-runner` looks that runner up and still runs the binary under it.
/// Files in `created` are not backed up. Returns true when a new terminal is
/// needed.
#[cfg(unix)]
fn init_test_runner(
    plan: TestPlan,
    check: bool,
    created: &mut Vec<std::path::PathBuf>,
) -> Result<bool> {
    let (var, edits) = match plan {
        TestPlan::Skipped => {
            println!("  • Test pacing: skipped (--no-shell)");
            return Ok(false);
        }
        TestPlan::NoHost => {
            println!("  • Test pacing: skipped (rustc did not report its host target)");
            return Ok(false);
        }
        TestPlan::Unsupported(var) => {
            println!("  • Test pacing: shell not supported for automatic setup");
            println!("    Export {var}=\"{TEST_RUNNER}\" from your shell's startup file.");
            return Ok(false);
        }
        TestPlan::Manual(error) => {
            println!("  • Test pacing: shell config needs manual attention");
            println!("    {error}");
            println!("    Test pacing changed no shell files.");
            return Ok(false);
        }
        TestPlan::Ready { var, edits } => (var, edits),
    };
    if edits.iter().any(|edit| edit.changed()) {
        println!("  Test pacing: cargo test waits for the CPU slots builds use");
        for edit in edits.iter().filter(|edit| edit.changed()) {
            println!(
                "    Shell config: {}",
                crate::wrapper_config::display_path(&edit.path)
            );
        }
        if check {
            println!("    Would set {var} in new terminals.");
            return Ok(false);
        }
        apply_shell_edits(&edits, created)?;
    }
    match test_pacing(std::env::var(&var).ok().as_deref()) {
        TestPacing::Active => {
            println!("  ✓ Test pacing: active");
            Ok(false)
        }
        TestPacing::Overridden(value) => {
            println!("  • Test pacing: this terminal sets {var}={value:?}, which stays in effect");
            Ok(false)
        }
        TestPacing::Pending => {
            println!("  ✓ Test pacing: configured for new terminals");
            Ok(true)
        }
    }
}

/// An installer alias or stable PATH entry when one reaches this binary, so
/// an upgrade does not leave the farm dangling.
#[cfg(unix)]
fn shim_target() -> Result<kache_shims::Selection> {
    crate::platform::frontend_selection().context("locating the kache binary")
}

/// True when `dir` already links every name an install with `extra_names`
/// would create to the selected target. Used by `kache init` so a second run
/// is a no-op, and a compiler version installed since the first is linked.
#[cfg(unix)]
fn shim_dir_is_ready(dir: &std::path::Path, extra_names: &[String]) -> bool {
    let Ok(names) = shim_names(extra_names) else {
        return false;
    };
    let path = std::env::var_os("PATH").unwrap_or_default();
    shim_target().is_ok_and(|target| {
        kache_shims::farm::is_ready(dir, &target.path, &names, &kache_shims::RealFs)
            && kache_shims::farm::stale_versioned(
                dir,
                &target.path,
                &|name| keeps_shim(&names, &path, name),
                &kache_shims::RealFs,
            )
            .is_empty()
    })
}

/// Versioned shims in `dir` that a rerun of `kache init --shims` would
/// remove. `None` when there are none.
#[cfg(unix)]
fn stale_shims_check(dir: &std::path::Path, path: &std::ffi::OsStr) -> Option<Check> {
    let target = shim_target().ok()?;
    let stale = kache_shims::farm::stale_versioned(
        dir,
        &target.path,
        &|name| keeps_shim(&[], path, name),
        &kache_shims::RealFs,
    );
    (!stale.is_empty()).then(|| Check {
        label: "Stale shims",
        pass: false,
        detail: format!(
            "no real compiler on PATH behind {} in {}",
            stale.join(", "),
            term::home_path(dir)
        ),
        fix: Some("kache init --shims".into()),
    })
}

/// A shim stays while kache links its name or a real compiler of that name
/// is on `path`.
#[cfg(unix)]
fn keeps_shim(names: &[String], path: &std::ffi::OsStr, name: &str) -> bool {
    names.iter().any(|kept| kept == name) || crate::compiler::shim::real_compiler_on(path, name)
}

#[cfg(unix)]
fn shim_names(extra_names: &[String]) -> Result<Vec<String>> {
    let mut names: Vec<String> = kache_shims::farm::SHIM_NAMES
        .iter()
        .map(|s| (*s).to_string())
        .collect();
    for extra in extra_names {
        if !crate::compiler::shim::invoked_as_compiler(extra) {
            anyhow::bail!("`{extra}` is not a compiler name kache can wrap");
        }
        if !names.iter().any(|n| n == extra) {
            names.push(extra.clone());
        }
    }
    Ok(names)
}

/// Populate `dir` with compiler-name symlinks pointing at this kache binary
/// (kunobi-ninja/kache#310).
///
/// Prepending the result to `PATH` routes every build's compiler calls through
/// kache with no `CC`/`CXX` edits and no per-project build-system changes.
///
/// Unix-only: it creates symlinks, and the Windows `.exe` shim story differs
/// (kunobi-ninja/kache#310). The unsupported message lives in the command
/// dispatch so this stays a single, fully testable definition rather than two
/// same-named ones the mutation lane cannot tell apart.
#[cfg(unix)]
pub(crate) fn install_shims_named(
    dir: &std::path::Path,
    force: bool,
    extra_names: &[String],
) -> anyhow::Result<()> {
    install_shims_named_with_output(dir, force, extra_names, true)
}

#[cfg(unix)]
fn install_shims_named_with_output(
    dir: &std::path::Path,
    force: bool,
    extra_names: &[String],
    verbose: bool,
) -> anyhow::Result<()> {
    let target = shim_target()?;
    let names = shim_names(extra_names)?;
    let layout = kache_shims::Layout::from_process();
    let mut report = kache_shims::install(dir, &target.path, &names, force, &layout)?;
    let path = std::env::var_os("PATH").unwrap_or_default();
    report.pruned =
        kache_shims::farm::prune(dir, &target.path, &|name| keeps_shim(&names, &path, name))?;
    if verbose {
        for line in install_report_lines(dir, &target, &report, cfg!(target_os = "linux")) {
            println!("{line}");
        }
    }
    Ok(())
}

/// Whether an install left every entry as it was.
#[cfg(unix)]
fn install_changed_nothing(report: &kache_shims::Installed) -> bool {
    [
        &report.created,
        &report.repaired,
        &report.refreshed,
        &report.replaced,
        &report.pruned,
        &report.skipped,
    ]
    .iter()
    .all(|names| names.is_empty())
}

/// What `kache init --shims` prints. Pure so each outcome is testable.
/// `linux` adds the makepkg hint.
#[cfg(unix)]
fn install_report_lines(
    dir: &std::path::Path,
    target: &kache_shims::Selection,
    report: &kache_shims::Installed,
    linux: bool,
) -> Vec<String> {
    let note = (!target.stability.survives_upgrade()).then(|| {
        format!(
            "note: {}. Rerun `kache init --shims` after upgrading kache.",
            target.reason
        )
    });
    if install_changed_nothing(report) && report.marked {
        let mut lines = vec![format!(
            "Shims up to date in {} -> {}",
            dir.display(),
            target.path.display()
        )];
        lines.extend(note);
        return lines;
    }
    let mut lines = vec![format!(
        "Created {} in {} -> {}",
        term::counted(report.created.len() as u64, "shim", "shims"),
        dir.display(),
        target.path.display()
    )];
    if !report.created.is_empty() {
        lines.push(format!("  {}", report.created.join(", ")));
    }
    let groups = [
        (
            &report.repaired,
            "Repaired",
            ("broken shim", "broken shims"),
            "",
        ),
        (
            &report.refreshed,
            "Moved",
            ("shim", "shims"),
            " off a versioned path",
        ),
        (
            &report.replaced,
            "Replaced",
            ("existing entry", "existing entries"),
            "",
        ),
        (
            &report.pruned,
            "Removed",
            ("shim", "shims"),
            " with no compiler",
        ),
    ];
    for (names, verb, (one, many), tail) in groups {
        if !names.is_empty() {
            lines.push(format!(
                "{verb} {}{tail}: {}",
                term::counted(names.len() as u64, one, many),
                names.join(", ")
            ));
        }
    }
    if !report.skipped.is_empty() {
        lines.push(format!(
            "Skipped {}: {} (use --force to replace)",
            term::counted(
                report.skipped.len() as u64,
                "existing entry",
                "existing entries"
            ),
            report.skipped.join(", ")
        ));
    }
    lines.extend(note);
    if !report.marked {
        lines.push(format!(
            "Left {} without a {} marker: it holds files that are not kache links.",
            dir.display(),
            kache_shims::farm::MARKER
        ));
    }
    lines.push(String::new());
    lines.push("Add it to PATH ahead of your toolchain:".into());
    lines.push(format!("  export PATH=\"{}:$PATH\"", dir.display()));
    lines.push(String::new());
    // The ordering caveat is the one way this silently does nothing: a shim
    // dir appended rather than prepended is never consulted.
    lines.push(
        "The directory must come BEFORE the real toolchain on PATH, and the real \
         compilers must remain on PATH behind it — kache runs them."
            .into(),
    );
    lines.push(
        "Make, CMake, autotools, and Arch PKGBUILDs that invoke gcc/cc/clang \
         from PATH then go through kache. No CC/CXX edit and no shell wrapper."
            .into(),
    );
    lines.push(
        "Cargo commands on PATH also run through kache, which keeps target directories \
         until the command exits. The command remains cargo build/test/run."
            .into(),
    );
    if linux {
        lines.push(format!(
            "For makepkg, put PATH=\"{}:$PATH\" in ~/.makepkg.conf.",
            dir.display()
        ));
    }
    lines
}

#[cfg(all(test, unix))]
mod shim_install_tests {
    use kache_shims::farm::{SHIM_NAMES, has_marker};
    use std::os::unix::fs::PermissionsExt;

    fn install_shims(dir: &std::path::Path, force: bool) -> anyhow::Result<()> {
        super::install_shims_named(dir, force, &[])
    }

    fn target() -> std::path::PathBuf {
        super::shim_target().unwrap().path
    }

    fn is_symlink(path: &std::path::Path) -> bool {
        std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink())
    }

    #[test]
    fn the_shim_target_reaches_this_binary() {
        let exe = std::env::current_exe().unwrap();
        assert_eq!(
            kache_fs::file_identity(&target()).unwrap(),
            kache_fs::file_identity(&exe).unwrap()
        );
    }

    #[test]
    fn installs_a_symlink_for_every_shim_name() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        install_shims(&shims, false).unwrap();
        for name in SHIM_NAMES {
            let link = shims.join(name);
            assert!(is_symlink(&link), "{name} must be a symlink");
            assert_eq!(std::fs::read_link(&link).unwrap(), target(), "{name}");
        }
        assert!(has_marker(&shims));
    }

    #[test]
    fn extra_compiler_name_is_installed_next_to_the_canonical_farm() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        super::install_shims_named(&shims, false, &["gcc-13".into(), "gcc".into()]).unwrap();
        assert_eq!(std::fs::read_link(shims.join("gcc-13")).unwrap(), target());
        for name in SHIM_NAMES {
            assert!(
                is_symlink(&shims.join(name)),
                "{name} must still be installed"
            );
        }
        assert_eq!(
            std::fs::read_dir(&shims).unwrap().count(),
            SHIM_NAMES.len() + 2,
            "a canonical name given again is linked once"
        );
    }

    #[test]
    fn extra_name_that_is_not_a_compiler_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        let err = super::install_shims_named(&shims, false, &["gcc-ar".into()]).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("gcc-ar"), "{msg}");
        assert!(msg.contains("not a compiler name"), "{msg}");
        assert!(!shims.exists(), "a rejected name must not create the farm");
    }

    #[test]
    fn empty_dir_is_not_ready() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            !super::shim_dir_is_ready(dir.path(), &[]),
            "an empty directory must not count as an installed farm"
        );
    }

    #[test]
    fn install_makes_the_dir_ready_and_a_wrong_target_does_not() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        install_shims(&shims, false).unwrap();
        assert!(
            super::shim_dir_is_ready(&shims, &[]),
            "the installer must produce a farm that init treats as already done"
        );

        let not_kache = dir.path().join("other/not-kache");
        std::fs::create_dir_all(not_kache.parent().unwrap()).unwrap();
        std::fs::write(&not_kache, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&not_kache, std::fs::Permissions::from_mode(0o755)).unwrap();
        for name in SHIM_NAMES {
            std::fs::remove_file(shims.join(name)).unwrap();
            std::os::unix::fs::symlink(&not_kache, shims.join(name)).unwrap();
        }
        assert!(
            !super::shim_dir_is_ready(&shims, &[]),
            "links that do not point at this kache must not look ready"
        );
    }

    /// A compiler version installed after the farm was made leaves it not
    /// ready, so a rerun of `kache init` links it.
    #[test]
    fn a_versioned_compiler_the_farm_lacks_makes_it_not_ready() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        let extra = ["clang-19".to_string()];
        install_shims(&shims, false).unwrap();
        assert!(!super::shim_dir_is_ready(&shims, &extra));

        super::install_shims_named(&shims, false, &extra).unwrap();
        assert_eq!(
            std::fs::read_link(shims.join("clang-19")).unwrap(),
            target()
        );
        assert!(super::shim_dir_is_ready(&shims, &extra));
    }

    /// A run that skips a real compiler must not mark the directory even when
    /// it created other links there. The marker would hide that compiler from
    /// every kache, so a shim elsewhere on PATH would run a different one.
    #[test]
    fn install_next_to_a_real_compiler_does_not_mark_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        std::fs::create_dir_all(&shims).unwrap();
        let clang = shims.join("clang");
        std::fs::write(&clang, b"#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(&clang, std::fs::Permissions::from_mode(0o755)).unwrap();

        install_shims(&shims, false).unwrap();

        assert!(is_symlink(&shims.join("cc")), "free names are still linked");
        assert!(!has_marker(&shims));
        let exe = std::env::current_exe().unwrap();
        assert_eq!(
            crate::compiler::shim::resolve_real_compiler_on(
                "clang",
                std::slice::from_ref(&shims),
                Some(&exe)
            ),
            Some(clang),
            "the real clang must stay visible to shim resolution"
        );
    }

    /// An inspection failure that is NOT "missing" must surface rather than be
    /// treated as an empty slot.
    #[test]
    fn unreadable_target_directory_is_an_error() {
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("skipping: running as root, mode 000 does not deny access");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        std::fs::create_dir_all(&shims).unwrap();
        std::fs::set_permissions(&shims, std::fs::Permissions::from_mode(0o000)).unwrap();

        let result = install_shims(&shims, false);
        std::fs::set_permissions(&shims, std::fs::Permissions::from_mode(0o755)).unwrap();

        let err = format!("{:#}", result.unwrap_err());
        assert!(
            err.contains("inspecting"),
            "an inspection failure must be reported as such, got: {err}"
        );
    }

    fn path_with_real(dir: &std::path::Path, name: &str) -> std::ffi::OsString {
        let real = dir.join("real");
        std::fs::create_dir_all(&real).unwrap();
        std::fs::write(real.join(name), b"#!/bin/sh\nexit 0\n").unwrap();
        std::fs::set_permissions(real.join(name), std::fs::Permissions::from_mode(0o755)).unwrap();
        std::env::join_paths([real]).unwrap()
    }

    #[test]
    fn a_shim_is_kept_for_a_linked_name_or_a_real_compiler() {
        let dir = tempfile::tempdir().unwrap();
        let path = path_with_real(dir.path(), "gcc-999");
        assert!(super::keeps_shim(&[], &path, "gcc-999"));
        assert!(!super::keeps_shim(&[], &path, "gcc-998"));
        assert!(super::keeps_shim(&["gcc-998".into()], &path, "gcc-998"));
    }

    /// `gcc-999` stands in for a compiler that was upgraded away: no runner
    /// has one on PATH.
    #[test]
    fn a_versioned_shim_with_no_compiler_is_pruned_by_a_rerun() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        let gone = ["gcc-999".to_string()];
        super::install_shims_named(&shims, false, &gone).unwrap();
        assert!(
            super::shim_dir_is_ready(&shims, &gone),
            "a name being linked is kept"
        );
        assert!(
            !super::shim_dir_is_ready(&shims, &[]),
            "init must rerun to remove it"
        );

        super::install_shims_named(&shims, false, &[]).unwrap();
        assert!(std::fs::symlink_metadata(shims.join("gcc-999")).is_err());
        assert!(super::shim_dir_is_ready(&shims, &[]));
    }

    #[test]
    fn doctor_names_versioned_shims_with_no_compiler() {
        let dir = tempfile::tempdir().unwrap();
        let shims = dir.path().join("shims");
        super::install_shims_named(&shims, false, &["gcc-999".into()]).unwrap();

        let check = super::stale_shims_check(&shims, std::ffi::OsStr::new("")).unwrap();
        assert!(!check.pass);
        assert!(check.detail.contains("gcc-999"), "{}", check.detail);
        assert_eq!(check.fix.as_deref(), Some("kache init --shims"));

        let path = path_with_real(dir.path(), "gcc-999");
        assert!(super::stale_shims_check(&shims, &path).is_none());
    }

    fn selection(stability: kache_shims::Stability) -> kache_shims::Selection {
        kache_shims::Selection {
            path: "/opt/homebrew/opt/kache/bin/kache".into(),
            kind: kache_shims::Kind::Homebrew,
            stability,
            reason: "Homebrew's opt link does not reach this binary".into(),
        }
    }

    #[test]
    fn the_report_names_each_outcome() {
        let report = kache_shims::Installed {
            created: vec!["cc".into()],
            repaired: vec!["gcc".into(), "g++".into()],
            refreshed: vec!["clang".into()],
            replaced: vec!["c++".into()],
            current: vec!["clang++".into()],
            skipped: vec!["gcc-13".into()],
            pruned: vec!["gcc-14".into()],
            marked: true,
        };
        let dir = std::path::Path::new("/home/me/shims");
        let lines = super::install_report_lines(
            dir,
            &selection(kache_shims::Stability::InstallerManaged),
            &report,
            true,
        );
        let expected = [
            "Created 1 shim in /home/me/shims -> /opt/homebrew/opt/kache/bin/kache",
            "  cc",
            "Repaired 2 broken shims: gcc, g++",
            "Moved 1 shim off a versioned path: clang",
            "Replaced 1 existing entry: c++",
            "Removed 1 shim with no compiler: gcc-14",
            "Skipped 1 existing entry: gcc-13 (use --force to replace)",
            "",
            "Add it to PATH ahead of your toolchain:",
            "  export PATH=\"/home/me/shims:$PATH\"",
        ];
        assert_eq!(&lines[..expected.len()], expected);
        assert!(lines.last().unwrap().contains("~/.makepkg.conf"));
        let elsewhere = super::install_report_lines(
            dir,
            &selection(kache_shims::Stability::InstallerManaged),
            &report,
            false,
        );
        assert_eq!(&elsewhere[..], &lines[..lines.len() - 1]);
    }

    #[test]
    fn a_rerun_that_changes_nothing_says_the_shims_are_up_to_date() {
        let dir = std::path::Path::new("/home/me/shims");
        let current = kache_shims::Installed {
            current: vec!["cc".into(), "c++".into()],
            marked: true,
            ..Default::default()
        };
        let stable = selection(kache_shims::Stability::InstallerManaged);
        assert_eq!(
            super::install_report_lines(dir, &stable, &current, true),
            ["Shims up to date in /home/me/shims -> /opt/homebrew/opt/kache/bin/kache"]
        );
        let versioned = selection(kache_shims::Stability::Versioned);
        assert_eq!(
            super::install_report_lines(dir, &versioned, &current, true)[1],
            "note: Homebrew's opt link does not reach this binary. Rerun `kache init --shims` after upgrading kache."
        );
        // Any change, or a directory left unmarked, keeps the full report.
        let lists: [fn(&mut kache_shims::Installed) -> &mut Vec<String>; 6] = [
            |r| &mut r.created,
            |r| &mut r.repaired,
            |r| &mut r.refreshed,
            |r| &mut r.replaced,
            |r| &mut r.pruned,
            |r| &mut r.skipped,
        ];
        for list in lists {
            let mut changed = kache_shims::Installed {
                marked: true,
                ..Default::default()
            };
            list(&mut changed).push("gcc".into());
            let lines = super::install_report_lines(dir, &stable, &changed, true);
            assert!(!lines[0].starts_with("Shims up to date"), "{lines:?}");
        }
        let unmarked = kache_shims::Installed::default();
        let lines = super::install_report_lines(dir, &stable, &unmarked, true);
        assert!(lines[0].starts_with("Created 0 shims"), "{lines:?}");
    }

    #[test]
    fn the_report_warns_about_a_versioned_target_and_a_missing_marker() {
        let report = kache_shims::Installed::default();
        let dir = std::path::Path::new("/home/me/shims");
        let lines = super::install_report_lines(
            dir,
            &selection(kache_shims::Stability::Versioned),
            &report,
            true,
        );
        assert_eq!(
            &lines[..3],
            [
                "Created 0 shims in /home/me/shims -> /opt/homebrew/opt/kache/bin/kache",
                "note: Homebrew's opt link does not reach this binary. Rerun `kache init --shims` after upgrading kache.",
                "Left /home/me/shims without a .kache-shims marker: it holds files that are not kache links.",
            ]
        );
    }
}
