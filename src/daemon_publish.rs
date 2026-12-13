//! Publication of compiler outputs handed off by a wrapper.
//!
//! A C compile through a build script runs nearly serially: cc-rs gets the
//! jobserver tokens rustc leaves over, and it cannot start the next file
//! until the wrapper for the previous one exits. Everything the wrapper does
//! after the object is written (staging, the store put, the durability
//! hand-off, the event log) is therefore wall-clock time on the build's
//! critical path. This module lets the wrapper hand that work to the daemon
//! and exit as soon as the daemon has accepted it.
//!
//! A rustc unit takes the same path. Its put reads back every byte of outputs
//! that run to hundreds of megabytes, which on a filesystem whose clone
//! flushes the source (ReFS) costs seconds per unit on the critical path. The
//! wrapper hashes its outputs while they are still cached, links or snapshots
//! them into the handoff directory ([`snapshot_rustc_outputs`]), and sends the
//! hashes and the snapshots' file identities with the request. The daemon
//! stores each snapshot under the wrapper's hash without reading it, only
//! while the snapshot keeps that identity, then does what the wrapper's put
//! would have been followed by ([`crate::wrapper::after_rustc_put`]).
//!
//! The contract:
//! - The wrapper snapshots its outputs into files it owns under the store's
//!   staging directory, drops its own key lock, and sends
//!   [`PublishRequest`]. The daemon takes the key lock itself before it
//!   answers, so a peer computing the same key sees the build as contended
//!   and waits for the commit, as it would for a wrapper that was still
//!   storing.
//! - The daemon answers `ok` only once the job is queued behind that lock.
//!   An atomic receipt resolves lost replies: the daemon renames pending
//!   to accepted before enqueueing; the wrapper can cancel by removing pending.
//!   A refusal before the daemon holds the key falls back to the wrapper.
//!   A cancellation after the daemon has snapshotted and holds the key is
//!   published by the daemon, so a slow snapshot cannot drop the compile.
//!   The cancelled wrapper keeps event ownership; only an accepted receipt
//!   transfers both publication and the event to the daemon.
//! - The daemon owns the handoff files from acceptance on and removes them
//!   once the put has copied them. A daemon that dies with jobs queued loses
//!   those stores, never a build: the compile has already produced its
//!   outputs and returned its exit code.
//! - The compiler never runs in the daemon.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};

use crate::config::Config;
use crate::daemon::{Daemon, Response, UploadJob};
use crate::events::{BuildEvent, EventResult};
use crate::store::file_hash::FileFingerprint;
use crate::store::{BuildClaim, KeyLock, Store};

/// Jobs waiting for the worker past which a C/C++ hand-off is refused and its
/// wrapper publishes itself. A small object takes a few milliseconds, but a
/// large C++ unit (Firefox's `Unified_*.cpp`) takes much longer, so a big
/// build can end with this many queued. A rustc hand-off is never refused for
/// the backlog. Whatever is queued at shutdown is drained (see
/// [`drain_publications`]).
pub(crate) const PUBLISH_QUEUE_CAPACITY: usize = 256;

/// How long shutdown waits for the publish worker to finish another job
/// before it gives up on the rest of the queue.
pub(crate) const PUBLISH_DRAIN_STALL: Duration = Duration::from_secs(10);

/// How long a wrapper waits for the daemon to accept a hand-off. The daemon's
/// side of it is a file lock and a channel send; anything slower means the
/// daemon is busy and the wrapper is better off doing the work.
pub(crate) const PUBLISH_HANDOFF_TIMEOUT: Duration = Duration::from_millis(25);

/// [`PUBLISH_HANDOFF_TIMEOUT`] for a rustc unit. The daemon does the same
/// work to accept it, but what the wait saves is larger: the put of a rustc
/// unit reads back every byte of outputs that run to hundreds of megabytes,
/// which takes from tens of milliseconds to tens of seconds, against a few
/// milliseconds for an object file. A wrapper waits this long at most when
/// the daemon is slow to answer, and stores the unit itself after it.
pub(crate) const RUSTC_HANDOFF_TIMEOUT: Duration = Duration::from_millis(250);

/// Name of the directory under the store's staging area that holds files a
/// wrapper handed to the daemon.
pub(crate) const HANDOFF_DIR: &str = "handoff";

/// One output the wrapper snapshotted for the daemon.
pub(crate) use kache_protocol::HandoffFile;

/// A wrapper's request that the daemon store a compile it has finished.
pub(crate) use kache_protocol::{PublishKind, PublishRequest, RustcPostPut, RustcPublish};

/// A preprocess memo as the wrapper captured it: the fingerprints and
/// content hashes of everything the compile read, under the key of its
/// arguments. Each input carries the time it was observed, and the store
/// records its stamp only if the stamp had settled by then.
pub(crate) use kache_protocol::CcMemoHandoff;

/// Convert observed inputs at the application boundary; the wire crate owns no store.
pub(crate) fn memo_input_for_wire(
    input: &crate::cache_key::CcPreprocessMemoInput,
) -> kache_protocol::CcPreprocessMemoInput {
    kache_protocol::CcPreprocessMemoInput {
        name: input.name.clone(),
        fingerprint: fingerprint_for_wire(&input.fingerprint),
        content: input.content.clone(),
        mapped: input.mapped.clone(),
        observed_ns: input.observed_ns,
    }
}

fn memo_input_from_wire(
    input: &kache_protocol::CcPreprocessMemoInput,
) -> crate::cache_key::CcPreprocessMemoInput {
    crate::cache_key::CcPreprocessMemoInput {
        name: input.name.clone(),
        fingerprint: fingerprint_from_wire(&input.fingerprint),
        content: input.content.clone(),
        mapped: input.mapped.clone(),
        observed_ns: input.observed_ns,
    }
}

fn fingerprint_for_wire(fingerprint: &FileFingerprint) -> kache_protocol::FileFingerprint {
    kache_protocol::FileFingerprint {
        path: fingerprint.path.clone(),
        size: fingerprint.size,
        mtime_ns: fingerprint.mtime_ns,
        ctime_ns: fingerprint.ctime_ns,
        inode: fingerprint.inode,
        refs_id: fingerprint.refs_id,
    }
}

fn fingerprint_from_wire(fingerprint: &kache_protocol::FileFingerprint) -> FileFingerprint {
    FileFingerprint {
        path: fingerprint.path.clone(),
        size: fingerprint.size,
        mtime_ns: fingerprint.mtime_ns,
        ctime_ns: fingerprint.ctime_ns,
        inode: fingerprint.inode,
        refs_id: fingerprint.refs_id,
    }
}

/// The identity of the file at `path`, when the platform gives one that
/// stands for its bytes: a file ID and a change time.
fn file_identity(path: &Path) -> Result<FileFingerprint> {
    let identity = FileFingerprint::from_path(path)?;
    anyhow::ensure!(
        crate::store::file_hash::file_stamp_memo_eligible(identity.inode, identity.refs_id, true),
        "{} has no file identity",
        path.display()
    );
    Ok(identity)
}

/// Whether `now` is the file `then` was, with the same bytes: the same file
/// ID, size, modification and change time.
fn same_identity(now: &FileFingerprint, then: &FileFingerprint) -> bool {
    same_bytes_stamp(now, then) && now.ctime_ns == then.ctime_ns
}

/// Whether the file at `path`, now `now`, still holds the bytes hashed as
/// `hash` when it was `then`: the same identity, or the same file ID, size and
/// modification time with only the change time moved (a new hardlink to the
/// file moves it, as Cargo's uplift of an output does) and a digest equal to
/// `hash`. Only that second case reads the file.
fn holds_hashed_bytes(
    path: &Path,
    now: &FileFingerprint,
    then: &FileFingerprint,
    hash: &str,
) -> bool {
    same_identity(now, then)
        || (same_bytes_stamp(now, then)
            && crate::store::file_hash::hash_file(path).is_ok_and(|digest| digest == hash))
}

/// [`same_identity`] without the change time, which a new hardlink to the
/// file moves.
fn same_bytes_stamp(now: &FileFingerprint, then: &FileFingerprint) -> bool {
    now.inode == then.inode
        && now.refs_id == then.refs_id
        && now.size == then.size
        && now.mtime_ns == then.mtime_ns
}

/// A handed-off file no longer had the identity it had when its wrapper
/// hashed it; nothing of its entry was published.
#[derive(Debug)]
struct HandoffChanged {
    store_name: String,
}

impl std::fmt::Display for HandoffChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} changed after it was hashed for the hand-off",
            self.store_name
        )
    }
}

impl std::error::Error for HandoffChanged {}

/// A job the handler accepted: the request plus the key lock it holds.
pub(crate) struct PublishJob {
    request: PublishRequest,
    owns_event: bool,
    /// Held until the job is stored, so a peer compiling the same key waits
    /// for the worker to reach this job. It is the one descriptor a queued
    /// job keeps open. The queue holds jobs only while the worker trails the
    /// build, and the daemon raises its open-file limit to the hard limit at
    /// start, so [`crate::daemon_capacity`] budgets descriptors for
    /// pipelines only.
    _lock: KeyLock,
}

/// The daemon's publish queue: a channel drained by one blocking worker with
/// its own store connection.
pub(crate) struct PublishQueue {
    tx: std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<PublishJob>>>,
    progress: Arc<PublishProgress>,
}

/// Accepted jobs not yet published, jobs published so far, and when each job
/// still waiting for the worker was queued. Shutdown reads them after the
/// daemon itself is gone, so they live apart from it.
#[derive(Default)]
pub(crate) struct PublishProgress {
    pending: std::sync::atomic::AtomicUsize,
    done: std::sync::atomic::AtomicU64,
    /// Oldest first, in the channel's order: [`Self::enqueue`] sends and
    /// pushes under this lock, and the worker pops one per job it takes.
    queued: std::sync::Mutex<std::collections::VecDeque<std::time::Instant>>,
}

/// Jobs waiting for the worker, and how long the oldest of them has waited.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Backlog {
    pub(crate) jobs: usize,
    pub(crate) oldest_ms: u64,
}

impl PublishProgress {
    pub(crate) fn pending(&self) -> usize {
        self.pending.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn done(&self) -> u64 {
        self.done.load(std::sync::atomic::Ordering::Acquire)
    }

    fn accepted(&self) {
        self.pending
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    fn finished(&self) {
        self.pending
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.done.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    fn queued(&self) -> std::sync::MutexGuard<'_, std::collections::VecDeque<std::time::Instant>> {
        self.queued
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Send `job` to the worker and count it as accepted, or hand it back if
    /// the worker is gone.
    fn enqueue(
        &self,
        tx: &tokio::sync::mpsc::UnboundedSender<PublishJob>,
        job: PublishJob,
    ) -> std::result::Result<(), Box<PublishJob>> {
        let mut queued = self.queued();
        tx.send(job).map_err(|returned| Box::new(returned.0))?;
        queued.push_back(std::time::Instant::now());
        self.accepted();
        Ok(())
    }

    /// The worker took the oldest queued job.
    fn taken(&self) {
        self.queued().pop_front();
    }

    pub(crate) fn backlog(&self) -> Backlog {
        let queued = self.queued();
        Backlog {
            jobs: queued.len(),
            oldest_ms: queued
                .front()
                .map_or(0, |queued| queued.elapsed().as_millis() as u64),
        }
    }
}

impl PublishQueue {
    pub(crate) fn new() -> Self {
        Self {
            tx: std::sync::Mutex::new(None),
            progress: Arc::new(PublishProgress::default()),
        }
    }

    pub(crate) fn progress(&self) -> Arc<PublishProgress> {
        Arc::clone(&self.progress)
    }

    pub(crate) fn set_sender(&self, tx: tokio::sync::mpsc::UnboundedSender<PublishJob>) {
        if let Ok(mut slot) = self.tx.lock() {
            *slot = Some(tx);
        }
    }

    fn sender(&self) -> Option<tokio::sync::mpsc::UnboundedSender<PublishJob>> {
        self.tx.lock().ok().and_then(|slot| slot.clone())
    }

    /// Drop the sender so the worker drains what is queued and exits.
    pub(crate) fn close(&self) {
        if let Ok(mut slot) = self.tx.lock() {
            slot.take();
        }
    }
}

/// Where a wrapper snapshots outputs it hands to the daemon.
pub(crate) fn handoff_dir(config: &Config) -> PathBuf {
    config.store_dir().join("staging").join(HANDOFF_DIR)
}

/// Whether `path` is one the daemon may ingest: an absolute path under this
/// store's handoff directory, with no `..` to walk out of it.
fn handoff_path_is_owned(config: &Config, path: &Path) -> bool {
    path.is_absolute()
        && path.starts_with(handoff_dir(config))
        && !path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
}

/// Why a hand-off was refused, in the response's error text. The wrapper only
/// needs to know it was refused; the text is for `kache daemon` logs.
fn refused(reason: &str) -> Response {
    Response::err(format!("{REFUSED}{reason}"))
}

const REFUSED: &str = "publish refused: ";

/// The wrapper's budget ran out before the daemon copied its files, so it
/// cancelled, removed them and stores the compile itself. Under load this is
/// routine and only logged at debug level (#1362).
const WITHDRAWN: &str = "the wrapper withdrew the hand-off first";

/// Whether a failed request's `error` is a refusal the wrapper recovers from
/// on its own, so the daemon need not warn about it.
pub(crate) fn refusal_is_routine(error: &str) -> bool {
    error.strip_prefix(REFUSED) == Some(WITHDRAWN)
}

/// The wrapper removes its receipt before the files it sent, so a snapshot
/// that found a file missing while the receipt is also gone lost that race.
fn handoff_withdrawn(request: &PublishRequest, error: &anyhow::Error) -> bool {
    receipt_cancelled(error)
        && receipt_paths(request)
            .is_ok_and(|(pending, _)| std::fs::symlink_metadata(pending).is_err())
}

impl Daemon {
    /// Accept a wrapper's hand-off if the key can be claimed and, for a C/C++
    /// object, the queue has room. Claiming happens before the answer: from
    /// the wrapper's return onwards a peer must see the key as contended, not
    /// absent.
    pub(crate) async fn handle_publish(self: &Arc<Self>, request: PublishRequest) -> Response {
        if !crate::cache_key::is_valid_cache_key(&request.cache_key) {
            return refused("invalid cache key");
        }
        if request.files.is_empty() {
            return refused("no files");
        }
        if request.rustc().is_some()
            && request
                .files
                .iter()
                .any(|file| file.hash.is_none() || file.identity.is_none())
        {
            return refused("a rustc hand-off without a hash and an identity for every file");
        }
        let config = self.config().clone();
        if let Some(file) = request
            .files
            .iter()
            .find(|file| !handoff_path_is_owned(&config, Path::new(&file.path)))
        {
            return refused(&format!("{} is outside the handoff directory", file.path));
        }
        let tx = match self.publish_queue().sender() {
            Some(tx) if !tx.is_closed() => tx,
            _ => return refused("queue closed"),
        };
        if backlog_refuses(&request, &self.publish_queue().progress) {
            return refused("queue full");
        }
        let key = request.cache_key.clone();
        let daemon = Arc::clone(self);
        let claim =
            tokio::task::spawn_blocking(move || daemon.with_store(|store| store.claim_build(&key)))
                .await;
        let lock = match claim {
            Ok(Ok(BuildClaim::Acquired(lock))) => lock,
            Ok(Ok(BuildClaim::Committed(_))) => return refused("already committed"),
            Ok(Ok(BuildClaim::Contended)) => return refused("key contended"),
            Ok(Err(error)) => return refused(&format!("claim failed: {error:#}")),
            Err(error) => return refused(&format!("claim task failed: {error}")),
        };
        // Own separate links before acknowledging. A client may time out
        // after acceptance and remove every path it sent us.
        let claimed = tokio::task::spawn_blocking(move || {
            let owned =
                match snapshot_handoff_files(&config, request_prefix(&request), &request.files) {
                    Ok(owned) => owned,
                    Err(error) if handoff_withdrawn(&request, &error) => return Ok(None),
                    Err(error) => return Err(error),
                };
            // Rename and client cancellation race on the same pending file.
            // Exactly one wins, even if the socket reply is lost. A missing
            // receipt means the wrapper already gave up. It publishes only if
            // it can take the key back, so keep these snapshots and the claim.
            let owns_event = match accept_receipt(&request) {
                Ok(()) => true,
                Err(error) if receipt_cancelled(&error) => false,
                Err(error) => {
                    remove_handoff_files(&owned);
                    return Err(error);
                }
            };
            remove_handoff_files(&request.files);
            let mut request = request;
            request.files = owned;
            settle_identities(&mut request.files);
            Ok::<_, anyhow::Error>(Some(PublishJob {
                request,
                owns_event,
                _lock: lock,
            }))
        })
        .await;
        let job = match claimed {
            Ok(Ok(Some(job))) => job,
            Ok(Ok(None)) => return refused(WITHDRAWN),
            Ok(Err(error)) => return refused(&format!("snapshot failed: {error:#}")),
            Err(error) => return refused(&format!("snapshot task failed: {error}")),
        };
        match self.publish_queue().progress.enqueue(&tx, job) {
            Ok(()) => Response::ok(),
            Err(job) => {
                discard_handoff_files(&job.request);
                refused("queue closed")
            }
        }
    }
}

/// A request [`enqueue_in_process`] did not queue, with what it held.
pub(crate) struct InProcessRefusal {
    pub(crate) request: PublishRequest,
    pub(crate) lock: KeyLock,
    pub(crate) reason: String,
}

/// Queue a compile the daemon ran itself, under the key lock its pipeline
/// holds. The request's files are already its own snapshots, so there is no
/// receipt and no second snapshot: the job takes them and the lock as they
/// are. Refused for the same reasons as [`Daemon::handle_publish`] (the queue
/// closed, or full for a C/C++ object), handing both back so the pipeline
/// stores the compile itself.
pub(crate) fn enqueue_in_process(
    daemon: &Arc<Daemon>,
    request: PublishRequest,
    lock: KeyLock,
) -> std::result::Result<(), Box<InProcessRefusal>> {
    let refuse = |request, lock, reason: &str| {
        Err(Box::new(InProcessRefusal {
            request,
            lock,
            reason: reason.to_owned(),
        }))
    };
    let tx = match daemon.publish_queue().sender() {
        Some(tx) if !tx.is_closed() => tx,
        _ => return refuse(request, lock, "queue closed"),
    };
    let progress = daemon.publish_queue().progress();
    if backlog_refuses(&request, &progress) {
        return refuse(request, lock, "queue full");
    }
    let job = PublishJob {
        request,
        owns_event: true,
        _lock: lock,
    };
    progress.enqueue(&tx, job).or_else(|job| {
        let PublishJob { request, _lock, .. } = *job;
        refuse(request, _lock, "queue closed")
    })
}

/// Whether the backlog refuses `request`: a C/C++ object once
/// [`PUBLISH_QUEUE_CAPACITY`] jobs are waiting. A rustc unit is always queued.
fn backlog_refuses(request: &PublishRequest, progress: &PublishProgress) -> bool {
    request.rustc().is_none() && progress.backlog().jobs >= PUBLISH_QUEUE_CAPACITY
}

/// Prefix of a request directory under the handoff directory, by kind.
fn request_prefix(request: &PublishRequest) -> &'static str {
    match request.kind {
        PublishKind::Cc => CC_PREFIX,
        PublishKind::Rustc(_) => RUSTC_PREFIX,
    }
}

const CC_PREFIX: &str = "cc-";
const RUSTC_PREFIX: &str = "rustc-";

/// Wait for the publish worker to drain the queue after [`PublishQueue::close`].
///
/// There is no fixed budget: a large build can end with a full queue of big
/// objects that take minutes to publish, and each job left behind is an
/// entry the next build compiles again. The wait ends when the worker exits,
/// or when it has finished nothing for `stall`, which means it is wedged.
/// Returns how many accepted jobs were left unpublished.
pub(crate) async fn drain_publications(
    mut done: tokio::sync::oneshot::Receiver<()>,
    progress: &PublishProgress,
    stall: Duration,
) -> usize {
    let tick = stall.min(Duration::from_secs(1));
    let mut last_done = progress.done();
    let mut last_change = tokio::time::Instant::now();
    loop {
        // Each pass ends within a tick of the last check, and a check past
        // `stall` returns, so the wait never runs far past the window. A
        // hang would otherwise read as a slow drain.
        debug_assert!(
            last_change.elapsed() < stall * 10 + tick,
            "drain kept waiting past its stall window"
        );
        match tokio::time::timeout(tick, &mut done).await {
            Ok(_) => return progress.pending(),
            Err(_) => {
                let now_done = progress.done();
                if now_done != last_done {
                    // The count only grows; a change that is not growth
                    // would keep the stall clock from ever running out.
                    debug_assert!(now_done > last_done, "publish progress went backwards");
                    last_done = now_done;
                    last_change = tokio::time::Instant::now();
                } else if last_change.elapsed() >= stall {
                    return progress.pending();
                }
            }
        }
    }
}

/// Run [`run_publish_worker`] on a thread of its own. The receiver resolves
/// once the worker has drained the queue and exited, and the caller bounds
/// that wait. A plain thread rather than `spawn_blocking`: a worker wedged in
/// a put must not hold up the runtime's teardown.
pub(crate) fn spawn_publish_worker(
    daemon: Arc<Daemon>,
    rx: tokio::sync::mpsc::UnboundedReceiver<PublishJob>,
) -> std::io::Result<tokio::sync::oneshot::Receiver<()>> {
    let runtime = tokio::runtime::Handle::current();
    let (done_tx, done) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("kache-publish".to_string())
        .spawn(move || {
            // Uploads are queued through the runtime (see `enqueue_upload`).
            let _runtime = runtime.enter();
            run_publish_worker(daemon, rx);
            let _ = done_tx.send(());
        })?;
    Ok(done)
}

/// Run the publish worker until the queue closes and drains. Blocking, with
/// its own store connection so the daemon's shared store mutex never waits
/// on a put.
pub(crate) fn run_publish_worker(
    daemon: Arc<Daemon>,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<PublishJob>,
) {
    let progress = daemon.publish_queue().progress();
    let config = daemon.config().clone();
    let store = match Store::open(&config) {
        Ok(store) => store,
        Err(error) => {
            tracing::warn!("publish worker could not open the store: {error:#}; hand-offs refused");
            daemon.publish_queue().close();
            // Drain so accepted jobs release their locks and files.
            while let Some(job) = rx.blocking_recv() {
                progress.taken();
                discard_handoff_files(&job.request);
                progress.finished();
            }
            return;
        }
    };
    while let Some(job) = rx.blocking_recv() {
        progress.taken();
        publish_one(&daemon, &config, &store, job);
    }
}

/// Store one handed-off compile, log its event, and release what the job
/// held. Store failures are logged and included in events owned by the daemon;
/// none of them can reach a build.
fn publish_one(daemon: &Arc<Daemon>, config: &Config, store: &Store, job: PublishJob) {
    let PublishJob {
        request,
        owns_event,
        _lock,
    } = job;
    let store_started = std::time::Instant::now();
    let files: Vec<(PathBuf, String)> = request
        .files
        .iter()
        .map(|file| (PathBuf::from(&file.path), file.store_name.clone()))
        .collect();
    let bytes_before = StoreBytes::snapshot();
    let mut event = request.event.clone();
    let put = match request.rustc() {
        None => store.put_with_compile_time_independent(
            &request.cache_key,
            &request.crate_name,
            &[],
            &[],
            &request.target,
            "",
            &files,
            &request.stdout,
            &request.stderr,
            request.compile_time_ms,
        ),
        Some(rustc) => put_rustc(store, &request, rustc, &files),
    };
    // As after a wrapper's put: a size check after a stored entry, recovery
    // after one refused for lack of space.
    crate::wrapper::after_store(config, store, put.as_ref().err());
    match put {
        Ok(put) => {
            event.result = if put.is_full_dup() {
                EventResult::Dup
            } else {
                EventResult::Miss
            };
            event.store_output_blobs = put.output_blobs;
            event.store_duplicate_blobs = put.duplicate_blobs;
            event.store_new_blobs = put.new_blobs;
            bytes_before.charge(&mut event);
            if let Some(memo) = &request.memo
                && let Err(error) = store.file_hash_cache().put_cc_preprocess_memo_inputs(
                    &memo.memo_key,
                    &memo.preprocessed_hash,
                    &memo
                        .inputs
                        .iter()
                        .map(memo_input_from_wire)
                        .collect::<Vec<_>>(),
                )
            {
                tracing::debug!("daemon could not record the cc memo: {error}");
            }
            match request.rustc() {
                None if request.publishes_to_remote && config.remote.is_some() => {
                    enqueue_upload(daemon, config, &request.cache_key, &request.crate_name);
                }
                None => {}
                Some(rustc) => after_rustc_put(daemon, config, store, &request, rustc, true),
            }
        }
        Err(error) => {
            event.store_error = crate::wrapper::store_error_for_event(&error);
            if error.downcast_ref::<HandoffChanged>().is_some() {
                tracing::warn!(
                    "daemon dropped the hand-off of {}: {}",
                    request.crate_name,
                    event.store_error
                );
            } else {
                tracing::warn!(
                    "daemon could not store the {} entry for {}: {}",
                    request_prefix(&request).trim_end_matches('-'),
                    request.crate_name,
                    event.store_error
                );
            }
            if let Some(rustc) = request.rustc() {
                after_rustc_put(daemon, config, store, &request, rustc, false);
            }
        }
    }
    // This work overlaps later compiles. Keep it out of the wrapper's
    // synchronous store phase and report it separately.
    event.daemon_store_ms = store_started.elapsed().as_millis() as u64;
    event.store_handed_off = true;
    let backlog = daemon.publish_queue().progress.backlog();
    event.daemon_store_queue = backlog.jobs as u64;
    event.daemon_store_queue_age_ms = backlog.oldest_ms;
    // The put has its own copy (staged then published); the snapshots are
    // done. Drop the lock only after the files are gone: a peer that takes
    // the key next must find a committed entry, and nothing of ours left.
    discard_handoff_files(&request);
    // The removal is the last change to the outputs' change time here.
    if request.rustc().is_some() {
        seed_live_outputs(store, &request.files);
    }
    if owns_event {
        crate::wrapper::write_event(config, &event);
    }
    drop(_lock);
    daemon.publish_queue().progress.finished();
}

fn discard_handoff_files(request: &PublishRequest) {
    remove_handoff_files(&request.files);
}

/// The rustc put of a handed-off unit, under the hashes the wrapper took. Each
/// file must hold the hashed bytes before the put ([`holds_hashed_bytes`]), or
/// the job fails with [`HandoffChanged`]; the checks after that start from
/// its identity at that point. Once the store has staged a file, by hardlink,
/// reflink or copy, the file must still have its file ID, size and
/// modification time, and the staged copy its size: an unchanged hand-off
/// file means the staged copy holds the hashed bytes. A hardlink moves the
/// change time, so that check leaves it out, and it never compares a staged
/// copy's file ID, which is a new file's for a reflink or copy.
fn put_rustc(
    store: &Store,
    request: &PublishRequest,
    rustc: &RustcPublish,
    files: &[(PathBuf, String)],
) -> Result<crate::store::StorePutResult> {
    let changed = |file: &HandoffFile| {
        anyhow::Error::new(HandoffChanged {
            store_name: file.store_name.clone(),
        })
    };
    let now = |file: &HandoffFile| FileFingerprint::from_path(Path::new(&file.path));
    let mut hashes = Vec::with_capacity(request.files.len());
    let mut identities = Vec::with_capacity(request.files.len());
    for file in &request.files {
        let (Some(hash), Some(identity)) = (&file.hash, &file.identity) else {
            return Err(changed(file));
        };
        let identity = fingerprint_from_wire(identity);
        let Some(current) = now(file)
            .ok()
            .filter(|current| holds_hashed_bytes(Path::new(&file.path), current, &identity, hash))
        else {
            return Err(changed(file));
        };
        hashes.push(hash.clone());
        identities.push(current);
    }
    let unchanged = |index: usize, staged_size: u64| {
        let file = &request.files[index];
        if staged_unchanged(Path::new(&file.path), &identities[index], staged_size) {
            Ok(())
        } else {
            Err(changed(file))
        }
    };
    store.put_rustc_hashed(
        &request.cache_key,
        &request.crate_name,
        &rustc.crate_types,
        &rustc.features,
        &request.target,
        &rustc.profile,
        files,
        &crate::store::OutputHashes {
            hashes: &hashes,
            unchanged: &unchanged,
        },
        &request.stdout,
        &request.stderr,
        request.compile_time_ms,
        rustc.rustc_version.as_deref(),
    )
}

/// Whether the store's staged copy of the hand-off file at `path` holds the
/// bytes hashed under `identity`: the copy has the hashed size, and the file
/// kept its file ID, size and modification time through the staging. A write
/// during a clone or copy, which the store's copy lets through, moves the
/// modification time and fails this.
fn staged_unchanged(path: &Path, identity: &FileFingerprint, staged_size: u64) -> bool {
    u64::try_from(identity.size) == Ok(staged_size)
        && FileFingerprint::from_path(path).is_ok_and(|now| same_bytes_stamp(&now, identity))
}

/// What the wrapper would have done after its own put of a rustc unit.
fn after_rustc_put(
    daemon: &Arc<Daemon>,
    config: &Config,
    store: &Store,
    request: &PublishRequest,
    rustc: &RustcPublish,
    stored: bool,
) {
    crate::wrapper::after_rustc_put(
        config,
        store,
        crate::wrapper::PutHost::Daemon(daemon),
        &request.cache_key,
        &request.crate_name,
        stored,
        request.publishes_to_remote,
        &rustc.post_put,
    );
}

/// Queue the entry for upload the way the wrapper would have: a durable
/// intent first, then the daemon's own upload pipeline.
pub(crate) fn enqueue_upload(
    daemon: &Arc<Daemon>,
    config: &Config,
    cache_key: &str,
    crate_name: &str,
) {
    if config.remote_readonly {
        daemon.warn_readonly_upload_skipped();
        return;
    }
    let job = UploadJob {
        key: cache_key.to_owned(),
        entry_dir: config
            .store_dir()
            .join(cache_key)
            .to_string_lossy()
            .into_owned(),
        crate_name: crate_name.to_owned(),
        client_epoch: 0,
        client_version: Some(crate::VERSION.to_owned()),
    };
    let daemon = Arc::clone(daemon);
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        let response = handle.block_on(daemon.handle_upload(&job));
        if let Some(error) = response.error {
            tracing::debug!("upload of {crate_name} not queued: {error}");
        }
    }
}

/// Bytes recorded on the publication thread. Remote imports may run on
/// other threads at the same time and must not be charged to this job.
struct StoreBytes {
    reflinked: u64,
    hardlinked: u64,
    copied: u64,
    cross_device: u64,
    permission: u64,
    ineligible: u64,
    other: u64,
}

impl StoreBytes {
    fn snapshot() -> Self {
        let bytes = crate::opcounts::store_thread_bytes();
        Self {
            reflinked: bytes.reflinked,
            hardlinked: bytes.hardlinked,
            copied: bytes.copied,
            cross_device: bytes.copy_cross_device,
            permission: bytes.copy_permission,
            ineligible: bytes.copy_ineligible,
            other: bytes.copy_other,
        }
    }

    fn charge(&self, event: &mut BuildEvent) {
        let now = Self::snapshot();
        event.store_reflinked_bytes = now.reflinked.saturating_sub(self.reflinked);
        event.store_hardlinked_bytes = now.hardlinked.saturating_sub(self.hardlinked);
        event.store_copied_bytes = now.copied.saturating_sub(self.copied);
        event.store_copy_cross_device_bytes = now.cross_device.saturating_sub(self.cross_device);
        event.store_copy_permission_bytes = now.permission.saturating_sub(self.permission);
        event.store_copy_ineligible_bytes = now.ineligible.saturating_sub(self.ineligible);
        event.store_copy_other_bytes = now.other.saturating_sub(self.other);
    }
}

// ── Wrapper side ─────────────────────────────────────────────────

/// Outcome of offering a compile to the daemon.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Handoff {
    /// The daemon holds the key and will publish; the wrapper is done.
    Accepted,
    /// The wrapper publishes itself; `reason` is for the debug log.
    Declined(String),
}

/// Offer `request` to the daemon. Bounded by [`PUBLISH_HANDOFF_TIMEOUT`], or
/// [`RUSTC_HANDOFF_TIMEOUT`] for a rustc unit: a daemon that is slow to
/// answer is one the wrapper should not wait for.
pub(crate) fn hand_off_publish(config: &Config, request: &PublishRequest) -> Handoff {
    hand_off_publish_within(config, request, handoff_budget(&request.kind))
}

/// How long a wrapper waits for the daemon to accept a hand-off of `kind`.
fn handoff_budget(kind: &PublishKind) -> Duration {
    match kind {
        PublishKind::Cc => PUBLISH_HANDOFF_TIMEOUT,
        PublishKind::Rustc(_) => RUSTC_HANDOFF_TIMEOUT,
    }
}

/// [`hand_off_publish`] with the wait for the daemon supplied.
pub(crate) fn hand_off_publish_within(
    config: &Config,
    request: &PublishRequest,
    budget: Duration,
) -> Handoff {
    let _trace = crate::phase_trace::phase("store_handoff");
    let socket = config.socket_path();
    #[cfg(unix)]
    if !socket.exists() {
        return Handoff::Declined("no daemon socket".to_string());
    }
    let receipt = match HandoffReceipt::new(request) {
        Ok(receipt) => receipt,
        Err(error) => return Handoff::Declined(format!("creating handoff receipt: {error:#}")),
    };
    let reply = send_handoff(&socket, request, budget);
    finish_handoff(&receipt, reply)
}

/// The wrapper owns the receipt directory until it has resolved the socket
/// result. The daemon atomically renames pending to accepted before enqueueing.
/// Removing pending cancels a late handler, so it cannot publish after fallback.
struct HandoffReceipt {
    pending: PathBuf,
    accepted: PathBuf,
}

fn receipt_paths(request: &PublishRequest) -> Result<(PathBuf, PathBuf)> {
    let parent = request
        .files
        .first()
        .and_then(|file| Path::new(&file.path).parent())
        .context("handoff has no snapshot directory")?;
    Ok((parent.join("pending"), parent.join("accepted")))
}

impl HandoffReceipt {
    fn new(request: &PublishRequest) -> Result<Self> {
        let (pending, accepted) = receipt_paths(request)?;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&pending)?;
        Ok(Self { pending, accepted })
    }
}

impl Drop for HandoffReceipt {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.pending);
        let _ = std::fs::remove_file(&self.accepted);
        if let Some(parent) = self.pending.parent() {
            let _ = std::fs::remove_dir(parent);
        }
    }
}

fn accept_receipt(request: &PublishRequest) -> Result<()> {
    let (pending, accepted) = receipt_paths(request)?;
    std::fs::rename(pending, accepted).context("handoff cancelled before acceptance")
}

/// The wrapper removes `pending` to cancel. `rename` then fails with
/// [`std::io::ErrorKind::NotFound`]. Every other failure still has a receipt
/// the wrapper may publish from, so the daemon must release the key.
fn receipt_cancelled(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound)
    })
}

fn finish_handoff(receipt: &HandoffReceipt, reply: Result<String>) -> Handoff {
    match std::fs::remove_file(&receipt.pending) {
        Ok(()) => {
            let reason = match reply {
                Ok(line) => match serde_json::from_str::<Response>(&line) {
                    Ok(response) => response.error.unwrap_or_else(|| {
                        "daemon replied without accepting the receipt".to_string()
                    }),
                    Err(error) => format!("unreadable daemon reply: {error}"),
                },
                Err(error) => format!("{error:#}"),
            };
            Handoff::Declined(reason)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // The daemon won the rename, and owns both publication and event.
            // The socket reply is no longer needed to establish ownership.
            if receipt.accepted.exists() {
                Handoff::Accepted
            } else {
                Handoff::Declined("handoff receipt disappeared".to_string())
            }
        }
        Err(error) => {
            // Cancellation could not be established. Leave this optional put
            // to the daemon instead of racing it with a second publication.
            tracing::debug!("could not cancel handoff receipt: {error}");
            Handoff::Accepted
        }
    }
}

/// Bound connection, writes, and reads by the same deadline. The general
/// daemon client only bounds reads and can spend seconds sending a memo to
/// a stalled daemon.
#[cfg(unix)]
fn send_handoff(socket: &Path, request: &PublishRequest, budget: Duration) -> Result<String> {
    use interprocess::local_socket::{ConnectOptions, traits::Stream as _};
    use std::io::{Read, Write};
    let deadline = std::time::Instant::now() + budget;
    let remaining = || -> std::io::Result<Duration> {
        deadline
            .checked_duration_since(std::time::Instant::now())
            .filter(|duration| !duration.is_zero())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::TimedOut, "handoff deadline"))
    };
    let mut line = serde_json::to_vec(&wire_request(request))?;
    line.push(b'\n');
    let mut stream = ConnectOptions::new()
        .name(crate::transport::socket_name(socket)?)
        .wait_mode(interprocess::ConnectWaitMode::Timeout(remaining()?))
        .connect_sync()?;
    let mut pending = line.as_slice();
    while !pending.is_empty() {
        peer_may_have_closed(stream.set_send_timeout(Some(remaining()?)))?;
        let written = stream.write(pending)?;
        anyhow::ensure!(written != 0, "daemon closed during handoff write");
        pending = &pending[written..];
    }
    let mut response = Vec::new();
    loop {
        peer_may_have_closed(stream.set_recv_timeout(Some(remaining()?)))?;
        let mut buffer = [0; 1024];
        let read = stream.read(&mut buffer)?;
        anyhow::ensure!(read != 0, "daemon closed before handoff reply");
        response.extend_from_slice(&buffer[..read]);
        anyhow::ensure!(response.len() <= 8192, "oversized handoff reply");
        if response.contains(&b'\n') {
            return Ok(String::from_utf8(response)?);
        }
    }
}

/// A socket timeout that could not be set because the daemon already closed
/// its end. macOS reports that as EINVAL from `setsockopt`; the write or
/// read that follows then reports the close as what it is, instead of the
/// handoff failing with "Invalid argument". The timeouts passed here are
/// never zero, so EINVAL has no other cause.
#[cfg(unix)]
fn peer_may_have_closed(result: std::io::Result<()>) -> std::io::Result<()> {
    match result {
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => Ok(()),
        other => other,
    }
}

#[cfg(windows)]
use send_handoff_windows as send_handoff;

#[cfg(windows)]
fn send_handoff_windows(
    socket: &Path,
    request: &PublishRequest,
    budget: Duration,
) -> Result<String> {
    crate::daemon::send_request_with_timeout(socket, &wire_request(request), budget)
}

/// The envelope for `request`. A C/C++ hand-off keeps the variant every
/// daemon with the receipt protocol knows; any other kind needs a daemon that
/// knows kinds, and an older one refuses it as unknown.
fn wire_request(request: &PublishRequest) -> crate::daemon::Request {
    match request.kind {
        PublishKind::Cc => crate::daemon::Request::PublishCc(Box::new(request.clone())),
        PublishKind::Rustc(_) => crate::daemon::Request::Publish(Box::new(request.clone())),
    }
}

/// Snapshot `files` (each `(source, store_name)`) into the handoff directory
/// so they outlive the wrapper. Returns the daemon-visible list; on any
/// failure the snapshots made so far are removed and the error is returned,
/// leaving the wrapper to publish from its own staging as before.
pub(crate) fn snapshot_for_handoff(
    config: &Config,
    files: &[(PathBuf, String)],
) -> Result<Vec<HandoffFile>> {
    let files = files
        .iter()
        .map(|(source, store_name)| HandoffFile {
            path: source.to_string_lossy().into_owned(),
            store_name: store_name.clone(),
            hash: None,
            identity: None,
            live: None,
        })
        .collect::<Vec<_>>();
    snapshot_handoff_files(config, CC_PREFIX, &files)
}

/// Link `files` into a new request directory named with `prefix`, keeping
/// each file's store name, hash and identity. A file that no longer holds the
/// bytes its hash names ([`holds_hashed_bytes`]) loses its identity, and the
/// worker drops its job. Where a
/// hardlink is refused, the copy carries its own ([`copied_identity`]).
/// Every source is a private file: a wrapper's staging file or snapshot, or a
/// request's earlier snapshot.
fn snapshot_handoff_files(
    config: &Config,
    prefix: &str,
    files: &[HandoffFile],
) -> Result<Vec<HandoffFile>> {
    let _trace = crate::phase_trace::phase("handoff_snapshot");
    let batch = request_dir(config, prefix)?;
    let mut snapshots = Vec::with_capacity(files.len());
    for (index, file) in files.iter().enumerate() {
        let source = Path::new(&file.path);
        let target = batch
            .path()
            .join(format!("{index}-{}", handoff_file_name(&file.store_name)));
        let identity = file.identity.clone().filter(|sent| {
            let hash = file.hash.as_deref().unwrap_or_default();
            FileFingerprint::from_path(source).is_ok_and(|now| {
                holds_hashed_bytes(source, &now, &fingerprint_from_wire(sent), hash)
            })
        });
        let identity = if std::fs::hard_link(source, &target).is_ok() {
            identity
        } else {
            kache_fs::copy_sharing_source(source, &target)
                .with_context(|| format!("snapshotting {} for the daemon", source.display()))?;
            identity.and_then(|sent| copied_identity(&sent, source, &target))
        };
        snapshots.push(HandoffFile {
            path: target.to_string_lossy().into_owned(),
            store_name: file.store_name.clone(),
            hash: file.hash.clone(),
            identity,
            live: file.live.clone(),
        });
    }
    let _ = batch.keep();
    Ok(snapshots)
}

/// The identity of `target`, a copy of `source`: a new file, which holds the
/// bytes its wrapper hashed when `source` kept the file ID, size and
/// modification time `sent` names through the copy and the copy has that
/// size. `None` otherwise, which the worker drops as a change.
fn copied_identity(
    sent: &kache_protocol::FileFingerprint,
    source: &Path,
    target: &Path,
) -> Option<kache_protocol::FileFingerprint> {
    let sent = fingerprint_from_wire(sent);
    let source = FileFingerprint::from_path(source).ok()?;
    let copy = FileFingerprint::from_path(target).ok()?;
    (same_bytes_stamp(&source, &sent) && copy.size == sent.size)
        .then(|| fingerprint_for_wire(&copy))
}

/// Give each snapshot that carries an identity its own, taken once the
/// daemon's link and the removal of the wrapper's have moved its change time,
/// while its file ID, size and modification time are still the ones carried.
/// A snapshot that moved loses its identity, and the worker drops its job.
fn settle_identities(files: &mut [HandoffFile]) {
    for file in files {
        file.identity = file.identity.take().and_then(|sent| {
            let now = FileFingerprint::from_path(Path::new(&file.path)).ok()?;
            same_bytes_stamp(&now, &fingerprint_from_wire(&sent))
                .then(|| fingerprint_for_wire(&now))
        });
    }
}

/// A new request directory under the handoff directory, removed with
/// everything in it unless the caller keeps it. PID-based names could collide
/// with a previous request still queued in the daemon, or with a reused PID.
fn request_dir(config: &Config, prefix: &str) -> Result<tempfile::TempDir> {
    let dir = handoff_dir(config);
    std::fs::create_dir_all(&dir)
        .with_context(|| format!("creating handoff directory {}", dir.display()))?;
    Ok(tempfile::Builder::new().prefix(prefix).tempdir_in(&dir)?)
}

/// Snapshot a rustc unit's outputs for the daemon, each with the digest of
/// the bytes snapshotted and the snapshot's identity. `files` are `(output,
/// store name)`.
///
/// Each output is held open against writers where the platform allows it,
/// snapshotted, and hashed through that handle while the page cache still
/// holds what the compiler wrote. A live output is
/// hardlinked, else cloned, and never copied: the daemon's ingest clones or
/// copies it off cargo's path. Where neither works the snapshot fails and the
/// wrapper stores the unit itself. A private file the wrapper made under the handoff directory is
/// cloned or copied instead, never linked: the wrapper removes it when it
/// returns, and a removed link would move the change time of a linked
/// snapshot. The snapshot's identity is taken after the snapshot, whose link
/// moves the change time; the daemon stores the snapshot only while it keeps
/// that identity. Where nothing refuses writers, an output whose file ID,
/// size or modification time moved while it was hashed and snapshotted fails
/// the snapshot, and the wrapper stores the unit itself. Nothing here keeps
/// the live output open: the next compile of the unit may replace it as soon
/// as the wrapper is done.
pub(crate) fn snapshot_rustc_outputs(
    config: &Config,
    files: &[(PathBuf, String)],
) -> Result<Vec<HandoffFile>> {
    let _trace = crate::phase_trace::phase("handoff_snapshot");
    let batch = request_dir(config, RUSTC_PREFIX)?;
    let private = handoff_dir(config);
    let mut snapshots = Vec::with_capacity(files.len());
    for (index, (source, store_name)) in files.iter().enumerate() {
        let target = batch
            .path()
            .join(format!("{index}-{}", handoff_file_name(store_name)));
        let snapshot = if source.starts_with(&private) {
            Snapshot::CloneOrCopy
        } else {
            Snapshot::LinkOrClone
        };
        let (hash, identity, live) = snapshot_rustc_output(source, &target, snapshot)
            .with_context(|| format!("snapshotting {} for the daemon", source.display()))?;
        snapshots.push(HandoffFile {
            path: target.to_string_lossy().into_owned(),
            store_name: store_name.clone(),
            hash: Some(hash),
            identity: Some(fingerprint_for_wire(&identity)),
            live: (snapshot == Snapshot::LinkOrClone).then(|| fingerprint_for_wire(&live)),
        });
    }
    let _ = batch.keep();
    Ok(snapshots)
}

/// How [`snapshot_rustc_output`] makes a snapshot, in order of preference. A
/// clone keeps the source's mode.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Snapshot {
    LinkOrClone,
    CloneOrCopy,
}

/// Snapshot `source` to `target` the `snapshot` way and hash it, under one
/// handle that refuses writers. The snapshot comes first, so a layout where
/// it cannot be made costs no hash. Returns the digest, the snapshot's
/// identity and the source's, all taken before the handle closes.
fn snapshot_rustc_output(
    source: &Path,
    target: &Path,
    snapshot: Snapshot,
) -> Result<(String, FileFingerprint, FileFingerprint)> {
    use std::io::{Seek, Write};
    let mut held = open_refusing_writers(source)?;
    let before = file_identity(source)?;
    let linked = snapshot == Snapshot::LinkOrClone && std::fs::hard_link(source, target).is_ok();
    if !linked {
        if kache_fs::try_reflink(source, target).is_ok() {
            copy_mode(source, target)?;
        } else {
            let _ = std::fs::remove_file(target);
            match snapshot {
                Snapshot::CloneOrCopy => {
                    held.rewind()?;
                    let mut out = std::fs::File::create_new(target)?;
                    std::io::copy(&mut held, &mut out)?;
                    out.flush()?;
                    copy_mode(source, target)?;
                }
                Snapshot::LinkOrClone => anyhow::bail!("neither a hardlink nor a clone"),
            }
        }
    }
    held.rewind()?;
    let mut hasher = blake3::Hasher::new();
    hasher.update_reader(&mut held)?;
    let hashed = hasher.count();
    let source_identity = file_identity(source)?;
    anyhow::ensure!(
        same_bytes_stamp(&source_identity, &before),
        "{} changed while it was hashed",
        source.display()
    );
    let snapshot = file_identity(target)?;
    anyhow::ensure!(
        u64::try_from(snapshot.size) == Ok(hashed),
        "snapshot has {} bytes but {hashed} were hashed",
        snapshot.size
    );
    Ok((
        hasher.finalize().to_hex().to_string(),
        snapshot,
        source_identity,
    ))
}

/// Record the hash of each compiler output in `files` under the output's
/// fingerprint now, for the build's next key, while the output is still the
/// file its wrapper hashed: the same file ID, size and modification time as
/// the identity the wrapper took of it (`live`). The change time is left
/// out: the hand-off's links and their removal move it, as Cargo's uplift of
/// an output does. Nothing is read.
pub(crate) fn seed_live_outputs(store: &Store, files: &[HandoffFile]) {
    for file in files {
        let (Some(hash), Some(live)) = (&file.hash, &file.live) else {
            continue;
        };
        let live = fingerprint_from_wire(live);
        if let Ok(now) = FileFingerprint::from_path(Path::new(&live.path))
            && same_bytes_stamp(&now, &live)
        {
            store.record_verified_file_hash(&now, hash);
        }
    }
}

/// The store records an output as executable from its snapshot's mode. A
/// Linux reflink creates the snapshot with the default mode.
fn copy_mode(source: &Path, target: &Path) -> Result<()> {
    #[cfg(unix)]
    std::fs::set_permissions(target, std::fs::metadata(source)?.permissions())?;
    #[cfg(not(unix))]
    let _ = (source, target);
    Ok(())
}

/// Open `path` for reading so that nobody can write, rename or delete it
/// while the handle is open: on Windows, a share mode of read only. Unix has
/// no open that refuses writers, so there it is a plain open.
fn open_refusing_writers(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ);
    }
    options.open(path)
}

/// A store name flattened to one path component.
fn handoff_file_name(store_name: &str) -> String {
    store_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// What [`sweep_orphaned_handoffs`] reclaimed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HandoffSweep {
    pub(crate) removed: usize,
    pub(crate) bytes_reclaimed: u64,
}

/// Whether a request directory whose newest entry changed at `newest` has
/// outlived every legitimate request.
fn handoff_is_abandoned(
    newest: std::time::SystemTime,
    now: std::time::SystemTime,
    grace: Duration,
) -> bool {
    now.duration_since(newest).is_ok_and(|age| age >= grace)
}

/// The latest mtime of `dir` and its entries, without following links. `None`
/// when anything cannot be read, so an unreadable request is left alone.
fn newest_mtime(dir: &Path) -> Option<(std::time::SystemTime, u64)> {
    let mut newest = std::fs::symlink_metadata(dir).ok()?.modified().ok()?;
    let mut bytes = 0;
    for entry in std::fs::read_dir(dir).ok()? {
        let meta = std::fs::symlink_metadata(entry.ok()?.path()).ok()?;
        newest = newest.max(meta.modified().ok()?);
        bytes += meta.len();
    }
    Some((newest, bytes))
}

/// Remove what a crash left under the handoff directory: request
/// directories, and the private files and directories a wrapper makes there
/// for its put and removes when it returns.
///
/// A request directory holds a wrapper's snapshots and receipt until the
/// daemon has published them. An entry whose newest change (a file's own
/// modification time, a directory's newest entry) is older than `grace`
/// belongs to no live request or wrapper: the daemon that accepted it died,
/// or the wrapper died first. A request still queued that long loses its
/// files and is not stored. The store's own staging sweep does not reach the
/// handoff directory. Only entries directly under it are considered, a link
/// is removed as a link and never followed, and nothing else in the store is
/// walked.
pub(crate) fn sweep_orphaned_handoffs(config: &Config, grace: Duration) -> HandoffSweep {
    let mut sweep = HandoffSweep::default();
    let Ok(entries) = std::fs::read_dir(handoff_dir(config)) else {
        return sweep;
    };
    let now = std::time::SystemTime::now();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        let changed = if meta.is_dir() {
            newest_mtime(&path)
        } else {
            meta.modified().ok().map(|modified| (modified, meta.len()))
        };
        let Some((newest, bytes)) = changed else {
            continue;
        };
        if !handoff_is_abandoned(newest, now, grace) {
            continue;
        }
        let removed = if meta.is_dir() {
            std::fs::remove_dir_all(&path)
        } else {
            std::fs::remove_file(&path)
        };
        if removed.is_ok() {
            sweep.removed += 1;
            sweep.bytes_reclaimed += bytes;
        }
    }
    sweep
}

pub(crate) fn remove_handoff_files(files: &[HandoffFile]) {
    for file in files {
        let _ = std::fs::remove_file(&file.path);
        if let Some(parent) = Path::new(&file.path).parent() {
            // Only empty request directories are removed; other snapshots
            // in the batch keep the directory alive until their turn.
            let _ = std::fs::remove_dir(parent);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_is_abandoned_exactly_one_grace_after_its_last_change() {
        let now = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let grace = Duration::from_secs(3600);
        assert!(!handoff_is_abandoned(now, now, grace));
        // One millisecond, not one nanosecond: Windows keeps SystemTime in
        // 100 ns steps and would round a nanosecond away.
        assert!(!handoff_is_abandoned(
            now - grace + Duration::from_millis(1),
            now,
            grace
        ));
        assert!(handoff_is_abandoned(now - grace, now, grace));
        // An entry dated after the clock (a skewed filesystem) is kept.
        assert!(!handoff_is_abandoned(
            now + Duration::from_secs(1),
            now,
            grace
        ));
    }

    #[test]
    fn the_handoff_sweep_reclaims_only_old_entries() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let root = handoff_dir(&config);
        let request = |name: &str| {
            let path = root.join(name);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(path.join("0-foo.o"), b"object").unwrap();
            std::fs::write(path.join("accepted"), b"").unwrap();
            path
        };
        let hours_ago = filetime::FileTime::from_system_time(
            std::time::SystemTime::now() - Duration::from_secs(2 * 3600),
        );
        let age = |path: &Path| {
            for entry in std::fs::read_dir(path).unwrap() {
                filetime::set_file_mtime(entry.unwrap().path(), hours_ago).unwrap();
            }
            filetime::set_file_mtime(path, hours_ago).unwrap();
        };

        let abandoned = request("cc-dead");
        age(&abandoned);
        // A rustc request a daemon accepted and died before publishing.
        let rustc_abandoned = request("rustc-dead");
        age(&rustc_abandoned);
        let live = request("cc-live");
        // Old directory, but one file is new: a request still being written.
        let mixed = request("cc-mixed");
        age(&mixed);
        std::fs::write(mixed.join("1-bar.o"), b"new").unwrap();
        // A private directory and file a killed wrapper left, and a live
        // wrapper's private file.
        let private_dir = request("private-dir");
        age(&private_dir);
        let private_file = root.join(".tmpdepinfo.d");
        std::fs::write(&private_file, b"dep").unwrap();
        filetime::set_file_mtime(&private_file, hours_ago).unwrap();
        let live_file = root.join(".tmplive.d");
        std::fs::write(&live_file, b"dep").unwrap();

        let sweep = sweep_orphaned_handoffs(&config, Duration::from_secs(3600));

        assert_eq!(sweep.removed, 4, "{sweep:?}");
        assert_eq!(
            sweep.bytes_reclaimed,
            3 * b"object".len() as u64 + b"dep".len() as u64
        );
        assert!(!abandoned.exists());
        assert!(!rustc_abandoned.exists());
        assert!(!private_dir.exists());
        assert!(!private_file.exists());
        assert!(live.exists());
        assert!(mixed.exists());
        assert!(live_file.exists());
    }

    #[cfg(unix)]
    #[test]
    fn the_handoff_sweep_never_follows_a_link_out_of_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let root = handoff_dir(&config);
        std::fs::create_dir_all(&root).unwrap();
        let outside = dir.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("precious"), b"keep").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("cc-link")).unwrap();
        let old = filetime::FileTime::from_unix_time(1_000_000_000, 0);
        filetime::set_symlink_file_times(root.join("cc-link"), old, old).unwrap();

        let sweep = sweep_orphaned_handoffs(&config, Duration::from_secs(3600));

        assert_eq!(sweep.removed, 1);
        assert!(std::fs::symlink_metadata(root.join("cc-link")).is_err());
        assert!(outside.join("precious").exists());
    }

    #[test]
    fn handoff_paths_must_sit_under_the_store_handoff_dir() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let inside = handoff_dir(&config).join("1-0-foo.o");
        assert!(handoff_path_is_owned(&config, &inside));
        assert!(!handoff_path_is_owned(&config, Path::new("foo.o")));
        assert!(!handoff_path_is_owned(
            &config,
            &dir.path().join("elsewhere.o")
        ));
        let escaping = handoff_dir(&config).join("..").join("..").join("index.db");
        assert!(!handoff_path_is_owned(&config, &escaping));
    }

    #[test]
    fn snapshots_land_in_the_handoff_dir_and_are_removed_together_on_failure() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let good = dir.path().join("a.o");
        std::fs::write(&good, b"object").unwrap();
        let snapshots =
            snapshot_for_handoff(&config, &[(good.clone(), "a.o".to_string())]).unwrap();
        assert_eq!(snapshots.len(), 1);
        let path = Path::new(&snapshots[0].path);
        assert!(handoff_path_is_owned(&config, path));
        assert_eq!(std::fs::read(path).unwrap(), b"object");
        assert!(
            path.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .ends_with("0-a.o")
        );

        let missing = dir.path().join("missing.o");
        let error = snapshot_for_handoff(
            &config,
            &[
                (good.clone(), "a.o".to_string()),
                (missing, "sub/dir/b.o".to_string()),
            ],
        )
        .unwrap_err();
        assert!(error.to_string().contains("missing.o"), "{error:#}");
        let leftovers: Vec<_> = std::fs::read_dir(handoff_dir(&config))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name != path.parent().unwrap().file_name().unwrap())
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        assert_eq!(std::fs::read(path).unwrap(), b"object");
        remove_handoff_files(&snapshots);
        assert!(!path.exists());
    }

    #[test]
    fn store_names_flatten_to_one_component() {
        assert_eq!(handoff_file_name("foo.o"), "foo.o");
        assert_eq!(handoff_file_name("sub/dir/foo.d"), "sub_dir_foo.d");
        assert_eq!(handoff_file_name("../x"), ".._x");
        assert_eq!(handoff_file_name("lib-a_b.o"), "lib-a_b.o");
    }

    fn handoff_request(config: &Config, key: &str, dir: &Path) -> PublishRequest {
        let object = dir.join("a.o");
        std::fs::write(&object, b"object bytes").unwrap();
        let files = snapshot_for_handoff(config, &[(object, "a.o".to_string())]).unwrap();
        PublishRequest {
            kind: PublishKind::Cc,
            client_epoch: 0,
            client_version: None,
            cache_key: key.to_string(),
            crate_name: "a.c".to_string(),
            target: "x86_64".to_string(),
            files,
            stdout: String::new(),
            stderr: "warning: w\n".to_string(),
            compile_time_ms: 7,
            publishes_to_remote: false,
            event: crate::events::BuildEvent::new_for_test("a.c", EventResult::Miss),
            memo: None,
        }
    }

    fn key(label: &str) -> String {
        blake3::hash(label.as_bytes()).to_hex().to_string()
    }

    /// A read-only daemon stores every C/C++ compile handed to it and queues
    /// none for upload. Only a writable client marks its compile for the
    /// remote, so only that skip warns.
    #[test]
    fn a_read_only_daemon_warns_only_about_a_writable_clients_compile() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "prefix"));
        config.remote_readonly = true;
        config.auto_gc = false;
        let store = Store::open(&config).unwrap();
        for (label, writable_client) in [("read-only client", false), ("writable client", true)] {
            let daemon = Arc::new(Daemon::new(config.clone()));
            let mut request = handoff_request(&config, &key(label), dir.path());
            request.publishes_to_remote = writable_client;
            let cache_key = request.cache_key.clone();
            let BuildClaim::Acquired(lock) = store.claim_build(&cache_key).unwrap() else {
                panic!("fresh key");
            };
            publish_one(
                &daemon,
                &config,
                &store,
                PublishJob {
                    request,
                    owns_event: true,
                    _lock: lock,
                },
            );
            assert!(store.get(&cache_key).unwrap().is_some(), "{label}: stored");
            assert_eq!(
                daemon.readonly_skip_warned_at().is_some(),
                writable_client,
                "{label}"
            );
        }
        let queued = std::fs::read_dir(config.upload_spool_dir()).map_or(0, Iterator::count);
        assert_eq!(queued, 0, "nothing is queued for upload");
    }

    /// The worker stores what the handler accepted: the entry is committed
    /// under the key, the event carries the daemon's store fields, and the
    /// snapshots are gone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_accepted_handoff_is_stored_logged_and_cleaned_up() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        let mut request = handoff_request(&config, &key("accepted"), dir.path());
        let _request_receipt = HandoffReceipt::new(&request).unwrap();
        let header = dir.path().join("a.h");
        std::fs::write(&header, b"#define A 1\n").unwrap();
        let fingerprint = crate::cache_key::FileFingerprint::from_path(&header).unwrap();
        let settled = crate::cache_key::CcPreprocessMemoInput {
            name: "a.h".to_string(),
            observed_ns: fingerprint.mtime_ns.max(fingerprint.ctime_ns)
                + crate::cache_key::HASH_SETTLE_NS,
            fingerprint,
            content: "c".repeat(64),
            mapped: "d".repeat(64),
        };
        // From a wrapper that sends no observation time.
        let unobserved = crate::cache_key::CcPreprocessMemoInput {
            name: "b.h".to_string(),
            observed_ns: 0,
            ..settled.clone()
        };
        let memo = CcMemoHandoff {
            memo_key: "m".repeat(64),
            preprocessed_hash: "p".repeat(64),
            inputs: vec![
                memo_input_for_wire(&settled),
                memo_input_for_wire(&unobserved),
            ],
        };
        request.memo = Some(memo.clone());
        request.event.schema = 26;
        request.event.rebuilt_package = Some("native-package".into());
        request.event.rebuilt_fingerprint = Some(request.cache_key.clone());
        request.event.rebuilt_path = Some("/actual/compiler/a.o".into());
        request.event.rebuilt_paths =
            vec!["/actual/compiler/a.o".into(), "/actual/compiler/a.d".into()];
        let snapshot = PathBuf::from(&request.files[0].path);
        let response = daemon.handle_publish(request.clone()).await;
        assert!(response.ok, "{:?}", response.error);
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("closing the queue lets the worker drain and exit")
            .unwrap();

        let store = Store::open(&config).unwrap();
        let meta = store
            .get(&request.cache_key)
            .unwrap()
            .expect("entry committed");
        assert_eq!(meta.files.len(), 1);
        assert_eq!(meta.files[0].name, "a.o");
        assert_eq!(meta.stderr, "warning: w\n");
        let recorded = store
            .file_hash_cache()
            .get_cc_preprocess_memo(&memo.memo_key)
            .unwrap()
            .expect("the memo is recorded with the entry");
        assert_eq!(recorded.preprocessed_hash, memo.preprocessed_hash);
        assert_eq!(recorded.inputs.len(), 2);
        assert_eq!(
            recorded.inputs[0],
            crate::cache_key::CcPreprocessMemoInput {
                observed_ns: 0,
                ..settled
            }
        );
        assert_eq!(recorded.inputs[1].content, unobserved.content);
        assert_ne!(
            recorded.inputs[1].fingerprint, unobserved.fingerprint,
            "a stamp with no observation time is not recorded"
        );
        assert!(
            !snapshot.exists(),
            "the daemon removes the snapshot after the put"
        );
        let events = std::fs::read_to_string(config.event_log_path()).unwrap();
        let event: BuildEvent = serde_json::from_str(events.lines().last().unwrap()).unwrap();
        assert!(event.store_handed_off);
        assert_eq!(event.schema, 26);
        assert_eq!(event.rebuilt_package, request.event.rebuilt_package);
        assert_eq!(event.rebuilt_fingerprint, request.event.rebuilt_fingerprint);
        assert_eq!(event.rebuilt_path, request.event.rebuilt_path);
        assert_eq!(event.rebuilt_paths, request.event.rebuilt_paths);
        assert_eq!(event.result, EventResult::Miss);
        assert_eq!(event.store_new_blobs, 1);
        assert!(event.store_error.is_empty());
        // The put's bytes are charged to the event, however they landed.
        assert!(
            event.store_reflinked_bytes + event.store_hardlinked_bytes + event.store_copied_bytes
                > 0,
            "{event:?}"
        );
    }

    /// Run blocking publication fixtures in a child that can be killed and
    /// reaped if persistence outlives an async timeout or runtime teardown.
    /// Return its root inside the child, or None after checking its result.
    fn publish_fixture_child_root(test_name: &str, root_env: &str) -> Option<PathBuf> {
        let Some(root) = std::env::var_os(root_env) else {
            // A stuck publish_one owns a blocking task that runtime teardown
            // cannot cancel. Keep the worker in a process we can kill and reap.
            let dir = tempfile::tempdir().unwrap();
            let log_path = dir.path().join("publisher.log");
            let log = std::fs::File::create(&log_path).unwrap();
            struct FixtureChild(std::process::Child);
            impl Drop for FixtureChild {
                fn drop(&mut self) {
                    if !matches!(self.0.try_wait(), Ok(Some(_))) {
                        let _ = self.0.kill();
                    }
                    let _ = self.0.wait();
                }
            }
            let mut child = FixtureChild(
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
                    .env(root_env, dir.path())
                    .current_dir(dir.path())
                    .stdout(log.try_clone().unwrap())
                    .stderr(log)
                    .spawn()
                    .unwrap(),
            );
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                match child.0.try_wait() {
                    Ok(Some(status)) => {
                        child.0.wait().unwrap();
                        let log = std::fs::read(&log_path).unwrap();
                        let log = String::from_utf8_lossy(&log);
                        assert!(
                            status.success(),
                            "remote publish fixture failed: {status}\n{log}"
                        );
                        assert_eq!(
                            std::fs::read(dir.path().join("publisher-complete")).unwrap(),
                            b"ok",
                            "the child must finish the upload assertions"
                        );
                        return None;
                    }
                    Ok(None) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    result => {
                        let killed = child.0.kill();
                        let waited = child.0.wait();
                        let log = std::fs::read(&log_path).unwrap_or_default();
                        let log = String::from_utf8_lossy(&log);
                        panic!(
                            "remote publish fixture did not finish: {result:?}; \
                             kill: {killed:?}; wait: {waited:?}\n{log}"
                        );
                    }
                }
            }
        };
        Some(PathBuf::from(root))
    }

    /// Only an entry the wrapper marked for the remote is queued for upload,
    /// even when a remote is configured.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_an_entry_marked_for_the_remote_is_queued_for_upload() {
        let Some(dir) = publish_fixture_child_root(
            "daemon_publish::tests::only_an_entry_marked_for_the_remote_is_queued_for_upload",
            "KACHE_TEST_REMOTE_PUBLISH_ROOT",
        ) else {
            return;
        };
        let mut config = crate::test_support::test_config(dir.join("cache"));
        config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (upload_tx, mut uploads) = tokio::sync::mpsc::unbounded_channel();
        daemon.set_upload_tx(upload_tx);
        for (label, publishes_to_remote) in [("local-only", false), ("shared", true)] {
            let mut request = handoff_request(&config, &key(label), &dir);
            request.publishes_to_remote = publishes_to_remote;
            let (daemon, config) = (Arc::clone(&daemon), config.clone());
            tokio::task::spawn_blocking(move || {
                let store = Store::open(&config).unwrap();
                let BuildClaim::Acquired(lock) = store.claim_build(&request.cache_key).unwrap()
                else {
                    panic!("fresh key");
                };
                publish_one(
                    &daemon,
                    &config,
                    &store,
                    PublishJob {
                        request,
                        owns_event: true,
                        _lock: lock,
                    },
                );
            })
            .await
            .unwrap();
        }
        let queued = uploads.try_recv().expect("the shared entry is queued");
        assert_eq!(queued.key, key("shared"));
        assert!(uploads.try_recv().is_err(), "the local-only entry is not");
        std::fs::write(dir.join("publisher-complete"), b"ok").unwrap();
    }

    /// The wrapper's side and the daemon's connection handler, over a real
    /// socket: the request reaches the publish queue, the wrapper sees its
    /// receipt accepted, and a wrapper built after the daemon starts its
    /// restart like any other request would.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_handoff_over_the_socket_reaches_the_publish_queue() {
        use interprocess::local_socket::traits::tokio::Listener as _;
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let socket = config.socket_path();
        std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
        let listener = crate::transport::ListenerOptions::new()
            .name(crate::transport::socket_name(&socket).unwrap())
            .create_tokio()
            .unwrap();
        let lifecycle = Arc::new(kunobi_daemon::Lifecycle::default());
        let server = {
            let (daemon, lifecycle) = (Arc::clone(&daemon), Arc::clone(&lifecycle));
            tokio::spawn(async move {
                let stream = listener.accept().await.unwrap();
                crate::daemon::handle_connection(stream, &daemon, &lifecycle).await
            })
        };
        let mut request = handoff_request(&config, &key("socket"), dir.path());
        request.client_epoch = 0;
        request.client_version = Some("999.0.0".into());
        let outcome = {
            let (config, request) = (config.clone(), request.clone());
            tokio::task::spawn_blocking(move || {
                hand_off_publish_within(&config, &request, Duration::from_secs(10))
            })
            .await
            .unwrap()
        };
        assert_eq!(outcome, Handoff::Accepted);
        let job = tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("the accepted job is queued")
            .unwrap();
        assert_eq!(job.request.cache_key, request.cache_key);
        drop(job);
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("the handler ends with the connection")
            .unwrap()
            .unwrap();
        assert!(
            !lifecycle.accepting_calls(),
            "a newer wrapper drains the daemon"
        );
    }

    /// Refusals never take the key: a full queue, a foreign path, a key a
    /// peer holds, and an invalid key all leave the wrapper to publish.
    /// A full queue refuses only a C/C++ object.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refusals_leave_the_key_free_and_the_snapshots_alone() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let store = Store::open(&config).unwrap();

        // No sender yet: closed.
        let request = handoff_request(&config, &key("closed"), dir.path());
        let _request_receipt = HandoffReceipt::new(&request).unwrap();
        let response = daemon.handle_publish(request.clone()).await;
        assert!(!response.ok);
        assert!(response.error.unwrap().contains("queue closed"));
        assert!(Path::new(&request.files[0].path).exists());
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Acquired(_)
        ));

        // One job short of full: the next hand-off fills the queue, and the
        // one after finds it full.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let progress = daemon.publish_queue().progress();
        progress.queued().extend(std::iter::repeat_n(
            std::time::Instant::now(),
            PUBLISH_QUEUE_CAPACITY - 1,
        ));
        let first = handoff_request(&config, &key("first"), dir.path());
        let _first_receipt = HandoffReceipt::new(&first).unwrap();
        assert!(daemon.handle_publish(first.clone()).await.ok);
        let second = handoff_request(&config, &key("second"), dir.path());
        let _second_receipt = HandoffReceipt::new(&second).unwrap();
        let response = daemon.handle_publish(second.clone()).await;
        assert!(!response.ok);
        assert!(response.error.unwrap().contains("queue full"));
        assert!(matches!(
            store.claim_build(&second.cache_key).unwrap(),
            BuildClaim::Acquired(_)
        ));
        // The accepted one holds its key until the worker is done with it.
        assert!(matches!(
            store.claim_build(&first.cache_key).unwrap(),
            BuildClaim::Contended
        ));
        let job = rx.recv().await.unwrap();
        drop(job);
        assert!(matches!(
            store.claim_build(&first.cache_key).unwrap(),
            BuildClaim::Acquired(_)
        ));
        progress.queued().clear();

        // A key a peer holds.
        let held = handoff_request(&config, &key("held"), dir.path());
        let _held_receipt = HandoffReceipt::new(&held).unwrap();
        let _peer = match store.claim_build(&held.cache_key).unwrap() {
            BuildClaim::Acquired(lock) => lock,
            _ => panic!("fresh key"),
        };
        let response = daemon.handle_publish(held).await;
        assert!(!response.ok);
        assert!(response.error.unwrap().contains("contended"));

        // A file outside the handoff directory.
        let mut foreign = handoff_request(&config, &key("foreign"), dir.path());
        let _foreign_receipt = HandoffReceipt::new(&foreign).unwrap();
        foreign.files[0].path = dir.path().join("a.o").to_string_lossy().into_owned();
        let response = daemon.handle_publish(foreign).await;
        assert!(!response.ok);
        assert!(response.error.unwrap().contains("outside"));

        let mut invalid = handoff_request(&config, &key("invalid"), dir.path());
        let _invalid_receipt = HandoffReceipt::new(&invalid).unwrap();
        invalid.cache_key = "nope".to_string();
        assert!(!daemon.handle_publish(invalid).await.ok);
    }

    /// The progress a queue hands out is the one its jobs update, so the
    /// shutdown drain sees them.
    #[test]
    fn a_queue_hands_out_the_progress_its_jobs_update() {
        let queue = PublishQueue::new();
        let seen = queue.progress();
        queue.progress.accepted();
        assert_eq!(seen.pending(), 1);
        queue.progress.finished();
        assert_eq!((seen.pending(), seen.done()), (0, 1));
    }

    /// A queue that takes longer than any fixed budget to drain is still
    /// drained, as long as the worker keeps finishing jobs.
    #[tokio::test]
    async fn shutdown_waits_for_a_slow_but_moving_worker() {
        let progress = Arc::new(PublishProgress::default());
        for _ in 0..10 {
            progress.accepted();
        }
        let (done_tx, done) = tokio::sync::oneshot::channel();
        let worker = Arc::clone(&progress);
        tokio::spawn(async move {
            // Ten jobs, each slower than half the stall window: the whole
            // queue takes several stall windows, but no single gap does.
            for _ in 0..10 {
                tokio::time::sleep(Duration::from_millis(60)).await;
                worker.finished();
            }
            let _ = done_tx.send(());
        });
        let left = drain_publications(done, &progress, Duration::from_millis(150)).await;
        assert_eq!(left, 0);
        assert_eq!(progress.done(), 10);
    }

    /// A worker that finishes nothing for the stall window is given up on,
    /// and the jobs it never reached are counted.
    #[tokio::test]
    async fn shutdown_gives_up_on_a_wedged_worker_and_counts_what_is_left() {
        let progress = Arc::new(PublishProgress::default());
        for _ in 0..3 {
            progress.accepted();
        }
        progress.finished();
        let (_done_tx, done) = tokio::sync::oneshot::channel::<()>();
        let started = std::time::Instant::now();
        let left = drain_publications(done, &progress, Duration::from_millis(100)).await;
        assert_eq!(left, 2);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// A hand-off the shutdown drain stores is still queued for upload: the
    /// upload queue closes only after the publish worker is done. The worker
    /// here starts only once shutdown has closed the publish queue, as a busy
    /// one reaches its last jobs only during the drain.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_shutdown_drain_queues_what_it_stores_for_upload() {
        let Some(dir) = publish_fixture_child_root(
            "daemon_publish::tests::the_shutdown_drain_queues_what_it_stores_for_upload",
            "KACHE_TEST_SHUTDOWN_PUBLISH_ROOT",
        ) else {
            return;
        };
        let mut config = crate::test_support::test_config(dir.join("cache"));
        config.auto_gc = false;
        config.remote = Some(crate::config::RemoteConfig {
            restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
            prefix: "artifacts".into(),
            backend: crate::config::RemoteBackendConfig::Filesystem(
                crate::config::FilesystemRemoteConfig {
                    root: dir.join("remote"),
                    atomic_write_dir: dir.join("remote-staging"),
                },
            ),
        });
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (upload_tx, mut uploads) = tokio::sync::mpsc::unbounded_channel();
        daemon.set_upload_tx(upload_tx);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let mut request = handoff_request(&config, &key("drained"), &dir);
        request.publishes_to_remote = true;
        let _receipt = HandoffReceipt::new(&request).unwrap();
        assert!(daemon.handle_publish(request.clone()).await.ok);

        let runtime = tokio::runtime::Handle::current();
        let (done_tx, done) = tokio::sync::oneshot::channel();
        let (start_tx, start_rx) = std::sync::mpsc::channel();
        let worker_daemon = Arc::clone(&daemon);
        let worker = std::thread::spawn(move || {
            let _runtime = runtime.enter();
            start_rx.recv().expect("shutdown releases the worker");
            run_publish_worker(worker_daemon, rx);
            let _ = done_tx.send(());
        });
        let drain = crate::daemon::drain_publications_then_close_uploads(&daemon, done);
        tokio::pin!(drain);
        // Let shutdown close publication admission before the worker can
        // publish. Poll once so the fixture needs no scheduling delay.
        std::future::poll_fn(|cx| {
            assert!(
                std::future::Future::poll(drain.as_mut(), cx).is_pending(),
                "the drain waits for the worker"
            );
            std::task::Poll::Ready(())
        })
        .await;
        assert!(
            daemon.publish_queue().sender().is_none(),
            "shutdown closes the publish queue"
        );
        start_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(30), drain)
            .await
            .expect("the drain ends once the worker exits");
        worker.join().expect("publish worker panicked");

        let store = Store::open(&config).unwrap();
        assert!(store.get(&request.cache_key).unwrap().is_some(), "stored");
        let queued = uploads
            .try_recv()
            .expect("the entry the drain stored is queued for upload");
        assert_eq!(queued.key, request.cache_key);
        assert!(
            matches!(
                uploads.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
            ),
            "the upload queue is closed after the drain"
        );
        std::fs::write(dir.join("publisher-complete"), b"ok").unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn client_cleanup_after_a_lost_reply_cannot_remove_queued_outputs() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let request = handoff_request(&config, &key("lost-reply"), dir.path());
        let receipt = HandoffReceipt::new(&request).unwrap();
        assert!(daemon.handle_publish(request.clone()).await.ok);
        assert_eq!(
            finish_handoff(&receipt, Err(anyhow::anyhow!("lost socket reply"))),
            Handoff::Accepted,
        );
        drop(receipt);
        // The reply is lost. The client times out, removes its snapshots,
        // and a subsequent invocation stages different bytes under its PID.
        remove_handoff_files(&request.files);
        let replacement = dir.path().join("replacement.o");
        std::fs::write(&replacement, b"different object").unwrap();
        let later = snapshot_for_handoff(&config, &[(replacement, "a.o".into())]).unwrap();
        let job = rx.recv().await.unwrap();
        assert_ne!(job.request.files, request.files);
        assert_eq!(
            std::fs::read(&job.request.files[0].path).unwrap(),
            b"object bytes"
        );
        let store = Store::open(&config).unwrap();
        publish_one(&daemon, &config, &store, job);
        assert!(store.get(&request.cache_key).unwrap().is_some());
        let events = crate::events::read_events(&config.event_log_path()).unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0].store_handed_off);
        assert!(events[0].store_error.is_empty());
        assert_eq!(std::fs::read(&later[0].path).unwrap(), b"different object");
        remove_handoff_files(&later);
        assert_eq!(std::fs::read_dir(handoff_dir(&config)).unwrap().count(), 0);
    }

    /// The wrapper's 25 ms budget ran out and it removed the receipt. The
    /// daemon already holds the key, so it stores the snapshot itself. While
    /// that job is queued the wrapper's reclaim sees the key held; after the
    /// put it sees a commit and does not store a second copy.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_handoff_publishes_without_taking_the_wrappers_event() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let request = handoff_request(&config, &key("cancelled"), dir.path());
        let receipt = HandoffReceipt::new(&request).unwrap();
        assert_eq!(
            finish_handoff(&receipt, Err(anyhow::anyhow!("timed out"))),
            Handoff::Declined("timed out".to_string()),
        );
        let response = daemon.handle_publish(request.clone()).await;
        assert!(response.ok, "{response:?}");
        let job = rx.try_recv().expect("the cancelled hand-off is queued");
        assert_eq!(job.request.cache_key, request.cache_key);
        assert_ne!(job.request.files, request.files);
        assert_eq!(
            std::fs::read(&job.request.files[0].path).unwrap(),
            b"object bytes"
        );
        let store = Store::open(&config).unwrap();
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Contended
        ));
        publish_one(&daemon, &config, &store, job);
        assert!(store.get(&request.cache_key).unwrap().is_some());
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Committed(_)
        ));
        let events = crate::events::read_events(&config.event_log_path()).unwrap();
        assert!(
            events.is_empty(),
            "cancelling the receipt leaves event ownership with the wrapper"
        );
        crate::wrapper::write_event(&config, &request.event);
        let events = crate::events::read_events(&config.event_log_path()).unwrap();
        assert_eq!(events.len(), 1, "the compile is counted once");
        assert!(!events[0].store_handed_off);
        assert!(
            events[0].store_error.is_empty(),
            "{:?}",
            events[0].store_error
        );
        drop(receipt);
        assert_eq!(std::fs::read_dir(handoff_dir(&config)).unwrap().count(), 0);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_receipt_rename_that_is_not_cancellation_still_frees_the_key() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let request = handoff_request(&config, &key("rename-denied"), dir.path());
        let receipt = HandoffReceipt::new(&request).unwrap();
        let parent = receipt.pending.parent().unwrap();
        let original = std::fs::metadata(parent).unwrap().permissions();
        let mut readonly = original.clone();
        readonly.set_readonly(true);
        std::fs::set_permissions(parent, readonly).unwrap();
        let response = daemon.handle_publish(request.clone()).await;
        std::fs::set_permissions(parent, original).unwrap();
        assert!(!response.ok, "{response:?}");
        assert!(response.error.unwrap().contains("snapshot failed"));
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        let store = Store::open(&config).unwrap();
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Acquired(_)
        ));
        drop(receipt);
        remove_handoff_files(&request.files);
    }

    /// A wrapper that withdrew removed its receipt, then its files. Only
    /// that pair is routine; files missing under a live receipt still warn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn files_gone_after_the_receipt_is_a_routine_withdrawal() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        for withdrawn in [true, false] {
            let request = handoff_request(&config, &key(&format!("gone-{withdrawn}")), dir.path());
            let receipt = HandoffReceipt::new(&request).unwrap();
            if withdrawn {
                std::fs::remove_file(&receipt.pending).unwrap();
            }
            remove_handoff_files(&request.files);
            let error = daemon.handle_publish(request.clone()).await.error.unwrap();
            assert_eq!(refusal_is_routine(&error), withdrawn, "{error}");
            assert_eq!(error.contains("snapshot failed"), !withdrawn, "{error}");
            let store = Store::open(&config).unwrap();
            assert!(matches!(
                store.claim_build(&request.cache_key).unwrap(),
                BuildClaim::Acquired(_)
            ));
        }
        assert!(rx.try_recv().is_err());
        assert!(!refusal_is_routine(WITHDRAWN));
        assert!(!refusal_is_routine("publish refused: queue full"));
    }

    #[test]
    fn only_a_missing_receipt_counts_as_cancellation() {
        let cancelled =
            anyhow::Error::from(std::io::Error::new(std::io::ErrorKind::NotFound, "rename"))
                .context("handoff cancelled before acceptance");
        let denied = anyhow::Error::from(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "rename",
        ))
        .context("handoff cancelled before acceptance");
        assert!(receipt_cancelled(&cancelled));
        assert!(!receipt_cancelled(&denied));
        assert!(!receipt_cancelled(&anyhow::Error::msg(
            "handoff cancelled before acceptance"
        )));
    }

    #[test]
    fn cancellation_resolves_refused_invalid_and_unclaimed_replies() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        for (reply, reason) in [
            ("{\"ok\":false,\"error\":\"queue closed\"}", "queue closed"),
            ("not json", "unreadable daemon reply"),
            ("{\"ok\":true}", "without accepting the receipt"),
        ] {
            let request = handoff_request(&config, &key(reply), dir.path());
            let receipt = HandoffReceipt::new(&request).unwrap();
            assert!(
                matches!(finish_handoff(&receipt, Ok(reply.to_string())), Handoff::Declined(message) if message.contains(reason))
            );
            assert!(!receipt.pending.exists());
            assert!(!receipt.accepted.exists());
            assert!(accept_receipt(&request).is_err());
        }
    }

    #[test]
    fn receipt_creation_never_cleans_up_an_existing_owner() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let mut request = handoff_request(&config, &key("receipt-owner"), dir.path());
        let receipt = HandoffReceipt::new(&request).unwrap();
        assert!(HandoffReceipt::new(&request).is_err());
        assert!(receipt.pending.exists());
        accept_receipt(&request).unwrap();
        assert_eq!(
            finish_handoff(&receipt, Ok("{\"ok\":true}".into())),
            Handoff::Accepted
        );
        let accepted = receipt.accepted.clone();
        drop(receipt);
        assert!(!accepted.exists());
        request.files.clear();
        assert!(HandoffReceipt::new(&request).is_err());
    }

    #[test]
    fn vanished_receipt_declines_but_failed_cancellation_does_not_race_the_daemon() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let request = handoff_request(&config, &key("receipt-errors"), dir.path());
        let receipt = HandoffReceipt::new(&request).unwrap();
        std::fs::remove_file(&receipt.pending).unwrap();
        assert_eq!(
            finish_handoff(&receipt, Err(anyhow::anyhow!("socket error"))),
            Handoff::Declined("handoff receipt disappeared".into())
        );
        std::fs::create_dir(&receipt.pending).unwrap();
        assert_eq!(
            finish_handoff(&receipt, Err(anyhow::anyhow!("socket error"))),
            Handoff::Accepted
        );
    }

    #[test]
    fn receipt_protocol_does_not_reach_legacy_publish_handlers() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let request = handoff_request(&config, &key("protocol"), dir.path());
        let value =
            serde_json::to_value(crate::daemon::Request::PublishCc(Box::new(request))).unwrap();
        assert!(value.get("publish_cc_v2").is_some());
        assert!(serde_json::from_value::<crate::daemon::Request>(value.clone()).is_ok());
        let legacy = serde_json::json!({"publish_cc": value["publish_cc_v2"]});
        assert!(serde_json::from_value::<crate::daemon::Request>(legacy).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn handoff_budget_covers_a_daemon_that_never_reads_the_request() {
        use std::os::unix::net::UnixListener;
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let socket = dir.path().join("stalled.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (_stream, _) = listener.accept().unwrap();
            done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        });
        let mut request = handoff_request(&config, &key("stalled"), dir.path());
        request.stderr = "x".repeat(1024 * 1024);
        let start = std::time::Instant::now();
        assert!(send_handoff(&socket, &request, Duration::from_millis(500)).is_err());
        let elapsed = start.elapsed();
        // A client that gave up before connecting would leave the server
        // in `accept` for good; a connection of our own releases it.
        let _unblock = std::os::unix::net::UnixStream::connect(&socket);
        done_tx.send(()).unwrap();
        server.join().unwrap();
        assert!(elapsed < Duration::from_secs(2), "handoff took {elapsed:?}");
    }

    #[cfg(unix)]
    #[test]
    fn handoff_waits_for_a_complete_reply_and_rejects_eof() {
        use std::io::{BufRead, Write};
        use std::os::unix::net::UnixListener;
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        for reply in [b"{\"ok\":true}\n".as_slice(), b""] {
            let socket = dir.path().join("reply.sock");
            let listener = UnixListener::bind(&socket).unwrap();
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = String::new();
                std::io::BufReader::new(&stream)
                    .read_line(&mut request)
                    .unwrap();
                assert!(request.contains("publish_cc"));
                stream.write_all(reply).unwrap();
            });
            let request = handoff_request(&config, &key("reply"), dir.path());
            let result = send_handoff(&socket, &request, Duration::from_secs(1));
            if reply.is_empty() {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("before handoff reply")
                );
            } else {
                assert_eq!(result.unwrap(), "{\"ok\":true}\n");
            }
            server.join().unwrap();
            std::fs::remove_file(socket).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_timeout_refused_by_a_closed_peer_leaves_the_close_to_the_next_read() {
        let einval = std::io::Error::from_raw_os_error(libc::EINVAL);
        assert!(peer_may_have_closed(Err(einval)).is_ok());
        let other = std::io::Error::from_raw_os_error(libc::EBADF);
        assert_eq!(
            peer_may_have_closed(Err(other)).unwrap_err().raw_os_error(),
            Some(libc::EBADF)
        );
        assert!(peer_may_have_closed(Ok(())).is_ok());
    }

    /// A rustc request for `outputs` (path, store name, may link), with the
    /// outputs snapshotted as the wrapper does.
    fn rustc_request(config: &Config, key: &str, outputs: &[(PathBuf, String)]) -> PublishRequest {
        let files = snapshot_rustc_outputs(config, outputs).unwrap();
        PublishRequest {
            kind: PublishKind::Rustc(Box::new(RustcPublish {
                crate_types: vec!["lib".to_string()],
                features: vec!["std".to_string()],
                profile: "dev".to_string(),
                rustc_version: Some("1.0.0 (test)".to_string()),
                post_put: RustcPostPut {
                    unit: "0123abcd".to_string(),
                    package: None,
                    prestage: Vec::new(),
                    predictions: vec![kache_protocol::PredictionRow {
                        identity: format!("identity-{key}"),
                        schema: 1,
                        crate_name: Some("foo".to_string()),
                        json: "{}".to_string(),
                    }],
                },
            })),
            client_epoch: 0,
            client_version: None,
            cache_key: key.to_string(),
            crate_name: "foo".to_string(),
            target: "x86_64-unknown-linux-gnu".to_string(),
            files,
            stdout: String::new(),
            stderr: "warning: w\n".to_string(),
            compile_time_ms: 9,
            publishes_to_remote: false,
            event: crate::events::BuildEvent::new_for_test("foo", EventResult::Miss),
            memo: None,
        }
    }

    /// A library, an executable and metadata. The wrapper clones or hardlinks
    /// each; the store hardlinks only the library and reflinks or copies the
    /// others.
    fn rustc_outputs(dir: &Path, label: &str) -> Vec<(PathBuf, String)> {
        let out = dir.join(format!("out-{label}"));
        std::fs::create_dir_all(&out).unwrap();
        let rlib = out.join("libfoo.rlib");
        std::fs::write(&rlib, format!("rlib bytes of {label}")).unwrap();
        let exe = out.join("foo");
        std::fs::write(&exe, format!("executable bytes of {label}")).unwrap();
        let rmeta = out.join("libfoo.rmeta");
        std::fs::write(&rmeta, format!("rmeta bytes of {label}")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        vec![
            (rlib, "libfoo.rlib".to_string()),
            (exe, "foo".to_string()),
            (rmeta, "libfoo.rmeta".to_string()),
        ]
    }

    fn last_event(config: &Config) -> BuildEvent {
        let events = std::fs::read_to_string(config.event_log_path()).unwrap();
        serde_json::from_str(events.lines().last().unwrap()).unwrap()
    }

    /// The happy path end to end: the handler accepts a rustc unit, the
    /// worker publishes exactly the bytes the wrapper hashed, records the
    /// post-put rows, logs the event as handed off, and removes its files.
    /// The stored entry restores the compiler's bytes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rustc_handoff_publishes_the_bytes_the_wrapper_hashed() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        let outputs = rustc_outputs(dir.path(), "happy");
        let request = rustc_request(&config, &key("rustc happy"), &outputs);
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let snapshots: Vec<PathBuf> = request
            .files
            .iter()
            .map(|f| PathBuf::from(&f.path))
            .collect();
        let response = daemon.handle_publish(request.clone()).await;
        assert!(response.ok, "{:?}", response.error);
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("the worker drains and exits")
            .unwrap();

        let store = Store::open(&config).unwrap();
        let meta = store
            .get(&request.cache_key)
            .unwrap()
            .expect("entry committed");
        assert_eq!(meta.crate_types, vec!["lib".to_string()]);
        assert_eq!(meta.profile, "dev");
        assert_eq!(meta.rustc_version.as_deref(), Some("1.0.0 (test)"));
        assert_eq!(meta.stderr, "warning: w\n");
        for (output, name) in &outputs {
            let file = meta.files.iter().find(|file| &file.name == name).unwrap();
            assert_eq!(
                std::fs::read(store.blob_path(&file.hash)).unwrap(),
                std::fs::read(output).unwrap(),
                "{name} restores the compiler's bytes"
            );
            #[cfg(unix)]
            assert_eq!(file.executable, name == "foo", "{name}");
        }
        assert_eq!(
            store
                .file_hash_cache()
                .get_input_prediction(&format!("identity-{}", request.cache_key))
                .unwrap(),
            Some((1, "{}".to_string())),
            "the daemon records the prediction rows"
        );
        for snapshot in &snapshots {
            assert!(!snapshot.exists(), "{} is removed", snapshot.display());
        }
        let event = last_event(&config);
        assert!(event.store_handed_off);
        assert_eq!(event.result, EventResult::Miss);
        assert_eq!(event.store_new_blobs, 3);
        assert!(event.store_error.is_empty(), "{}", event.store_error);
        // The executable and the metadata are never hardlink-ingested.
        assert!(
            event.store_reflinked_bytes + event.store_copied_bytes > 0,
            "{event:?}"
        );
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Committed(_)
        ));
    }

    /// A handed-off file whose identity changed after the wrapper hashed it is
    /// never published under the key: the job is dropped, the event says why,
    /// and the files and the key are released.
    #[test]
    fn a_rustc_handoff_whose_identity_changed_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let store = Store::open(&config).unwrap();
        let outputs = rustc_outputs(dir.path(), "changed");
        let request = rustc_request(&config, &key("rustc changed"), &outputs);
        // The library was hardlinked: rewriting the output in place rewrites
        // the snapshot the daemon reads. A longer write changes the size,
        // which no timestamp granularity can hide.
        {
            use std::io::Write;
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .open(&outputs[0].0)
                .unwrap();
            output.write_all(b"RLIB bytes, rewritten in place").unwrap();
        }
        let snapshot = PathBuf::from(&request.files[0].path);
        let BuildClaim::Acquired(lock) = store.claim_build(&request.cache_key).unwrap() else {
            panic!("fresh key");
        };
        publish_one(
            &daemon,
            &config,
            &store,
            PublishJob {
                request: request.clone(),
                owns_event: true,
                _lock: lock,
            },
        );
        assert!(
            store.get(&request.cache_key).unwrap().is_none(),
            "never published"
        );
        assert!(!snapshot.exists());
        let event = last_event(&config);
        assert!(event.store_handed_off);
        assert!(
            event
                .store_error
                .contains("libfoo.rlib changed after it was hashed"),
            "{}",
            event.store_error
        );
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Acquired(_)
        ));
    }

    /// A hardlink added to an output after its snapshot, as Cargo's uplift
    /// makes, moves only its change time: the daemon hashes that snapshot,
    /// finds the wrapper's digest, and stores the compiler's bytes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rustc_handoff_whose_output_gained_a_hardlink_is_stored() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        let outputs = rustc_outputs(dir.path(), "uplifted");
        let request = rustc_request(&config, &key("rustc uplifted"), &outputs);
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let sent = fingerprint_from_wire(request.files[0].identity.as_ref().unwrap());
        // Link until the change time lands on a later tick of the clock.
        let uplifted = dir.path().join("libfoo-uplifted.rlib");
        while file_identity(&outputs[0].0).unwrap().ctime_ns == sent.ctime_ns {
            let _ = std::fs::remove_file(&uplifted);
            std::fs::hard_link(&outputs[0].0, &uplifted).unwrap();
        }
        let response = daemon.handle_publish(request.clone()).await;
        assert!(response.ok, "{:?}", response.error);
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("the worker drains and exits")
            .unwrap();

        let event = last_event(&config);
        assert!(event.store_error.is_empty(), "{}", event.store_error);
        let store = Store::open(&config).unwrap();
        let meta = store
            .get(&request.cache_key)
            .unwrap()
            .expect("entry committed");
        let library = meta
            .files
            .iter()
            .find(|file| file.name == "libfoo.rlib")
            .unwrap();
        assert_eq!(
            std::fs::read(store.blob_path(&library.hash)).unwrap(),
            b"rlib bytes of uplifted"
        );
    }

    /// A same-size rewrite whose modification time is put back moves only
    /// the change time too, but the snapshot's digest is not the wrapper's:
    /// the job is dropped and nothing is stored.
    #[test]
    fn a_rustc_handoff_rewritten_with_its_mtime_restored_is_dropped() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let store = Store::open(&config).unwrap();
        let outputs = rustc_outputs(dir.path(), "restored");
        let request = rustc_request(&config, &key("rustc restored"), &outputs);
        let sent = fingerprint_from_wire(request.files[0].identity.as_ref().unwrap());
        let output = &outputs[0].0;
        let modified = std::fs::metadata(output).unwrap().modified().unwrap();
        let rewrite = vec![b'X'; usize::try_from(sent.size).unwrap()];
        // Rewrite until the change time lands on a later tick of the clock.
        while file_identity(output).unwrap().ctime_ns == sent.ctime_ns {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(output)
                .unwrap();
            file.write_all(&rewrite).unwrap();
            file.set_modified(modified).unwrap();
        }
        assert!(
            same_bytes_stamp(&file_identity(output).unwrap(), &sent),
            "only the change time moved"
        );
        let BuildClaim::Acquired(lock) = store.claim_build(&request.cache_key).unwrap() else {
            panic!("fresh key");
        };
        publish_one(
            &daemon,
            &config,
            &store,
            PublishJob {
                request: request.clone(),
                owns_event: true,
                _lock: lock,
            },
        );
        assert!(
            store.get(&request.cache_key).unwrap().is_none(),
            "never published"
        );
        assert!(
            last_event(&config)
                .store_error
                .contains("libfoo.rlib changed after it was hashed")
        );
    }

    /// The daemon never reads a handed-off file's bytes: a digest that is not
    /// theirs, sent with the file's identity, is the one the entry records.
    /// Durability is deferred: a strict put's flush reads every blob back to
    /// verify it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rustc_handoff_is_stored_under_the_wrappers_hash_unread() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().join("cache"));
        config.deferred_durability = true;
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        let mut request = rustc_request(
            &config,
            &key("rustc unread"),
            &rustc_outputs(dir.path(), "unread"),
        );
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let sent = blake3::hash(b"not the library's bytes")
            .to_hex()
            .to_string();
        request.files[0].hash = Some(sent.clone());
        let response = daemon.handle_publish(request.clone()).await;
        assert!(response.ok, "{:?}", response.error);
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("the worker drains and exits")
            .unwrap();

        let store = Store::open(&config).unwrap();
        let meta = store
            .stored_meta(&request.cache_key)
            .expect("entry committed");
        let library = meta
            .files
            .iter()
            .find(|file| file.name == "libfoo.rlib")
            .unwrap();
        assert_eq!(library.hash, sent);
        assert!(last_event(&config).store_error.is_empty());
    }

    /// Only an entry whose blobs match the wrapper's hashes is uploaded: the
    /// daemon verifies a deferred entry before it queues the upload, and an
    /// entry that fails stays local and pending.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rustc_handoff_is_uploaded_only_once_verified() {
        let Some(dir) = publish_fixture_child_root(
            "daemon_publish::tests::a_rustc_handoff_is_uploaded_only_once_verified",
            "KACHE_TEST_REMOTE_PUBLISH_ROOT",
        ) else {
            return;
        };
        let mut config = crate::test_support::test_config(dir.join("cache"));
        config.deferred_durability = true;
        config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (upload_tx, mut uploads) = tokio::sync::mpsc::unbounded_channel();
        daemon.set_upload_tx(upload_tx);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        let mut receipts = Vec::new();
        for label in ["verified", "unverified"] {
            let mut request = rustc_request(&config, &key(label), &rustc_outputs(&dir, label));
            request.publishes_to_remote = true;
            if label == "unverified" {
                request.files[0].hash = Some(blake3::hash(b"other bytes").to_hex().to_string());
            }
            receipts.push(HandoffReceipt::new(&request).unwrap());
            let response = daemon.handle_publish(request).await;
            assert!(response.ok, "{:?}", response.error);
        }
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("the worker drains and exits")
            .unwrap();

        let queued = uploads.try_recv().expect("the verified entry is queued");
        assert_eq!(queued.key, key("verified"));
        assert!(uploads.try_recv().is_err(), "the unverified entry is not");
        let store = Store::open(&config).unwrap();
        assert!(store.stored_meta(&key("unverified")).is_some());
        assert_eq!(store.pending_durability().unwrap(), 1);
        std::fs::write(dir.join("publisher-complete"), b"ok").unwrap();
    }

    /// An entry the daemon's periodic flush verified and promoted before the
    /// daemon's own flush ran is uploaded all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_entry_the_periodic_flush_promoted_first_is_uploaded() {
        let Some(dir) = publish_fixture_child_root(
            "daemon_publish::tests::an_entry_the_periodic_flush_promoted_first_is_uploaded",
            "KACHE_TEST_REMOTE_PUBLISH_ROOT",
        ) else {
            return;
        };
        let mut config = crate::test_support::test_config(dir.join("cache"));
        config.deferred_durability = true;
        config.remote = Some(crate::config::RemoteConfig::test_s3("bucket", "artifacts"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (upload_tx, mut uploads) = tokio::sync::mpsc::unbounded_channel();
        daemon.set_upload_tx(upload_tx);
        let cache_key = key("flushed first");
        let outputs = rustc_outputs(&dir, "flushed");
        let queued_key = cache_key.clone();
        tokio::task::spawn_blocking(move || {
            let store = Store::open(&config).unwrap();
            store
                .put_rustc_with_compile_time(
                    &cache_key,
                    "foo",
                    &["lib".to_string()],
                    &[],
                    "x86_64-unknown-linux-gnu",
                    "dev",
                    &outputs,
                    "",
                    "",
                    9,
                    None,
                )
                .unwrap();
            assert_eq!(store.flush_durability(16).unwrap(), 1, "the periodic flush");
            let post_put = RustcPostPut {
                unit: "0123abcd".to_string(),
                package: None,
                prestage: Vec::new(),
                predictions: Vec::new(),
            };
            crate::wrapper::after_rustc_put(
                &config,
                &store,
                crate::wrapper::PutHost::Daemon(&daemon),
                &cache_key,
                "foo",
                true,
                true,
                &post_put,
            );
        })
        .await
        .unwrap();
        let queued = uploads.try_recv().expect("the durable entry is queued");
        assert_eq!(queued.key, queued_key);
        std::fs::write(dir.join("publisher-complete"), b"ok").unwrap();
    }

    /// Rustc outputs large enough for their hashes to be recorded for a key.
    fn large_rustc_outputs(dir: &Path, label: &str) -> Vec<(PathBuf, String)> {
        let outputs = rustc_outputs(dir, label);
        for (index, (path, _)) in outputs.iter().enumerate() {
            let mut bytes = format!("{label} {index} ").into_bytes();
            bytes.resize(70 * 1024, b'x');
            std::fs::write(path, bytes).unwrap();
        }
        outputs
    }

    fn recorded_hash(store: &Store, path: &Path) -> Option<String> {
        match store.file_hash_cache().lookup_cached(path) {
            crate::store::file_hash::FileHashLookup::Hit(hash) => Some(hash),
            _ => None,
        }
    }

    /// Once the daemon has stored a hand-off and removed its files, a
    /// dependent's key finds each output's hash recorded under the output's
    /// fingerprint as it is then, and reads nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_daemon_records_each_outputs_hash_for_the_next_key() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        let outputs = large_rustc_outputs(dir.path(), "seeded");
        let request = rustc_request(&config, &key("seeded"), &outputs);
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let hashes: Vec<_> = request.files.iter().map(|file| file.hash.clone()).collect();
        let response = daemon.handle_publish(request).await;
        assert!(response.ok, "{:?}", response.error);
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("the worker drains and exits")
            .unwrap();

        let store = Store::open(&config).unwrap();
        for ((output, name), hash) in outputs.iter().zip(hashes) {
            assert_eq!(recorded_hash(&store, output), hash, "{name}");
        }
    }

    /// An output replaced after its snapshot is not the file that was hashed:
    /// the daemon stores the snapshot but records nothing for the output.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_daemon_records_nothing_for_an_output_changed_since_its_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let outputs = large_rustc_outputs(dir.path(), "replaced");
        let request = rustc_request(&config, &key("replaced"), &outputs);
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let response = daemon.handle_publish(request).await;
        assert!(response.ok, "{:?}", response.error);
        // The next compile of the unit writes a new library.
        let rlib = &outputs[0].0;
        std::fs::remove_file(rlib).unwrap();
        std::fs::write(rlib, vec![b'n'; 70 * 1024]).unwrap();
        let worker = spawn_publish_worker(Arc::clone(&daemon), rx).unwrap();
        daemon.publish_queue().close();
        tokio::time::timeout(Duration::from_secs(10), worker)
            .await
            .expect("the worker drains and exits")
            .unwrap();

        let store = Store::open(&config).unwrap();
        assert!(store.stored_meta(&key("replaced")).is_some());
        assert_eq!(recorded_hash(&store, rlib), None);
        assert!(recorded_hash(&store, &outputs[1].0).is_some());
    }

    /// The wrapper records each output's hash once the daemon's link and its
    /// removal of the wrapper's have moved the output's change time, and
    /// never a hash for one of kache's private files.
    #[test]
    fn a_snapshotted_output_is_recorded_after_its_change_time_moved() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let mut outputs = large_rustc_outputs(dir.path(), "wrapper");
        let private = handoff_dir(&config).join("foo.d");
        std::fs::create_dir_all(private.parent().unwrap()).unwrap();
        std::fs::write(&private, vec![b'd'; 70 * 1024]).unwrap();
        outputs.push((private.clone(), "foo.d".to_string()));
        let snapshots = snapshot_rustc_outputs(&config, &outputs).unwrap();
        for snapshot in &snapshots {
            let daemons = PathBuf::from(format!("{}.daemon", snapshot.path));
            std::fs::hard_link(&snapshot.path, &daemons).unwrap();
            std::fs::remove_file(&snapshot.path).unwrap();
        }
        let store = Store::open(&config).unwrap();
        seed_live_outputs(&store, &snapshots);
        for ((output, name), snapshot) in outputs.iter().zip(&snapshots).take(3) {
            assert_eq!(recorded_hash(&store, output), snapshot.hash, "{name}");
        }
        assert!(snapshots[3].live.is_none());
        assert_eq!(recorded_hash(&store, &private), None);
    }

    /// Every live output, executables, metadata and debug databases included,
    /// is hardlinked while the handle that refuses writers is open: the
    /// snapshot is the output's own file. The identity sent is the snapshot's
    /// after that.
    #[test]
    fn a_rustc_snapshot_links_every_output_and_sends_its_identity() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let mut outputs = rustc_outputs(dir.path(), "linked");
        let pdb = outputs[0].0.with_file_name("foo.pdb");
        std::fs::write(&pdb, b"debug database").unwrap();
        outputs.push((pdb, "foo.pdb".to_string()));
        let snapshots = snapshot_rustc_outputs(&config, &outputs).unwrap();
        for ((output, name), snapshot) in outputs.iter().zip(&snapshots) {
            let source = file_identity(output).unwrap();
            let taken = file_identity(Path::new(&snapshot.path)).unwrap();
            assert_eq!(
                (taken.inode, taken.refs_id),
                (source.inode, source.refs_id),
                "{name}: the snapshot is the output's own file"
            );
            let sent = fingerprint_from_wire(snapshot.identity.as_ref().unwrap());
            assert!(
                same_identity(&taken, &sent),
                "{name}: {taken:?} against {sent:?}"
            );
        }
        remove_handoff_files(&snapshots);
    }

    /// A private file the wrapper made under the handoff directory gets a
    /// file of its own, so the wrapper removing it afterwards leaves the
    /// snapshot's identity as it was sent.
    #[test]
    fn a_private_file_is_snapshotted_apart_from_the_wrappers_copy() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let private = handoff_dir(&config);
        std::fs::create_dir_all(&private).unwrap();
        let staged = private.join("unit.d");
        std::fs::write(&staged, b"normalized dep-info").unwrap();
        let snapshots =
            snapshot_rustc_outputs(&config, &[(staged.clone(), "unit.d".to_string())]).unwrap();
        std::fs::remove_file(&staged).unwrap();
        let snapshot = file_identity(Path::new(&snapshots[0].path)).unwrap();
        let sent = fingerprint_from_wire(snapshots[0].identity.as_ref().unwrap());
        assert!(
            same_identity(&snapshot, &sent),
            "{snapshot:?} against {sent:?}"
        );
        remove_handoff_files(&snapshots);
    }

    /// The snapshot keeps nothing of the live outputs open: the next compile
    /// may replace or delete each one at once, and the snapshot of an output
    /// that is not linked keeps the bytes that were hashed.
    #[test]
    fn a_rustc_snapshot_releases_every_output_before_it_returns() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let outputs = rustc_outputs(dir.path(), "released");
        let snapshots = snapshot_rustc_outputs(&config, &outputs).unwrap();
        for (output, _) in &outputs {
            let next = output.with_extension("next");
            std::fs::write(&next, b"the next compile").unwrap();
            std::fs::rename(&next, output).expect("the output can be replaced");
            std::fs::remove_file(output).expect("the output can be deleted");
        }
        let held = &snapshots[1];
        assert_eq!(
            std::fs::read(&held.path).unwrap(),
            b"executable bytes of released"
        );
        assert_eq!(
            held.hash.as_deref(),
            Some(
                blake3::hash(b"executable bytes of released")
                    .to_hex()
                    .as_str()
            )
        );
        remove_handoff_files(&snapshots);
    }

    /// A copy made where a hardlink is refused carries its own identity, but
    /// only while the file it was copied from has the file ID, size and
    /// modification time its wrapper sent and the copy has that size.
    #[test]
    fn a_copied_snapshot_carries_its_own_identity_only_from_an_unchanged_source() {
        let dir = tempfile::tempdir().unwrap();
        let (source, target) = (dir.path().join("source"), dir.path().join("copy"));
        std::fs::write(&source, b"hashed bytes").unwrap();
        let sent = fingerprint_for_wire(&file_identity(&source).unwrap());
        std::fs::copy(&source, &target).unwrap();
        let copied = fingerprint_from_wire(&copied_identity(&sent, &source, &target).unwrap());
        assert!(same_identity(&copied, &file_identity(&target).unwrap()));
        assert_ne!(
            (copied.inode, copied.refs_id),
            (sent.inode, sent.refs_id),
            "the copy is a file of its own"
        );
        {
            use std::io::Write;
            let mut source = std::fs::OpenOptions::new()
                .append(true)
                .open(&source)
                .unwrap();
            source.write_all(b", then more").unwrap();
        }
        assert_eq!(copied_identity(&sent, &source, &target), None);
    }

    /// A write to a hand-off file while the store stages it, which the store's
    /// copy lets through, fails the check after staging, so the job is a miss
    /// and never a wrong entry. A staged copy of another size fails it too.
    #[test]
    fn a_write_during_staging_fails_the_check_after_it() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot");
        std::fs::write(&path, b"hashed").unwrap();
        let identity = file_identity(&path).unwrap();
        assert!(staged_unchanged(&path, &identity, 6));
        assert!(!staged_unchanged(&path, &identity, 5));
        // Rewrite until the modification time lands on a later tick.
        while file_identity(&path).unwrap().mtime_ns == identity.mtime_ns {
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.write_all(b"HASHED").unwrap();
        }
        assert!(!staged_unchanged(&path, &identity, 6));
    }

    /// A rustc request must carry a hash and an identity for every file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rustc_handoff_without_hashes_or_identities_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let mut request = rustc_request(
            &config,
            &key("rustc unhashed"),
            &rustc_outputs(dir.path(), "unhashed"),
        );
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let mut unidentified = request.clone();
        request.files[1].hash = None;
        let response = daemon.handle_publish(request).await;
        assert!(response.error.unwrap().contains("without a hash"));
        unidentified.files[0].identity = None;
        let response = daemon.handle_publish(unidentified).await;
        assert!(response.error.unwrap().contains("an identity"));
    }

    /// A rustc hand-off is queued whatever the backlog, past the jobs that
    /// refuse a C/C++ object. The backlog, with the jobs waiting and the
    /// oldest one's age, is in the daemon's stats and on the event of each
    /// job the worker stores, and drains to zero.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rustc_handoff_is_queued_whatever_the_backlog() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let progress = daemon.publish_queue().progress();
        let queued_at = std::time::Instant::now() - Duration::from_secs(5);
        progress
            .queued()
            .extend(std::iter::repeat_n(queued_at, PUBLISH_QUEUE_CAPACITY));
        let outputs = rustc_outputs(dir.path(), "backlog");
        let request = rustc_request(&config, &key("rustc backlog"), &outputs);
        let _receipt = HandoffReceipt::new(&request).unwrap();
        let cc = handoff_request(&config, &key("cc backlog"), dir.path());
        let _cc_receipt = HandoffReceipt::new(&cc).unwrap();

        let response = daemon.handle_publish(cc).await;
        assert!(response.error.unwrap().contains("queue full"));
        let response = daemon.handle_publish(request.clone()).await;
        assert!(response.ok, "{:?}", response.error);
        let backlog = progress.backlog();
        assert_eq!(backlog.jobs, PUBLISH_QUEUE_CAPACITY + 1);
        assert!(backlog.oldest_ms >= 5_000, "{backlog:?}");

        let stats = |daemon: &Daemon| {
            daemon
                .handle_stats(&crate::daemon::StatsRequest {
                    include_entries: false,
                    include_summaries: false,
                    sort_by: None,
                    event_hours: None,
                    event_secs: None,
                    client_epoch: 0,
                    client_version: None,
                })
                .stats
                .unwrap()
        };
        let queued = stats(&daemon);
        assert_eq!(queued.store_queue, PUBLISH_QUEUE_CAPACITY + 1);
        assert!(queued.store_queue_age_ms >= 5_000);

        // The rustc job is the newest; the worker takes the oldest first.
        let job = rx.recv().await.unwrap();
        assert_eq!(job.request.cache_key, request.cache_key);
        progress.taken();
        let store = Store::open(&config).unwrap();
        publish_one(&daemon, &config, &store, job);
        let event = last_event(&config);
        assert!(event.store_error.is_empty(), "{}", event.store_error);
        assert_eq!(event.daemon_store_queue, PUBLISH_QUEUE_CAPACITY as u64);
        assert!(event.daemon_store_queue_age_ms >= 5_000, "{event:?}");

        for _ in 0..PUBLISH_QUEUE_CAPACITY {
            progress.taken();
        }
        assert_eq!(progress.backlog(), Backlog::default());
        let drained = stats(&daemon);
        assert_eq!((drained.store_queue, drained.store_queue_age_ms), (0, 0));
    }

    /// A compile the daemon ran itself is queued with the key lock its
    /// pipeline holds and owns its event; a refusal hands the request and the
    /// lock back.
    #[test]
    fn a_compile_the_daemon_ran_is_queued_in_process_with_its_lock() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let daemon = Arc::new(Daemon::new(config.clone()));
        let store = Store::open(&config).unwrap();
        let claim = |key: &str| match store.claim_build(key).unwrap() {
            BuildClaim::Acquired(lock) => lock,
            _ => panic!("fresh key"),
        };

        let request = rustc_request(
            &config,
            &key("in-process closed"),
            &rustc_outputs(dir.path(), "closed"),
        );
        let refusal =
            enqueue_in_process(&daemon, request.clone(), claim(&request.cache_key)).unwrap_err();
        assert_eq!(refusal.reason, "queue closed");
        assert_eq!(refusal.request, request);
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Contended
        ));
        drop(refusal);

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.publish_queue().set_sender(tx);
        let progress = daemon.publish_queue().progress();
        if let Err(refusal) =
            enqueue_in_process(&daemon, request.clone(), claim(&request.cache_key))
        {
            panic!("refused: {}", refusal.reason);
        }
        assert_eq!(progress.pending(), 1);
        assert_eq!(progress.backlog().jobs, 1);

        let job = rx.try_recv().unwrap();
        assert!(job.owns_event);
        assert_eq!(
            job.request, request,
            "the job takes the pipeline's own snapshots"
        );
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Contended
        ));
        drop(job);
        assert!(matches!(
            store.claim_build(&request.cache_key).unwrap(),
            BuildClaim::Acquired(_)
        ));
    }

    /// A rustc unit waits longer for the daemon than an object file does.
    #[test]
    fn a_rustc_handoff_has_its_own_budget() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let request = rustc_request(&config, &key("budget"), &[]);
        assert_eq!(handoff_budget(&PublishKind::Cc), Duration::from_millis(25));
        assert_eq!(handoff_budget(&request.kind), Duration::from_millis(250));
    }

    /// Old wrappers send C/C++ hand-offs without a kind or hashes, and new
    /// wrappers keep sending them under the old variant. A rustc hand-off
    /// goes under a variant older daemons refuse as unknown, so they never
    /// store it as an object file.
    #[test]
    fn hand_offs_keep_the_old_wire_and_rustc_takes_a_new_variant() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let cc = handoff_request(&config, &key("wire cc"), dir.path());
        let mut legacy = serde_json::to_value(wire_request(&cc)).unwrap();
        let body = legacy["publish_cc_v2"]
            .as_object_mut()
            .expect("the old variant");
        assert!(body["files"][0].get("hash").is_none());
        assert!(body["files"][0].get("identity").is_none());
        body.remove("kind");
        match serde_json::from_value::<crate::daemon::Request>(legacy).unwrap() {
            crate::daemon::Request::PublishCc(request) => assert_eq!(*request, cc),
            other => panic!("{other:?}"),
        }
        let rustc = rustc_request(
            &config,
            &key("wire rustc"),
            &rustc_outputs(dir.path(), "wire"),
        );
        let wire = serde_json::to_value(wire_request(&rustc)).unwrap();
        assert!(wire.get("publish_v3").is_some(), "{wire}");
        match serde_json::from_value::<crate::daemon::Request>(wire).unwrap() {
            crate::daemon::Request::Publish(request) => assert_eq!(*request, rustc),
            other => panic!("{other:?}"),
        }
        remove_handoff_files(&rustc.files);
    }

    #[cfg(unix)]
    #[test]
    fn handing_off_without_a_socket_declines_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        let request = PublishRequest {
            kind: PublishKind::Cc,
            client_epoch: 0,
            client_version: None,
            cache_key: "k".repeat(64),
            crate_name: "a.c".to_string(),
            target: String::new(),
            files: Vec::new(),
            stdout: String::new(),
            stderr: String::new(),
            compile_time_ms: 1,
            publishes_to_remote: false,
            event: crate::events::BuildEvent::new_for_test("a.c", crate::events::EventResult::Miss),
            memo: None,
        };
        let started = std::time::Instant::now();
        let outcome = hand_off_publish(&config, &request);
        assert!(matches!(outcome, Handoff::Declined(reason) if reason.contains("socket")));
        assert!(started.elapsed() < Duration::from_millis(100));
    }
}
