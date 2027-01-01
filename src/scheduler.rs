//! Machine-wide miss-path scheduler.
//!
//! After a local and remote miss, the wrapper joins a flight for the
//! invocation's cache key, then takes a memory-weighted permit, then the
//! per-key [`crate::store::Store::claim_build`] lock. Hits never consult
//! this module; a passthrough does only when it runs a compile that takes a
//! slot, such as the native runtime warmup or a test the settings keep uncached.
//!
//! Lease files live under `<cache>/scheduler/`. Each admitted compile holds
//! an OS file lock; the kernel releases it if the wrapper dies — the same
//! invariant as [`crate::store::Store::try_lock`]. A waiter that finds those
//! locks held sleeps until one is released, instead of scanning the pool at
//! [`POLL_INTERVAL`].
//!
//! The permit pool size is [`default_pool_size`]:
//! `std::thread::available_parallelism()`, with a floor of 1. Unmeasured
//! compiles occupy [`UNMEASURED_COMPILE_WEIGHT`] slots; unmeasured
//! invocations that run the system linker occupy [`UNMEASURED_LINK_WEIGHT`]. After a real compile, Unix
//! and Windows wrappers record the child's peak memory, for rustc by unit (see [`weight_key`]); later
//! invocations of that unit occupy `ceil(memory / slot)` slots, clamped to the pool, where a slot is the
//! machine's memory divided by the pool and at least 512 MiB.
//!
//! Under memory pressure (see [`pressure`]) ordinary admission keeps the
//! slots compiles hold within a shared ceiling that falls while pressure
//! lasts and grows back once it has cleared. After a capacity wait reaches
//! its limit, and while `[cache] scheduler_recovery` is on (the default),
//! recovery admits at most one extra compile and two extra weighted slots.
//! Linux cgroup-v2 limits are logged for diagnostics.
//!
//! Waiters take free slots in [`queue`] order: by arrival, foreground builds
//! ahead of background ones (see [`priority`]), and a large request is passed
//! by smaller ones only a bounded number of times. The slot locks stay the
//! authority for capacity; the queue only orders who may lock them next.
//!
//! If the scheduler directory cannot be used or the shared coordination
//! allowance (`[cache] scheduler_wait_timeout_secs`, where `0` waits without
//! a limit) is spent, compilation continues without a permit.
//! [`Config::scheduler`] / `KACHE_SCHEDULER=0` turns the module off.
//!
//! Test binaries run through `kache test-runner` take slots too, but only
//! above the compile reserve ([`reserve_for`]), so a compile always has a
//! slot to wait for. A running test holds a marker per slot under
//! `scheduler/tests/` and passes the path of its lowest one to its children
//! in [`TEST_LEASE_ENV`]. A compile or test runner started under that marker
//! is covered by the test's slots and takes none of its own; see
//! [`lease_covers`]. With the experimental `[cache] scheduler_test_memory_pressure`
//! on, a test lease under memory pressure also keeps the slots held within
//! the shared ceiling ([`test_excess`], [`test_ask`], [`test_keep`]).

mod budget;
mod permit_wait;
pub(crate) mod pressure;
mod priority;
mod queue;
use anyhow::Result;
pub(crate) use budget::{BudgetWait, InvocationWaitScope};
use kache_core::scheduler::SchedulerPressure;
use kache_protocol::{SchedulerDecision, SchedulerOutcome, SchedulerPhase};
pub(crate) use priority::{InvocationPriorityScope, Priority};
use std::fs;
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use crate::store::StoreLock;

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn unavailable_outcome() -> SchedulerOutcome {
    if crate::invocation::process::check().is_err() {
        SchedulerOutcome::Cancelled
    } else {
        SchedulerOutcome::Unavailable
    }
}

fn record_decision(phase: SchedulerPhase, outcome: SchedulerOutcome, elapsed: Duration) {
    crate::opcounts::record_scheduler_decision(SchedulerDecision {
        phase,
        outcome,
        elapsed_ms: duration_ms(elapsed),
        ..Default::default()
    });
}

/// Permit slots occupied by a crate with no RSS sample.
pub const UNMEASURED_COMPILE_WEIGHT: u32 = 1;
/// Permit slots occupied by an unmeasured rustc invocation that runs the
/// system linker (see [`crate::args::RustcArgs::invokes_linker`]).
pub const UNMEASURED_LINK_WEIGHT: u32 = 2;
/// The least RSS one permit slot stands for once a crate has been measured.
/// A slot is the machine's memory shared across the pool, never less than
/// this (see [`slot_bytes`]).
pub const RSS_BYTES_PER_SLOT: u64 = 512 * 1024 * 1024;

/// Environment variable that carries a running test's lease marker to its
/// children. Its value is the marker's absolute path.
pub use kache_config::TEST_LEASE_ENV;

/// The coordination allowance outside a scope, and the default of
/// `[cache] scheduler_wait_timeout_secs`.
pub(crate) const WAIT_TIMEOUT: Duration =
    Duration::from_secs(crate::config::DEFAULT_SCHEDULER_WAIT_TIMEOUT_SECS);
/// How long a test waits for slots before it names who holds them.
const TEST_WAIT_NOTICE: Duration = Duration::from_secs(10);
/// How long a test lease waits for its marker, never longer than its wait
/// for slots.
const MARKER_WAIT: Duration = Duration::from_secs(1);

/// How long one attempt at a test marker waits under a lease that waits
/// `wait_timeout`. A busy marker is a compile counting markers, which lets
/// go at once, so a lease with no wait limit (`Duration::MAX`) retries it,
/// cancellably, instead of running unleased.
fn marker_wait(wait_timeout: Duration) -> Duration {
    if wait_timeout == Duration::MAX {
        Duration::MAX
    } else {
        MARKER_WAIT.min(wait_timeout)
    }
}
/// How soon a discovery flight or an empty permit scan retries. A permit
/// scan that found a held slot sleeps in [`permit_wait`] instead.
const POLL_INTERVAL: Duration = Duration::from_millis(10);
/// How long a peer on another tree waits for a discovery flight's holder
/// ([`join_discovery_flight_of_tree`]) before it keys without the flight:
/// long enough for a small unit's holder to compile and store, so a peer
/// with the same key restores its entry rather than compiling it too.
const OTHER_TREE_GRACE: Duration = Duration::from_secs(2);

/// What [`join_discovery_flight`] found: the flight, and whether another
/// process held it first. Only after a wait can the previous holder have
/// published the read set this process looked for before joining, so a
/// caller that took the flight at once need not look again.
pub(crate) struct DiscoveryFlight {
    pub(crate) lock: Option<StoreLock>,
    pub(crate) waited: bool,
}

#[cfg(test)]
thread_local! {
    pub(crate) static COMPILE_WAIT_OBSERVER: std::cell::Cell<Option<std::sync::mpsc::Sender<()>>> =
        const { std::cell::Cell::new(None) };
    static DISCOVERY_WAIT_OBSERVER: std::cell::RefCell<Option<std::sync::mpsc::Sender<()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Notify this thread's test after the first attempt found the flight held.
#[cfg(test)]
pub(crate) fn observe_next_discovery_wait_for_test(notify: std::sync::mpsc::Sender<()>) {
    DISCOVERY_WAIT_OBSERVER.with(|observer| {
        assert!(observer.borrow_mut().replace(notify).is_none());
    });
}

/// Coalesce dependency discovery before taking a compile flight, a permit or
/// a cache-key lock. The holder keeps this guard through prediction publish.
/// Errors and timeout leave the ordinary key/compile path available.
pub(crate) fn join_discovery_flight(cache_dir: &Path, identity: &str) -> DiscoveryFlight {
    join_discovery_flight_of_tree(cache_dir, identity, None)
}

/// [`join_discovery_flight`] for a unit under a tree guard, `tree` its
/// digest. The holder notes its tree beside the flight. What it publishes is
/// usable only under that digest, so a peer on another tree (a checkout of
/// another branch) gains nothing from the holder's whole compile: after
/// [`OTHER_TREE_GRACE`] (counted from its own first look) it keys without
/// the flight, as a peer whose wait ran out does, and compiles beside the
/// holder. A peer on the holder's tree, or one that cannot read the note
/// yet, waits as before. A peer with the holder's own key restores the
/// holder's entry only once it is stored: a holder that compiles before
/// keying holds no compile flight to meet it at, so a peer that keys first
/// compiles the unit too.
///
/// Such an early end is recorded as [`SchedulerOutcome::TimeoutFallback`],
/// as a wait that ran out is (the phase trace tells them apart), and does
/// not count as a wait: the holder still holds the flight and has published
/// nothing, and what it will publish is another tree's, so there is nothing
/// to look for again.
pub(crate) fn join_discovery_flight_of_tree(
    cache_dir: &Path,
    identity: &str,
    tree: Option<&str>,
) -> DiscoveryFlight {
    let _trace = crate::phase_trace::phase("discovery_flight_wait");
    let path = cache_dir
        .join("scheduler/discovery")
        .join(blake3::hash(identity.as_bytes()).to_hex().as_str());
    let started = Instant::now();
    let wait = BudgetWait::coordination();
    let (result, outcome) =
        match acquire_discovery(&path, tree, wait.timeout, OTHER_TREE_GRACE, POLL_INTERVAL) {
            Ok(Discovery::Held(mut lock, waited)) => {
                lock.mark_note(tree);
                let outcome = if waited {
                    SchedulerOutcome::PeerCompleted
                } else {
                    SchedulerOutcome::Admitted
                };
                let flight = DiscoveryFlight {
                    lock: Some(lock),
                    waited,
                };
                (flight, outcome)
            }
            Ok(Discovery::Busy) => {
                let flight = DiscoveryFlight {
                    lock: None,
                    waited: true,
                };
                (flight, SchedulerOutcome::TimeoutFallback)
            }
            Ok(Discovery::OtherTree) => {
                crate::phase_trace::decision("discovery_flight", "other_tree");
                let flight = DiscoveryFlight {
                    lock: None,
                    waited: false,
                };
                (flight, SchedulerOutcome::TimeoutFallback)
            }
            Err(error) => {
                tracing::debug!("discovery flight unavailable: {error:#}");
                let flight = DiscoveryFlight {
                    lock: None,
                    waited: false,
                };
                (flight, unavailable_outcome())
            }
        };
    record_decision(SchedulerPhase::Discovery, outcome, started.elapsed());
    result
}

/// What [`acquire_discovery`] found.
enum Discovery {
    /// The flight, and whether a wait came first: a flight taken at once
    /// had no holder, so nothing can have been published since the caller
    /// last looked.
    Held(StoreLock, bool),
    /// Still held when the wait ran out.
    Busy,
    /// Held past the grace by a holder that noted another tree.
    OtherTree,
}

/// Whether a holder's note (a digest, then the roots it walked, one per
/// line) names another tree than `mine`: another digest, and no root in
/// common. Two builds of one checkout into different target directories
/// each see the other's target directory, so their digests differ; the
/// waiter still shares the holder's key and restores its entry. A
/// workspace unit without a tree guard notes an empty digest, and only its
/// roots tell its tree.
pub(crate) fn is_another_tree(holder: &str, mine: &str) -> bool {
    let mut holder = holder.lines();
    let mut mine = mine.lines();
    let digest = mine.next();
    if holder.next() == digest && digest.is_some_and(|digest| !digest.is_empty()) {
        return false;
    }
    let roots: Vec<&str> = mine.collect();
    !holder.any(|root| roots.contains(&root))
}

/// Take the flight at `path`, waiting up to `timeout` for its holder, or
/// only up to `grace` when the holder noted a tree other than `tree`. Past
/// the grace, each poll reads the note again (a few bytes, at most every
/// `poll`): a holder that has not written it yet, or the next holder, may.
fn acquire_discovery(
    path: &Path,
    tree: Option<&str>,
    timeout: Duration,
    grace: Duration,
    poll: Duration,
) -> Result<Discovery> {
    if let Some(lock) = acquire_within(path, Duration::ZERO, Duration::ZERO)? {
        return Ok(Discovery::Held(lock, false));
    }
    tracing::debug!("waiting for in-flight dependency discovery");
    #[cfg(test)]
    DISCOVERY_WAIT_OBSERVER.with(|observer| {
        if let Some(notify) = observer.borrow_mut().take() {
            let _ = notify.send(());
        }
    });
    let other_tree = |waited: Duration| {
        waited >= grace
            && tree.is_some_and(|tree| {
                StoreLock::held_note(path).is_some_and(|holder| is_another_tree(&holder, tree))
            })
    };
    Ok(
        match acquire_within_unless(path, timeout, poll, other_tree)? {
            Acquired::Held(lock) => Discovery::Held(lock, true),
            Acquired::TimedOut => Discovery::Busy,
            Acquired::Stopped => Discovery::OtherTree,
        },
    )
}

/// How [`acquire_within_unless`] ended.
enum Acquired {
    Held(StoreLock),
    /// Still busy when the time ran out.
    TimedOut,
    /// Still busy when the caller's stop said to give up.
    Stopped,
}

/// Lock `path`, retrying until `timeout`. `None` when it stayed busy.
fn acquire_within(path: &Path, timeout: Duration, poll: Duration) -> Result<Option<StoreLock>> {
    Ok(
        match acquire_within_unless(path, timeout, poll, |_| false)? {
            Acquired::Held(lock) => Some(lock),
            Acquired::TimedOut | Acquired::Stopped => None,
        },
    )
}

/// [`acquire_within`] that also gives up when `stop`, asked after each busy
/// attempt with how long the wait has run, says so.
fn acquire_within_unless(
    path: &Path,
    timeout: Duration,
    poll: Duration,
    mut stop: impl FnMut(Duration) -> bool,
) -> Result<Acquired> {
    let start = std::time::Instant::now();
    let mut attempt = 0;
    loop {
        crate::invocation::process::check()?;
        if let Some(lock) = StoreLock::try_acquire(path)? {
            return Ok(Acquired::Held(lock));
        }
        let waited = start.elapsed();
        if waited >= timeout {
            return Ok(Acquired::TimedOut);
        }
        // Progress: a wait that goes on has time left. A broken deadline
        // check fails here instead of polling forever.
        debug_assert!(waited < timeout, "a wait past its timeout kept polling");
        if stop(waited) {
            return Ok(Acquired::Stopped);
        }
        // Back off from 1 ms up to `poll`: a waiter learns of the owner's
        // release within milliseconds instead of half a poll interval.
        let nap = crate::store::lock_poll_interval(attempt).min(poll);
        std::thread::sleep(nap.min(timeout.saturating_sub(start.elapsed())));
        attempt += 1;
    }
}

/// Number of permit slots.
///
/// Defaults to `std::thread::available_parallelism()`, with a floor of 1
/// when the OS cannot report it.
pub fn default_pool_size() -> u32 {
    let available = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(1);
    if tracing::enabled!(tracing::Level::DEBUG) {
        ResourceSnapshot::discover().trace_diagnostics(available);
    }
    available
}

/// Identity of a compile flight: the invocation's shape plus its cache key.
///
/// Only a peer computing the same key can be served by the owner's result:
/// a waiter re-checks the store under its own key. Two compiles that merely
/// share a name (every build script is `build_script_build`, every
/// tree-sitter grammar has a `parser.c`, a graph can hold two versions of a
/// crate) must not wait for each other, so [`FlightIdentity::with_key`] is
/// part of the digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlightIdentity {
    compiler: String,
    crate_name: String,
    output_kind: String,
    cache_key: String,
}

impl FlightIdentity {
    pub fn rustc(crate_name: &str, crate_types: &[String], emits_link: bool) -> Self {
        let mut types = crate_types.to_vec();
        types.sort();
        types.dedup();
        let emit = if emits_link { "link" } else { "metadata" };
        let output_kind = if types.is_empty() {
            emit.to_string()
        } else {
            format!("{}|{emit}", types.join(","))
        };
        Self {
            compiler: "rustc".to_string(),
            crate_name: crate_name.to_string(),
            output_kind,
            cache_key: String::new(),
        }
    }

    pub fn cc(source_name: &str) -> Self {
        Self {
            compiler: "cc".to_string(),
            crate_name: source_name.to_string(),
            output_kind: "object".to_string(),
            cache_key: String::new(),
        }
    }

    /// Scope the flight to one cache key.
    pub fn with_key(mut self, cache_key: &str) -> Self {
        self.cache_key = cache_key.to_string();
        self
    }

    fn digest(&self) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(self.compiler.as_bytes());
        hasher.update(&[0]);
        hasher.update(self.crate_name.as_bytes());
        hasher.update(&[0]);
        hasher.update(self.output_kind.as_bytes());
        hasher.update(&[0]);
        hasher.update(self.cache_key.as_bytes());
        hasher.finalize().to_hex().to_string()
    }
}

/// Outcome of [`begin_miss`].
pub enum BeginMiss {
    /// This process should compile. The guard may be empty when the
    /// scheduler is off or the directory is unusable.
    Compile(MissGuard),
    /// A peer finished this identity. Re-check the local store; if that is
    /// still a miss, call [`begin_miss`] again to become the next owner.
    Recheck,
}

/// Locks held by the process that will run the compiler.
///
/// Acquire order is flight then permit (then the caller's key lock).
/// Permit is declared before flight so the slot is released before a
/// waiter can become the next flight owner.
pub struct MissGuard {
    _permit: Option<Permit>,
    _flight: Option<StoreLock>,
    weights_dir: Option<PathBuf>,
}

struct Permit {
    root: PathBuf,
    _slots: Vec<(u32, StoreLock)>,
    _recovery: Vec<StoreLock>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        // Unlock before publishing, so a waiter that wakes can take the slot.
        self._slots.clear();
        self._recovery.clear();
        permit_wait::notify(&self.root);
    }
}

#[derive(Clone)]
struct Scheduler {
    root: PathBuf,
    pool_size: u32,
    wait_timeout: Duration,
    poll_interval: Duration,
}

impl MissGuard {
    pub fn empty() -> Self {
        Self {
            _permit: None,
            _flight: None,
            weights_dir: None,
        }
    }

    fn compiling(permit: Option<Permit>, flight: StoreLock, weights_dir: PathBuf) -> Self {
        Self {
            _permit: permit,
            _flight: Some(flight),
            weights_dir: Some(weights_dir),
        }
    }

    /// True when this miss did not take a flight lock or permit.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self._permit.is_none() && self._flight.is_none()
    }

    /// Record the waited-for compiler child's peak memory under `weight_key`,
    /// and raise its crate's largest peak when the key names a unit.
    ///
    /// No-op when the scheduler did not admit this compile, on platforms
    /// without a memory sample, or when the child never ran.
    pub fn record_compile_rss(&self, weight_key: &str) {
        let Some(dir) = self.weights_dir.as_ref() else {
            return;
        };
        let Some(rss) = peak_child_rss_bytes() else {
            return;
        };
        let _ = write_unit_weight(dir, weight_key, rss);
    }

    /// [`Self::record_compile_rss`], keeping the unit's sample when it is larger.
    pub(crate) fn raise_compile_rss(&self, weight_key: &str) {
        let (Some(dir), Some(rss)) = (self.weights_dir.as_ref(), peak_child_rss_bytes()) else {
            return;
        };
        let _ = write_unit_weight(dir, weight_key, larger_weight(dir, weight_key, rss));
    }
}

/// Ends the crate name in a [`weight_key`]. No crate or file name holds it.
const UNIT_SEPARATOR: char = '\n';

/// The key a rustc unit's peak memory is recorded under: its crate name, then
/// what about the unit changes how much it takes. One crate's library, test
/// harness, `check`, Clippy run, targets and build profiles can differ by
/// gigabytes, and under one name each would be weighed by whichever finished
/// last.
pub(crate) fn weight_key(crate_name: &str, args: &crate::args::RustcArgs) -> String {
    format!(
        "{crate_name}{UNIT_SEPARATOR}{} test={} link={} clippy={} {}",
        args.crate_types.join(","),
        args.is_test,
        args.emits_link(),
        args.is_clippy_chain(),
        args.memory_profile(),
    )
}

/// Consult the scheduler after a local+remote miss.
///
/// Hits and passthroughs must not call this. A disabled or unusable scheduler
/// returns an empty guard. A failed flight still paces the uncoalesced compile.
/// `lease` is the inherited
/// [`TEST_LEASE_ENV`] marker, if any; see [`Scheduler::begin_miss`].
pub fn begin_miss(
    cache_dir: &Path,
    enabled: bool,
    identity: &FlightIdentity,
    weight_key: &str,
    is_link: bool,
    lease: Option<&Path>,
) -> BeginMiss {
    if !enabled {
        return BeginMiss::Compile(MissGuard::empty());
    }
    let scheduler = match Scheduler::open(cache_dir) {
        Ok(scheduler) => scheduler,
        Err(error) => {
            tracing::debug!("scheduler unusable ({error:#}); compiling without a permit");
            record_decision(
                SchedulerPhase::Capacity,
                unavailable_outcome(),
                Duration::ZERO,
            );
            return BeginMiss::Compile(MissGuard::empty());
        }
    };
    scheduler.begin_miss(identity, weight_key, is_link, lease)
}

/// A permit for a compile that runs before it has a key: the compile-first C
/// path, whose discovery flight already keeps two processes from compiling the
/// same unit. Same pool and weights as [`begin_miss`], no flight lock. The pool
/// is what keeps builds that run their own jobs side by side (`make -j` next to
/// `cargo -j`) from oversubscribing the machine, so a compile must not skip it
/// just because its key comes later.
pub fn begin_keyless_compile(
    cache_dir: &Path,
    enabled: bool,
    weight_key: &str,
    is_link: bool,
    lease: Option<&Path>,
) -> MissGuard {
    if !enabled {
        return MissGuard::empty();
    }
    match Scheduler::open(cache_dir) {
        Ok(scheduler) => scheduler.keyless_compile(weight_key, is_link, lease),
        Err(error) => {
            tracing::debug!("scheduler unusable ({error:#}); compiling without a permit");
            record_decision(
                SchedulerPhase::Capacity,
                unavailable_outcome(),
                Duration::ZERO,
            );
            MissGuard::empty()
        }
    }
}

enum FlightJoin {
    Owner(StoreLock),
    Waited,
    FailOpen,
}

impl Scheduler {
    fn open(cache_dir: &Path) -> Result<Self> {
        Self::open_with(
            cache_dir,
            default_pool_size(),
            budget::limit(),
            POLL_INTERVAL,
        )
    }

    fn open_with(
        cache_dir: &Path,
        pool_size: u32,
        wait_timeout: Duration,
        poll_interval: Duration,
    ) -> Result<Self> {
        let root = scheduler_root(cache_dir);
        fs::create_dir_all(permits_dir(&root))?;
        fs::create_dir_all(root.join("flights"))?;
        fs::create_dir_all(root.join("weights"))?;
        Ok(Self {
            root,
            pool_size: pool_size.max(1),
            wait_timeout,
            poll_interval,
        })
    }

    fn weights_dir(&self) -> PathBuf {
        self.root.join("weights")
    }

    fn flight_path(&self, identity: &FlightIdentity) -> PathBuf {
        self.root.join("flights").join(identity.digest())
    }

    fn permit_path(&self, index: u32) -> PathBuf {
        permits_dir(&self.root).join(index.to_string())
    }

    /// Join the flight, then take a permit unless a running test's lease
    /// covers this process.
    ///
    /// A covered compile still joins the flight, so two nested builds of one
    /// key share a compile. It takes no permit: the test's slots stand for
    /// the work the test starts, and a nested build taking permits would
    /// queue behind other compiles while those slots sat idle. That is a
    /// throughput choice. A permit could not deadlock here: once it has
    /// waited, a compile asks for no more slots than tests leave (see
    /// [`compile_need`]). The cost is that a nested build can run more
    /// compiles than its test holds slots.
    fn begin_miss(
        &self,
        identity: &FlightIdentity,
        weight_key: &str,
        is_link: bool,
        lease: Option<&Path>,
    ) -> BeginMiss {
        match self.join_flight(identity) {
            FlightJoin::Owner(flight) => {
                let permit = if lease_covers(lease, &self.root) {
                    record_decision(
                        SchedulerPhase::Capacity,
                        SchedulerOutcome::LeaseCovered,
                        Duration::ZERO,
                    );
                    None
                } else {
                    self.acquire_permit(self.weight_for(weight_key, is_link))
                };
                BeginMiss::Compile(MissGuard::compiling(permit, flight, self.weights_dir()))
            }
            FlightJoin::Waited => BeginMiss::Recheck,
            FlightJoin::FailOpen => {
                BeginMiss::Compile(self.keyless_compile(weight_key, is_link, lease))
            }
        }
    }

    fn keyless_compile(&self, weight_key: &str, is_link: bool, lease: Option<&Path>) -> MissGuard {
        let permit = if lease_covers(lease, &self.root) {
            record_decision(
                SchedulerPhase::Capacity,
                SchedulerOutcome::LeaseCovered,
                Duration::ZERO,
            );
            None
        } else {
            self.acquire_permit(self.weight_for(weight_key, is_link))
        };
        MissGuard {
            _permit: permit,
            _flight: None,
            weights_dir: Some(self.weights_dir()),
        }
    }

    fn join_flight(&self, identity: &FlightIdentity) -> FlightJoin {
        let _trace = crate::phase_trace::phase("flight_join");
        let path = self.flight_path(identity);
        let started = Instant::now();
        let (joined, outcome) = match StoreLock::try_acquire(&path) {
            Ok(Some(lock)) => (FlightJoin::Owner(lock), SchedulerOutcome::Admitted),
            Ok(None) => {
                tracing::debug!(crate_name = %identity.crate_name, "waiting for in-flight compile");
                let waited = Instant::now();
                #[cfg(test)]
                if let Some(notify) = COMPILE_WAIT_OBSERVER.take() {
                    let _ = notify.send(());
                }
                let _trace_wait = crate::phase_trace::phase("flight_wait");
                let wait = BudgetWait::start(self.wait_timeout);
                let outcome = wait_for_lock(&path, wait.timeout, self.poll_interval);
                crate::opcounts::record_flight_wait(waited.elapsed());
                match outcome {
                    Ok(true) => (FlightJoin::Waited, SchedulerOutcome::PeerCompleted),
                    Ok(false) => (FlightJoin::FailOpen, SchedulerOutcome::TimeoutFallback),
                    Err(error) => {
                        tracing::debug!("scheduler flight wait failed ({error:#})");
                        (FlightJoin::FailOpen, unavailable_outcome())
                    }
                }
            }
            Err(error) => {
                tracing::debug!("scheduler flight lock failed ({error:#})");
                (FlightJoin::FailOpen, unavailable_outcome())
            }
        };
        record_decision(SchedulerPhase::Flight, outcome, started.elapsed());
        joined
    }

    /// Slots for the unit `weight_key` names: from its own sample, else from
    /// the largest peak its crate has recorded, else the unmeasured weight.
    fn weight_for(&self, weight_key: &str, is_link: bool) -> u32 {
        let dir = self.weights_dir();
        let measured = read_weight(&dir, weight_key)
            .or_else(|| read_weight(&dir, &crate_peak_key(weight_key)?));
        match measured {
            Some(rss) => weight_from_rss(rss, self.pool_size),
            None if is_link => UNMEASURED_LINK_WEIGHT.min(self.pool_size),
            None => UNMEASURED_COMPILE_WEIGHT.min(self.pool_size),
        }
    }

    /// Acquire ordinary or recovery capacity within the invocation allowance.
    /// The whole call is
    /// attributed to `permit_wait_ms`: an immediately free pool costs
    /// microseconds, a saturated one costs the wait.
    fn acquire_permit(&self, weight: u32) -> Option<Permit> {
        let _trace = crate::phase_trace::phase("permit_wait");
        let started = std::time::Instant::now();
        let wait = BudgetWait::capacity(self.wait_timeout);
        let mut bounded = self.clone();
        bounded.wait_timeout = wait.timeout;
        let request = Request::new(queue::Kind::Compile, false);
        let mut ticket = None;
        let slots = bounded.wait_for_request(
            &request,
            |waited, saved_for_tests| self.observed_need(&request, weight, waited, saved_for_tests),
            &mut ticket,
        );
        let recover = wait.may_overcommit();
        drop(wait);
        let permit = match slots {
            Some(slots) => Some(self.keep(slots, weight)),
            None if recover => self.acquire_recovery_permit(weight, &request, &mut ticket),
            None => None,
        };
        let outcome = match &permit {
            Some(permit) if !permit._recovery.is_empty() => SchedulerOutcome::RecoveryAdmitted,
            Some(_) => SchedulerOutcome::Admitted,
            None => request.evidence.borrow().outcome,
        };
        let elapsed = request.finish(outcome, started);
        crate::opcounts::record_permit_wait(elapsed);
        permit
    }

    /// After the ordinary wait allowance, one compiler can use recovery
    /// capacity. It may overcommit at most two weighted slots (one on a
    /// one-slot pool); a heavier compile still needs regular slots for the
    /// rest. Other waiters keep waiting for capacity, with cancellation.
    fn acquire_recovery_permit(
        &self,
        weight: u32,
        request: &Request,
        ticket: &mut Option<queue::Ticket>,
    ) -> Option<Permit> {
        let wait = BudgetWait::coordination();
        let started = std::time::Instant::now();
        loop {
            if crate::invocation::process::check().is_err() {
                request.evidence.borrow_mut().outcome = SchedulerOutcome::Cancelled;
                return None;
            }
            let seen = permit_wait::snapshot(&self.root);
            let remaining = wait.timeout.saturating_sub(started.elapsed());
            match self.try_recovery_request(weight, request, ticket, remaining) {
                Ok(Some(permit)) => return Some(permit),
                Ok(None) => {
                    let remaining = wait.timeout.saturating_sub(started.elapsed());
                    if remaining.is_zero() {
                        tracing::debug!(
                            "scheduler coordination allowance exhausted; compiling without a permit"
                        );
                        request.evidence.borrow_mut().outcome = SchedulerOutcome::TimeoutFallback;
                        return None;
                    }
                    permit_wait::park(
                        &self.root,
                        None,
                        seen,
                        permit_wait::SATURATED_SLICE.min(remaining),
                    );
                }
                Err(error) => {
                    tracing::debug!(
                        "scheduler recovery unavailable ({error:#}); compiling without a permit"
                    );
                    request.evidence.borrow_mut().outcome = unavailable_outcome();
                    return None;
                }
            }
        }
    }

    #[cfg(test)]
    fn try_recovery_permit(&self, weight: u32) -> Result<Option<Permit>> {
        self.try_recovery_request(
            weight,
            &Request::new(queue::Kind::Compile, false),
            &mut None,
            self.wait_timeout,
        )
    }

    fn try_recovery_request(
        &self,
        weight: u32,
        request: &Request,
        ticket: &mut Option<queue::Ticket>,
        allowance: Duration,
    ) -> Result<Option<Permit>> {
        let started = std::time::Instant::now();
        let ordinary = self.observed_need(request, weight, true, request.saved_for_tests.get());
        if let Collect::Ready(slots) = self.admit(request, ordinary, ticket, allowance)? {
            return Ok(Some(self.keep(slots, weight)));
        }
        let Some(gate) =
            StoreLock::try_acquire_unmarked(&permits_dir(&self.root).join("recovery-0"))?
        else {
            return Ok(None);
        };
        let need = compile_need(weight, self.pool_size, true, || {
            tests_held(&self.root).saturating_add(request.saved_for_tests.get())
        });
        let extra = need.min(2);
        let regular = need - extra;
        let slots = if regular == 0 {
            Vec::new()
        } else {
            match self.admit(
                request,
                regular,
                ticket,
                allowance.saturating_sub(started.elapsed()),
            )? {
                Collect::Ready(slots) => slots,
                Collect::Busy(_) => return Ok(None),
            }
        };
        let mut recovery = vec![gate];
        for index in 1..extra {
            let Some(lock) = StoreLock::try_acquire_unmarked(
                &permits_dir(&self.root).join(format!("recovery-{index}")),
            )?
            else {
                return Ok(None);
            };
            recovery.push(lock);
        }
        if let Some(ticket) = ticket.take() {
            ticket.admitted();
        }
        tracing::debug!(
            requested_slots = need,
            recovery_slots = extra,
            "scheduler wait allowance exhausted; admitted one recovery compile"
        );
        request.evidence.borrow_mut().recovery_slots = Some(extra);
        Ok(Some(Permit {
            root: self.root.clone(),
            _slots: slots,
            _recovery: recovery,
        }))
    }

    /// Free slots an ordinary compile of `weight` waits for: its weight and
    /// the slots above the memory pressure ceiling (see [`pressure::ask`]),
    /// capped by [`compile_need`] at what tests leave.
    fn observed_need(
        &self,
        request: &Request,
        weight: u32,
        waited: bool,
        saved_for_tests: u32,
    ) -> u32 {
        let (ceiling, level) = pressure::ceiling_observed(&self.root, self.pool_size);
        request
            .recovering
            .set(level == Some(pressure::Level::Calm) && ceiling < self.pool_size);
        let mut evidence = request.evidence.borrow_mut();
        evidence.pool_slots = Some(self.pool_size);
        evidence.pressure_ceiling = Some(
            evidence
                .pressure_ceiling
                .map_or(ceiling, |old| old.min(ceiling)),
        );
        if let Some(level) = level {
            let level = match level {
                pressure::Level::Calm => SchedulerPressure::Calm,
                pressure::Level::Warning => SchedulerPressure::Warning,
                pressure::Level::Critical => SchedulerPressure::Critical,
                pressure::Level::Unknown => SchedulerPressure::Unknown,
            };
            evidence.pressure = Some(match (evidence.pressure, level) {
                (Some(SchedulerPressure::Critical), _) | (_, SchedulerPressure::Critical) => {
                    SchedulerPressure::Critical
                }
                (Some(SchedulerPressure::Warning), _) | (_, SchedulerPressure::Warning) => {
                    SchedulerPressure::Warning
                }
                (Some(SchedulerPressure::Calm), SchedulerPressure::Unknown) => {
                    SchedulerPressure::Calm
                }
                (_, level) => level,
            });
        }
        compile_need(
            pressure::ask(weight, self.pool_size, ceiling),
            self.pool_size,
            waited,
            || tests_held(&self.root).saturating_add(saved_for_tests),
        )
    }

    /// Free slots a test of `want` waits for. With the experiment off this is
    /// [`test_need`] and nothing is read; with it on, it also asks for the
    /// [`test_excess`] under the memory pressure ceiling, which is left in
    /// `excess` for [`test_keep`].
    fn observed_test_need(&self, want: u32, excess: &std::cell::Cell<u32>) -> u32 {
        if !pressure::tests_follow_pressure() {
            return test_need(want, self.pool_size);
        }
        let ceiling = pressure::ceiling(&self.root, self.pool_size);
        excess.set(test_excess(self.pool_size, ceiling, || self.idle_reserve()));
        test_ask(want, self.pool_size, excess.get())
    }

    /// The compile reserve slots no one holds. A slot that cannot be probed
    /// counts as held, so a test errs toward the larger ask.
    fn idle_reserve(&self) -> u32 {
        (0..reserve_for(self.pool_size))
            .filter(|index| slot_is_held(&self.permit_path(*index)) == Some(false))
            .count() as u32
    }

    /// Keeps the lowest `keep` (at least one) of `slots` and releases the
    /// rest, waking waiters only when it released any.
    fn release_beyond(&self, mut slots: Vec<(u32, StoreLock)>, keep: u32) -> Vec<(u32, StoreLock)> {
        let keep = keep.max(1) as usize;
        if slots.len() > keep {
            slots.truncate(keep);
            // A test may be waiting for exactly these slots.
            permit_wait::notify(&self.root);
        }
        slots
    }

    /// A permit holding the lowest `weight` of `slots`. The rest were the
    /// free slots the pressure ceiling asks for, which are released at once.
    fn keep(&self, slots: Vec<(u32, StoreLock)>, weight: u32) -> Permit {
        Permit {
            root: self.root.clone(),
            _slots: self.release_beyond(slots, weight),
            _recovery: Vec::new(),
        }
    }

    /// Wait for `need(waited, saved_for_tests)` free slots of `kind`, in
    /// [`queue`] order. The need is asked again on every scan, with `waited`
    /// false on the first, and with the free slots the last scan found the
    /// queue saving for a waiting test: a compile's need shrinks while tests
    /// hold slots or have slots saved for them. With `spare`, the request also
    /// takes the free test slots no waiter wants.
    ///
    /// A scan that locked nothing another process is holding retries on
    /// [`POLL_INTERVAL`]. A scan that found held slots arms a release watch
    /// and scans once more, so an unlock during the arm is not missed, then
    /// sleeps in [`permit_wait`].
    fn wait_for_permit(
        &self,
        kind: queue::Kind,
        need: impl Fn(bool, u32) -> u32,
        spare: bool,
    ) -> Option<Vec<(u32, StoreLock)>> {
        let request = Request::new(kind, spare);
        // Dropped on every return, cancellation included: the request
        // leaves the queue.
        let mut ticket = None;
        self.wait_for_request(&request, need, &mut ticket)
    }

    fn wait_for_request(
        &self,
        request: &Request,
        need: impl Fn(bool, u32) -> u32,
        ticket: &mut Option<queue::Ticket>,
    ) -> Option<Vec<(u32, StoreLock)>> {
        let start = std::time::Instant::now();
        let mut waited = false;
        let mut noticed = false;
        loop {
            if crate::invocation::process::check().is_err() {
                request.evidence.borrow_mut().outcome = SchedulerOutcome::Cancelled;
                return None;
            }
            // A need of zero would never be met.
            let slots_needed = |saved| need(waited, saved).max(1);
            let saved = request.saved_for_tests.get();
            let asking = slots_needed(saved);
            if let Some(notice) =
                self.test_wait_notice(request.kind, start.elapsed(), asking, &mut noticed)
            {
                eprintln!("kache test-runner: {notice}");
            }
            match self.collect_permits(request, asking, ticket, start) {
                WaitStep::Ready(slots) => return Some(slots),
                WaitStep::Stop => return None,
                WaitStep::Busy(busy) if !busy.is_empty() => {
                    let armed = permit_wait::arm(&self.root, &busy);
                    let seen = permit_wait::snapshot(&self.root);
                    // A full-pool request is already the most restrictive
                    // choice. Avoid publishing the same critical pressure
                    // again unless recovery or a test reservation needs a recheck.
                    let saved_now = request.saved_for_tests.get();
                    let asking = if asking == self.pool_size
                        && !request.recovering.get()
                        && saved_now == saved
                    {
                        asking
                    } else {
                        slots_needed(saved_now)
                    };
                    match self.collect_permits(request, asking, ticket, start) {
                        WaitStep::Ready(slots) => return Some(slots),
                        WaitStep::Stop => return None,
                        WaitStep::Busy(_) => {
                            let remaining = self.wait_timeout.saturating_sub(start.elapsed());
                            let nap = permit_wait::SATURATED_SLICE.min(remaining);
                            #[cfg(test)]
                            PERMIT_POLL_MAX.with(|max| max.set(max.get().max(nap)));
                            permit_wait::park(&self.root, armed, seen, nap);
                        }
                    }
                }
                WaitStep::Busy(_) => {
                    let remaining = self.wait_timeout.saturating_sub(start.elapsed());
                    let nap = self.poll_interval.min(remaining);
                    #[cfg(test)]
                    PERMIT_POLL_MAX.with(|max| max.set(max.get().max(nap)));
                    std::thread::sleep(nap);
                }
            }
            waited = true;
        }
    }

    fn test_wait_notice(
        &self,
        kind: queue::Kind,
        waited: Duration,
        need: u32,
        noticed: &mut bool,
    ) -> Option<String> {
        if kind != queue::Kind::Test || *noticed || waited < TEST_WAIT_NOTICE {
            return None;
        }
        *noticed = true;
        let busy = (0..self.pool_size)
            .filter(|&index| slot_is_held(&self.permit_path(index)) == Some(true))
            .count() as u32;
        Some(test_wait_notice(
            waited,
            need,
            &test_holders(&self.root),
            busy.saturating_sub(tests_held(&self.root)),
            kache_store::markers::now_epoch_secs(),
        ))
    }

    /// Take slots above the compile reserve for a test binary.
    ///
    /// Blocks up to the wait timeout for the fixed count or the elastic
    /// floor, then an elastic want also takes every other free test slot
    /// without waiting. `None` means run without a lease.
    ///
    /// With the experiment on, under memory pressure each scan also asks for
    /// the slots above the shared ceiling that the idle compile reserve does
    /// not cover (see [`test_excess`]), and the lease hands them back before
    /// it locks markers (see [`test_keep`]). The queue ticket carries that
    /// larger ask, as a compile's carries [`pressure::ask`].
    fn acquire_test_lease(&self, want: TestWant) -> Option<TestLease> {
        let (floor, elastic) = match want {
            TestWant::Fixed(slots) => (slots, false),
            TestWant::Elastic(floor) => (floor, true),
        };
        let need = test_need(floor, self.pool_size);
        if need == 0 {
            tracing::debug!("no test slots above the compile reserve; running without a lease");
            return None;
        }
        let excess = std::cell::Cell::new(0);
        let mut slots = self.wait_for_permit(
            queue::Kind::Test,
            |_, _| self.observed_test_need(floor, &excess),
            elastic,
        )?;
        // A slot can become free between the floor scan and the spare scan.
        slots.sort_unstable_by_key(|(index, _)| *index);
        // The closure ran before the scan that admitted the lease, so `excess`
        // is that scan's.
        let keep = test_keep(need, slots.len() as u32, excess.get());
        let slots = self.release_beyond(slots, keep);
        // One marker per slot, so a compile can count the slots tests hold.
        let markers = slots
            .iter()
            .map(|(index, _)| self.lock_marker(*index))
            .collect::<Option<Vec<_>>>()?;
        let (lowest, _) = slots.first()?;
        let path = tests_dir(&self.root).join(lowest.to_string());
        Some(TestLease {
            root: self.root.clone(),
            holder: None,
            _markers: markers,
            marker_path: std::path::absolute(&path).unwrap_or(path),
            _slots: slots,
        })
    }

    /// Lock the marker of test slot `index`. Only the holder of a slot locks
    /// its marker, so a busy one is a compile counting markers, which lets
    /// go at once.
    fn lock_marker(&self, index: u32) -> Option<StoreLock> {
        let path = tests_dir(&self.root).join(index.to_string());
        let wait = marker_wait(self.wait_timeout);
        let marker = acquire_within(&path, wait, self.poll_interval)
            .ok()
            .flatten();
        if marker.is_none() {
            tracing::debug!("test lease marker not acquired; running without a lease");
        }
        marker
    }

    /// Lock every free slot in `range` without waiting. A slot this process
    /// already holds is busy to a second handle, so it is skipped.
    fn take_free_slots(&self, range: Range<u32>) -> Vec<(u32, StoreLock)> {
        range
            .filter_map(
                |index| match StoreLock::try_acquire_unmarked(&self.permit_path(index)) {
                    Ok(Some(lock)) => Some((index, lock)),
                    Ok(None) | Err(_) => None,
                },
            )
            .collect()
    }
}

/// Slots at the bottom of the pool that test binaries never take: a quarter
/// of the pool, at least one. Compiles can use every slot.
pub(crate) fn reserve_for(pool: u32) -> u32 {
    (pool / 4).max(1)
}

/// Slots a test asks for: `want`, clamped to the slots above the reserve.
/// Zero when the pool has nothing above the reserve.
pub(crate) fn test_need(want: u32, pool: u32) -> u32 {
    want.min(pool.saturating_sub(reserve_for(pool)))
}

/// The free slots a test must leave beyond its own so the slots held stay
/// within the memory pressure ceiling: those above the ceiling, less the idle
/// compile reserve slots, which count as free as they do for a compile (see
/// [`pressure::ask`]). `idle_reserve` is called only when the ceiling is
/// below the pool.
pub(crate) fn test_excess(pool: u32, ceiling: u32, idle_reserve: impl FnOnce() -> u32) -> u32 {
    let above = pool.saturating_sub(ceiling);
    if above == 0 {
        0
    } else {
        above.saturating_sub(idle_reserve())
    }
}

/// The free test slots a test of `want` waits for: its own and the
/// [`test_excess`], clamped like [`test_need`].
pub(crate) fn test_ask(want: u32, pool: u32, excess: u32) -> u32 {
    test_need(want.saturating_add(excess), pool)
}

/// The slots a lease that took `taken` keeps: it hands back the excess, never
/// going below `need`.
pub(crate) fn test_keep(need: u32, taken: u32, excess: u32) -> u32 {
    taken.saturating_sub(excess).max(need)
}

/// Slots a compile of `weight` asks for.
///
/// The first try asks for the whole weight. Once it has `waited`, a compile
/// heavier than the reserve asks for no more than the slots tests leave,
/// and never less than the reserve. A test may be waiting on this very
/// compile, and tests never take reserve slots, so this is what keeps both
/// moving. Only a heavy compile that has waited calls `tests_held`, which
/// counts the slots tests hold, and the free slots the [`queue`] saves for a
/// waiting test: those are no more a compile's than held ones.
pub(crate) fn compile_need(
    weight: u32,
    pool: u32,
    waited: bool,
    tests_held: impl FnOnce() -> u32,
) -> u32 {
    let need = weight.clamp(1, pool);
    let reserve = reserve_for(pool);
    if waited && need > reserve {
        need.min(pool.saturating_sub(tests_held()).max(reserve))
    } else {
        need
    }
}

/// Slots a scheduled test binary asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestWant {
    /// Exactly this many slots.
    Fixed(u32),
    /// At least this many slots, plus any other free test slots.
    Elastic(u32),
}

/// Slots held by a running test binary.
///
/// `_markers` holds one marker per slot, in the order of `_slots`. Its
/// children find the lowest one through [`TEST_LEASE_ENV`]. `shrink_to`
/// and `Drop` release the markers before the slots, so whoever takes a
/// slot next can always lock its marker.
pub struct TestLease {
    root: PathBuf,
    /// The record that names this lease to a test that waits for slots.
    holder: Option<(PathBuf, String)>,
    _markers: Vec<StoreLock>,
    marker_path: PathBuf,
    _slots: Vec<(u32, StoreLock)>,
}

impl TestLease {
    /// Absolute path of the lease marker.
    pub fn marker_path(&self) -> &Path {
        &self.marker_path
    }

    /// Number of slots held.
    pub fn held(&self) -> u32 {
        self._slots.len() as u32
    }

    /// Release every slot but the lowest `keep` (at least one: the slot
    /// whose marker the binary's children were given), and wake the
    /// requests waiting for them. The number released.
    #[cfg(any(test, target_os = "linux", target_os = "macos"))]
    pub fn shrink_to(&mut self, keep: u32) -> u32 {
        let keep = keep.max(1) as usize;
        if self._slots.len() <= keep {
            return 0;
        }
        let count = (self._slots.len() - keep) as u32;
        // Every released marker must be unlocked before the next slot owner
        // tries to acquire it. The child's inherited marker is first.
        self._markers.truncate(keep);
        self._slots.truncate(keep);
        if let Some((path, what)) = &self.holder {
            let _ = fs::write(path, holder_text(self._slots.len() as u32, what));
        }
        permit_wait::notify(&self.root);
        count
    }

    /// Name this lease `what` to a test that waits for slots, until it is
    /// dropped. The record is named by this process and its start, as
    /// target leases are (see [`crate::target_use`]).
    pub fn name_holder(&mut self, what: &str) {
        let dir = test_holders_dir(&self.root);
        if fs::create_dir_all(&dir).is_err() {
            return;
        }
        let process = crate::process_identity::ProcessIdentity::current();
        let since = kache_store::markers::now_epoch_secs();
        let name = match process.start() {
            Some(start) => format!("{}-{start}", process.pid()),
            None => process.pid().to_string(),
        };
        let what = format!("{since}\t{}", what.replace(['\n', '\r', '\t'], " "));
        let path = dir.join(name);
        if fs::write(&path, holder_text(self.held(), &what)).is_ok() {
            self.holder = Some((path, what));
        }
    }
}

impl Drop for TestLease {
    fn drop(&mut self) {
        if let Some((path, _)) = self.holder.take() {
            let _ = fs::remove_file(path);
        }
        // Unlock before publishing, so a waiter that wakes can take the
        // slots. Markers first; see the struct doc.
        self._markers.clear();
        self._slots.clear();
        permit_wait::notify(&self.root);
    }
}

fn test_holders_dir(root: &Path) -> PathBuf {
    root.join("test-holders")
}

/// A holder record: `<slots>\t<since>\t<what>`.
fn holder_text(slots: u32, since_what: &str) -> String {
    format!("{slots}\t{since_what}")
}

/// A running test lease, as its record names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TestHolder {
    pub(crate) pid: u32,
    pub(crate) slots: u32,
    pub(crate) since: u64,
    pub(crate) what: String,
}

fn parse_test_holder(
    name: &str,
    text: &str,
) -> Option<(crate::process_identity::ProcessIdentity, TestHolder)> {
    use crate::process_identity::ProcessIdentity;
    let (pid, start) = match name.split_once('-') {
        Some((pid, start)) => (pid.parse().ok()?, Some(start.parse().ok()?)),
        None => (name.parse().ok()?, None),
    };
    let process = match start {
        Some(start) => ProcessIdentity::started_at(pid, start),
        None => ProcessIdentity::unrecorded(pid),
    };
    let mut fields = text.splitn(3, '\t');
    let slots = fields.next()?.parse().ok()?;
    let since = fields.next()?.parse().ok()?;
    let what = fields.next()?.to_owned();
    Some((
        process,
        TestHolder {
            pid,
            slots,
            since,
            what,
        },
    ))
}

/// The test leases that name themselves, oldest first. A record whose
/// process is gone is removed.
pub(crate) fn test_holders(root: &Path) -> Vec<TestHolder> {
    let Ok(entries) = fs::read_dir(test_holders_dir(root)) else {
        return Vec::new();
    };
    let mut holders = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some((process, holder)) = fs::read_to_string(entry.path())
            .ok()
            .and_then(|text| parse_test_holder(&name, &text))
        else {
            continue;
        };
        if process.is_running() {
            holders.push(holder);
        } else {
            let _ = fs::remove_file(entry.path());
        }
    }
    holders.sort_by_key(|holder| (holder.since, holder.pid));
    holders
}

/// What a test that has waited `waited` for `need` slots prints: who holds
/// the test slots, for how long, and how many slots compiles hold.
pub(crate) fn test_wait_notice(
    waited: Duration,
    need: u32,
    holders: &[TestHolder],
    compiles: u32,
    now: u64,
) -> String {
    let named: Vec<String> = holders
        .iter()
        .map(|holder| {
            let running = now.saturating_sub(holder.since);
            format!(
                "{} (pid {}, {} slot{}, running {})",
                holder.what,
                holder.pid,
                holder.slots,
                if holder.slots == 1 { "" } else { "s" },
                crate::heartbeat::format_secs(running)
            )
        })
        .collect();
    let tests = if named.is_empty() {
        "no test names itself".to_owned()
    } else {
        format!("tests hold them: {}", named.join(", "))
    };
    format!(
        "waited {} for {need} test slot{}; {tests}; compiles hold {compiles}",
        crate::heartbeat::format_secs(waited.as_secs()),
        if need == 1 { "" } else { "s" },
    )
}

/// Take test slots for a test binary from a pool of `pool` slots, waiting at
/// most `wait`, or until granted when it is `None`. The runner passes
/// [`default_pool_size`].
///
/// `None` means run without a lease: the scheduler directory is unusable,
/// the pool has no slots above the reserve, the wait timed out, or a
/// marker could not be locked.
pub fn acquire_test_lease(
    cache_dir: &Path,
    pool: u32,
    want: TestWant,
    wait: Option<Duration>,
) -> Option<TestLease> {
    match Scheduler::open_with(
        cache_dir,
        pool,
        wait.unwrap_or(Duration::MAX),
        POLL_INTERVAL,
    ) {
        Ok(scheduler) => scheduler.acquire_test_lease(want),
        Err(error) => {
            tracing::debug!("scheduler unusable ({error:#}); running without a lease");
            None
        }
    }
}

/// The fewest slots a test binary takes: its last recorded peak RSS in the
/// slots of the default pool, as a compile is weighed, or 1 with no sample.
/// Callers clamp it to the pool.
pub fn test_floor(cache_dir: &Path, key: &str) -> u32 {
    let slot = slot_bytes(machine_memory(), default_pool_size());
    read_weight(&scheduler_root(cache_dir).join("weights"), key)
        .map_or(1, |rss| weight_in_slots(rss, u32::MAX, slot))
}

/// Record the waited-for test child's peak RSS under `key`. No-op on
/// non-Unix.
pub fn record_test_rss(cache_dir: &Path, key: &str) {
    if let Some(rss) = peak_child_rss_bytes() {
        let _ = write_weight(&scheduler_root(cache_dir).join("weights"), key, rss);
    }
}

/// Record `rss` for the test binary `key`, as [`record_test_rss`] would.
#[cfg(test)]
pub(crate) fn write_test_weight(cache_dir: &Path, key: &str, rss: u64) {
    write_weight(&scheduler_root(cache_dir).join("weights"), key, rss).unwrap();
}

/// Whether `lease` is a held marker of this scheduler's test leases, so the
/// caller runs inside a test that already holds slots. Any error is false.
pub(crate) fn lease_covers(lease: Option<&Path>, root: &Path) -> bool {
    let Some(lease) = lease else {
        return false;
    };
    let Some(parent) = lease.parent() else {
        return false;
    };
    match (parent.canonicalize(), tests_dir(root).canonicalize()) {
        (Ok(parent), Ok(tests)) => parent == tests && slot_is_held(lease) == Some(true),
        _ => false,
    }
}

/// Slots test leases hold: the held markers, one per slot. A marker or
/// directory that cannot be probed counts as every slot, so a compile errs
/// toward the smaller need.
fn tests_held(root: &Path) -> u32 {
    let entries = match fs::read_dir(tests_dir(root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(_) => return u32::MAX,
    };
    let mut held = 0;
    for entry in entries {
        match entry.ok().and_then(|entry| slot_is_held(&entry.path())) {
            Some(true) => held += 1,
            Some(false) => {}
            None => return u32::MAX,
        }
    }
    held
}

fn tests_dir(root: &Path) -> PathBuf {
    root.join("tests")
}

#[cfg(test)]
thread_local! {
    static PERMIT_SCANS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static PERMIT_POLL_MAX: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

#[cfg(test)]
fn note_permit_scan() {
    PERMIT_SCANS.with(|scans| scans.set(scans.get().saturating_add(1)));
}

#[cfg(not(test))]
#[inline]
fn note_permit_scan() {}

#[cfg(test)]
fn reset_permit_scans() {
    PERMIT_SCANS.with(|scans| scans.set(0));
    PERMIT_POLL_MAX.with(|max| max.set(Duration::ZERO));
}

#[cfg(test)]
fn permit_scans() -> u32 {
    PERMIT_SCANS.with(|scans| scans.get())
}

enum Collect {
    Ready(Vec<(u32, StoreLock)>),
    /// Indexes whose locks another holder already had. Slots this scan
    /// locked and could not keep are not listed: they were released.
    Busy(Vec<u32>),
}

enum WaitStep {
    Ready(Vec<(u32, StoreLock)>),
    Busy(Vec<u32>),
    Stop,
}

/// What one permit request asks the [`queue`] for.
struct Request {
    kind: queue::Kind,
    spare: bool,
    rank: u64,
    priority: Priority,
    /// The latest compile admission scan saw calm pressure and a reduced ceiling.
    recovering: std::cell::Cell<bool>,
    /// What the last scan found the queue saving for a waiting test.
    saved_for_tests: std::cell::Cell<u32>,
    evidence: std::cell::RefCell<SchedulerDecision>,
    queued_at: std::cell::Cell<Option<Instant>>,
}

impl Request {
    fn new(kind: queue::Kind, spare: bool) -> Self {
        let priority = priority::current();
        Self {
            kind,
            spare,
            rank: queue::rank(SystemTime::now(), priority),
            priority,
            recovering: std::cell::Cell::new(false),
            saved_for_tests: std::cell::Cell::new(0),
            evidence: std::cell::RefCell::new(SchedulerDecision {
                phase: SchedulerPhase::Capacity,
                background: Some(priority == Priority::Background),
                ..Default::default()
            }),
            queued_at: std::cell::Cell::new(None),
        }
    }

    fn can_advance(&self, waited: Duration) -> bool {
        self.recovering.get()
            && self.priority == Priority::Foreground
            && waited >= Duration::from_secs(2)
    }

    fn available(&self, free: u32) {
        let mut evidence = self.evidence.borrow_mut();
        evidence.available_slots = Some(evidence.available_slots.map_or(free, |old| old.min(free)));
    }

    fn finish(&self, outcome: SchedulerOutcome, started: Instant) -> Duration {
        let finished = Instant::now();
        let elapsed = finished.saturating_duration_since(started);
        let mut evidence = self.evidence.borrow().clone();
        evidence.outcome = outcome;
        evidence.elapsed_ms = duration_ms(elapsed);
        evidence.queued_ms = self
            .queued_at
            .get()
            .map(|at| duration_ms(finished.saturating_duration_since(at)));
        crate::opcounts::record_scheduler_decision(evidence);
        elapsed
    }
}

impl Scheduler {
    fn collect_permits(
        &self,
        request: &Request,
        need: u32,
        ticket: &mut Option<queue::Ticket>,
        start: std::time::Instant,
    ) -> WaitStep {
        note_permit_scan();
        let remaining = self.wait_timeout.saturating_sub(start.elapsed());
        match self.admit(request, need, ticket, remaining) {
            Ok(Collect::Ready(slots)) => WaitStep::Ready(slots),
            Ok(Collect::Busy(busy)) => {
                if start.elapsed() >= self.wait_timeout {
                    tracing::debug!("scheduler permit wait timed out; running without a permit");
                    request.evidence.borrow_mut().outcome = SchedulerOutcome::TimeoutFallback;
                    WaitStep::Stop
                } else {
                    WaitStep::Busy(busy)
                }
            }
            Err(error) => {
                tracing::debug!(
                    "scheduler permit lock failed ({error:#}); running without a permit"
                );
                request.evidence.borrow_mut().outcome = unavailable_outcome();
                WaitStep::Stop
            }
        }
    }
}

impl Scheduler {
    /// The slots a request of `kind` can take.
    fn range(&self, kind: queue::Kind) -> Range<u32> {
        match kind {
            queue::Kind::Compile => 0..self.pool_size,
            queue::Kind::Test => reserve_for(self.pool_size)..self.pool_size,
        }
    }

    /// Take `need` slots if the queue gives them to this request now, and
    /// queue it when it does not. Should the queue be unusable, or its lock
    /// stay held for [`queue::LOCK_WAIT`], take free slots out of order.
    fn admit(
        &self,
        request: &Request,
        need: u32,
        ticket: &mut Option<queue::Ticket>,
        allowance: Duration,
    ) -> Result<Collect> {
        request.saved_for_tests.set(0);
        {
            let mut evidence = request.evidence.borrow_mut();
            evidence.requested_slots = Some(evidence.requested_slots.unwrap_or(0).max(need));
        }
        let wait = queue::LOCK_WAIT.min(allowance);
        match queue::lock(&self.root, wait) {
            Ok(Some(_queue)) => match self.admit_in_order(request, need, ticket) {
                Ok(collect) => return Ok(collect),
                Err(error) => {
                    tracing::debug!("permit queue unusable ({error:#}); taking slots out of order")
                }
            },
            Ok(None) => tracing::debug!("permit queue stayed locked; taking slots out of order"),
            Err(error) => {
                crate::invocation::process::check()?;
                tracing::debug!("permit queue lock failed ({error:#}); taking slots out of order")
            }
        }
        self.collect_unordered(request, need)
    }

    /// Admit under `queue.lock`. With no other ticket queued, this is the
    /// first-come scan of [`Scheduler::collect_unordered`].
    fn admit_in_order(
        &self,
        request: &Request,
        need: u32,
        ticket: &mut Option<queue::Ticket>,
    ) -> Result<Collect> {
        let now = SystemTime::now();
        let mut queued = queue::list(&self.root)?;
        let me = match ticket {
            Some(ticket) => {
                let waited = request
                    .queued_at
                    .get()
                    .map(|at| at.elapsed())
                    .unwrap_or_default();
                let rank = if request.can_advance(waited) {
                    ticket.recovery_rank(request.rank, &queued, queue::pass_budget(self.pool_size))
                } else {
                    request.rank
                };
                if ticket.refresh(rank, need, now)? {
                    // The planner inserts the refreshed entry in rank order.
                    queued.retain(|entry| entry.id != ticket.entry().id);
                }
                ticket.entry().clone()
            }
            None => queue::Entry::new(request.rank, request.kind, need, request.priority),
        };
        let collect = if queued.iter().all(|entry| entry.id == me.id) {
            self.collect_unordered(request, need)?
        } else {
            self.collect_planned(request, &me, queued, now)?
        };
        match collect {
            Collect::Ready(slots) => {
                if let Some(ticket) = ticket.take() {
                    ticket.admitted();
                }
                Ok(Collect::Ready(slots))
            }
            Collect::Busy(busy) => {
                if ticket.is_none() {
                    *ticket = Some(queue::Ticket::create(&self.root, me, now)?);
                    request.queued_at.set(Some(Instant::now()));
                }
                Ok(Collect::Busy(busy))
            }
        }
    }

    /// Take the first `need` free slots of the request's range, and with
    /// `spare` every other free one.
    fn collect_unordered(&self, request: &Request, need: u32) -> Result<Collect> {
        let range = self.range(request.kind);
        let collected = try_collect_slots(self, range.clone(), need as usize)?;
        request.available(match &collected {
            Collect::Ready(slots) => slots.len() as u32,
            Collect::Busy(busy) => (range.len() as u32).saturating_sub(busy.len() as u32),
        });
        Ok(match collected {
            Collect::Ready(mut slots) if request.spare => {
                slots.extend(self.take_free_slots(range));
                Collect::Ready(slots)
            }
            collect => collect,
        })
    }

    /// Lock every free slot of the pool, let [`queue::plan`] decide which are
    /// this request's, and release the rest.
    fn collect_planned(
        &self,
        request: &Request,
        me: &queue::Entry,
        queued: Vec<queue::Entry>,
        now: SystemTime,
    ) -> Result<Collect> {
        // The whole pool, whatever the request's kind: a compile ahead of a
        // test takes reserve slots first.
        let mut free = Vec::new();
        let mut busy = Vec::new();
        for index in 0..self.pool_size {
            match StoreLock::try_acquire_unmarked(&self.permit_path(index))? {
                Some(lock) => free.push((index, lock)),
                None => busy.push(index),
            }
        }
        request.available(free.len() as u32);
        let indexes: Vec<u32> = free.iter().map(|(index, _)| *index).collect();
        let plan = queue::plan(
            &queue::with_entry(queued, me),
            &me.id,
            &indexes,
            reserve_for(self.pool_size),
            queue::pass_budget(self.pool_size),
            request.spare,
            |entry| queue::ready(&self.root, entry, now),
            |entry| queue::passes(&self.root, entry),
        );
        let admitted = match plan {
            Ok(admitted) => admitted,
            Err(waiting) => {
                request.saved_for_tests.set(waiting.saved_for_tests);
                return Ok(Collect::Busy(busy));
            }
        };
        if let Some(passed) = &admitted.passed
            && let Err(error) = queue::record_pass(&self.root, passed)
        {
            tracing::debug!("could not count a pass of the first waiter: {error:#}");
        }
        Ok(Collect::Ready(
            free.into_iter()
                .filter(|(index, _)| {
                    admitted.slots.contains(index) || admitted.spare.contains(index)
                })
                .collect(),
        ))
    }
}

fn try_collect_slots(scheduler: &Scheduler, range: Range<u32>, need: usize) -> Result<Collect> {
    let mut slots = Vec::with_capacity(need);
    let mut busy = Vec::new();
    for index in range {
        match StoreLock::try_acquire_unmarked(&scheduler.permit_path(index))? {
            Some(lock) => {
                slots.push((index, lock));
                if slots.len() == need {
                    return Ok(Collect::Ready(slots));
                }
            }
            None => busy.push(index),
        }
    }
    Ok(Collect::Busy(busy))
}

/// Most flight files one GC sweep unlinks from each flight directory. A
/// build machine leaves one compile flight per missed key and one discovery
/// flight per discovered unit, about 80k and 50k a day on a busy shared
/// store, and GC runs a few times a day. Each removal costs an open, a lock,
/// two stats and an unlink (tens of microseconds on Linux, a few hundred on
/// Windows), so a full batch takes seconds in the daemon's below-normal
/// sweep, and a backlog of a million converges in a handful of sweeps.
pub(crate) const FLIGHT_SWEEP_CAP: usize = 100_000;

/// What [`sweep_stale_flights`] did across both flight directories.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FlightSweepStats {
    pub(crate) removed: usize,
    pub(crate) remaining: usize,
}

/// Unlink the compile and discovery flight files nobody has held for
/// [`crate::store::KEY_LOCK_SWEEP_GRACE`]. A flight is a lock file per
/// missed key or discovered unit, and nothing else ever removes one, so the
/// directories grow by every distinct key the machine has compiled. Each
/// file is taken under its lock before it goes ([`crate::store::sweep_stale_lock_files`]):
/// a held flight stays, and a process that opened one being removed sees
/// it replaced and opens the new file, as with key locks. Up to
/// [`FLIGHT_SWEEP_CAP`] per directory per sweep.
pub(crate) fn sweep_stale_flights(cache_dir: &Path) -> FlightSweepStats {
    sweep_stale_flights_at(
        cache_dir,
        crate::store::KEY_LOCK_SWEEP_GRACE,
        FLIGHT_SWEEP_CAP,
        std::time::SystemTime::now(),
    )
}

fn sweep_stale_flights_at(
    cache_dir: &Path,
    min_age: Duration,
    cap: usize,
    now: std::time::SystemTime,
) -> FlightSweepStats {
    let root = scheduler_root(cache_dir);
    let mut stats = FlightSweepStats::default();
    for dir in [root.join("flights"), root.join("discovery")] {
        let swept = crate::store::sweep_stale_lock_files(&dir, is_flight_name, min_age, cap, now);
        stats.removed += swept.removed;
        stats.remaining += swept.remaining();
    }
    stats
}

/// A flight file's name: the 64 hex digits of a BLAKE3 digest, as
/// [`FlightIdentity::digest`] and [`join_discovery_flight`] write it.
fn is_flight_name(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn scheduler_root(cache_dir: &Path) -> PathBuf {
    cache_dir.join("scheduler")
}

fn permits_dir(root: &Path) -> PathBuf {
    root.join("permits")
}

/// Number of permit slots held by running compiles and by test binaries run
/// through `kache test-runner`, without waiting. Daemon maintenance waits
/// for zero, so a leased test run defers it: the heal and the compaction
/// hold the index write lock, which a build inside the test would wait on.
///
/// Walks the slot files that exist rather than `0..pool_size`: a held slot
/// always has a file, so this covers wrappers that see a different pool size
/// (a container with a CPU limit), and it never creates a file. A cache whose
/// scheduler was never used reports `Some(0)`. `None` means the slots could
/// not be read; treat it as unknown, not as idle.
///
/// Each slot is tested with a shared try-lock that is released at once, so
/// two probes never count each other and a compile polling for a slot loses
/// at most one poll.
pub fn permits_in_use(cache_dir: &Path) -> Option<u32> {
    let root = scheduler_root(cache_dir);
    let entries = match fs::read_dir(permits_dir(&root)) {
        Ok(entries) => entries,
        // Windows reports a file in place of `scheduler/` as not found too.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !root.is_file() => {
            return Some(0);
        }
        Err(_) => return None,
    };
    let mut held = 0;
    for entry in entries {
        if slot_is_held(&entry.ok()?.path())? {
            held += 1;
        }
    }
    Some(held)
}

/// Whether another handle holds the exclusive lock on `path`. `None` when
/// the file cannot be opened or probed.
fn slot_is_held(path: &Path) -> Option<bool> {
    let file = match fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(false),
        Err(_) => return None,
    };
    match file.try_lock_shared() {
        Ok(()) => Some(false),
        Err(std::fs::TryLockError::WouldBlock) => Some(true),
        Err(std::fs::TryLockError::Error(_)) => None,
    }
}

fn wait_for_lock(path: &Path, timeout: Duration, poll: Duration) -> Result<bool> {
    let start = std::time::Instant::now();
    let mut attempt = 0;
    loop {
        crate::invocation::process::check()?;
        if let Some(lock) = StoreLock::try_acquire(path)? {
            drop(lock);
            return Ok(true);
        }
        if start.elapsed() >= timeout {
            return Ok(false);
        }
        let nap = crate::store::lock_poll_interval(attempt).min(poll);
        std::thread::sleep(nap.min(timeout.saturating_sub(start.elapsed())));
        attempt += 1;
    }
}

pub(crate) fn weight_from_rss(rss_bytes: u64, pool_size: u32) -> u32 {
    weight_in_slots(
        rss_bytes,
        pool_size,
        slot_bytes(machine_memory(), pool_size),
    )
}

fn weight_in_slots(rss_bytes: u64, pool_size: u32, slot_bytes: u64) -> u32 {
    let slots = rss_bytes.div_ceil(slot_bytes);
    u32::try_from(slots).unwrap_or(u32::MAX).clamp(1, pool_size)
}

/// The RSS one slot stands for: the machine's memory shared across the
/// pool, or [`RSS_BYTES_PER_SLOT`] when that is less or the memory is
/// unknown. A fixed 512 MiB made a 2 GiB link take half of an 8-slot pool
/// on a machine with 64 GiB; memory pressure itself is watched by
/// [`pressure`].
fn slot_bytes(memory: Option<u64>, pool_size: u32) -> u64 {
    memory.map_or(RSS_BYTES_PER_SLOT, |memory| {
        (memory / u64::from(pool_size.max(1))).max(RSS_BYTES_PER_SLOT)
    })
}

#[cfg(test)]
thread_local! {
    /// The memory a test's scheduler sees: `Some(memory)` stands in for the
    /// machine, so weights do not depend on the host running the suite;
    /// `None` reads the machine.
    static TEST_MEMORY: std::cell::Cell<Option<Option<u64>>> =
        const { std::cell::Cell::new(Some(None)) };
}

/// Physical memory, bounded by the cgroup's `memory.max` on Linux. Read once
/// per process.
fn machine_memory() -> Option<u64> {
    static MEMORY: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    #[cfg(test)]
    if let Some(memory) = TEST_MEMORY.with(std::cell::Cell::get) {
        return memory;
    }
    *MEMORY.get_or_init(detected_memory)
}

fn detected_memory() -> Option<u64> {
    {
        #[cfg(target_os = "linux")]
        {
            let total = fs::read_to_string("/proc/meminfo")
                .ok()
                .and_then(|text| meminfo_total_bytes(&text));
            let limit = ResourceSnapshot::discover().memory_limit_bytes;
            match (total, limit) {
                (Some(total), Some(limit)) => Some(total.min(limit)),
                (total, limit) => total.or(limit),
            }
        }
        #[cfg(target_os = "macos")]
        {
            macos_memsize()
        }
        #[cfg(windows)]
        {
            kache_ipc::windows_process::total_physical_memory()
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
        {
            None
        }
    }
}

#[cfg(target_os = "macos")]
fn macos_memsize() -> Option<u64> {
    let mut bytes: u64 = 0;
    let mut size = std::mem::size_of::<u64>();
    // SAFETY: the name is NUL-terminated, and `bytes`/`size` describe a
    // buffer of exactly the size the kernel writes for hw.memsize.
    let rc = unsafe {
        libc::sysctlbyname(
            c"hw.memsize".as_ptr(),
            (&raw mut bytes).cast(),
            &raw mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    (rc == 0 && bytes > 0).then_some(bytes)
}

/// `MemTotal:` of `/proc/meminfo` in bytes (the kernel's `kB` is KiB).
#[cfg(any(test, target_os = "linux"))]
fn meminfo_total_bytes(text: &str) -> Option<u64> {
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let kib: u64 = line.split_whitespace().next()?.parse().ok()?;
    kib.checked_mul(1024)
}

fn weight_path(weights_dir: &Path, crate_name: &str) -> PathBuf {
    let digest = blake3::hash(crate_name.as_bytes()).to_hex().to_string();
    weights_dir.join(digest)
}

fn read_weight(weights_dir: &Path, crate_name: &str) -> Option<u64> {
    let text = fs::read_to_string(weight_path(weights_dir, crate_name)).ok()?;
    text.trim().parse().ok()
}

fn write_weight(weights_dir: &Path, crate_name: &str, rss: u64) -> Result<bool> {
    let _trace = crate::phase_trace::phase("scheduler_weight");
    fs::create_dir_all(weights_dir)?;
    let path = weight_path(weights_dir, crate_name);
    // A weight is a scheduling hint that the next compile of this crate
    // rewrites, so it needs the atomic rename and nothing more. Flushing it
    // (the file, then its directory) cost two fsyncs per compile, on a path
    // the build script side runs nearly serially.
    crate::atomic::atomic_write_and_replace_deferrable(
        &path,
        true,
        |tmp| {
            let mut file = fs::File::create(tmp)?;
            write!(file, "{rss}")?;
            Ok(())
        },
        |_| Ok(()),
        false,
    )
}

/// Record `rss` for the unit `weight_key` names. Its crate keeps the largest
/// peak of any unit, so a heavy unit's first compile is not weighed by
/// whichever light one ran last.
fn write_unit_weight(weights_dir: &Path, weight_key: &str, rss: u64) -> Result<bool> {
    if let Some(crate_key) = crate_peak_key(weight_key) {
        let peak = larger_weight(weights_dir, &crate_key, rss);
        write_weight(weights_dir, &crate_key, peak)?;
    }
    write_weight(weights_dir, weight_key, rss)
}

/// Where the largest peak of a unit's crate is kept. A C compile records under
/// the bare package name, so the separator keeps the two apart.
fn crate_peak_key(weight_key: &str) -> Option<String> {
    let (crate_name, _) = weight_key.split_once(UNIT_SEPARATOR)?;
    Some(format!("{crate_name}{UNIT_SEPARATOR}"))
}

/// `rss`, or the sample recorded under `key` when that is larger.
fn larger_weight(weights_dir: &Path, key: &str, rss: u64) -> u64 {
    read_weight(weights_dir, key).map_or(rss, |recorded| recorded.max(rss))
}

/// Interpret `getrusage` output as peak child RSS in bytes.
#[cfg(unix)]
pub(crate) fn rss_from_getrusage(rc: i32, ru_maxrss: i64) -> Option<u64> {
    if rc != 0 {
        return None;
    }
    if ru_maxrss <= 0 {
        return None;
    }
    Some(rss_units_to_bytes(ru_maxrss as u64))
}

fn peak_child_rss_bytes() -> Option<u64> {
    if let Some(peak) = crate::opcounts::invocation_child_rss() {
        return peak;
    }
    #[cfg(unix)]
    {
        // SAFETY: `rusage` is a C POD written fully by `getrusage` on success.
        let mut usage = unsafe { std::mem::zeroed::<libc::rusage>() };
        let rc = unsafe { libc::getrusage(libc::RUSAGE_CHILDREN, &mut usage) };
        rss_from_getrusage(rc, usage.ru_maxrss)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// Convert `rusage.ru_maxrss` to bytes. Linux and other Unix report
/// kilobytes; macOS reports bytes.
#[cfg(unix)]
fn rss_units_to_bytes(ru_maxrss: u64) -> u64 {
    #[cfg(target_os = "macos")]
    {
        ru_maxrss
    }
    #[cfg(not(target_os = "macos"))]
    {
        ru_maxrss.saturating_mul(1024)
    }
}

/// Resource limits and usage visible to the current process.
///
/// This snapshot is diagnostic input only. The scheduler's permit files are
/// shared, while cgroup capacity can differ by process. Resource-aware
/// admission therefore needs a shared namespace policy and remains future
/// work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResourceSnapshot {
    /// `None` also means an ancestor `memory.max` was unreadable or malformed,
    /// so diagnostics do not report a partial scan as a complete limit.
    pub(crate) memory_limit_bytes: Option<u64>,
    pub(crate) cpu_limit: Option<CpuLimit>,
    pub(crate) cpuset_cpus: Option<u32>,
    pub(crate) memory_current_bytes: Option<u64>,
    pub(crate) memory_headroom_bytes: Option<u64>,
    /// False when the visible cgroup mount starts below the hierarchy root,
    /// so a tighter limit may exist above it.
    pub(crate) ancestor_limits_complete: bool,
    /// Counters for the current cgroup. Parent counters include descendants,
    /// so summing ancestors would double-count events.
    pub(crate) current_memory_events: Option<MemoryEvents>,
}

impl ResourceSnapshot {
    pub(crate) fn unsupported() -> Self {
        Self {
            memory_limit_bytes: None,
            cpu_limit: None,
            cpuset_cpus: None,
            memory_current_bytes: None,
            memory_headroom_bytes: None,
            ancestor_limits_complete: false,
            current_memory_events: None,
        }
    }

    /// Discover the current process' cgroup-v2 resources where supported.
    pub(crate) fn discover() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::from_domain(ResourceDomain::from_files(
                Path::new("/proc/self/cgroup"),
                Path::new("/proc/self/mountinfo"),
            ))
        }
        #[cfg(not(target_os = "linux"))]
        {
            Self::unsupported()
        }
    }

    #[cfg(any(test, target_os = "linux"))]
    fn from_domain(domain: Option<ResourceDomain>) -> Self {
        domain
            .map(|domain| domain.snapshot())
            .unwrap_or_else(Self::unsupported)
    }

    fn trace_diagnostics(&self, available: u32) {
        let events = self.current_memory_events.unwrap_or_default();
        tracing::debug!(
            available,
            cpu_quota_us = self.cpu_limit.map(|limit| limit.quota_us),
            cpu_period_us = self.cpu_limit.map(|limit| limit.period_us),
            cpu_rounded_cpus = self.cpu_limit.map(CpuLimit::rounded_cpus),
            cpuset_cpus = self.cpuset_cpus,
            memory_limit_bytes = self.memory_limit_bytes,
            memory_current_bytes = self.memory_current_bytes,
            memory_headroom_bytes = self.memory_headroom_bytes,
            ancestor_limits_complete = self.ancestor_limits_complete,
            current_memory_events_known = self.current_memory_events.is_some(),
            current_memory_low = events.low,
            current_memory_high = events.high,
            current_memory_max = events.max,
            current_memory_oom = events.oom,
            current_memory_oom_kill = events.oom_kill,
            current_memory_oom_group_kill = events.oom_group_kill,
            "scheduler resource snapshot; resource-aware admission is future work"
        );
    }
}

/// A parsed cgroup-v2 CPU quota and period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CpuLimit {
    pub(crate) quota_us: u64,
    pub(crate) period_us: u64,
}

impl CpuLimit {
    /// The quota rounded up to a whole CPU. A fractional CPU still needs one
    /// worker to make progress.
    pub(crate) fn rounded_cpus(self) -> u32 {
        self.quota_us
            .div_ceil(self.period_us)
            .min(u64::from(u32::MAX)) as u32
    }
}

/// Counters exposed by cgroup-v2 `memory.events`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MemoryEvents {
    pub(crate) low: u64,
    pub(crate) high: u64,
    pub(crate) max: u64,
    pub(crate) oom: u64,
    pub(crate) oom_kill: u64,
    pub(crate) oom_group_kill: u64,
}

/// The current cgroup and its cgroup-v2 ancestor chain.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg(any(test, target_os = "linux"))]
pub(crate) struct ResourceDomain {
    mount_point: PathBuf,
    current: PathBuf,
    ancestor_limits_complete: bool,
}

#[cfg(any(test, target_os = "linux"))]
impl ResourceDomain {
    /// Construct a domain from injectable proc-style files.
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn from_files(cgroup_file: &Path, mountinfo_file: &Path) -> Option<Self> {
        let cgroup = fs::read_to_string(cgroup_file).ok()?;
        let mountinfo = fs::read_to_string(mountinfo_file).ok()?;
        Self::from_proc_text(&cgroup, &mountinfo)
    }

    /// Construct a domain from proc-style contents.
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn from_proc_text(cgroup: &str, mountinfo: &str) -> Option<Self> {
        let relative = parse_cgroup_v2_path(cgroup)?;
        parse_cgroup2_mounts(mountinfo)
            .into_iter()
            .filter_map(|(mount_root, mount_point)| {
                let current = cgroup_path(&mount_root, &mount_point, &relative)?;
                let depth = mount_root.components().count();
                Some((
                    depth,
                    Self {
                        mount_point,
                        current,
                        ancestor_limits_complete: mount_root == Path::new("/"),
                    },
                ))
            })
            // Prefer the mount that exposes the most ancestors. A subtree
            // bind mount can hide tighter limits above its mount root.
            .min_by_key(|(depth, _)| *depth)
            .map(|(_, domain)| domain)
    }

    #[cfg(all(test, unix))]
    pub(crate) fn current_path(&self) -> &Path {
        &self.current
    }

    pub(crate) fn snapshot(&self) -> ResourceSnapshot {
        let mut memory_limit_bytes: Option<u64> = None;
        let mut memory_headroom_bytes: Option<u64> = None;
        let mut memory_limits_complete = self.ancestor_limits_complete;
        let mut memory_headroom_complete = true;
        let mut cpu_limit: Option<CpuLimit> = None;
        let mut cpu_limits_complete = self.ancestor_limits_complete;
        for path in self.ancestors() {
            let is_mount_root = path == self.mount_point;
            let memory_max = path.join("memory.max");
            match read_memory_limit(&memory_max) {
                Some(Some(limit)) => {
                    memory_limit_bytes = Some(match memory_limit_bytes {
                        Some(current) => current.min(limit),
                        None => limit,
                    });
                    if let Some(current) = read_u64_file(&path.join("memory.current")) {
                        let headroom = limit.saturating_sub(current);
                        memory_headroom_bytes = Some(match memory_headroom_bytes {
                            Some(current) => current.min(headroom),
                            None => headroom,
                        });
                    } else {
                        memory_headroom_complete = false;
                    }
                }
                Some(None) => {}
                None if is_mount_root && matches!(memory_max.try_exists(), Ok(false)) => {}
                None => memory_limits_complete = false,
            }
            let cpu_max = path.join("cpu.max");
            match read_cpu_limit(&cpu_max) {
                Some(Some(limit)) => {
                    cpu_limit = Some(match cpu_limit {
                        Some(current) if cpu_limit_is_tighter(current, limit) => current,
                        _ => limit,
                    });
                }
                Some(None) => {}
                None if is_mount_root && matches!(cpu_max.try_exists(), Ok(false)) => {}
                None => cpu_limits_complete = false,
            }
        }
        if !memory_limits_complete {
            memory_limit_bytes = None;
            memory_headroom_bytes = None;
        } else if !memory_headroom_complete {
            memory_headroom_bytes = None;
        }
        if !cpu_limits_complete {
            cpu_limit = None;
        }

        let memory_current_bytes = read_u64_file(&self.current.join("memory.current"));
        let current_memory_events = fs::read_to_string(self.current.join("memory.events"))
            .ok()
            .and_then(|text| parse_memory_events(&text));

        ResourceSnapshot {
            memory_limit_bytes,
            cpu_limit,
            cpuset_cpus: fs::read_to_string(self.current.join("cpuset.cpus.effective"))
                .ok()
                .and_then(|text| parse_cpuset_cpus(&text)),
            memory_current_bytes,
            memory_headroom_bytes,
            ancestor_limits_complete: self.ancestor_limits_complete,
            current_memory_events,
        }
    }

    fn ancestors(&self) -> impl Iterator<Item = PathBuf> {
        let mut paths = Vec::new();
        let mut path = self.current.clone();
        while path.starts_with(&self.mount_point) {
            paths.push(path.clone());
            if path == self.mount_point {
                break;
            }
            if !path.pop() {
                break;
            }
        }
        paths.into_iter()
    }
}

#[cfg(any(test, target_os = "linux"))]
fn parse_cgroup_v2_path(text: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let mut fields = line.splitn(3, ':');
        let hierarchy = fields.next()?;
        let controllers = fields.next()?;
        // `str::lines` removes the proc line ending. Keep the field itself
        // byte-for-byte: spaces are valid in cgroup directory names.
        let path = fields.next()?;
        if hierarchy == "0" && controllers.is_empty() && path.starts_with('/') {
            valid_cgroup_relative(path).then(|| path.to_string())
        } else {
            None
        }
    })
}

#[cfg(any(test, target_os = "linux"))]
fn valid_cgroup_relative(path: &str) -> bool {
    path == "/"
        || path.strip_prefix('/').is_some_and(|path| {
            path.split('/')
                .all(|part| !part.is_empty() && part != "." && part != "..")
        })
}

#[cfg(any(test, target_os = "linux"))]
fn parse_cgroup2_mounts(text: &str) -> Vec<(PathBuf, PathBuf)> {
    text.lines()
        .filter_map(|line| {
            let (left, right) = line.split_once(" - ")?;
            let fields: Vec<_> = left.split_whitespace().collect();
            let mut right_fields = right.split_whitespace();
            let filesystem = right_fields.next()?;
            right_fields.next()?;
            right_fields.next()?;
            if fields.len() < 6 || filesystem != "cgroup2" {
                return None;
            }
            let root = decode_mountinfo_field(fields[3])?;
            let mount_point = decode_mountinfo_field(fields[4])?;
            let root = PathBuf::from(root);
            let mount_point = PathBuf::from(mount_point);
            (valid_absolute_path(&root) && valid_absolute_path(&mount_point))
                .then_some((root, mount_point))
        })
        .collect()
}

#[cfg(any(test, target_os = "linux"))]
fn valid_absolute_path(path: &Path) -> bool {
    use std::path::Component;

    path.is_absolute()
        && path
            .components()
            .all(|part| !matches!(part, Component::CurDir | Component::ParentDir))
}

#[cfg(any(test, target_os = "linux"))]
fn decode_mountinfo_field(field: &str) -> Option<String> {
    let mut decoded = Vec::with_capacity(field.len());
    let mut bytes = field.as_bytes().iter().copied();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            decoded.push(byte);
            continue;
        }
        let escape = [bytes.next()?, bytes.next()?, bytes.next()?];
        decoded.push(match escape {
            [b'0', b'1', b'1'] => b'\t',
            [b'0', b'1', b'2'] => b'\n',
            [b'0', b'4', b'0'] => b' ',
            [b'1', b'3', b'4'] => b'\\',
            _ => return None,
        });
    }
    String::from_utf8(decoded).ok()
}

#[cfg(any(test, target_os = "linux"))]
fn cgroup_path(root: &Path, mount_point: &Path, relative: &str) -> Option<PathBuf> {
    let relative = Path::new(relative);
    let suffix = relative.strip_prefix(root).ok()?;
    let current = mount_point.join(suffix);
    current.starts_with(mount_point).then_some(current)
}

#[cfg(any(test, target_os = "linux"))]
fn read_u64_file(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Outer `None` is an unreadable/malformed file; inner `None` is the valid
/// cgroup-v2 `max` value (unlimited).
#[cfg(any(test, target_os = "linux"))]
fn read_memory_limit(path: &Path) -> Option<Option<u64>> {
    let text = fs::read_to_string(path).ok()?;
    let value = text.trim();
    if value == "max" {
        Some(None)
    } else {
        Some(Some(value.parse().ok()?))
    }
}

/// Outer `None` is an unreadable/malformed file; inner `None` is a valid
/// unlimited quota.
#[cfg(any(test, target_os = "linux"))]
fn read_cpu_limit(path: &Path) -> Option<Option<CpuLimit>> {
    let text = fs::read_to_string(path).ok()?;
    parse_cpu_limit(&text)
}

#[cfg(any(test, target_os = "linux"))]
fn parse_cpu_limit(text: &str) -> Option<Option<CpuLimit>> {
    let fields: Vec<_> = text.split_whitespace().collect();
    if fields.len() != 2 {
        return None;
    }
    let period_us = fields[1].parse().ok()?;
    if period_us == 0 {
        return None;
    }
    if fields[0] == "max" {
        return Some(None);
    }
    let quota_us = fields[0].parse().ok()?;
    (quota_us > 0).then_some(Some(CpuLimit {
        quota_us,
        period_us,
    }))
}

#[cfg(any(test, target_os = "linux"))]
fn cpu_limit_is_tighter(left: CpuLimit, right: CpuLimit) -> bool {
    u128::from(left.quota_us) * u128::from(right.period_us)
        <= u128::from(right.quota_us) * u128::from(left.period_us)
}

#[cfg(any(test, target_os = "linux"))]
pub(crate) fn parse_cpuset_cpus(text: &str) -> Option<u32> {
    let mut ranges = Vec::new();
    for item in text.trim().split(',') {
        let item = item.trim();
        if item.is_empty() {
            return None;
        }
        let (start, end) = match item.split_once('-') {
            Some((start, end)) => (start.trim().parse().ok()?, end.trim().parse().ok()?),
            None => {
                let cpu = item.parse().ok()?;
                (cpu, cpu)
            }
        };
        if start > end {
            return None;
        }
        ranges.push((start, end));
    }
    ranges.sort_unstable();
    let mut count = 0u64;
    let mut merged: Option<(u32, u32)> = None;
    for (start, end) in ranges {
        match merged {
            Some((merged_start, merged_end)) if start <= merged_end => {
                merged = Some((merged_start, merged_end.max(end)));
            }
            Some((merged_start, merged_end)) => {
                count = count.checked_add(u64::from(merged_end) - u64::from(merged_start) + 1)?;
                merged = Some((start, end));
            }
            None => merged = Some((start, end)),
        }
    }
    if let Some((start, end)) = merged {
        count = count.checked_add(u64::from(end) - u64::from(start) + 1)?;
    }
    u32::try_from(count).ok()
}

#[cfg(any(test, target_os = "linux"))]
pub(crate) fn parse_memory_events(text: &str) -> Option<MemoryEvents> {
    let mut events = MemoryEvents::default();
    let mut found = false;
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let key = fields.next()?;
        let value = fields.next()?.parse().ok()?;
        if fields.next().is_some() {
            return None;
        }
        found = true;
        match key {
            "low" => events.low = value,
            "high" => events.high = value,
            "max" => events.max = value,
            "oom" => events.oom = value,
            "oom_kill" => events.oom_kill = value,
            "oom_group_kill" => events.oom_group_kill = value,
            _ => {}
        }
    }
    found.then_some(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pressure::Level;
    use std::process::Command;
    use std::sync::{Arc, Mutex};

    struct TraceWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for TraceWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn temp_cache() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    /// Pin this thread's pressure answer until drop. Slot counts depend on it,
    /// and the live kernel value changes with the machine. Other tests run on
    /// their own threads and keep their own pin.
    struct PinnedPressure;

    impl PinnedPressure {
        fn new(level: Level) -> Self {
            pressure::force(Some(level));
            Self
        }
    }

    impl Drop for PinnedPressure {
        fn drop(&mut self) {
            pressure::force(None);
        }
    }

    #[test]
    fn request_cancellation_releases_scheduler_waiters() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 1);
        let path = dir.path().join("blocked");
        let _owner = StoreLock::try_acquire(&path).unwrap().unwrap();
        let _slot = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        for kind in 0..3 {
            let token = crate::invocation::process::Cancellation::default();
            std::thread::scope(|threads| {
                let worker = threads.spawn(|| {
                    let _scope =
                        crate::invocation::process::CancellationScope::enter(Some(token.clone()));
                    match kind {
                        0 => assert!(
                            acquire_within(&path, Duration::from_secs(5), Duration::from_millis(5))
                                .is_err()
                        ),
                        1 => assert!(
                            wait_for_lock(&path, Duration::from_secs(5), Duration::from_millis(5))
                                .is_err()
                        ),
                        _ => assert!(
                            scheduler
                                .wait_for_permit(queue::Kind::Compile, |_, _| 1, false)
                                .is_none()
                        ),
                    }
                });
                std::thread::sleep(Duration::from_millis(30));
                let cancelled = std::time::Instant::now();
                token.cancel();
                worker.join().unwrap();
                assert!(cancelled.elapsed() < Duration::from_secs(1));
            });
        }
    }

    fn test_scheduler(dir: &Path, pool: u32) -> Scheduler {
        // Slot-count fixtures must not depend on the host's memory pressure.
        // This replaces a pin the caller already set. Pin again afterwards
        // when the test wants pressure.
        pressure::force(Some(Level::Calm));
        Scheduler::open_with(dir, pool, Duration::from_secs(5), Duration::from_millis(10)).unwrap()
    }

    fn bounded_test_wait<T>(work: impl FnOnce() -> T) -> T {
        bounded_wait(Duration::from_secs(2), work)
    }

    fn bounded_wait<T>(limit: Duration, work: impl FnOnce() -> T) -> T {
        let token = crate::invocation::process::Cancellation::default();
        let _scope = crate::invocation::process::CancellationScope::enter(Some(token.clone()));
        std::thread::scope(|threads| {
            let (stop, receive) = std::sync::mpsc::channel();
            threads.spawn(move || {
                if matches!(
                    receive.recv_timeout(limit),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ) {
                    token.cancel();
                }
            });
            let result = work();
            let _ = stop.send(());
            result
        })
    }

    #[test]
    fn exhausted_compiler_allowance_uses_one_counted_recovery_compile() {
        for (pool, level) in [
            (1, Level::Calm),
            (4, Level::Calm),
            (1, Level::Critical),
            (4, Level::Critical),
        ] {
            let dir = temp_cache();
            let scheduler = test_scheduler(dir.path(), pool);
            let _pin = PinnedPressure::new(level);
            let holder = scheduler.acquire_permit(pool).unwrap();
            let _scope = InvocationWaitScope::with_budget(Duration::ZERO);
            let recovered =
                bounded_test_wait(|| scheduler.acquire_permit(2)).expect("recovery capacity");
            let extra = if pool == 1 { 1 } else { 2 };
            assert_eq!(recovered._recovery.len(), extra);
            assert_eq!(permits_in_use(dir.path()), Some(pool + extra as u32));
            assert!(scheduler.try_recovery_permit(1).unwrap().is_none());
            drop(recovered);
            assert_eq!(permits_in_use(dir.path()), Some(pool));
            let next = scheduler.try_recovery_permit(1).unwrap().unwrap();
            assert_eq!(next._recovery.len(), 1);
            drop(next);
            drop(holder);
            assert_eq!(permits_in_use(dir.path()), Some(0));
        }
    }

    #[test]
    fn a_compiler_spends_its_remaining_allowance_before_recovery() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 1);
        let _holder = scheduler.acquire_permit(1).unwrap();
        let _scope = InvocationWaitScope::with_budget(Duration::from_millis(50));
        let recovered = bounded_test_wait(|| scheduler.acquire_permit(1)).unwrap();
        assert_eq!(recovered._recovery.len(), 1);
        assert_eq!(
            BudgetWait::start(Duration::from_secs(5)).timeout,
            Duration::ZERO
        );
    }

    #[test]
    fn recovery_preserves_the_final_deadline_when_weight_cannot_fit() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _holder = scheduler.acquire_permit(4).unwrap();
        let _scope = InvocationWaitScope::with_budget(Duration::ZERO);
        bounded_test_wait(|| {
            assert!(scheduler.acquire_permit(4).is_none());
            assert!(
                crate::invocation::process::check().is_ok(),
                "the allowance must end the wait before test cancellation"
            );
        });
        assert_eq!(permits_in_use(dir.path()), Some(4));
    }

    #[test]
    fn heavy_recovery_still_needs_regular_slots_and_returns_partial_locks() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let mut held: Vec<_> = (0..4)
            .map(|slot| {
                StoreLock::try_acquire(&scheduler.permit_path(slot))
                    .unwrap()
                    .unwrap()
            })
            .collect();
        assert!(scheduler.try_recovery_permit(4).unwrap().is_none());
        assert_eq!(permits_in_use(dir.path()), Some(4));
        drop(held.pop());
        assert!(scheduler.try_recovery_permit(4).unwrap().is_none());
        assert_eq!(permits_in_use(dir.path()), Some(3));
        drop(held.pop());
        let recovered = scheduler.try_recovery_permit(4).unwrap().unwrap();
        assert_eq!(recovered._slots.len(), 2);
        assert_eq!(recovered._recovery.len(), 2);
        assert_eq!(permits_in_use(dir.path()), Some(6));
        drop(recovered);
        assert_eq!(permits_in_use(dir.path()), Some(2));
    }

    #[test]
    fn recovery_rechecks_ordinary_capacity_and_limits_pressure_overcommit() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let ordinary = scheduler.try_recovery_permit(2).unwrap().unwrap();
        assert_eq!(ordinary._slots.len(), 2);
        assert!(ordinary._recovery.is_empty());
        drop(ordinary);
        let holder = scheduler.acquire_permit(1).unwrap();
        let _warning = PinnedPressure::new(Level::Warning);
        let within = scheduler.try_recovery_permit(1).unwrap().unwrap();
        assert_eq!(within._slots.len(), 1, "the halved ceiling has room for it");
        assert!(within._recovery.is_empty());
        assert_eq!(permits_in_use(dir.path()), Some(2));
        drop(within);
        let _critical = PinnedPressure::new(Level::Critical);
        let recovered = scheduler.try_recovery_permit(1).unwrap().unwrap();
        assert!(recovered._slots.is_empty());
        assert_eq!(recovered._recovery.len(), 1);
        assert_eq!(permits_in_use(dir.path()), Some(2));
        drop(recovered);
        drop(holder);
    }

    #[test]
    fn recovery_leaves_reserved_regular_slots_for_the_earlier_waiter() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _held: Vec<_> = (2..4)
            .map(|index| {
                StoreLock::try_acquire(&scheduler.permit_path(index))
                    .unwrap()
                    .unwrap()
            })
            .collect();
        let ahead = hold_ticket(dir.path(), 0, queue::Kind::Compile, 3, SystemTime::now());
        for _ in 0..4 {
            queue::record_pass(&scheduler.root, ahead.entry()).unwrap();
        }
        assert!(scheduler.try_recovery_permit(4).unwrap().is_none());
        assert_eq!(permits_in_use(dir.path()), Some(2));
        drop(ahead);
        let permit = scheduler.try_recovery_permit(4).unwrap().unwrap();
        assert_eq!(permit._slots.len(), 2);
        assert_eq!(permit._recovery.len(), 2);
    }

    #[test]
    fn recovery_keeps_the_ordinary_tickets_rank_and_passes() {
        let dir = temp_cache();
        let mut scheduler = test_scheduler(dir.path(), 4);
        let _holder = scheduler.acquire_permit(4).unwrap();
        scheduler.wait_timeout = Duration::ZERO;
        let request = Request {
            rank: 17,
            kind: queue::Kind::Compile,
            spare: false,
            saved_for_tests: std::cell::Cell::new(0),
            ..Request::new(queue::Kind::Compile, false)
        };
        let mut ticket = None;
        assert!(
            scheduler
                .wait_for_request(&request, |_, _| 4, &mut ticket)
                .is_none()
        );
        let original = ticket.as_ref().unwrap().entry().clone();
        queue::record_pass(&scheduler.root, &original).unwrap();
        assert!(
            scheduler
                .try_recovery_request(4, &request, &mut ticket, Duration::ZERO)
                .unwrap()
                .is_none()
        );
        let remaining = ticket.as_ref().unwrap().entry();
        assert_eq!(remaining.id, original.id);
        assert_eq!(remaining.rank, 17);
        assert_eq!(remaining.need, 2);
        assert_eq!(queue::passes(&scheduler.root, remaining), 1);
        drop(ticket);
        assert!(queued(dir.path()).is_empty());
    }

    #[test]
    fn recovery_rechecks_capacity_with_the_slots_saved_for_tests() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _running = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        let waiting = hold_ticket(dir.path(), 0, queue::Kind::Test, 3, SystemTime::now());
        for _ in 0..4 {
            queue::record_pass(&scheduler.root, waiting.entry()).unwrap();
        }
        let gate = StoreLock::try_acquire(&permits_dir(&scheduler.root).join("recovery-0"))
            .unwrap()
            .unwrap();
        let request = Request::new(queue::Kind::Compile, false);
        let mut ticket = None;
        assert!(
            scheduler
                .try_recovery_request(3, &request, &mut ticket, Duration::ZERO)
                .unwrap()
                .is_none()
        );
        assert_eq!(request.saved_for_tests.get(), 2);
        drop(gate);
        let permit = scheduler
            .try_recovery_request(3, &request, &mut ticket, Duration::ZERO)
            .unwrap()
            .expect("the compile reserve is ordinary capacity");
        assert!(permit._recovery.is_empty());
        assert_eq!(
            permit
                ._slots
                .iter()
                .map(|(slot, _)| *slot)
                .collect::<Vec<_>>(),
            [0]
        );
        assert!(ticket.is_none());
        assert_eq!(
            queued(dir.path()).len(),
            1,
            "the waiting test keeps its ticket"
        );
    }

    #[test]
    fn spent_allowance_does_not_restart_discovery_flight_or_key_waits() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 1);
        let identity = FlightIdentity::cc("queued").with_key("key");
        let _flight = StoreLock::try_acquire(&scheduler.flight_path(&identity))
            .unwrap()
            .unwrap();
        let discovery = dir
            .path()
            .join("scheduler/discovery")
            .join(blake3::hash(b"discovery").to_hex().as_str());
        let _discovery = StoreLock::try_acquire(&discovery).unwrap().unwrap();
        let config = crate::test_support::test_config(dir.path().to_path_buf());
        let store = crate::store::Store::open(&config).unwrap();
        let _key = match store.claim_build("key").unwrap() {
            crate::store::BuildClaim::Acquired(lock) => lock,
            _ => panic!("fresh key must have a build lock"),
        };
        let _scope = InvocationWaitScope::with_budget(Duration::ZERO);
        let discovered = bounded_test_wait(|| join_discovery_flight(dir.path(), "discovery"));
        assert!(discovered.lock.is_none());
        assert!(discovered.waited);
        let miss = bounded_test_wait(|| scheduler.begin_miss(&identity, "queued", false, None));
        let BeginMiss::Compile(guard) = miss else {
            panic!("exhausted flight wait must allow a compile");
        };
        assert!(guard._flight.is_none());
        assert!(
            guard._permit.is_some(),
            "uncoalesced work must still take capacity"
        );
        drop(guard);
        assert!(
            !bounded_test_wait(|| crate::invocation::wait_for_committed(&store, "key", None))
                .unwrap()
        );
    }

    #[test]
    fn a_committed_entry_keeps_its_default_wait_shortcut_with_a_budget() {
        let dir = temp_cache();
        let config = crate::test_support::test_config(dir.path().to_path_buf());
        let store = crate::store::Store::open(&config).unwrap();
        let key = blake3::hash(b"already-committed").to_hex().to_string();
        let artifact = dir.path().join("libready.rlib");
        fs::write(&artifact, b"complete").unwrap();
        store
            .put(
                &key,
                "ready",
                &["lib".into()],
                &[],
                "host",
                "debug",
                &[(artifact, "libready.rlib".into())],
                "",
                "",
            )
            .unwrap();
        let lock = store.entry_dir(&key).with_extension("lock");
        if lock.exists() {
            fs::remove_file(&lock).unwrap();
        }
        fs::create_dir(&lock).unwrap();
        assert!(store.contains(&key));
        let _scope = InvocationWaitScope::enter(Some(Duration::from_secs(1800)), true);
        assert!(crate::invocation::wait_for_committed(&store, &key, None).unwrap());
        assert!(crate::invocation::wait_for_committed(&store, &key, Some(Duration::ZERO)).is_err());
        let missing = blake3::hash(b"still-missing").to_hex().to_string();
        fs::create_dir_all(store.entry_dir(&missing).with_extension("lock")).unwrap();
        assert!(crate::invocation::wait_for_committed(&store, &missing, None).is_err());
        let token = crate::invocation::process::Cancellation::default();
        token.cancel();
        let _cancel = crate::invocation::process::CancellationScope::enter(Some(token));
        assert!(crate::invocation::wait_for_committed(&store, &key, None).is_err());
    }

    #[test]
    fn recovery_errors_fail_open_and_cancellation_releases_waiters() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 1);
        let holder = scheduler.acquire_permit(1).unwrap();
        let gate = StoreLock::try_acquire(&permits_dir(&scheduler.root).join("recovery-0"))
            .unwrap()
            .unwrap();
        let token = crate::invocation::process::Cancellation::default();
        let (send, receive) = std::sync::mpsc::channel();
        let waiter_token = token.clone();
        let mut copy = scheduler.clone();
        copy.wait_timeout = Duration::ZERO;
        let waiter = std::thread::spawn(move || {
            let _cancel = crate::invocation::process::CancellationScope::enter(Some(waiter_token));
            let _scope = InvocationWaitScope::with_budget(Duration::from_secs(5));
            let permit = copy.acquire_permit(1);
            send.send(permit.is_none()).unwrap();
        });
        std::thread::sleep(Duration::from_millis(30));
        token.cancel();
        let cancelled = receive.recv_timeout(Duration::from_secs(2));
        // Release the gate even on failure so a broken cancellation branch
        // cannot leave a test thread parked for the rest of the suite.
        drop(gate);
        drop(holder);
        waiter.join().unwrap();
        assert!(cancelled.unwrap());

        let holder = scheduler.acquire_permit(1).unwrap();
        fs::remove_file(permits_dir(&scheduler.root).join("recovery-0")).unwrap();
        fs::create_dir(permits_dir(&scheduler.root).join("recovery-0")).unwrap();
        let _scope = InvocationWaitScope::with_budget(Duration::ZERO);
        assert!(scheduler.acquire_permit(1).is_none());
        drop(holder);
    }

    #[test]
    fn killing_a_recovery_holder_returns_its_capacity() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 1);
        let _holder = scheduler.acquire_permit(1).unwrap();
        let mut child = spawn_fixture(dir.path(), "scheduler::tests::recovery_owner_child_fixture");
        wait_ready(dir.path(), &mut child);
        assert_eq!(permits_in_use(dir.path()), Some(2));
        assert!(scheduler.try_recovery_permit(1).unwrap().is_none());
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(permits_in_use(dir.path()), Some(1));
        assert!(scheduler.try_recovery_permit(1).unwrap().is_some());
    }

    #[test]
    #[ignore = "subprocess fixture for killing_a_recovery_holder_returns_its_capacity"]
    fn recovery_owner_child_fixture() {
        let root = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").unwrap());
        let scheduler = test_scheduler(&root, 1);
        let _scope = InvocationWaitScope::with_budget(Duration::ZERO);
        let _permit = scheduler.acquire_permit(1).unwrap();
        fs::write(root.join("lock-ready"), b"ready").unwrap();
        std::thread::sleep(Duration::from_secs(30));
    }

    #[test]
    fn opened_schedulers_take_the_invocation_limit() {
        let dir = temp_cache();
        assert_eq!(
            Scheduler::open(dir.path()).unwrap().wait_timeout,
            Duration::from_secs(1800)
        );
        {
            let _scope = InvocationWaitScope::enter(Some(Duration::from_secs(45)), true);
            assert_eq!(
                Scheduler::open(dir.path()).unwrap().wait_timeout,
                Duration::from_secs(45)
            );
        }
        let _scope = InvocationWaitScope::enter(None, false);
        assert_eq!(
            Scheduler::open(dir.path()).unwrap().wait_timeout,
            Duration::MAX
        );
    }

    #[test]
    fn an_unlimited_compile_waits_for_the_holder_without_recovery() {
        let dir = temp_cache();
        let mut child = spawn_fixture(
            dir.path(),
            "scheduler::tests::unlimited_permit_owner_child_fixture",
        );
        wait_ready(dir.path(), &mut child);
        {
            pressure::force(Some(Level::Calm));
            let _scope = InvocationWaitScope::enter(Some(Duration::from_millis(300)), false);
            let scheduler =
                Scheduler::open_with(dir.path(), 1, budget::limit(), Duration::from_millis(10))
                    .unwrap();
            assert!(bounded_test_wait(|| scheduler.acquire_permit(1)).is_none());
            assert_eq!(
                permits_in_use(dir.path()),
                Some(1),
                "recovery off takes no recovery slot"
            );
        }

        let token = crate::invocation::process::Cancellation::default();
        let (send_timeout, receive_timeout) = std::sync::mpsc::channel();
        let (send, receive) = std::sync::mpsc::channel();
        let waiter_token = token.clone();
        let root = dir.path().to_path_buf();
        let waiter = std::thread::spawn(move || {
            let _cancel = crate::invocation::process::CancellationScope::enter(Some(waiter_token));
            pressure::force(Some(Level::Calm));
            let _scope = InvocationWaitScope::enter(None, false);
            let scheduler =
                Scheduler::open_with(&root, 1, budget::limit(), Duration::from_millis(10)).unwrap();
            send_timeout.send(scheduler.wait_timeout).unwrap();
            send.send(
                scheduler
                    .acquire_permit(1)
                    .map(|permit| permit._recovery.len()),
            )
            .unwrap();
        });
        // Collect first and assert last, so a failure cannot park the waiter.
        let timeout = receive_timeout.recv_timeout(Duration::from_secs(2));
        let still_waiting = receive.recv_timeout(Duration::from_millis(600));
        let in_use = permits_in_use(dir.path());
        child.kill().unwrap();
        child.wait().unwrap();
        let granted = receive.recv_timeout(Duration::from_secs(5));
        token.cancel();
        waiter.join().unwrap();
        assert_eq!(timeout.unwrap(), Duration::MAX);
        assert!(still_waiting.is_err(), "an unlimited compile keeps waiting");
        assert_eq!(in_use, Some(1), "and takes no recovery slot");
        assert_eq!(
            granted.unwrap(),
            Some(0),
            "it gets the slot the holder released"
        );
    }

    #[test]
    #[ignore = "subprocess fixture for an_unlimited_compile_waits_for_the_holder_without_recovery"]
    fn unlimited_permit_owner_child_fixture() {
        let root = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").unwrap());
        let scheduler = test_scheduler(&root, 1);
        let _permit = scheduler.acquire_permit(1).unwrap();
        fs::write(root.join("lock-ready"), b"ready").unwrap();
        std::thread::sleep(Duration::from_secs(30));
    }

    fn spawn_fixture(dir: &Path, test_name: &str) -> std::process::Child {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test_name, "--ignored", "--nocapture"])
            .env("KACHE_TEST_SCHEDULER_ROOT", dir)
            .spawn()
            .unwrap()
    }

    fn wait_ready(dir: &Path, child: &mut std::process::Child) {
        let ready = dir.join("lock-ready");
        // The fixture is a second copy of this debug test binary; on a loaded
        // machine the spawn alone can take several seconds. The deadline only
        // bounds the failure case: a ready fixture returns as soon as the file
        // appears, and an early exit is still reported at once below.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !ready.exists() && std::time::Instant::now() < deadline {
            assert!(
                child.try_wait().unwrap().is_none(),
                "scheduler fixture exited before becoming ready"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(ready.exists(), "scheduler fixture did not become ready");
    }

    fn fixture_domain(root: &Path, cgroup: &str) -> ResourceDomain {
        let mount = root.join("cgroup");
        fs::create_dir_all(&mount).unwrap();
        ResourceDomain {
            current: mount.join(cgroup.strip_prefix('/').unwrap()),
            mount_point: mount,
            ancestor_limits_complete: true,
        }
    }

    #[test]
    fn resource_snapshot_takes_tightest_nested_limits() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/build/worker");
        let mount = dir.path().join("cgroup");
        fs::write(mount.join("memory.max"), b"8589934592\n").unwrap();
        fs::write(mount.join("cpu.max"), b"400000 100000\n").unwrap();
        fs::create_dir_all(mount.join("build")).unwrap();
        fs::write(mount.join("build/memory.max"), b"4294967296\n").unwrap();
        fs::write(mount.join("build/cpu.max"), b"250000 100000\n").unwrap();
        fs::create_dir_all(mount.join("build/worker")).unwrap();
        fs::write(mount.join("build/worker/memory.max"), b"max\n").unwrap();
        fs::write(mount.join("build/worker/cpu.max"), b"max 100000\n").unwrap();

        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_limit_bytes, Some(4 << 30));
        assert_eq!(snapshot.cpu_limit.unwrap().rounded_cpus(), 3);
    }

    #[test]
    fn resource_snapshot_accepts_child_limits_without_root_controller_files() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let current = dir.path().join("cgroup/job");
        fs::create_dir_all(&current).unwrap();
        fs::write(current.join("memory.max"), b"1073741824\n").unwrap();
        fs::write(current.join("memory.current"), b"268435456\n").unwrap();
        fs::write(current.join("cpu.max"), b"150000 100000\n").unwrap();

        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_limit_bytes, Some(1 << 30));
        assert_eq!(snapshot.memory_current_bytes, Some(256 << 20));
        assert_eq!(snapshot.memory_headroom_bytes, Some(768 << 20));
        assert_eq!(
            snapshot.cpu_limit,
            Some(CpuLimit {
                quota_us: 150_000,
                period_us: 100_000,
            })
        );
        assert_eq!(snapshot.cpu_limit.unwrap().rounded_cpus(), 2);
    }

    #[test]
    fn resource_snapshot_rejects_missing_non_root_controller_files() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job/leaf");
        let leaf = dir.path().join("cgroup/job/leaf");
        fs::create_dir_all(&leaf).unwrap();
        fs::write(leaf.join("memory.max"), b"1073741824\n").unwrap();
        fs::write(leaf.join("memory.current"), b"268435456\n").unwrap();
        fs::write(leaf.join("cpu.max"), b"150000 100000\n").unwrap();

        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_limit_bytes, None);
        assert_eq!(snapshot.memory_headroom_bytes, None);
        assert_eq!(snapshot.cpu_limit, None);
        assert_eq!(snapshot.memory_current_bytes, Some(256 << 20));
    }

    #[test]
    fn resource_snapshot_reads_current_headroom_and_saturates() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let current = dir.path().join("cgroup/job");
        fs::create_dir_all(&current).unwrap();
        fs::write(dir.path().join("cgroup/memory.max"), b"100\n").unwrap();
        fs::write(dir.path().join("cgroup/memory.current"), b"125\n").unwrap();
        fs::write(current.join("memory.max"), b"max\n").unwrap();
        fs::write(current.join("memory.current"), b"125\n").unwrap();
        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_current_bytes, Some(125));
        assert_eq!(snapshot.memory_headroom_bytes, Some(0));
    }

    #[test]
    fn resource_snapshot_uses_each_ancestor_usage_for_headroom() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job/leaf");
        let mount = dir.path().join("cgroup");
        let leaf = mount.join("job/leaf");
        fs::create_dir_all(&leaf).unwrap();
        fs::write(mount.join("memory.max"), b"100\n").unwrap();
        fs::write(mount.join("memory.current"), b"90\n").unwrap();
        fs::write(mount.join("job/memory.max"), b"max\n").unwrap();
        fs::write(leaf.join("memory.max"), b"max\n").unwrap();
        fs::write(leaf.join("memory.current"), b"10\n").unwrap();
        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_limit_bytes, Some(100));
        assert_eq!(snapshot.memory_current_bytes, Some(10));
        assert_eq!(snapshot.memory_headroom_bytes, Some(10));
    }

    #[test]
    fn resource_snapshot_with_unknown_bounded_usage_has_no_headroom() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job/leaf");
        let mount = dir.path().join("cgroup");
        let leaf = mount.join("job/leaf");
        fs::create_dir_all(&leaf).unwrap();
        fs::write(mount.join("memory.max"), b"100\n").unwrap();
        fs::write(mount.join("memory.current"), b"20\n").unwrap();
        fs::write(mount.join("job/memory.max"), b"max\n").unwrap();
        fs::write(leaf.join("memory.max"), b"50\n").unwrap();
        fs::write(leaf.join("memory.current"), b"malformed\n").unwrap();
        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_limit_bytes, Some(50));
        assert_eq!(snapshot.memory_headroom_bytes, None);
    }

    #[test]
    fn resource_snapshot_with_malformed_ancestor_cpu_has_no_quota() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let mount = dir.path().join("cgroup");
        let current = mount.join("job");
        fs::create_dir_all(&current).unwrap();
        fs::write(mount.join("cpu.max"), b"200000 100000\n").unwrap();
        fs::write(current.join("cpu.max"), b"malformed\n").unwrap();

        assert_eq!(domain.snapshot().cpu_limit, None);
    }

    #[test]
    fn resource_snapshot_keeps_leaf_quota_when_ancestor_ratio_ties() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let mount = dir.path().join("cgroup");
        let current = mount.join("job");
        fs::create_dir_all(&current).unwrap();
        fs::write(mount.join("cpu.max"), b"200000 200000\n").unwrap();
        fs::write(current.join("cpu.max"), b"100000 100000\n").unwrap();

        assert_eq!(
            domain.snapshot().cpu_limit,
            Some(CpuLimit {
                quota_us: 100_000,
                period_us: 100_000,
            })
        );
    }

    #[test]
    fn resource_snapshot_uses_tighter_ancestor_cpu_quota() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let mount = dir.path().join("cgroup");
        let current = mount.join("job");
        fs::create_dir_all(&current).unwrap();
        fs::write(mount.join("cpu.max"), b"150000 100000\n").unwrap();
        fs::write(current.join("cpu.max"), b"400000 100000\n").unwrap();

        assert_eq!(
            domain.snapshot().cpu_limit,
            Some(CpuLimit {
                quota_us: 150_000,
                period_us: 100_000,
            })
        );
    }

    #[test]
    fn malformed_ancestor_memory_clears_limit_and_headroom() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let mount = dir.path().join("cgroup");
        let current = mount.join("job");
        fs::create_dir_all(&current).unwrap();
        fs::write(mount.join("memory.max"), b"malformed\n").unwrap();
        fs::write(current.join("memory.max"), b"1073741824\n").unwrap();
        fs::write(current.join("memory.current"), b"268435456\n").unwrap();

        let snapshot = domain.snapshot();
        assert_eq!(snapshot.memory_limit_bytes, None);
        assert_eq!(snapshot.memory_headroom_bytes, None);
        assert_eq!(snapshot.memory_current_bytes, Some(256 << 20));
    }

    #[test]
    fn resource_snapshot_reads_cpuset_ranges_and_memory_events() {
        let dir = temp_cache();
        let domain = fixture_domain(dir.path(), "/job");
        let current = dir.path().join("cgroup/job");
        fs::create_dir_all(&current).unwrap();
        fs::write(current.join("cpuset.cpus.effective"), b"0-3, 5, 7-8\n").unwrap();
        fs::write(
            current.join("memory.events"),
            b"low 1\nhigh 2\nmax 3\noom 4\noom_kill 5\noom_group_kill 6\n",
        )
        .unwrap();
        let snapshot = domain.snapshot();
        assert_eq!(snapshot.cpuset_cpus, Some(7));
        assert_eq!(
            snapshot.current_memory_events,
            Some(MemoryEvents {
                low: 1,
                high: 2,
                max: 3,
                oom: 4,
                oom_kill: 5,
                oom_group_kill: 6,
            })
        );
    }

    #[test]
    fn trace_diagnostics_emits_resource_snapshot_fields() {
        let snapshot = ResourceSnapshot {
            memory_limit_bytes: Some(1 << 30),
            cpu_limit: Some(CpuLimit {
                quota_us: 150_000,
                period_us: 100_000,
            }),
            cpuset_cpus: Some(3),
            memory_current_bytes: Some(256 << 20),
            memory_headroom_bytes: Some(768 << 20),
            ancestor_limits_complete: true,
            current_memory_events: Some(MemoryEvents {
                low: 1,
                high: 2,
                max: 3,
                oom: 4,
                oom_kill: 5,
                oom_group_kill: 6,
            }),
        };
        let output = Arc::new(Mutex::new(Vec::new()));
        let writer_output = Arc::clone(&output);
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .without_time()
            .with_target(false)
            .with_ansi(false)
            .with_writer(move || TraceWriter(Arc::clone(&writer_output)))
            .finish();

        tracing::subscriber::with_default(subscriber, || snapshot.trace_diagnostics(8));

        let rendered = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        for expected in [
            "scheduler resource snapshot; resource-aware admission is future work",
            "available=8",
            "cpu_quota_us=150000",
            "cpu_period_us=100000",
            "cpu_rounded_cpus=2",
            "cpuset_cpus=3",
            "memory_limit_bytes=1073741824",
            "memory_current_bytes=268435456",
            "memory_headroom_bytes=805306368",
            "ancestor_limits_complete=true",
            "current_memory_events_known=true",
            "current_memory_low=1",
            "current_memory_high=2",
            "current_memory_max=3",
            "current_memory_oom=4",
            "current_memory_oom_kill=5",
            "current_memory_oom_group_kill=6",
        ] {
            assert!(
                rendered.contains(expected),
                "{expected} missing from trace: {rendered}"
            );
        }
    }

    #[test]
    fn memory_limit_reader_distinguishes_unlimited_and_malformed() {
        let dir = temp_cache();
        let path = dir.path().join("memory.max");

        fs::write(&path, b"max\n").unwrap();
        assert_eq!(read_memory_limit(&path), Some(None));
        fs::write(&path, b"1073741824\n").unwrap();
        assert_eq!(read_memory_limit(&path), Some(Some(1 << 30)));
        fs::write(&path, b"not-a-limit\n").unwrap();
        assert_eq!(read_memory_limit(&path), None);
    }

    #[test]
    fn cpu_parser_rejects_zero_and_rounds_fractional_capacity_up() {
        assert_eq!(parse_cpu_limit("max 100000\n"), Some(None));
        assert_eq!(parse_cpu_limit("0 100000\n"), None);
        assert_eq!(parse_cpu_limit("100000 0\n"), None);
        assert_eq!(parse_cpu_limit("100000 nope\n"), None);
        assert_eq!(parse_cpu_limit("100000 100000 extra\n"), None);

        let half = parse_cpu_limit("50000 100000\n").unwrap().unwrap();
        let fraction_over_one = parse_cpu_limit("100001 100000\n").unwrap().unwrap();
        assert_eq!(half.rounded_cpus(), 1);
        assert_eq!(fraction_over_one.rounded_cpus(), 2);
    }

    #[test]
    fn equal_cpu_ratios_are_tied_in_both_directions() {
        let left = CpuLimit {
            quota_us: 100_000,
            period_us: 50_000,
        };
        let right = CpuLimit {
            quota_us: 400_000,
            period_us: 200_000,
        };
        assert!(cpu_limit_is_tighter(left, right));
        assert!(cpu_limit_is_tighter(right, left));
    }

    #[test]
    fn cpuset_parser_merges_overlap_and_rejects_overflow() {
        assert_eq!(parse_cpuset_cpus("3,1-2,2-4,6,5"), Some(6));
        assert_eq!(parse_cpuset_cpus("0,2"), Some(2));
        assert_eq!(parse_cpuset_cpus("4294967295"), Some(1));
        assert_eq!(parse_cpuset_cpus("0-4294967295"), None);
        assert_eq!(parse_cpuset_cpus("3-1"), None);
        assert_eq!(parse_cpuset_cpus(""), None);
    }

    #[test]
    fn memory_event_parser_rejects_bad_rows_and_empty_input() {
        assert_eq!(parse_memory_events("oom nope\n"), None);
        assert_eq!(parse_memory_events("oom 1 extra\n"), None);
        assert_eq!(parse_memory_events("\n"), None);
    }

    #[test]
    fn proc_cgroup_parser_rejects_ambiguous_or_escaping_paths() {
        assert_eq!(
            parse_cgroup_v2_path("5:cpu:/legacy\n0::/user.slice/job\n"),
            Some("/user.slice/job".to_string())
        );
        assert_eq!(parse_cgroup_v2_path("0:cpu:/job\n"), None);
        assert_eq!(parse_cgroup_v2_path("0::relative\n"), None);
        assert_eq!(parse_cgroup_v2_path("0::/job/../escape\n"), None);
        assert_eq!(parse_cgroup_v2_path("0::/job//leaf\n"), None);
    }

    #[test]
    fn proc_cgroup_parser_preserves_path_whitespace() {
        assert_eq!(
            parse_cgroup_v2_path("0::/job with trailing space \n"),
            Some("/job with trailing space ".to_string())
        );
    }

    #[test]
    fn mountinfo_decoder_accepts_kernel_escapes_and_utf8() {
        assert_eq!(
            decode_mountinfo_field(r"/a\040b\011c\012d\134e-é"),
            Some("/a b\tc\nd\\e-é".to_string())
        );
        assert_eq!(decode_mountinfo_field(r"/bad\057path"), None);
        assert_eq!(decode_mountinfo_field(r"/bad\04"), None);
        assert_eq!(decode_mountinfo_field(r"/bad\xyz"), None);
    }

    #[cfg(unix)]
    #[test]
    fn resource_domain_resolves_mount_root_and_injected_files() {
        let dir = temp_cache();
        let cgroup_file = dir.path().join("self-cgroup");
        let mountinfo_file = dir.path().join("mountinfo");
        let mount = dir.path().join("cgroup");
        fs::create_dir_all(&mount).unwrap();
        fs::write(&cgroup_file, b"0::/slice/job\n").unwrap();
        fs::write(
            &mountinfo_file,
            format!(
                "1 2 0:1 / {}/host rw - cgroup2 cgroup rw\n\
                 2 3 0:2 /slice {} rw - cgroup2 cgroup rw\n",
                mount.display(),
                mount.display()
            ),
        )
        .unwrap();
        let domain = ResourceDomain::from_files(&cgroup_file, &mountinfo_file).unwrap();
        assert_eq!(domain.current_path(), mount.join("host/slice/job"));
    }

    #[cfg(unix)]
    #[test]
    fn resource_domain_prefers_the_mount_that_exposes_parent_limits() {
        let dir = temp_cache();
        let full = dir.path().join("full");
        let subtree = dir.path().join("subtree");
        let current = full.join("parent/child/job");
        fs::create_dir_all(&current).unwrap();
        fs::create_dir_all(subtree.join("job")).unwrap();
        let mountinfo = format!(
            "1 2 0:1 / {} rw - cgroup2 cgroup rw\n\
             2 3 0:2 /parent/child {} rw - cgroup2 cgroup rw\n",
            full.display(),
            subtree.display()
        );
        let domain = ResourceDomain::from_proc_text("0::/parent/child/job\n", &mountinfo).unwrap();
        assert_eq!(domain.current_path(), current);

        for path in [&full, &full.join("parent/child"), &current] {
            fs::write(path.join("memory.max"), b"max\n").unwrap();
            fs::write(path.join("cpu.max"), b"max 100000\n").unwrap();
        }
        let parent = full.join("parent");
        fs::write(parent.join("memory.max"), b"100\n").unwrap();
        fs::write(parent.join("memory.current"), b"90\n").unwrap();
        fs::write(parent.join("cpu.max"), b"50000 100000\n").unwrap();
        fs::write(current.join("memory.current"), b"10\n").unwrap();

        let snapshot = domain.snapshot();
        assert!(snapshot.ancestor_limits_complete);
        assert_eq!(snapshot.memory_limit_bytes, Some(100));
        assert_eq!(snapshot.memory_headroom_bytes, Some(10));
        assert_eq!(snapshot.cpu_limit.unwrap().rounded_cpus(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn resource_domain_marks_a_subtree_only_mount_incomplete() {
        let dir = temp_cache();
        let mount = dir.path().join("subtree");
        let current = mount.join("job");
        fs::create_dir_all(&current).unwrap();
        let mountinfo = format!(
            "1 2 0:1 /parent/child {} rw - cgroup2 cgroup rw\n",
            mount.display()
        );
        let domain = ResourceDomain::from_proc_text("0::/parent/child/job\n", &mountinfo).unwrap();
        fs::write(mount.join("memory.max"), b"100\n").unwrap();
        fs::write(mount.join("memory.current"), b"90\n").unwrap();
        fs::write(mount.join("cpu.max"), b"50000 100000\n").unwrap();
        fs::write(current.join("memory.max"), b"max\n").unwrap();
        fs::write(current.join("memory.current"), b"10\n").unwrap();
        fs::write(current.join("cpu.max"), b"max 100000\n").unwrap();

        let snapshot = domain.snapshot();
        assert!(!snapshot.ancestor_limits_complete);
        assert_eq!(snapshot.memory_limit_bytes, None);
        assert_eq!(snapshot.memory_headroom_bytes, None);
        assert_eq!(snapshot.cpu_limit, None);
        assert_eq!(snapshot.memory_current_bytes, Some(10));
    }

    #[cfg(unix)]
    #[test]
    fn resource_domain_decodes_mountinfo_path_escapes() {
        let dir = temp_cache();
        let mount = dir.path().join("cgroup space");
        fs::create_dir_all(&mount).unwrap();
        let encoded_mount = mount.to_string_lossy().replace(' ', r"\040");
        let mountinfo = format!("1 2 0:1 / {encoded_mount} rw - cgroup2 cgroup rw\n");

        let domain = ResourceDomain::from_proc_text("0::/job\n", &mountinfo).unwrap();
        assert_eq!(domain.current_path(), mount.join("job"));
    }

    #[cfg(unix)]
    #[test]
    fn mountinfo_parser_rejects_relative_and_parent_paths() {
        assert!(parse_cgroup2_mounts("1 2 0:1 / relative rw - cgroup2 cgroup rw\n").is_empty());
        assert!(
            parse_cgroup2_mounts("1 2 0:1 / /sys/../escape rw - cgroup2 cgroup rw\n").is_empty()
        );
        assert!(parse_cgroup2_mounts("1 2 0:1 / /sys/fs/cgroup rw - tmpfs tmpfs rw\n").is_empty());
        assert!(parse_cgroup2_mounts("1 2 0:1 / /sys/fs/cgroup - cgroup2 cgroup rw\n").is_empty());
        assert!(parse_cgroup2_mounts("1 2 0:1 / /sys/fs/cgroup rw - cgroup2\n").is_empty());
    }

    #[test]
    fn resource_discovery_failure_returns_unsupported_snapshot() {
        let dir = temp_cache();
        let missing_cgroup = dir.path().join("missing-cgroup");
        let missing_mountinfo = dir.path().join("missing-mountinfo");
        assert_eq!(
            ResourceSnapshot::from_domain(ResourceDomain::from_files(
                &missing_cgroup,
                &missing_mountinfo,
            )),
            ResourceSnapshot::unsupported()
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn unsupported_resource_snapshot_is_empty() {
        assert_eq!(
            ResourceSnapshot::unsupported(),
            ResourceSnapshot::discover()
        );
    }

    #[test]
    fn default_pool_size_follows_available_parallelism() {
        let expected = std::thread::available_parallelism()
            .map(|n| n.get() as u32)
            .unwrap_or(1);
        assert_eq!(default_pool_size(), expected);
        assert!(expected >= 1);
    }

    #[test]
    fn open_clamps_a_zero_pool_to_one() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 0);
        assert_eq!(scheduler.pool_size, 1);
        assert_eq!(scheduler.weight_for("unknown", true), 1);
    }

    #[test]
    fn flights_are_scoped_to_the_cache_key() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        let build_script = || FlightIdentity::rustc("build_script_build", &["bin".into()], true);
        let a = build_script().with_key("key-a");
        let b = build_script().with_key("key-b");
        assert_ne!(a.digest(), b.digest());
        assert_eq!(a.digest(), build_script().with_key("key-a").digest());
        let FlightJoin::Owner(_held) = scheduler.join_flight(&a) else {
            panic!("first compile owns its flight");
        };
        assert!(
            matches!(scheduler.join_flight(&b), FlightJoin::Owner(_)),
            "a same-named compile with a different key must not wait"
        );
    }

    #[test]
    fn rustc_identity_ignores_crate_type_order() {
        let left = FlightIdentity::rustc("serde", &["rlib".into(), "lib".into()], true);
        let right = FlightIdentity::rustc("serde", &["lib".into(), "rlib".into()], true);
        assert_eq!(left, right);
        assert_eq!(left.digest(), right.digest());
    }

    #[test]
    fn rustc_identity_separates_link_from_metadata() {
        let link = FlightIdentity::rustc("serde", &["lib".into()], true);
        let metadata = FlightIdentity::rustc("serde", &["lib".into()], false);
        assert_ne!(link.digest(), metadata.digest());
    }

    #[test]
    fn rustc_and_cc_identities_do_not_collide() {
        let rustc = FlightIdentity::rustc("foo.c", &[], false);
        let cc = FlightIdentity::cc("foo.c");
        assert_ne!(rustc.digest(), cc.digest());
    }

    #[test]
    fn unmeasured_compile_weight_is_one() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        assert_eq!(
            scheduler.weight_for("unknown", false),
            UNMEASURED_COMPILE_WEIGHT
        );
    }

    #[test]
    fn unmeasured_link_weight_is_two() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        assert_eq!(
            scheduler.weight_for("unknown", true),
            UNMEASURED_LINK_WEIGHT
        );
    }

    #[test]
    fn unmeasured_link_weight_clamps_to_pool() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 1);
        assert_eq!(scheduler.weight_for("unknown", true), 1);
    }

    #[test]
    fn weight_in_slots_rounds_up_within_the_pool() {
        const MIB: u64 = 1024 * 1024;
        let slot = RSS_BYTES_PER_SLOT;
        assert_eq!(weight_in_slots(512 * MIB, 8, slot), 1);
        assert_eq!(weight_in_slots(513 * MIB, 8, slot), 2);
        assert_eq!(weight_in_slots(0, 8, slot), 1);
        assert_eq!(weight_in_slots(1, 8, slot), 1);
        assert_eq!(weight_in_slots(512 * MIB * 4, 8, slot), 4);
        assert_eq!(weight_in_slots(512 * MIB * 100, 8, slot), 8);
    }

    #[test]
    fn a_slot_is_the_memory_shared_across_the_pool() {
        const GIB: u64 = 1024 * 1024 * 1024;
        // 64 GiB over 8 slots: a 2 GiB link takes one slot, a 9 GiB one three.
        let slot = slot_bytes(Some(64 * GIB), 8);
        assert_eq!(slot, 8 * GIB);
        assert_eq!(weight_in_slots(2 * GIB, 8, slot), 1);
        assert_eq!(weight_in_slots(9 * GIB, 8, slot), 2);
        assert_eq!(weight_in_slots(17 * GIB, 8, slot), 3);
        // Too little memory per slot, or none known: the 512 MiB floor.
        assert_eq!(slot_bytes(Some(2 * GIB), 8), RSS_BYTES_PER_SLOT);
        assert_eq!(slot_bytes(Some(4 * GIB), 8), RSS_BYTES_PER_SLOT);
        assert_eq!(slot_bytes(Some(4 * GIB + 8), 8), 4 * GIB / 8 + 1);
        assert_eq!(slot_bytes(None, 8), RSS_BYTES_PER_SLOT);
        assert_eq!(slot_bytes(Some(64 * GIB), 0), 64 * GIB);
    }

    #[test]
    fn measured_weights_follow_the_machines_memory() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        write_weight(&scheduler.weights_dir(), "link", 2 * GIB).unwrap();
        assert_eq!(scheduler.weight_for("link", true), 4);
        TEST_MEMORY.with(|memory| memory.set(Some(Some(64 * GIB))));
        assert_eq!(scheduler.weight_for("link", true), 1);
        TEST_MEMORY.with(|memory| memory.set(Some(None)));
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn the_machines_memory_is_read() {
        let detected = detected_memory().expect("this host reports its memory");
        assert!(
            detected >= 256 * 1024 * 1024,
            "no test host has under 256 MiB: {detected}"
        );
        TEST_MEMORY.with(|memory| memory.set(None));
        assert_eq!(machine_memory(), Some(detected));
        TEST_MEMORY.with(|memory| memory.set(Some(None)));
    }

    #[test]
    fn meminfo_total_is_read_in_kib() {
        assert_eq!(
            meminfo_total_bytes("MemTotal:       16374584 kB\nMemFree:  905392 kB\n"),
            Some(16374584 * 1024)
        );
        assert_eq!(meminfo_total_bytes("MemFree: 905392 kB\n"), None);
        assert_eq!(meminfo_total_bytes("MemTotal: many kB\n"), None);
    }

    #[test]
    fn weight_for_maps_measured_rss_to_512mib_slots() {
        const MIB: u64 = 1024 * 1024;
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        write_weight(&scheduler.weights_dir(), "lib", 512 * MIB).unwrap();
        assert_eq!(scheduler.weight_for("lib", false), 1);
        write_weight(&scheduler.weights_dir(), "lib", 513 * MIB).unwrap();
        assert_eq!(scheduler.weight_for("lib", false), 2);
        assert_eq!(
            scheduler.weight_for("unknown", false),
            UNMEASURED_COMPILE_WEIGHT
        );
        assert_eq!(
            scheduler.weight_for("unknown", true),
            UNMEASURED_LINK_WEIGHT
        );
    }

    #[test]
    fn weight_ledger_overrides_unmeasured_floor() {
        const MIB: u64 = 1024 * 1024;
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        write_weight(&scheduler.weights_dir(), "serde", 512 * MIB * 3 + 1).unwrap();
        assert_eq!(scheduler.weight_for("serde", false), 4);
        assert_eq!(scheduler.weight_for("serde", true), 4);
        assert_eq!(scheduler.weight_for("other", false), 1);
    }

    #[test]
    fn each_unit_of_a_crate_has_its_own_weight_key() {
        let key = |argv: &[&str]| {
            let argv: Vec<String> = argv.iter().map(|arg| (*arg).to_string()).collect();
            weight_key("app", &crate::args::RustcArgs::parse(&argv).unwrap())
        };
        let lib = ["rustc", "--crate-type", "lib", "--emit=link", "src/lib.rs"];
        let with = |option: &str| key(&[&lib[..], &[option]].concat());
        let keys = [
            key(&lib),
            key(&["rustc", "--crate-type", "bin", "--emit=link", "src/main.rs"]),
            key(&[
                "rustc",
                "--crate-type",
                "lib",
                "--emit=metadata",
                "src/lib.rs",
            ]),
            key(&[
                "rustc",
                "--crate-type",
                "lib",
                "--test",
                "--emit=link",
                "src/lib.rs",
            ]),
            key(&[
                "/toolchain/bin/clippy-driver",
                "/toolchain/bin/rustc",
                "--crate-type",
                "lib",
                "--emit=metadata",
                "src/lib.rs",
            ]),
            key(&[
                "rustc",
                "--crate-type",
                "lib",
                "--emit=link",
                "-Copt-level=3",
                "-Clto=fat",
                "src/lib.rs",
            ]),
            with("-Copt-level=3"),
            with("-Copt-level=1"),
            with("-Clto=fat"),
            with("-Ccodegen-units=1"),
            with("-Cdebuginfo=2"),
            key(&[
                "rustc",
                "--crate-type",
                "lib",
                "--emit=link",
                "--target=aarch64-apple-ios",
                "src/lib.rs",
            ]),
        ];
        assert_eq!(
            keys.iter().collect::<std::collections::HashSet<_>>().len(),
            keys.len(),
            "{keys:?}"
        );
        for unit in &keys {
            assert_eq!(unit.split_once(UNIT_SEPARATOR).unwrap().0, "app");
        }
        assert_eq!(key(&lib), keys[0], "the same unit keeps its sample");
        assert_eq!(with("-Copt_level=3"), with("-Copt-level=3"));
        assert_eq!(
            key(&[&lib[..], &["-Copt-level=1", "-Copt-level=3"]].concat()),
            with("-Copt-level=3"),
            "the last option wins, as in rustc"
        );
        assert!(key(&lib).ends_with(" host opt=- lto=- cgu=- debuginfo=-"));
        let all = [
            "-Copt-level=3",
            "-Clto",
            "-Ccodegen-units=1",
            "-Cdebuginfo=2",
        ];
        assert!(
            key(&[&lib[..], &all].concat()).ends_with(" host opt=3 lto=on cgu=1 debuginfo=2"),
            "each option is read under its own name"
        );
    }

    #[test]
    fn a_unit_without_a_sample_is_weighed_by_its_crates_largest_peak() {
        const MIB: u64 = 1024 * 1024;
        let dir = temp_cache();
        let _counts = crate::opcounts::InvocationScope::enter(std::time::Instant::now());
        let scheduler = test_scheduler(dir.path(), 8);
        let guard = scheduler.keyless_compile("app\nbuild", false, None);
        crate::opcounts::child_rss_recorder()
            .unwrap()
            .record(1536 * MIB);
        guard.record_compile_rss("app\nbuild");
        drop(guard);

        assert_eq!(scheduler.weight_for("app\nbuild", false), 3);
        assert_eq!(scheduler.weight_for("app\nclippy", false), 3);
        assert_eq!(scheduler.weight_for("other\nbuild", false), 1);

        // A C compile of the same package records under the bare name.
        assert_eq!(scheduler.weight_for("app", false), 1);
        write_weight(&scheduler.weights_dir(), "app", 1024 * MIB).unwrap();
        assert_eq!(scheduler.weight_for("app", false), 2);
        assert_eq!(scheduler.weight_for("app\nclippy", false), 3);

        write_unit_weight(&scheduler.weights_dir(), "app\nrelease", 2560 * MIB).unwrap();
        write_unit_weight(&scheduler.weights_dir(), "app\nbuild", 1024 * MIB).unwrap();
        assert_eq!(scheduler.weight_for("app\nrelease", false), 5);
        assert_eq!(scheduler.weight_for("app\nbuild", false), 2);
        assert_eq!(scheduler.weight_for("app\nclippy", false), 5);
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn the_machines_memory_is_detected() {
        assert!(detected_memory().expect("physical memory") >= 1 << 29);
    }

    #[test]
    fn garbage_weight_file_uses_unmeasured_floor() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        fs::create_dir_all(scheduler.weights_dir()).unwrap();
        fs::write(
            weight_path(&scheduler.weights_dir(), "bad"),
            b"not-a-number",
        )
        .unwrap();
        assert_eq!(scheduler.weight_for("bad", false), 1);
        assert_eq!(scheduler.weight_for("bad", true), 2);
    }

    #[test]
    fn off_switch_does_not_create_scheduler_dir() {
        let dir = temp_cache();
        let identity = FlightIdentity::rustc("serde", &["lib".into()], true);
        match begin_miss(dir.path(), false, &identity, "serde", true, None) {
            BeginMiss::Compile(guard) => {
                assert!(guard._flight.is_none());
                assert!(guard._permit.is_none());
            }
            BeginMiss::Recheck => panic!("disabled scheduler must not wait"),
        }
        assert!(
            !dir.path().join("scheduler").exists(),
            "off switch must not create lease files"
        );
    }

    #[test]
    fn fail_open_when_scheduler_dir_is_a_file() {
        let dir = temp_cache();
        fs::write(dir.path().join("scheduler"), b"not a directory").unwrap();
        let identity = FlightIdentity::cc("foo.c");
        match begin_miss(dir.path(), true, &identity, "foo.c", false, None) {
            BeginMiss::Compile(guard) => {
                assert!(guard._flight.is_none());
                assert!(guard._permit.is_none());
            }
            BeginMiss::Recheck => panic!("unusable scheduler must not wait"),
        }
    }

    #[test]
    fn owner_compiles_without_waiting() {
        let dir = temp_cache();
        let identity = FlightIdentity::rustc("app", &["bin".into()], true);
        match begin_miss(dir.path(), true, &identity, "app", true, None) {
            BeginMiss::Compile(guard) => {
                assert!(guard._flight.is_some(), "first miss must own the flight");
                assert!(guard._permit.is_some(), "first miss must take a permit");
            }
            BeginMiss::Recheck => panic!("empty scheduler must admit the first compile"),
        }
        assert!(
            dir.path().join("scheduler").is_dir(),
            "an enabled miss must create the lease directory"
        );
    }

    #[test]
    fn dropping_miss_guard_releases_flight_and_permit() {
        let dir = temp_cache();
        let identity = FlightIdentity::rustc("drop", &["lib".into()], false);
        {
            match begin_miss(dir.path(), true, &identity, "drop", false, None) {
                BeginMiss::Compile(guard) => {
                    assert!(guard._flight.is_some());
                    assert!(guard._permit.is_some());
                }
                BeginMiss::Recheck => panic!("empty scheduler must admit the first compile"),
            }
        }
        match begin_miss(dir.path(), true, &identity, "drop", false, None) {
            BeginMiss::Compile(guard) => {
                assert!(
                    guard._flight.is_some(),
                    "dropped owner must free the flight"
                );
                assert!(
                    guard._permit.is_some(),
                    "dropped owner must free the permit"
                );
            }
            BeginMiss::Recheck => panic!("a dropped owner must not leave a waiter"),
        }
    }

    #[test]
    fn lease_reclaim_on_process_exit() {
        let dir = temp_cache();
        let mut child = spawn_fixture(dir.path(), "scheduler::tests::flight_owner_child_fixture");
        wait_ready(dir.path(), &mut child);

        let scheduler = test_scheduler(dir.path(), 2);
        let identity = FlightIdentity::rustc("held", &["lib".into()], true);
        assert!(
            StoreLock::try_acquire(&scheduler.flight_path(&identity))
                .unwrap()
                .is_none(),
            "child must own the flight before it exits"
        );
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(
            StoreLock::try_acquire(&scheduler.flight_path(&identity))
                .unwrap()
                .is_some(),
            "the OS must release the flight lock when its process exits"
        );
    }

    #[test]
    fn waiter_rechecks_after_owner_completes() {
        let dir = temp_cache();
        let mut child = spawn_fixture(
            dir.path(),
            "scheduler::tests::flight_compile_then_release_fixture",
        );
        wait_ready(dir.path(), &mut child);

        let identity = FlightIdentity::rustc("shared", &["lib".into()], true);
        let cache = dir.path().to_path_buf();
        let flight_wait_before = crate::opcounts::flight_wait_ms();
        let waiter =
            std::thread::spawn(move || begin_miss(&cache, true, &identity, "shared", false, None));
        // The child holds the flight until `go` exists. Give the waiter time
        // to block on that lock so it cannot become the owner by racing.
        std::thread::sleep(Duration::from_millis(200));
        fs::write(dir.path().join("go"), b"go").unwrap();
        match waiter.join().unwrap() {
            BeginMiss::Recheck => {}
            BeginMiss::Compile(_) => panic!("second process must wait for the in-flight owner"),
        }
        assert!(
            dir.path().join("artifact").exists(),
            "waiter must observe the owner's stored artifact"
        );
        // The common production path: the owner finishes and the waiter
        // rechecks. Its blocked time must be attributed like the timeout's.
        assert!(
            crate::opcounts::flight_wait_ms() > flight_wait_before,
            "a released flight's wait must reach flight_wait_ms"
        );
        let _ = child.wait();
    }

    #[test]
    fn permit_pool_blocks_until_a_slot_is_free() {
        let dir = temp_cache();
        let mut child = spawn_fixture(dir.path(), "scheduler::tests::permit_owner_child_fixture");
        wait_ready(dir.path(), &mut child);

        let scheduler = test_scheduler(dir.path(), 1);
        let started = std::time::Instant::now();
        let permit_wait_before = crate::opcounts::permit_wait_ms();
        reset_permit_scans();
        let permit = scheduler.acquire_permit(1);
        assert!(
            permit.is_some(),
            "parent must acquire the slot after the child exits"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(50),
            "parent must have waited for the child-held slot"
        );
        assert!(
            crate::opcounts::permit_wait_ms() >= permit_wait_before + 50,
            "the wait must be attributed to permit_wait_ms"
        );
        let scans = permit_scans();
        assert!(
            scans >= 2 && u128::from(scans) * 40 < started.elapsed().as_millis(),
            "scanned {scans} times in {:?}; a 10 ms poll of a held slot does that many",
            started.elapsed()
        );
        let _ = child.wait();
    }

    #[test]
    fn permit_pool_unblocks_when_its_holder_is_killed() {
        let dir = temp_cache();
        let mut child = spawn_fixture(dir.path(), "scheduler::tests::permit_owner_child_fixture");
        wait_ready(dir.path(), &mut child);
        let root = dir.path().to_path_buf();
        let waiter = std::thread::spawn(move || {
            let scheduler = test_scheduler(&root, 1);
            scheduler.acquire_permit(1).is_some()
        });
        std::thread::sleep(Duration::from_millis(30));
        let started = std::time::Instant::now();
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(
            waiter.join().unwrap(),
            "a killed holder must not keep the pool"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the pool must open without waiting out the permit timeout"
        );
    }

    #[test]
    fn steady_critical_pressure_is_observed_once_per_wait_iteration() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 2);
        let _pressure = PinnedPressure::new(Level::Critical);
        let _enabled = pressure::InvocationPressureScope::enter(true);
        let _holder = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        let request = Request::new(queue::Kind::Compile, false);
        let scans = std::cell::RefCell::new(Vec::new());
        let slots = scheduler
            .wait_for_request(
                &request,
                |waited, saved| {
                    scans.borrow_mut().push(waited);
                    // Release the pressure cap on the next ordinary observation.
                    if waited {
                        pressure::force(Some(Level::Calm));
                        fs::write(scheduler.root.join("pressure"), "1 0 0").unwrap();
                    }
                    scheduler.observed_need(&request, 1, waited, saved)
                },
                &mut None,
            )
            .unwrap();
        assert_eq!(slots.len(), 1);
        assert_eq!(*scans.borrow(), [false, true]);
    }

    #[test]
    fn armed_rescan_rechecks_other_asks_and_changed_test_reservations() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 3);
        let _held = scheduler.take_free_slots(1..3);
        // A lower ask, an unsatisfiable ask, and a full ask whose
        // previously saved test slot is no longer reserved.
        for (first_ask, saved_before) in [(2, 0), (4, 0), (3, 1)] {
            let request = Request::new(queue::Kind::Compile, false);
            request.saved_for_tests.set(saved_before);
            let first = std::cell::Cell::new(true);
            let slots = scheduler
                .wait_for_request(
                    &request,
                    |waited, saved| {
                        assert!(!waited, "the second scan must happen before parking");
                        if first.replace(false) {
                            assert_eq!(saved, saved_before);
                            first_ask
                        } else {
                            assert_eq!(saved, 0);
                            0 // The minimum request is one on either scan.
                        }
                    },
                    &mut None,
                )
                .unwrap();
            assert_eq!(slots.len(), 1);
        }
    }

    #[test]
    fn the_armed_rescan_can_use_a_recovered_pressure_slot_before_parking() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _pressure = pressure::InvocationPressureScope::enter(true);
        let _pin = PinnedPressure::new(Level::Calm);
        let _held = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        let record = scheduler.root.join("pressure");
        fs::write(&record, "1 0 -").unwrap();
        let request = Request::new(queue::Kind::Compile, false);
        reset_permit_scans();
        let slots = scheduler
            .wait_for_request(
                &request,
                |waited, saved| {
                    let need = scheduler.observed_need(&request, 1, waited, saved);
                    // Complete the calm interval after the first observation.
                    // The holder keeps slot 0 throughout, so no release wakes us.
                    fs::write(&record, "1 0 0").unwrap();
                    need
                },
                &mut None,
            )
            .unwrap();
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0].0, 1);
        assert_eq!(permit_scans(), 2);
        assert_eq!(PERMIT_POLL_MAX.with(|max| max.get()), Duration::ZERO);
    }

    #[test]
    fn an_unsatisfiable_permit_need_retries_on_the_short_poll() {
        let dir = temp_cache();
        let scheduler = Scheduler::open_with(
            dir.path(),
            1,
            Duration::from_millis(400),
            Duration::from_millis(5),
        )
        .unwrap();
        reset_permit_scans();
        assert!(
            scheduler
                .wait_for_permit(queue::Kind::Compile, |_, _| 2, false)
                .is_none()
        );
        // Observe the requested sleep: runner contention can delay a wakeup
        // regardless of the interval the scheduler selected.
        assert_eq!(
            PERMIT_POLL_MAX.with(|max| max.get()),
            Duration::from_millis(5),
            "an unsatisfiable need must use the short poll"
        );
    }

    #[test]
    fn a_saturated_permit_wait_stops_at_its_timeout() {
        let dir = temp_cache();
        let scheduler = Scheduler::open_with(
            dir.path(),
            1,
            Duration::from_millis(80),
            Duration::from_millis(5),
        )
        .unwrap();
        let _held = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        reset_permit_scans();
        assert!(
            scheduler
                .wait_for_permit(queue::Kind::Compile, |_, _| 1, false)
                .is_none()
        );
        // Check the requested sleep; a loaded runner may wake us much later.
        assert!(
            PERMIT_POLL_MAX.with(|max| max.get()) <= Duration::from_millis(80),
            "the requested sleep must fit the remaining wait allowance"
        );
    }

    #[cfg(unix)]
    #[test]
    fn dropping_a_permit_wakes_the_waiter() {
        let dir = temp_cache();
        let holder = test_scheduler(dir.path(), 1);
        let permit = holder
            .acquire_permit(1)
            .expect("holder takes the only slot");
        let root = dir.path().to_path_buf();
        #[cfg(target_os = "macos")]
        let (ready, receive_ready) = std::sync::mpsc::channel();
        #[cfg(target_os = "macos")]
        let (resume, receive_resume) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            #[cfg(target_os = "macos")]
            permit_wait::mac_test::observe_next_park(ready, receive_resume);
            let admitted = test_scheduler(&root, 1).acquire_permit(1).is_some();
            #[cfg(target_os = "macos")]
            {
                (admitted, permit_wait::mac_test::observed_unlock())
            }
            #[cfg(not(target_os = "macos"))]
            {
                admitted
            }
        });
        #[cfg(target_os = "linux")]
        wait_until("the permit waiter to queue", || {
            queued(dir.path()).len() == 1
        });
        #[cfg(target_os = "macos")]
        receive_ready
            .recv_timeout(Duration::from_secs(10))
            .expect("the actual waiter must arm and rescan before release");
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !waiter.is_finished(),
            "the waiter must still be blocked on the held slot"
        );
        #[cfg(target_os = "linux")]
        {
            // Keep admission from removing the waiter's ticket and publishing
            // its own wake, so only dropping this permit can move the counter.
            let _queue = queue::lock(&holder.root, Duration::from_secs(5))
                .unwrap()
                .unwrap();
            let seen = permit_wait::snapshot(&holder.root);
            drop(permit);
            assert_ne!(
                permit_wait::snapshot(&holder.root),
                seen,
                "dropping the permit must publish a wake"
            );
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let started = std::time::Instant::now();
        #[cfg(not(target_os = "linux"))]
        drop(permit);
        #[cfg(target_os = "macos")]
        resume.send(()).expect("resume the actual permit waiter");
        #[cfg(target_os = "macos")]
        let (admitted, notified) = waiter.join().unwrap();
        #[cfg(target_os = "macos")]
        assert!(
            notified,
            "the actual waiter must receive NOTE_FUNLOCK; polling cannot satisfy this"
        );
        #[cfg(not(target_os = "macos"))]
        let admitted = waiter.join().unwrap();
        assert!(
            admitted,
            "the waiter must take the slot after it is released"
        );
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "woke after {:?}; releasing a permit has to interrupt the wait",
            started.elapsed()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_permit_release_advances_the_wake_word() {
        let dir = temp_cache();
        let root = dir.path().join("scheduler");
        fs::create_dir_all(&root).unwrap();
        let seen = super::permit_wait::snapshot(&root);
        super::permit_wait::notify(&root);
        assert_eq!(super::permit_wait::snapshot(&root), seen.wrapping_add(1));
        let started = std::time::Instant::now();
        super::permit_wait::park(&root, None, seen, Duration::from_secs(2));
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "parked for {:?}; the release counter did not move",
            started.elapsed()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_wake_mapping_is_released_with_the_permit() {
        let dir = temp_cache();
        let root = dir.path().join("scheduler");
        fs::create_dir_all(&root).unwrap();
        for _ in 0..16 {
            super::permit_wait::notify(&root);
        }
        let needle = root.join("wake").display().to_string();
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        let left = maps
            .lines()
            .filter(|line| line.contains(needle.as_str()))
            .count();
        assert_eq!(left, 0, "wake mappings still present:\n{maps}");
    }

    #[test]
    fn permits_in_use_counts_held_slots() {
        let _calm = PinnedPressure::new(Level::Calm);
        let dir = temp_cache();
        assert_eq!(
            permits_in_use(dir.path()),
            Some(0),
            "a cache whose scheduler never ran is idle"
        );
        assert!(
            !dir.path().join("scheduler").exists(),
            "the probe must not create lease files"
        );

        let scheduler = test_scheduler(dir.path(), 4);
        assert_eq!(permits_in_use(dir.path()), Some(0), "no slot files yet");

        let single = scheduler.acquire_permit(1).unwrap();
        assert_eq!(permits_in_use(dir.path()), Some(1));
        let double = scheduler.acquire_permit(2).unwrap();
        assert_eq!(permits_in_use(dir.path()), Some(3));
        assert_eq!(
            permits_in_use(dir.path()),
            Some(3),
            "probing must not disturb held slots"
        );

        drop(single);
        assert_eq!(permits_in_use(dir.path()), Some(2));
        drop(double);
        assert_eq!(permits_in_use(dir.path()), Some(0));
        assert!(
            scheduler.acquire_permit(4).is_some(),
            "the probe must leave every slot free"
        );
        let files = fs::read_dir(permits_dir(&scheduler.root)).unwrap().count();
        assert_eq!(files, 4, "the probe must not add slot files");
        drop(_calm);

        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _pressured = PinnedPressure::new(Level::Critical);
        let one = scheduler.acquire_permit(1).unwrap();
        assert_eq!(
            permits_in_use(dir.path()),
            Some(1),
            "under pressure a compile still locks only its weight"
        );
        drop(one);
        assert_eq!(permits_in_use(dir.path()), Some(0));
        let two = scheduler.acquire_permit(2).unwrap();
        assert_eq!(permits_in_use(dir.path()), Some(2));
        drop(two);
        assert_eq!(permits_in_use(dir.path()), Some(0));
    }

    #[test]
    fn permits_in_use_is_unknown_when_the_slots_cannot_be_read() {
        let dir = temp_cache();
        fs::write(dir.path().join("scheduler"), b"not a directory").unwrap();
        assert_eq!(permits_in_use(dir.path()), None);

        let dir = temp_cache();
        fs::create_dir_all(dir.path().join("scheduler")).unwrap();
        assert_eq!(
            permits_in_use(dir.path()),
            Some(0),
            "discovery alone creates `scheduler/` without permits"
        );
        fs::write(dir.path().join("scheduler/permits"), b"not a directory").unwrap();
        assert_eq!(permits_in_use(dir.path()), None);
    }

    #[test]
    fn slot_is_held_separates_missing_from_unreadable() {
        let dir = temp_cache();
        assert_eq!(slot_is_held(&dir.path().join("absent")), Some(false));

        let slot = dir.path().join("0");
        let lock = StoreLock::try_acquire(&slot).unwrap().unwrap();
        assert_eq!(slot_is_held(&slot), Some(true));
        drop(lock);
        assert_eq!(slot_is_held(&slot), Some(false));

        // A path below a regular file fails to open with something other
        // than "not found" on Unix.
        #[cfg(unix)]
        assert_eq!(slot_is_held(&slot.join("below")), None);
    }

    #[test]
    fn gc_unlinks_flights_nobody_held_for_the_grace() {
        let dir = temp_cache();
        let root = scheduler_root(dir.path());
        let digest = |n: u8| format!("{n:064x}");
        let flight = |sub: &str, n: u8| {
            let path = root.join(sub).join(digest(n));
            drop(StoreLock::try_acquire(&path).unwrap().unwrap());
            path
        };
        let stale = [flight("flights", 1), flight("discovery", 2)];
        let held_path = flight("flights", 3);
        let held = StoreLock::try_acquire(&held_path).unwrap().unwrap();
        let recent = flight("discovery", 4);
        // Not digests: a note, one hex digit short, 64 digits that are not hex.
        let others = [
            "notes".to_string(),
            digest(5)[1..].to_string(),
            "g".repeat(64),
        ]
        .map(|name| root.join("flights").join(name));
        for other in &others {
            fs::write(other, b"not a flight").unwrap();
        }
        let grace = Duration::from_secs(3600);
        let now = std::time::SystemTime::now() + 2 * grace;
        fs::File::options()
            .write(true)
            .open(&recent)
            .unwrap()
            .set_modified(now - grace / 2)
            .unwrap();

        let swept = sweep_stale_flights_at(dir.path(), grace, 100, now);
        assert_eq!(
            swept,
            FlightSweepStats {
                removed: 2,
                remaining: 2
            }
        );
        assert!(stale.iter().all(|path| !path.exists()));
        assert!(held_path.exists() && recent.exists());
        assert!(others.iter().all(|path| path.exists()));

        // The cap bounds each directory's share of one sweep: one of the
        // three stale flights waits, beside the recent discovery flight.
        drop(held);
        let more = [held_path, flight("flights", 6), flight("flights", 7)];
        let now = std::time::SystemTime::now() + 2 * grace;
        assert_eq!(
            sweep_stale_flights_at(dir.path(), grace, 2, now),
            FlightSweepStats {
                removed: 2,
                remaining: 2
            }
        );
        assert_eq!(more.iter().filter(|path| path.exists()).count(), 1);
    }

    /// A peer on another tree than the flight's holder noted stops waiting
    /// after the grace; one on the holder's tree, or one that finds no note
    /// yet, waits as before.
    #[test]
    fn discovery_flights_stop_another_trees_wait_after_the_grace() {
        let dir = temp_cache();
        let path = dir.path().join("discovery/unit");
        let join = |tree: Option<&str>| {
            acquire_discovery(
                &path,
                tree,
                Duration::from_millis(300),
                Duration::from_millis(20),
                Duration::from_millis(2),
            )
            .unwrap()
        };
        let Discovery::Held(mut owner, _) = join(Some("a")) else {
            panic!("an unheld flight is taken");
        };
        assert!(
            matches!(join(Some("b")), Discovery::Busy),
            "no note yet: another tree cannot tell, and waits"
        );
        owner.mark_note(Some("a"));
        let started = Instant::now();
        assert!(
            matches!(join(Some("b")), Discovery::OtherTree),
            "another tree stops before the wait runs out"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(20),
            "but not before the grace"
        );
        assert!(
            matches!(join(Some("a")), Discovery::Busy),
            "the holder's tree waits"
        );
        assert!(
            matches!(join(None), Discovery::Busy),
            "an unguarded unit waits"
        );
        owner.mark_note(Some("a\n/work"));
        assert!(
            matches!(join(Some("b\n/work")), Discovery::Busy),
            "another digest of the holder's checkout waits"
        );
        assert!(
            matches!(join(Some("b\n/other")), Discovery::OtherTree),
            "another checkout with another digest stops"
        );
        drop(owner);
        assert!(
            StoreLock::held_note(&path).is_none(),
            "the note goes with the holder"
        );
    }

    /// Notes without a digest, from workspace units without a tree guard,
    /// tell their trees apart by their roots alone. Two notes with one digest are
    /// one tree.
    #[test]
    fn a_note_without_a_digest_is_told_apart_by_its_roots() {
        assert!(is_another_tree("\n/a", "\n/b"));
        assert!(!is_another_tree("\n/a", "\n/a"));
        assert!(is_another_tree("d\n/a", "\n/b"));
        assert!(!is_another_tree("d\n/a\n/out", "\n/a"));
        assert!(is_another_tree("\n/a", "d\n/b"));
        assert!(!is_another_tree("d\n/a", "d\n/b"), "one digest");
    }

    /// A note a killed holder left stays beside the flight until the next
    /// holder replaces it with its own tree, or removes it when it has none.
    #[test]
    fn a_new_holder_replaces_or_removes_a_stale_note() {
        let dir = temp_cache();
        let path = dir
            .path()
            .join("scheduler/discovery")
            .join(blake3::hash(b"unit").to_hex().as_str());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        for (tree, left) in [(Some("b"), Some("b")), (None, None)] {
            fs::write(path.with_extension("note"), "stale").unwrap();
            let flight = join_discovery_flight_of_tree(dir.path(), "unit", tree);
            assert!(flight.lock.is_some(), "an unheld flight is taken");
            assert_eq!(StoreLock::held_note(&path).as_deref(), left, "{tree:?}");
        }
    }

    #[test]
    fn discovery_flights_hold_until_publish_and_fail_open() {
        let dir = temp_cache();
        let path = dir.path().join("discovery/unit");
        let Discovery::Held(owner, waited) =
            acquire_discovery(&path, None, Duration::ZERO, Duration::ZERO, Duration::ZERO).unwrap()
        else {
            panic!("an unheld flight is taken");
        };
        assert!(!waited, "an unheld flight is taken without waiting");
        assert!(
            matches!(
                acquire_discovery(
                    &path,
                    None,
                    Duration::from_millis(20),
                    Duration::ZERO,
                    Duration::from_millis(2)
                )
                .unwrap(),
                Discovery::Busy
            ),
            "a timed-out join finds the flight still held"
        );
        let waiter_path = path.clone();
        let (notify, waiting) = std::sync::mpsc::channel();
        let waiter = std::thread::spawn(move || {
            observe_next_discovery_wait_for_test(notify);
            let Discovery::Held(_guard, waited) = acquire_discovery(
                &waiter_path,
                None,
                Duration::from_secs(30),
                Duration::ZERO,
                Duration::from_millis(2),
            )
            .unwrap() else {
                panic!("a join that outlives the holder takes the flight");
            };
            assert!(waited, "a join that outlived the holder waited");
            assert_eq!(
                fs::read(waiter_path.with_extension("published")).unwrap(),
                b"ready"
            );
        });
        let observed_wait = waiting.recv_timeout(Duration::from_secs(10));
        fs::write(path.with_extension("published"), b"ready").unwrap();
        drop(owner);
        observed_wait.expect("the waiter must observe the held discovery flight");
        waiter.join().unwrap();
        assert!(
            acquire_within(&path, Duration::ZERO, Duration::ZERO)
                .unwrap()
                .is_some()
        );
        let bad = dir.path().join("not-a-directory");
        fs::write(&bad, b"file").unwrap();
        let unavailable = join_discovery_flight(&bad, "unit");
        assert!(unavailable.lock.is_none());
        assert!(!unavailable.waited);
        assert!(
            join_discovery_flight(dir.path(), "different-unit")
                .lock
                .is_some()
        );
    }

    #[test]
    fn flight_wait_is_attributed_even_when_it_times_out() {
        let dir = temp_cache();
        // A short timeout: the waiter fails open after at least 80ms blocked
        // on a flight this test holds itself. Separate descriptors on one
        // path conflict under flock and LockFileEx alike, so no fixture
        // process is needed.
        let scheduler = Scheduler::open_with(
            dir.path(),
            2,
            Duration::from_millis(80),
            Duration::from_millis(10),
        )
        .unwrap();
        let identity = FlightIdentity::rustc("held", &["lib".into()], true);
        let _owner = StoreLock::try_acquire(&scheduler.flight_path(&identity))
            .unwrap()
            .expect("the first acquisition owns the flight");
        let flight_wait_before = crate::opcounts::flight_wait_ms();
        match scheduler.join_flight(&identity) {
            FlightJoin::FailOpen => {}
            FlightJoin::Owner(_) => panic!("the flight is still held"),
            FlightJoin::Waited => panic!("the flight is never released within the timeout"),
        }
        assert!(
            crate::opcounts::flight_wait_ms() >= flight_wait_before + 80,
            "the blocked time must be attributed to flight_wait_ms"
        );
    }

    #[test]
    #[ignore = "subprocess fixture for lease_reclaim_on_process_exit"]
    fn flight_owner_child_fixture() {
        let root =
            PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").expect("fixture root"));
        let scheduler =
            Scheduler::open_with(&root, 2, Duration::from_secs(30), Duration::from_millis(10))
                .unwrap();
        let identity = FlightIdentity::rustc("held", &["lib".into()], true);
        let _lock = match scheduler.join_flight(&identity) {
            FlightJoin::Owner(lock) => lock,
            FlightJoin::Waited | FlightJoin::FailOpen => {
                panic!("fixture must own the flight")
            }
        };
        fs::write(root.join("lock-ready"), b"ready").unwrap();
        std::thread::sleep(Duration::from_secs(30));
    }

    #[test]
    #[ignore = "subprocess fixture for waiter_rechecks_after_owner_completes"]
    fn flight_compile_then_release_fixture() {
        let root =
            PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").expect("fixture root"));
        let scheduler =
            Scheduler::open_with(&root, 2, Duration::from_secs(30), Duration::from_millis(10))
                .unwrap();
        let identity = FlightIdentity::rustc("shared", &["lib".into()], true);
        let lock = match scheduler.join_flight(&identity) {
            FlightJoin::Owner(lock) => lock,
            FlightJoin::Waited | FlightJoin::FailOpen => {
                panic!("fixture must own the flight")
            }
        };
        fs::write(root.join("lock-ready"), b"ready").unwrap();
        let go = root.join("go");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !go.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        fs::write(root.join("artifact"), b"compiled").unwrap();
        drop(lock);
    }

    #[cfg(unix)]
    #[test]
    fn rss_from_getrusage_requires_success_and_positive_rss() {
        assert_eq!(rss_from_getrusage(1, 8), None);
        assert_eq!(rss_from_getrusage(-1, 8), None);
        assert_eq!(rss_from_getrusage(0, 0), None);
        assert_eq!(rss_from_getrusage(0, -5), None);
        let bytes = rss_from_getrusage(0, 8).expect("successful positive RSS");
        #[cfg(target_os = "macos")]
        assert_eq!(bytes, 8);
        #[cfg(not(target_os = "macos"))]
        assert_eq!(bytes, 8 * 1024);
        assert_ne!(bytes, 0);
        assert_ne!(bytes, 1);
    }

    #[cfg(unix)]
    #[test]
    fn rss_units_to_bytes_match_platform_units() {
        #[cfg(target_os = "macos")]
        {
            assert_eq!(rss_units_to_bytes(0), 0);
            assert_eq!(rss_units_to_bytes(1), 1);
            assert_eq!(rss_units_to_bytes(4096), 4096);
        }
        #[cfg(not(target_os = "macos"))]
        {
            assert_eq!(rss_units_to_bytes(0), 0);
            assert_eq!(rss_units_to_bytes(1), 1024);
            assert_eq!(rss_units_to_bytes(2), 2048);
        }
    }

    #[cfg(unix)]
    #[test]
    fn invocation_memory_does_not_fall_back_to_other_process_children() {
        assert!(Command::new("true").status().unwrap().success());
        assert!(peak_child_rss_bytes().unwrap() > 1024);
        let _scope = crate::opcounts::InvocationScope::enter(std::time::Instant::now());
        assert_eq!(peak_child_rss_bytes(), None);
        crate::opcounts::child_rss_recorder()
            .unwrap()
            .record(123456);
        assert_eq!(peak_child_rss_bytes(), Some(123456));
        {
            let _nested = crate::opcounts::InvocationScope::enter(std::time::Instant::now());
            assert_eq!(peak_child_rss_bytes(), None);
            crate::opcounts::child_rss_recorder()
                .unwrap()
                .record(654321);
            assert_eq!(peak_child_rss_bytes(), Some(654321));
        }
        assert_eq!(peak_child_rss_bytes(), Some(123456));
    }

    #[cfg(unix)]
    #[test]
    fn peak_child_rss_bytes_samples_a_waited_child() {
        assert!(
            Command::new("true").status().unwrap().success(),
            "need a waited-for child so RUSAGE_CHILDREN is populated"
        );
        let rss = peak_child_rss_bytes().expect("waited-for child must report RSS");
        assert!(
            rss > 1024,
            "peak RSS must be a real sample, not a placeholder; got {rss}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn record_compile_rss_persists_child_sample() {
        let dir = temp_cache();
        let identity = FlightIdentity::rustc("measured", &["lib".into()], false);
        let guard = match begin_miss(dir.path(), true, &identity, "measured", false, None) {
            BeginMiss::Compile(guard) => guard,
            BeginMiss::Recheck => panic!("empty scheduler must admit the first compile"),
        };
        assert!(
            Command::new("true").status().unwrap().success(),
            "need a waited-for child so RUSAGE_CHILDREN is populated"
        );
        guard.record_compile_rss("measured");
        drop(guard);
        let rss = read_weight(&dir.path().join("scheduler").join("weights"), "measured")
            .expect("admitted compile must persist a peak RSS sample");
        assert!(
            rss > 1024,
            "recorded RSS must be a real sample, not a placeholder; got {rss}"
        );
    }

    #[test]
    #[ignore = "subprocess fixture for permit_pool_blocks_until_a_slot_is_free"]
    fn permit_owner_child_fixture() {
        let root =
            PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").expect("fixture root"));
        let scheduler =
            Scheduler::open_with(&root, 1, Duration::from_secs(30), Duration::from_millis(10))
                .unwrap();
        let _permit = scheduler.acquire_permit(1).expect("fixture permit");
        fs::write(root.join("lock-ready"), b"ready").unwrap();
        std::thread::sleep(Duration::from_millis(300));
    }

    const BUDGET: Duration = Duration::from_millis(300);

    fn budget_scheduler(dir: &Path, pool: u32) -> Scheduler {
        // Replaces a pin the caller already set. Pin again afterwards when
        // the test wants pressure.
        pressure::force(Some(Level::Calm));
        Scheduler::open_with(dir, pool, BUDGET, Duration::from_millis(5)).unwrap()
    }

    #[test]
    fn reserve_is_a_quarter_of_the_pool_and_at_least_one() {
        assert_eq!(reserve_for(1), 1);
        assert_eq!(reserve_for(2), 1);
        assert_eq!(reserve_for(4), 1);
        assert_eq!(reserve_for(8), 2);
        assert_eq!(reserve_for(16), 4);
    }

    #[test]
    fn test_need_clamps_to_the_slots_above_the_reserve() {
        // A pool of 8 keeps 2 for compiles, leaving 6 for tests.
        assert_eq!(test_need(5, 8), 5);
        assert_eq!(test_need(6, 8), 6);
        assert_eq!(test_need(7, 8), 6);
        assert_eq!(test_need(1, 1), 0, "a pool of one has no test slots");
    }

    #[test]
    fn test_excess_counts_the_slots_above_the_ceiling_the_idle_reserve_leaves() {
        fn unprobed() -> u32 {
            panic!("an open ceiling probes no reserve slot")
        }
        assert_eq!(test_excess(8, 8, unprobed), 0, "an open ceiling");
        assert_eq!(
            test_excess(8, 4, || 2),
            2,
            "4 above the ceiling, 2 of them idle reserve"
        );
        assert_eq!(test_excess(8, 4, || 0), 4, "compiles hold the reserve");
        assert_eq!(test_excess(8, 2, || 2), 4, "the warning floor");
        assert_eq!(
            test_excess(8, 7, || 2),
            0,
            "the idle reserve covers the slot above"
        );
        assert_eq!(test_excess(4, 1, || 1), 2, "critical on a pool of 4");
    }

    #[test]
    fn test_ask_adds_the_excess_within_the_test_slots() {
        // A pool of 8 keeps 2 for compiles, leaving slots 2..8 for tests.
        assert_eq!(test_ask(1, 8, 0), 1, "no excess asks for the want");
        assert_eq!(test_ask(7, 8, 0), 6, "clamped to the test slots, as before");
        assert_eq!(test_ask(1, 8, 2), 3, "the want and an excess of 2");
        assert_eq!(test_ask(2, 8, 3), 5);
        assert_eq!(test_ask(1, 8, 6), 6, "never more than the test slots");
        assert_eq!(test_ask(1, 1, 0), 0, "a pool of one has no test slots");
    }

    #[test]
    fn test_keep_hands_back_the_excess() {
        assert_eq!(test_keep(1, 6, 0), 6, "no excess keeps every slot taken");
        assert_eq!(test_keep(1, 6, 2), 4, "an excess of 2 is handed back");
        assert_eq!(
            test_keep(2, 4, 2),
            2,
            "a fixed want keeps exactly its slots"
        );
        assert_eq!(test_keep(3, 6, 4), 3, "never below the floor");
        assert_eq!(
            test_keep(1, 3, 5),
            1,
            "an excess above the slots taken keeps the floor"
        );
    }

    #[test]
    fn critical_pressure_runs_one_compile_and_grows_back_only_after_settling() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 4);
        let calm = PinnedPressure::new(Level::Calm);
        let held = scheduler.acquire_permit(1).unwrap();
        let other = scheduler.acquire_permit(1).unwrap();
        assert_eq!(permits_in_use(dir.path()), Some(2));
        drop(calm);
        let critical = PinnedPressure::new(Level::Critical);
        assert!(
            scheduler.acquire_permit(1).is_none(),
            "under critical pressure a compile waits for the others to finish"
        );
        drop((held, other));
        let alone = scheduler.acquire_permit(1).unwrap();
        assert_eq!(alone._slots.len(), 1, "it keeps only its weight");
        assert!(scheduler.acquire_permit(1).is_none(), "one at a time");
        drop(critical);

        let _calm = PinnedPressure::new(Level::Calm);
        assert!(
            scheduler.acquire_permit(1).is_none(),
            "calm readings must last a settling period before the ceiling grows"
        );
        // A run of calm readings that began a settling period ago.
        let now = queue::millis(SystemTime::now());
        fs::write(
            scheduler.root.join("pressure"),
            format!("1 {} {}", now - 20_000, now - 10_000),
        )
        .unwrap();
        let second = scheduler.acquire_permit(1).unwrap();
        assert_eq!(
            permits_in_use(dir.path()),
            Some(2),
            "a quarter of the pool more"
        );
        assert!(scheduler.acquire_permit(1).is_none());
        drop((alone, second));
    }

    #[test]
    fn a_falling_ceiling_keeps_running_compiles_and_admits_within_it() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let mut running: Vec<_> = (0..6)
            .map(|_| scheduler.acquire_permit(1).unwrap())
            .collect();
        let _warning = PinnedPressure::new(Level::Warning);
        assert!(
            scheduler.acquire_permit(1).is_none(),
            "the halved ceiling of 4 is below the 6 slots held"
        );
        assert_eq!(
            permits_in_use(dir.path()),
            Some(6),
            "running compiles keep their slots"
        );
        running.truncate(3);
        let admitted = scheduler.acquire_permit(1).unwrap();
        assert_eq!(admitted._slots.len(), 1);
        assert_eq!(permits_in_use(dir.path()), Some(4));
        assert!(scheduler.acquire_permit(1).is_none(), "the ceiling is full");
        running.clear();
        drop(admitted);

        let heavy = scheduler.acquire_permit(6).unwrap();
        assert_eq!(
            heavy._slots.len(),
            6,
            "a compile heavier than the ceiling runs alone with its weight"
        );
        assert!(scheduler.acquire_permit(1).is_none());
    }

    #[test]
    fn a_one_slot_pool_runs_one_compile_at_any_pressure() {
        for level in [Level::Calm, Level::Warning, Level::Critical, Level::Unknown] {
            let dir = temp_cache();
            let scheduler = budget_scheduler(dir.path(), 1);
            let _pin = PinnedPressure::new(level);
            let only = scheduler.acquire_permit(1).unwrap();
            assert_eq!(only._slots.len(), 1, "{level:?}");
            assert!(scheduler.acquire_permit(1).is_none(), "{level:?}");
            drop(only);
            assert!(scheduler.acquire_permit(2).is_some(), "{level:?}");
        }
    }

    #[test]
    fn a_compile_under_pressure_still_fits_beside_running_tests() {
        for level in [Level::Warning, Level::Critical] {
            let dir = temp_cache();
            let scheduler = test_scheduler(dir.path(), 4);
            let _tests = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
            let _pin = PinnedPressure::new(level);
            let permit = scheduler
                .acquire_permit(1)
                .expect("a test may be waiting on this compile");
            let slots: Vec<u32> = permit._slots.iter().map(|(slot, _)| *slot).collect();
            assert_eq!(slots, [0], "{level:?}: the compile reserve");
            assert_eq!(permits_in_use(dir.path()), Some(4));
        }
    }

    #[test]
    fn a_weightless_compile_still_keeps_one_slot() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let permit = scheduler.acquire_permit(0).unwrap();
        assert_eq!(permit._slots.len(), 1);
        assert_eq!(permits_in_use(dir.path()), Some(1));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn releasing_the_slots_above_the_ceiling_wakes_waiters() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let seen = super::permit_wait::snapshot(&scheduler.root);
        let calm = scheduler.acquire_permit(1).unwrap();
        assert_eq!(
            super::permit_wait::snapshot(&scheduler.root),
            seen,
            "nothing was released"
        );
        drop(calm);
        let seen = super::permit_wait::snapshot(&scheduler.root);
        let _critical = PinnedPressure::new(Level::Critical);
        let alone = scheduler.acquire_permit(1).unwrap();
        assert_eq!(alone._slots.len(), 1);
        assert_eq!(
            super::permit_wait::snapshot(&scheduler.root),
            seen.wrapping_add(1),
            "the three free slots it locked were released"
        );
    }

    #[test]
    fn compile_need_caps_heavy_compiles_at_what_tests_leave() {
        use std::cell::Cell;
        let calls = Cell::new(0);
        let held = |answer: u32| {
            let calls = &calls;
            move || {
                calls.set(calls.get() + 1);
                answer
            }
        };
        // Pool 8: reserve 2, test slots 2..8.
        assert_eq!(compile_need(2, 8, true, held(6)), 2);
        assert_eq!(
            calls.get(),
            0,
            "a compile no heavier than the reserve never asks"
        );
        assert_eq!(compile_need(1, 8, true, held(6)), 1);
        assert_eq!(calls.get(), 0);
        assert_eq!(
            compile_need(3, 8, true, held(6)),
            2,
            "tests hold every test slot: the reserve"
        );
        assert_eq!(calls.get(), 1);
        assert_eq!(
            compile_need(7, 8, true, held(1)),
            7,
            "one test slot held leaves seven"
        );
        assert_eq!(compile_need(8, 8, true, held(1)), 7);
        assert_eq!(compile_need(8, 8, true, held(4)), 4);
        assert_eq!(compile_need(3, 8, true, held(0)), 3, "no tests, no cap");
        assert_eq!(
            compile_need(8, 8, true, held(u32::MAX)),
            2,
            "unknown counts as every slot"
        );
        assert_eq!(compile_need(20, 8, true, held(0)), 8, "clamped to the pool");
        assert_eq!(compile_need(0, 8, true, held(0)), 1, "at least one slot");

        let before = calls.get();
        assert_eq!(
            compile_need(8, 8, false, held(6)),
            8,
            "the first try asks for the whole weight"
        );
        assert_eq!(compile_need(1, 8, false, held(6)), 1);
        assert_eq!(calls.get(), before, "without counting markers");
    }

    #[test]
    fn lease_covers_only_markers_of_this_scheduler() {
        let dir = temp_cache();
        let root = scheduler_root(dir.path());
        fs::create_dir_all(tests_dir(&root)).unwrap();
        let other = temp_cache();
        let other_root = scheduler_root(other.path());
        fs::create_dir_all(tests_dir(&other_root)).unwrap();

        assert!(!lease_covers(None, &root));
        let marker = tests_dir(&root).join("3");
        let held = StoreLock::try_acquire(&marker).unwrap().unwrap();
        assert!(lease_covers(Some(&marker), &root));
        let other_marker = tests_dir(&other_root).join("3");
        let _other_held = StoreLock::try_acquire(&other_marker).unwrap().unwrap();
        assert!(!lease_covers(
            Some(&tests_dir(&other_root).join("3")),
            &root
        ));
        assert!(
            !lease_covers(Some(&root.join("permits/3")), &root),
            "only markers under tests/ cover"
        );
        drop(held);
        let fresh = temp_cache();
        assert!(
            !lease_covers(
                Some(&tests_dir(&scheduler_root(fresh.path())).join("3")),
                &scheduler_root(fresh.path())
            ),
            "a scheduler with no tests yet covers nothing"
        );
    }

    #[cfg(unix)]
    #[test]
    fn lease_covers_a_marker_named_through_a_symlink() {
        let dir = temp_cache();
        let root = scheduler_root(dir.path());
        fs::create_dir_all(tests_dir(&root)).unwrap();
        let links = temp_cache();
        let alias = links.path().join("alias");
        std::os::unix::fs::symlink(dir.path(), &alias).unwrap();
        let marker = tests_dir(&scheduler_root(&alias)).join("1");
        let _held = StoreLock::try_acquire(&marker).unwrap().unwrap();
        assert!(lease_covers(Some(&marker), &root));
    }

    #[test]
    #[ignore = "subprocess fixture for exited_test_lease_owner_restores_admission"]
    fn test_lease_owner_child_fixture() {
        let cache = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").unwrap());
        let scheduler = test_scheduler(&cache, 4);
        let lease = scheduler.acquire_test_lease(TestWant::Fixed(2)).unwrap();
        fs::write(
            cache.join("lease-marker.json"),
            serde_json::to_vec(lease.marker_path()).unwrap(),
        )
        .unwrap();
        fs::write(cache.join("lock-ready"), b"ready").unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !cache.join("go").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "lease fixture was not released"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn exited_test_lease_owner_restores_admission() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _calm = PinnedPressure::new(Level::Calm);
        let mut child = spawn_fixture(
            dir.path(),
            "scheduler::tests::test_lease_owner_child_fixture",
        );
        wait_ready(dir.path(), &mut child);
        let marker: PathBuf =
            serde_json::from_slice(&fs::read(dir.path().join("lease-marker.json")).unwrap())
                .unwrap();
        let probe = fs::File::open(&marker).unwrap();
        assert!(matches!(
            probe.try_lock_shared(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        assert_eq!(permits_in_use(dir.path()), Some(2));
        let args = vec![std::ffi::OsString::from("probe-0123456789abcdef")];
        let env = crate::test_runner::TestEnv {
            lease: Some(marker.clone()),
            nextest_mode: None,
            rust_test_threads: Some("1".into()),
            pkg_name: Some("lease_fixture".into()),
        };
        let live_plan = crate::test_runner::plan(&args, &env, Some(dir.path()));
        let identity = FlightIdentity::rustc("nested", &["lib".into()], false).with_key("lease");
        let live_keyless = scheduler.keyless_compile("nested", false, Some(&marker));
        let live_keyless_slots = permits_in_use(dir.path());
        drop(live_keyless);
        let BeginMiss::Compile(live_miss) =
            scheduler.begin_miss(&identity, "nested", false, Some(&marker))
        else {
            panic!("a fresh keyed compile must own its flight");
        };
        let live_miss_slots = permits_in_use(dir.path());
        drop(live_miss);
        fs::write(dir.path().join("go"), b"release").unwrap();
        assert!(child.wait().unwrap().success());
        probe
            .try_lock_shared()
            .expect("exited owner must release its marker");
        probe.unlock().unwrap();
        assert_eq!(permits_in_use(dir.path()), Some(0));
        assert_eq!(live_plan, crate::test_runner::Plan::Exec);
        assert_eq!(
            live_keyless_slots,
            Some(2),
            "live lease must cover keyless compiles"
        );
        assert_eq!(
            live_miss_slots,
            Some(2),
            "live lease must cover keyed compiles"
        );

        let keyless = scheduler.keyless_compile("nested", false, Some(&marker));
        assert_eq!(
            permits_in_use(dir.path()),
            Some(1),
            "stale inherited lease must restore keyless compile admission after owner exit"
        );
        drop(keyless);
        let BeginMiss::Compile(miss) =
            scheduler.begin_miss(&identity, "nested", false, Some(&marker))
        else {
            panic!("the previous covered compile released its flight");
        };
        assert_eq!(
            permits_in_use(dir.path()),
            Some(1),
            "stale lease must admit keyed compiles"
        );
        drop(miss);
        assert_eq!(
            crate::test_runner::plan(&args, &env, Some(dir.path())),
            crate::test_runner::Plan::Schedule {
                key: "test:lease_fixture:probe".into(),
                want: TestWant::Fixed(1),
            },
            "stale lease must schedule the next test runner"
        );
    }

    #[test]
    fn tests_held_counts_held_markers() {
        let dir = temp_cache();
        let root = scheduler_root(dir.path());
        assert_eq!(tests_held(&root), 0, "no tests directory yet");
        let one = StoreLock::try_acquire(&tests_dir(&root).join("1"))
            .unwrap()
            .unwrap();
        let two = StoreLock::try_acquire(&tests_dir(&root).join("2"))
            .unwrap()
            .unwrap();
        assert_eq!(tests_held(&root), 2);
        drop(one);
        assert_eq!(tests_held(&root), 1, "a released marker is not held");
        drop(two);
        assert_eq!(tests_held(&root), 0);
    }

    #[cfg(unix)]
    #[test]
    fn tests_held_counts_an_unreadable_directory_as_every_slot() {
        let dir = temp_cache();
        let root = scheduler_root(dir.path());
        fs::create_dir_all(&root).unwrap();
        fs::write(tests_dir(&root), b"not a directory").unwrap();
        assert_eq!(tests_held(&root), u32::MAX);
    }

    #[cfg(unix)]
    #[test]
    fn tests_held_counts_an_unprobeable_marker_as_every_slot() {
        let dir = temp_cache();
        let root = scheduler_root(dir.path());
        let _held = StoreLock::try_acquire(&tests_dir(&root).join("1"))
            .unwrap()
            .unwrap();
        // A marker that links to itself fails to open with ELOOP, so it is
        // neither held nor free.
        std::os::unix::fs::symlink("2", tests_dir(&root).join("2")).unwrap();
        assert_eq!(tests_held(&root), u32::MAX);
    }

    #[test]
    fn test_leases_are_bounded_by_the_slots_above_the_reserve() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 4);
        // Pool 4 keeps slot 0 for compiles and leaves 1..4 to tests.
        let leases: Vec<_> = (0..3)
            .map(|_| scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap())
            .collect();
        assert_eq!(
            leases.iter().map(TestLease::held).collect::<Vec<_>>(),
            [1, 1, 1]
        );
        let compile = scheduler.acquire_permit(1);
        assert!(compile.is_some(), "the reserve admits a compile");
        drop(compile);

        let started = std::time::Instant::now();
        assert!(
            scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "a fourth test must wait, then run without a lease"
        );
        assert!(started.elapsed() >= BUDGET, "it waited the whole budget");
        assert!(
            scheduler.acquire_permit(1).is_some(),
            "compiles are still admitted"
        );

        let mut leases = leases;
        leases.pop();
        assert!(scheduler.acquire_test_lease(TestWant::Fixed(1)).is_some());
    }

    #[test]
    fn test_leases_never_take_the_reserve() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let lease = scheduler
            .acquire_test_lease(TestWant::Fixed(100))
            .expect("a want larger than the range is clamped");
        assert_eq!(lease.held(), 6);
        assert_eq!(lease.marker_path(), tests_dir(&scheduler.root).join("2"));
        assert_eq!(permits_in_use(dir.path()), Some(6));
        assert_eq!(tests_held(&scheduler.root), 6, "a marker per slot");
        for index in 0..2 {
            assert!(
                StoreLock::try_acquire(&scheduler.permit_path(index))
                    .unwrap()
                    .is_some(),
                "reserve slot {index} stays free"
            );
        }
    }

    #[test]
    fn a_pool_of_one_runs_tests_without_a_lease() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 1);
        let started = std::time::Instant::now();
        assert!(scheduler.acquire_test_lease(TestWant::Elastic(1)).is_none());
        assert!(started.elapsed() < BUDGET, "an empty range does not wait");
    }

    #[test]
    fn heavy_compiles_fit_in_the_reserve_while_tests_hold_the_rest() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let _tests = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        let permit = scheduler.acquire_permit(4);
        assert!(permit.is_some(), "a pool-sized compile takes the reserve");
        assert_eq!(permits_in_use(dir.path()), Some(4));
    }

    #[test]
    fn heavy_compiles_take_what_tests_leave() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 8);
        let _test = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        let permit = scheduler.acquire_permit(8);
        assert!(permit.is_some(), "the seven slots the test leaves");
        assert_eq!(
            permits_in_use(dir.path()),
            Some(8),
            "one test slot and seven compile slots, not just the reserve"
        );
    }

    #[test]
    fn a_free_pool_admits_on_the_first_scan_without_writing_its_slots() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        reset_permit_scans();
        let permit = scheduler.acquire_permit(2).unwrap();
        assert_eq!(permit_scans(), 1, "a free pool admits on the first scan");
        assert_eq!(
            PERMIT_POLL_MAX.with(|max| max.get()),
            Duration::ZERO,
            "a free pool never sleeps or parks"
        );
        for (index, _) in &permit._slots {
            let slot = scheduler.permit_path(*index);
            // Writing the holder's pid truncates and rewrites the file, a
            // filesystem transaction that costs more than the lock itself.
            assert_eq!(
                fs::metadata(&slot).unwrap().len(),
                0,
                "slot {index} was written"
            );
            assert!(
                StoreLock::try_acquire(&slot).unwrap().is_none(),
                "slot {index} is held"
            );
        }
    }

    #[test]
    fn a_free_pool_gives_a_heavy_compile_its_whole_weight_at_once() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 4);
        // An unreadable tests directory counts as every test slot held, so
        // any capped ask would be the reserve alone.
        fs::write(tests_dir(&scheduler.root), b"not a directory").unwrap();
        let _permit = scheduler.acquire_permit(4).unwrap();
        assert_eq!(
            permits_in_use(dir.path()),
            Some(4),
            "the first try takes the whole weight without asking about tests"
        );
    }

    #[test]
    fn heavy_compiles_take_their_full_weight_without_tests() {
        // Pressure asks for the slots above the ceiling to be free too, but
        // the compile keeps only its weight.
        for level in [Level::Calm, Level::Critical] {
            let dir = temp_cache();
            let scheduler = budget_scheduler(dir.path(), 4);
            let _pin = PinnedPressure::new(level);
            let _permit = scheduler.acquire_permit(3).unwrap();
            assert_eq!(permits_in_use(dir.path()), Some(3), "{level:?}");
            assert!(
                !tests_dir(&scheduler.root).exists(),
                "compiles alone leave no test state"
            );
        }
    }

    #[test]
    fn covered_misses_skip_the_permit_but_join_the_flight() {
        // A covered miss stays at zero slots either way. An uncovered miss
        // takes its weight, under pressure too.
        for level in [Level::Calm, Level::Critical] {
            let dir = temp_cache();
            let scheduler = budget_scheduler(dir.path(), 2);
            let _pin = PinnedPressure::new(level);
            fs::create_dir_all(tests_dir(&scheduler.root)).unwrap();
            let marker = tests_dir(&scheduler.root).join("1");
            let _marker_lock = StoreLock::try_acquire(&marker).unwrap().unwrap();
            let identity = FlightIdentity::rustc("nested", &["lib".into()], false).with_key("k");

            let BeginMiss::Compile(covered) =
                scheduler.begin_miss(&identity, "nested", false, Some(&marker))
            else {
                panic!("the first miss owns the flight");
            };
            assert!(covered._flight.is_some(), "a covered miss joins the flight");
            assert!(covered._permit.is_none(), "a covered miss takes no permit");
            assert_eq!(permits_in_use(dir.path()), Some(0), "{level:?}");
            drop(covered);

            let BeginMiss::Compile(uncovered_miss) =
                scheduler.begin_miss(&identity, "nested", false, None)
            else {
                panic!("the first miss owns the flight");
            };
            assert!(uncovered_miss._flight.is_some());
            assert!(
                uncovered_miss._permit.is_some(),
                "an uncovered miss takes a permit"
            );
            assert_eq!(permits_in_use(dir.path()), Some(1), "{level:?}");
        }
    }

    /// A compile that runs before its key takes a pool slot and no flight,
    /// unless the scheduler is off or a test lease covers it.
    #[test]
    fn a_keyless_compile_takes_a_permit_and_no_flight() {
        for level in [Level::Calm, Level::Critical] {
            let dir = temp_cache();
            let scheduler = budget_scheduler(dir.path(), 2);
            let _pin = PinnedPressure::new(level);

            let guard = scheduler.keyless_compile("c_unit", false, None);
            assert!(guard._permit.is_some(), "a keyless compile takes a permit");
            assert!(guard._flight.is_none(), "its discovery flight dedupes it");
            assert_eq!(permits_in_use(dir.path()), Some(1), "{level:?}");
            drop(guard);
            assert_eq!(permits_in_use(dir.path()), Some(0));

            fs::create_dir_all(tests_dir(&scheduler.root)).unwrap();
            let marker = tests_dir(&scheduler.root).join("1");
            let _marker_lock = StoreLock::try_acquire(&marker).unwrap().unwrap();
            let covered = scheduler.keyless_compile("c_unit", false, Some(&marker));
            assert!(
                covered._permit.is_none(),
                "a covered compile takes no permit"
            );
            assert_eq!(permits_in_use(dir.path()), Some(0), "{level:?}");
        }

        let dir = temp_cache();
        let disabled = begin_keyless_compile(dir.path(), false, "c_unit", false, None);
        assert!(disabled.is_empty());
        {
            let _calm = PinnedPressure::new(Level::Calm);
            let enabled = begin_keyless_compile(dir.path(), true, "c_unit", false, None);
            assert!(!enabled.is_empty());
            assert_eq!(permits_in_use(dir.path()), Some(UNMEASURED_COMPILE_WEIGHT));
        }
        let _pressured = PinnedPressure::new(Level::Critical);
        let enabled = begin_keyless_compile(dir.path(), true, "c_unit", false, None);
        assert!(!enabled.is_empty());
        assert_eq!(permits_in_use(dir.path()), Some(UNMEASURED_COMPILE_WEIGHT));
        let ceiling = fs::read_to_string(scheduler_root(dir.path()).join("pressure")).unwrap();
        assert!(ceiling.starts_with("1 "), "stored ceiling: {ceiling:?}");
    }

    #[test]
    fn a_shrunk_lease_keeps_its_lowest_slots_and_lets_a_waiting_test_in() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let mut lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(lease.held(), 6, "slots 2..8");
        assert_eq!(tests_held(&scheduler.root), 6);
        let other = budget_scheduler(dir.path(), 8);
        assert!(
            other.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "every test slot is held"
        );

        assert_eq!(lease.shrink_to(6), 0, "already that small");
        assert_eq!(lease.shrink_to(2), 4);
        assert_eq!(lease.held(), 2);
        assert_eq!(tests_held(&scheduler.root), 2, "markers go with slots");
        assert_eq!(slot_is_held(&scheduler.permit_path(2)), Some(true));
        assert_eq!(slot_is_held(&scheduler.permit_path(3)), Some(true));
        assert_eq!(slot_is_held(&scheduler.permit_path(4)), Some(false));
        assert_eq!(slot_is_held(&scheduler.permit_path(7)), Some(false));
        assert_eq!(
            lease.marker_path(),
            tests_dir(&scheduler.root).join("2"),
            "children keep the marker they were given"
        );
        let waiting = other.acquire_test_lease(TestWant::Fixed(4)).unwrap();
        assert_eq!(waiting.held(), 4, "slots 4..8");

        assert_eq!(lease.shrink_to(0), 1, "one slot stays");
        assert_eq!(lease.held(), 1);
        assert_eq!(slot_is_held(&scheduler.permit_path(2)), Some(true));
        drop(lease);
        drop(waiting);
        assert_eq!(tests_held(&scheduler.root), 0);
    }

    #[test]
    fn a_named_lease_tells_a_waiting_test_who_holds_the_slots() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let mut lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert!(test_holders(&scheduler.root).is_empty(), "not named yet");
        lease.name_holder("target/debug/deps/hangs-0123456789abcdef\tx");
        let holders = test_holders(&scheduler.root);
        assert_eq!(holders.len(), 1);
        assert_eq!(holders[0].pid, std::process::id());
        assert_eq!(holders[0].slots, 6);
        assert_eq!(
            holders[0].what,
            "target/debug/deps/hangs-0123456789abcdef x"
        );
        lease.shrink_to(1);
        assert_eq!(
            test_holders(&scheduler.root)[0].slots,
            1,
            "the record follows"
        );
        drop(lease);
        assert!(
            test_holders(&scheduler.root).is_empty(),
            "gone with the lease"
        );

        // A record whose process is gone is removed.
        let records = test_holders_dir(&scheduler.root);
        fs::write(records.join("2147483646"), "3\t5\tgone").unwrap();
        fs::write(records.join("garbage"), "x").unwrap();
        assert!(test_holders(&scheduler.root).is_empty());
        assert!(!records.join("2147483646").exists());
    }

    #[test]
    fn a_test_holder_record_round_trips() {
        let (_, holder) = parse_test_holder("17-99", "3\t1000\tbin\twith tab").unwrap();
        assert_eq!(
            holder,
            TestHolder {
                pid: 17,
                slots: 3,
                since: 1000,
                what: "bin\twith tab".into(),
            }
        );
        assert_eq!(parse_test_holder("17", "1\t2\tx").unwrap().1.pid, 17);
        assert!(parse_test_holder("x", "1\t2\tx").is_none());
        assert!(parse_test_holder("17-x", "1\t2\tx").is_none());
        assert!(parse_test_holder("17", "1\t2").is_none());
        assert!(parse_test_holder("17", "x\t2\ty").is_none());
        assert!(parse_test_holder("17", "1\tx\ty").is_none());
    }

    #[test]
    fn only_a_waiting_test_reports_current_holders_once_at_ten_seconds() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let mut lease = scheduler.acquire_test_lease(TestWant::Fixed(2)).unwrap();
        lease.name_holder("heavy");
        let _compile = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();

        let mut noticed = false;
        let threshold = Duration::from_secs(10);
        assert_eq!(
            scheduler.test_wait_notice(queue::Kind::Compile, threshold, 3, &mut noticed),
            None
        );
        assert_eq!(
            scheduler.test_wait_notice(
                queue::Kind::Test,
                Duration::from_millis(9999),
                3,
                &mut noticed
            ),
            None
        );
        let notice = scheduler
            .test_wait_notice(queue::Kind::Test, threshold, 3, &mut noticed)
            .unwrap();
        assert!(
            notice.starts_with("waited 10s for 3 test slots; tests hold them: heavy (pid "),
            "{notice}"
        );
        assert!(notice.contains(", 2 slots, running "), "{notice}");
        assert!(notice.ends_with("; compiles hold 1"), "{notice}");
        assert_eq!(
            scheduler.test_wait_notice(queue::Kind::Test, Duration::from_secs(11), 3, &mut noticed),
            None
        );
    }

    #[test]
    fn the_wait_notice_names_each_holder_and_its_age() {
        let holder = |pid, slots, since, what: &str| TestHolder {
            pid,
            slots,
            since,
            what: what.into(),
        };
        assert_eq!(
            test_wait_notice(
                Duration::from_secs(10),
                1,
                &[holder(6322, 27, 1_000, "tether_host")],
                3,
                1_000 + 6 * 3600 + 44 * 60,
            ),
            "waited 10s for 1 test slot; tests hold them: tether_host (pid 6322, 27 slots, \
             running 6h44m); compiles hold 3"
        );
        assert_eq!(
            test_wait_notice(
                Duration::from_secs(75),
                2,
                &[holder(1, 1, 50, "a"), holder(2, 2, 40, "b")],
                0,
                100,
            ),
            "waited 1m15s for 2 test slots; tests hold them: a (pid 1, 1 slot, running 50s), \
             b (pid 2, 2 slots, running 1m00s); compiles hold 0"
        );
        assert_eq!(
            test_wait_notice(Duration::from_secs(10), 1, &[], 7, 0),
            "waited 10s for 1 test slot; no test names itself; compiles hold 7"
        );
    }

    #[test]
    fn elastic_leases_take_every_free_test_slot() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let busy = StoreLock::try_acquire(&scheduler.permit_path(2))
            .unwrap()
            .unwrap();
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(lease.held(), 5, "slots 3..8");
        assert_eq!(lease.marker_path(), tests_dir(&scheduler.root).join("3"));
        drop(busy);
        drop(lease);

        let lease = scheduler.acquire_test_lease(TestWant::Elastic(2)).unwrap();
        assert_eq!(lease.held(), 6, "slots 2..8");
        assert_eq!(
            lease.marker_path(),
            tests_dir(&scheduler.root).join("2"),
            "a later lease reuses the marker of its lowest slot"
        );
        drop(lease);
        let lease = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        assert_eq!(lease.marker_path(), tests_dir(&scheduler.root).join("2"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ending_a_test_lease_wakes_waiters() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let lease = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        let seen = super::permit_wait::snapshot(&scheduler.root);
        drop(lease);
        assert_eq!(
            super::permit_wait::snapshot(&scheduler.root),
            seen.wrapping_add(1),
            "dropping the lease must publish a wake"
        );
    }

    #[test]
    fn test_leases_ignore_the_ceiling_unless_the_experiment_is_on() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 8);
        let now = queue::millis(SystemTime::now());
        let record = scheduler.root.join("pressure");
        fs::write(&record, format!("1 {now} -")).unwrap();
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            lease.held(),
            6,
            "off by default: every free test slot, as before"
        );
        assert_eq!(
            fs::read_to_string(&record).unwrap(),
            format!("1 {now} -"),
            "and no reading is taken"
        );
        drop(lease);
        {
            let _tests = pressure::TestPressureScope::enter(true);
            let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
            assert_eq!(lease.held(), 1, "on: within the stored ceiling of 1");
        }
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(lease.held(), 6, "leaving the scope turns it off again");
    }

    #[test]
    fn a_test_lease_under_a_lowered_ceiling_keeps_within_it() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 8);
        let _warning = PinnedPressure::new(Level::Warning);
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            lease.held(),
            4,
            "the halved ceiling of 4, with the reserve idle"
        );
        assert_eq!(lease.marker_path(), tests_dir(&scheduler.root).join("2"));
        assert_eq!(permits_in_use(dir.path()), Some(4));
        assert_eq!(tests_held(&scheduler.root), 4, "a marker per kept slot");
        drop(lease);
        let _compile = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            lease.held(),
            3,
            "a compile in the reserve leaves 3 within the ceiling"
        );
        assert_eq!(permits_in_use(dir.path()), Some(4));
    }

    #[test]
    fn a_fixed_test_lease_waits_until_it_fits_under_the_ceiling() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 8);
        let busy: Vec<_> = (2..6)
            .map(|index| {
                StoreLock::try_acquire(&scheduler.permit_path(index))
                    .unwrap()
                    .unwrap()
            })
            .collect();
        let open = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        assert_eq!(
            open.held(),
            1,
            "an open ceiling admits it beside the busy slots"
        );
        drop(open);
        let _warning = PinnedPressure::new(Level::Warning);
        let started = std::time::Instant::now();
        assert!(
            scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "4 slots held already fill a ceiling of 4"
        );
        assert!(started.elapsed() >= BUDGET, "it waited the whole budget");
        drop(busy);
        let lease = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        assert_eq!(lease.held(), 1, "a fixed want keeps exactly its slots");
        assert_eq!(permits_in_use(dir.path()), Some(1));
    }

    #[test]
    fn at_the_warning_floor_tests_share_the_ceiling_with_the_idle_reserve() {
        // Pool 8 keeps 2 for compiles; a persisting warning stops at that reserve.
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 8);
        let now = queue::millis(SystemTime::now());
        fs::write(scheduler.root.join("pressure"), format!("2 {now} -")).unwrap();
        let _warning = PinnedPressure::new(Level::Warning);
        // Shaped like nextest's process-per-test leases.
        let first = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        let second = scheduler
            .acquire_test_lease(TestWant::Fixed(1))
            .expect("the idle reserve leaves room for two");
        assert_eq!((first.held(), second.held()), (1, 1));
        assert!(
            scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "a third would pass the ceiling of 2: it waits its budget, then runs without a lease"
        );
        drop(first);
        drop(second);
        let _compile = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        let only = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        assert_eq!(only.held(), 1);
        assert!(
            scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "a compile in the reserve leaves room for one"
        );
    }

    #[test]
    fn under_critical_pressure_a_test_runs_with_its_floor() {
        // Pool 4: slot 0 is the compile reserve, slots 1..4 are test slots.
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 4);
        let _critical = PinnedPressure::new(Level::Critical);
        let heavy = scheduler.acquire_test_lease(TestWant::Fixed(2)).unwrap();
        assert_eq!(
            heavy.held(),
            2,
            "a floor above the ceiling of 1 keeps its floor"
        );
        drop(heavy);
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            lease.held(),
            1,
            "every test slot was free; a ceiling of 1 leaves the floor"
        );
        assert_eq!(lease.marker_path(), tests_dir(&scheduler.root).join("1"));
        assert!(
            scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "a second test would pass the ceiling of 1"
        );
        // The compile parks before its waited rescan, so it gets the 5 s wait.
        let compiles = test_scheduler(dir.path(), 4);
        let _critical_again = PinnedPressure::new(Level::Critical);
        let permit = compiles
            .acquire_permit(1)
            .expect("a compile still fits beside the test");
        assert_eq!(permit._slots[0].0, 0, "the compile reserve");
    }

    #[test]
    fn an_unknown_reading_keeps_test_leases_within_a_stored_ceiling() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 8);
        let now = queue::millis(SystemTime::now());
        fs::write(scheduler.root.join("pressure"), format!("4 {now} -")).unwrap();
        let _unknown = PinnedPressure::new(Level::Unknown);
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            lease.held(),
            4,
            "6 taken, 2 handed back to keep within a stored ceiling of 4"
        );
    }

    #[test]
    fn a_test_lease_ignores_the_ceiling_with_the_check_off() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 8);
        let now = queue::millis(SystemTime::now());
        let record = scheduler.root.join("pressure");
        fs::write(&record, format!("1 {now} -")).unwrap();
        {
            let _off = pressure::InvocationPressureScope::enter(false);
            let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
            assert_eq!(lease.held(), 6, "the check is off: every free test slot");
            assert_eq!(
                fs::read_to_string(&record).unwrap(),
                format!("1 {now} -"),
                "a switched-off lease stores nothing"
            );
        }
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            lease.held(),
            1,
            "a calm reading does not raise a stored ceiling of 1 at once"
        );
    }

    #[test]
    fn a_test_started_while_the_ceiling_recovers_keeps_its_narrowed_width() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = budget_scheduler(dir.path(), 8);
        let record = scheduler.root.join("pressure");
        // Lowered long ago, and no wrapper has read calm since.
        fs::write(&record, "1 0 -").unwrap();
        let stale = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            stale.held(),
            1,
            "the first calm reading only starts the calm run"
        );
        drop(stale);
        let since = queue::millis(SystemTime::now()) - 10_000;
        fs::write(&record, format!("1 0 {since}")).unwrap();
        let grown = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            grown.held(),
            3,
            "one calm period grew the ceiling by the reserve, to 3"
        );
    }

    #[test]
    fn an_unlimited_test_wait_under_pressure_can_be_cancelled() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let _critical = PinnedPressure::new(Level::Critical);
        let scheduler =
            Scheduler::open_with(dir.path(), 4, Duration::MAX, Duration::from_millis(5)).unwrap();
        // Two free test slots would suffice without the pressure ceiling.
        let _busy = StoreLock::try_acquire(&scheduler.permit_path(1))
            .unwrap()
            .unwrap();
        let token = crate::invocation::process::Cancellation::default();
        let _scope = crate::invocation::process::CancellationScope::enter(Some(token.clone()));
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let start = std::time::Instant::now();
                let waiting = loop {
                    if !queued(dir.path()).is_empty() {
                        break true;
                    }
                    if start.elapsed() >= Duration::from_secs(5) {
                        break false;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                };
                token.cancel();
                assert!(waiting, "expected a queued test lease under pressure");
            });
            assert!(scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none());
        });
        assert!(queued(dir.path()).is_empty());
    }

    #[test]
    fn a_waiting_test_lease_sees_the_ceiling_rise() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = test_scheduler(dir.path(), 8);
        let now = queue::millis(SystemTime::now());
        fs::write(scheduler.root.join("pressure"), format!("1 {now} -")).unwrap();
        let _busy = StoreLock::try_acquire(&scheduler.permit_path(3))
            .unwrap()
            .unwrap();
        let cache = dir.path().to_path_buf();
        let waiter = std::thread::spawn(move || {
            // The experiment is per thread, as the pressure pin is.
            let _tests = pressure::TestPressureScope::enter(true);
            test_scheduler(&cache, 8)
                .acquire_test_lease(TestWant::Fixed(1))
                .map(|lease| lease.held())
        });
        // The waiter stores its calm reading before it queues, so the write
        // below is not overwritten.
        wait_until("the lease to queue", || !queued(dir.path()).is_empty());
        assert_eq!(
            queued(dir.path())[0].need,
            6,
            "the ticket asks for the want and the excess of 5, as a compile's asks for the slots above the ceiling"
        );
        fs::write(scheduler.root.join("pressure"), "8 0 -").unwrap();
        assert_eq!(
            waiter.join().unwrap(),
            Some(1),
            "the next scan reads the open ceiling"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn handing_back_test_slots_above_the_ceiling_wakes_waiters() {
        let dir = temp_cache();
        let _tests = pressure::TestPressureScope::enter(true);
        let scheduler = test_scheduler(dir.path(), 8);
        let seen = super::permit_wait::snapshot(&scheduler.root);
        let open = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(
            super::permit_wait::snapshot(&scheduler.root),
            seen,
            "nothing was handed back"
        );
        drop(open);
        let seen = super::permit_wait::snapshot(&scheduler.root);
        let _warning = PinnedPressure::new(Level::Warning);
        let narrowed = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        assert_eq!(narrowed.held(), 4);
        assert_eq!(
            super::permit_wait::snapshot(&scheduler.root),
            seen.wrapping_add(1),
            "the two slots of excess were released"
        );
    }

    #[test]
    fn a_marker_that_stays_busy_releases_the_slots() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 4);
        let stuck = StoreLock::try_acquire(&tests_dir(&scheduler.root).join("1"))
            .unwrap()
            .unwrap();
        assert!(bounded_test_wait(|| scheduler.acquire_test_lease(TestWant::Fixed(1))).is_none());
        assert_eq!(permits_in_use(dir.path()), Some(0), "the slot was released");
        drop(stuck);
        assert!(scheduler.acquire_test_lease(TestWant::Fixed(1)).is_some());
    }

    #[test]
    fn marker_wait_is_capped_by_the_lease_wait_and_unbounded_without_one() {
        assert_eq!(
            marker_wait(Duration::from_secs(1800)),
            Duration::from_secs(1)
        );
        assert_eq!(
            marker_wait(Duration::from_millis(50)),
            Duration::from_millis(50)
        );
        assert_eq!(marker_wait(Duration::MAX), Duration::MAX);
    }

    #[test]
    fn an_unlimited_lease_retries_a_busy_marker() {
        let dir = temp_cache();
        // The pin is per thread; it keeps lease size independent of host pressure.
        pressure::force(Some(Level::Calm));
        let scheduler =
            Scheduler::open_with(dir.path(), 4, Duration::MAX, Duration::from_millis(5)).unwrap();
        let stuck = StoreLock::try_acquire(&tests_dir(&scheduler.root).join("1"))
            .unwrap()
            .unwrap();
        let started = Instant::now();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(1200));
            drop(stuck);
        });
        let lease = bounded_wait(Duration::from_secs(5), || {
            scheduler.acquire_test_lease(TestWant::Fixed(1))
        });
        release.join().unwrap();
        let lease = lease.expect("the marker is retried");
        assert!(
            started.elapsed() >= Duration::from_secs(1),
            "it waited past the marker wait"
        );
        assert_eq!(lease.marker_path(), tests_dir(&scheduler.root).join("1"));
    }

    #[test]
    fn an_unlimited_test_lease_waits_past_a_finite_budget() {
        let dir = temp_cache();
        let holder = budget_scheduler(dir.path(), 4)
            .acquire_test_lease(TestWant::Fixed(3))
            .unwrap();
        assert!(acquire_test_lease(dir.path(), 4, TestWant::Fixed(1), Some(BUDGET)).is_none());
        let started = Instant::now();
        let (granted, waited) = std::thread::scope(|threads| {
            let waiter = threads.spawn(|| {
                // The pin is per thread; it keeps lease size independent of host pressure.
                pressure::force(Some(Level::Calm));
                let lease = bounded_test_wait(|| {
                    acquire_test_lease(dir.path(), 4, TestWant::Fixed(1), None)
                });
                (lease.is_some(), started.elapsed())
            });
            std::thread::sleep(2 * BUDGET);
            drop(holder);
            waiter.join().unwrap()
        });
        assert!(granted);
        assert!(waited >= 2 * BUDGET);
    }

    #[test]
    fn a_lease_waits_for_a_compile_checking_its_marker() {
        let dir = temp_cache();
        let scheduler = test_scheduler(dir.path(), 4);
        let marker = tests_dir(&scheduler.root).join("1");
        // A compile checking for live tests holds the marker shared for a
        // moment.
        fs::create_dir_all(tests_dir(&scheduler.root)).unwrap();
        let check = fs::File::create(&marker).unwrap();
        check.lock_shared().unwrap();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            drop(check);
        });
        let lease = scheduler.acquire_test_lease(TestWant::Fixed(1));
        release.join().unwrap();
        let lease = lease.expect("the check lets go, so the lease must get its marker");
        assert_eq!(lease.marker_path(), marker);
    }

    #[test]
    fn acquire_test_lease_fails_open_and_uses_the_given_pool() {
        let dir = temp_cache();
        fs::write(dir.path().join("scheduler"), b"not a directory").unwrap();
        assert!(acquire_test_lease(dir.path(), 4, TestWant::Fixed(1), Some(BUDGET)).is_none());

        // A fixed pool, so this holds on a one-CPU host too.
        let dir = temp_cache();
        let lease = acquire_test_lease(dir.path(), 4, TestWant::Elastic(1), Some(BUDGET))
            .expect("a pool of 4 has three test slots");
        assert_eq!(lease.held(), 3);
        assert!(lease.marker_path().is_absolute());
        assert!(lease_covers(
            Some(lease.marker_path()),
            &scheduler_root(dir.path())
        ));
    }

    #[test]
    fn test_floor_reads_recorded_rss() {
        const MIB: u64 = 1024 * 1024;
        let dir = temp_cache();
        assert_eq!(test_floor(dir.path(), "test:demo:probe"), 1, "no sample");
        write_test_weight(dir.path(), "test:demo:probe", 3 * 512 * MIB);
        assert_eq!(test_floor(dir.path(), "test:demo:probe"), 3);
        write_test_weight(dir.path(), "test:demo:big", 100 * 512 * MIB);
        assert_eq!(
            test_floor(dir.path(), "test:demo:big"),
            100,
            "the pool clamp is the caller's"
        );
        // A test binary is weighed in the same slots as a compile: 4 GiB
        // each when the machine has that much per slot of the default pool.
        let memory = u64::from(default_pool_size()) * 4 * 1024 * MIB;
        TEST_MEMORY.with(|cell| cell.set(Some(Some(memory))));
        assert_eq!(test_floor(dir.path(), "test:demo:probe"), 1);
        assert_eq!(test_floor(dir.path(), "test:demo:big"), 13);
        TEST_MEMORY.with(|cell| cell.set(Some(None)));
    }

    #[cfg(unix)]
    #[test]
    fn record_test_rss_persists_the_child_sample() {
        let dir = temp_cache();
        assert!(
            Command::new("true").status().unwrap().success(),
            "need a waited-for child so RUSAGE_CHILDREN is populated"
        );
        record_test_rss(dir.path(), "test:demo:probe");
        let rss = read_weight(
            &scheduler_root(dir.path()).join("weights"),
            "test:demo:probe",
        )
        .expect("a test run must persist a peak RSS sample");
        assert!(rss > 1024, "got {rss}");
    }

    /// The tickets queued under `cache`, in rank order.
    fn queued(cache: &Path) -> Vec<queue::Entry> {
        queue::list(&scheduler_root(cache)).unwrap()
    }

    fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// One build's compile, waiting for `weight` slots of a pool of `pool` on
    /// its own thread. It holds its permit until [`Requester::finish`].
    struct Requester {
        admitted: std::sync::mpsc::Receiver<()>,
        release: Option<std::sync::mpsc::Sender<()>>,
        thread: std::thread::JoinHandle<bool>,
    }

    impl Requester {
        fn spawn(cache: &Path, pool: u32, weight: u32, priority: Priority) -> Self {
            Self::spawn_at(cache, pool, weight, priority, Level::Calm)
        }

        /// [`Requester::spawn`], reading memory pressure as `level`.
        fn spawn_at(
            cache: &Path,
            pool: u32,
            weight: u32,
            priority: Priority,
            level: Level,
        ) -> Self {
            let (admit, admitted) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let cache = cache.to_path_buf();
            let thread = std::thread::spawn(move || {
                let _priority = InvocationPriorityScope::enter(Some(priority));
                let scheduler = test_scheduler(&cache, pool);
                pressure::force(Some(level));
                let Some(permit) = scheduler.acquire_permit(weight) else {
                    return false;
                };
                admit.send(()).unwrap();
                let _ = released.recv();
                drop(permit);
                true
            });
            Self {
                admitted,
                release: Some(release),
                thread,
            }
        }

        /// Spawn, then wait until the request is admitted.
        fn running(cache: &Path, pool: u32, weight: u32, priority: Priority) -> Self {
            let requester = Self::spawn(cache, pool, weight, priority);
            requester.admitted(Duration::from_secs(5));
            requester
        }

        /// Spawn, then wait until the queue holds `queued` tickets.
        fn queued(cache: &Path, pool: u32, weight: u32, priority: Priority, queued: usize) -> Self {
            let requester = Self::spawn(cache, pool, weight, priority);
            wait_until("the request to queue", || {
                super::tests::queued(cache).len() == queued
            });
            requester
        }

        fn admitted(&self, within: Duration) {
            self.admitted
                .recv_timeout(within)
                .expect("the request was not admitted");
        }

        fn still_waiting(&self) -> bool {
            matches!(
                self.admitted.recv_timeout(Duration::from_millis(250)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            )
        }

        /// Release the permit and wait for the thread to drop it.
        fn finish(mut self) {
            drop(self.release.take());
            assert!(
                self.thread.join().unwrap(),
                "the request was never admitted"
            );
        }
    }

    #[test]
    fn a_stream_of_small_requests_cannot_overtake_a_large_one_forever() {
        let dir = temp_cache();
        let cache = dir.path();
        let background = Priority::Background;
        let first = Requester::running(cache, 2, 1, background);
        let second = Requester::running(cache, 2, 1, background);
        let large = Requester::queued(cache, 2, 2, background, 1);
        // Equal millisecond ranks are ordered by random ticket ID. Ensure the
        // later requests actually rank after the large one.
        let large_rank = queued(cache)[0].rank;
        wait_until("a later request rank", || {
            queue::rank(SystemTime::now(), background) > large_rank
        });

        // While the large request does not fit, smaller ones pass it, once
        // per slot of the pool.
        first.finish();
        let pass_one = Requester::running(cache, 2, 1, background);
        second.finish();
        let pass_two = Requester::running(cache, 2, 1, background);
        {
            let root = scheduler_root(cache);
            // Refresh truncates and rewrites ticket state under this lock.
            // Read the pass count under the same lock to avoid a partial read.
            let _queue = queue::lock(&root, Duration::from_secs(5)).unwrap().unwrap();
            let waiting = queued(cache);
            assert_eq!(waiting.len(), 1);
            assert_eq!(queue::passes(&root, &waiting[0]), 2);
        }

        // The budget is spent: a freed slot is saved for the large request.
        pass_one.finish();
        let late = Requester::queued(cache, 2, 1, background, 2);
        assert!(late.still_waiting(), "a third small request passed");
        assert!(large.still_waiting(), "one free slot is not enough");
        pass_two.finish();
        large.admitted(Duration::from_secs(5));
        assert!(late.still_waiting(), "the large request runs alone");
        large.finish();
        late.admitted(Duration::from_secs(5));
        late.finish();
        assert!(queued(cache).is_empty());
    }

    #[test]
    fn queued_compiles_wait_for_room_under_the_shared_ceiling() {
        let dir = temp_cache();
        let cache = dir.path();
        let background = Priority::Background;
        let holder = Requester::running(cache, 4, 2, background);
        let pressured = Requester::spawn_at(cache, 4, 1, background, Level::Warning);
        wait_until("the pressured request to queue", || {
            queued(cache).len() == 1
        });
        assert_eq!(
            queued(cache)[0].need,
            3,
            "its slot and the two above the ceiling"
        );
        let calm = Requester::queued(cache, 4, 1, background, 2);
        assert!(
            calm.still_waiting(),
            "a calm reading does not raise the shared ceiling at once"
        );
        holder.finish();
        pressured.admitted(Duration::from_secs(5));
        calm.admitted(Duration::from_secs(5));
        assert_eq!(permits_in_use(cache), Some(2), "each keeps one slot");
        pressured.finish();
        calm.finish();
        assert!(queued(cache).is_empty());
    }

    #[test]
    fn a_foreground_compile_that_has_waited_can_pass_background_work_during_recovery() {
        let cache = temp_cache();
        let scheduler = test_scheduler(cache.path(), 4);
        let _enabled = pressure::InvocationPressureScope::enter(true);
        let _priority = InvocationPriorityScope::enter(Some(Priority::Foreground));
        let _pressure = PinnedPressure::new(Level::Critical);
        let request = Request::new(queue::Kind::Compile, false);
        let held = scheduler.take_free_slots(0..4);
        // The regular rank already includes a ten-second foreground head start.
        let blocking = hold_ticket(
            cache.path(),
            request.rank - 3_000,
            queue::Kind::Compile,
            4,
            SystemTime::now(),
        );
        let mut ticket = None;
        let scan = |ticket: &mut Option<queue::Ticket>| {
            let need = scheduler.observed_need(&request, 1, ticket.is_some(), 0);
            scheduler
                .admit(&request, need, ticket, Duration::from_secs(1))
                .unwrap()
        };
        assert!(matches!(scan(&mut ticket), Collect::Busy(_)));
        let initial = ticket.as_ref().unwrap().entry().clone();
        queue::record_pass(&scheduler.root, &initial).unwrap();
        pressure::force(Some(Level::Calm));
        assert!(matches!(scan(&mut ticket), Collect::Busy(_)));
        assert!(!request.can_advance(Duration::from_millis(1_999)));
        assert!(request.can_advance(Duration::from_secs(2)));
        assert_eq!(ticket.as_ref().unwrap().entry().rank, initial.rank);

        request
            .queued_at
            .set(Some(Instant::now() - Duration::from_secs(4)));
        assert!(
            matches!(scan(&mut ticket), Collect::Busy(_)),
            "all slots are still held"
        );
        let promoted = ticket.as_ref().unwrap().entry().clone();
        assert_eq!(promoted.rank, initial.rank - 10_000);
        assert_eq!(promoted.id, initial.id);
        assert_eq!(queue::passes(&scheduler.root, &promoted), 1);
        assert_eq!(queued(cache.path())[0], promoted);

        for level in [Level::Unknown, Level::Warning, Level::Critical] {
            pressure::force(Some(level));
            assert!(matches!(scan(&mut ticket), Collect::Busy(_)));
            assert_eq!(ticket.as_ref().unwrap().entry().rank, initial.rank);
        }
        pressure::force(Some(Level::Calm));
        {
            let _off = pressure::InvocationPressureScope::enter(false);
            assert!(matches!(scan(&mut ticket), Collect::Busy(_)));
            assert_eq!(ticket.as_ref().unwrap().entry().rank, initial.rank);
        }
        drop(held);
        assert!(
            matches!(scan(&mut ticket), Collect::Ready(_)),
            "foreground goes first when slots are released"
        );
        assert_eq!(queued(cache.path()), [blocking.entry().clone()]);
    }

    #[test]
    fn a_refresh_keeps_other_waiters_ahead_of_the_request() {
        let cache = temp_cache();
        let scheduler = test_scheduler(cache.path(), 2);
        let mut held = scheduler.take_free_slots(0..2);
        let ahead = hold_ticket(cache.path(), 0, queue::Kind::Compile, 1, SystemTime::now());
        let request = Request::new(queue::Kind::Compile, false);
        let mut ticket = None;
        let scan = |need, ticket: &mut Option<queue::Ticket>| {
            scheduler
                .admit(&request, need, ticket, Duration::from_secs(1))
                .unwrap()
        };

        assert!(matches!(scan(2, &mut ticket), Collect::Busy(_)));
        // Only one slot is free, and the older request can take it.
        drop(held.pop().unwrap());
        assert!(matches!(scan(1, &mut ticket), Collect::Busy(_)));
        drop(ahead);
        assert!(matches!(scan(1, &mut ticket), Collect::Ready(_)));
    }

    #[test]
    fn an_aged_background_compile_or_a_full_pool_uses_the_ordinary_rank() {
        let cache = temp_cache();
        let scheduler = test_scheduler(cache.path(), 4);
        let _enabled = pressure::InvocationPressureScope::enter(true);
        let _pressure = PinnedPressure::new(Level::Calm);
        let _priority = InvocationPriorityScope::enter(Some(Priority::Foreground));
        let foreground = Request::new(queue::Kind::Compile, false);
        scheduler.observed_need(&foreground, 1, true, 0);
        assert!(!foreground.can_advance(Duration::from_secs(4)));
        let _priority = InvocationPriorityScope::enter(Some(Priority::Background));
        let background = Request::new(queue::Kind::Compile, false);
        pressure::force(Some(Level::Critical));
        scheduler.observed_need(&background, 1, true, 0);
        pressure::force(Some(Level::Calm));
        scheduler.observed_need(&background, 1, true, 0);
        assert!(!background.can_advance(Duration::from_secs(4)));
    }

    #[test]
    fn a_foreground_request_goes_before_earlier_background_ones() {
        let dir = temp_cache();
        let cache = dir.path();
        let holder = Requester::running(cache, 1, 1, Priority::Background);
        let background = Requester::queued(cache, 1, 1, Priority::Background, 1);
        let later_background = Requester::queued(cache, 1, 1, Priority::Background, 2);
        let foreground = Requester::queued(cache, 1, 1, Priority::Foreground, 3);
        let ranks: Vec<u64> = queued(cache).iter().map(|entry| entry.rank).collect();
        assert!(
            ranks[0] + 9_000 < ranks[1],
            "the foreground ticket ranks first: {ranks:?}"
        );

        holder.finish();
        foreground.admitted(Duration::from_secs(5));
        assert!(background.still_waiting());
        foreground.finish();
        // Background requests still run, in the order they came.
        background.admitted(Duration::from_secs(5));
        assert!(later_background.still_waiting());
        background.finish();
        later_background.admitted(Duration::from_secs(5));
        later_background.finish();
    }

    #[test]
    fn a_cancelled_waiter_leaves_the_queue() {
        let dir = temp_cache();
        let cache = dir.path();
        let holder = Requester::running(cache, 1, 1, Priority::Foreground);
        let token = crate::invocation::process::Cancellation::default();
        let waiter = {
            let cache = cache.to_path_buf();
            let token = token.clone();
            std::thread::spawn(move || {
                let _scope = crate::invocation::process::CancellationScope::enter(Some(token));
                test_scheduler(&cache, 1).acquire_permit(1).is_some()
            })
        };
        wait_until("the waiter to queue", || queued(cache).len() == 1);
        let behind = Requester::queued(cache, 1, 1, Priority::Background, 2);
        token.cancel();
        assert!(
            !waiter.join().unwrap(),
            "a cancelled waiter takes no permit"
        );
        assert_eq!(queued(cache).len(), 1, "only the request behind is left");
        assert_eq!(
            fs::read_dir(scheduler_root(cache).join("waiters"))
                .unwrap()
                .count(),
            1
        );
        holder.finish();
        behind.admitted(Duration::from_secs(5));
        behind.finish();
    }

    #[test]
    #[ignore = "subprocess fixture for a_killed_waiter_loses_its_place"]
    fn queued_waiter_child_fixture() {
        let cache = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").unwrap());
        let _ = test_scheduler(&cache, 1).acquire_permit(1);
    }

    #[test]
    fn a_killed_waiter_loses_its_place() {
        let dir = temp_cache();
        let cache = dir.path();
        let scheduler = test_scheduler(cache, 1);
        let holder = scheduler.acquire_permit(1).unwrap();
        let mut child = spawn_fixture(cache, "scheduler::tests::queued_waiter_child_fixture");
        wait_until("the child to queue", || queued(cache).len() == 1);
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(queued(cache).len(), 1, "a killed waiter cannot clean up");

        drop(holder);
        let started = std::time::Instant::now();
        let permit = scheduler.acquire_permit(1);
        assert!(permit.is_some());
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the dead ticket held the queue for {:?}",
            started.elapsed()
        );
        assert!(queued(cache).is_empty(), "the next planner deleted it");
        assert_eq!(
            fs::read_dir(scheduler_root(cache).join("waiters"))
                .unwrap()
                .count(),
            0
        );
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "subprocess fixture: the parent an orphaned waiter loses"]
    fn orphaning_parent_fixture() {
        let root = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").unwrap());
        spawn_fixture(&root, "scheduler::tests::orphaned_waiter_child_fixture")
            .wait()
            .unwrap();
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "subprocess fixture for the orphaned waiter tests"]
    fn orphaned_waiter_child_fixture() {
        use crate::invocation::process::CommandExt;
        let cache = PathBuf::from(std::env::var_os("KACHE_TEST_SCHEDULER_ROOT").unwrap());
        crate::invocation::process::watch_parent();
        pressure::force(Some(Level::Calm));
        let scheduler = Scheduler::open_with(
            &cache,
            1,
            Duration::from_secs(60),
            Duration::from_millis(10),
        )
        .unwrap();
        let refused = || {
            Command::new("sh")
                .args(["-c", ":"])
                .invocation_spawn()
                .err()
                .map(|error| error.kind())
        };
        let line = match std::env::var("KACHE_TEST_ORPHAN_WAIT").unwrap().as_str() {
            "permit" => {
                fs::write(cache.join("orphan-ready"), b"ready").unwrap();
                let permit = scheduler.acquire_permit(1);
                format!("admitted={} spawn={:?}", permit.is_some(), refused())
            }
            "flight" => {
                fs::write(cache.join("orphan-ready"), b"ready").unwrap();
                let begin = scheduler.begin_miss(
                    &FlightIdentity::cc("orphan").with_key("key"),
                    "orphan",
                    false,
                    None,
                );
                format!(
                    "recheck={} permit={} spawn={:?}",
                    matches!(begin, BeginMiss::Recheck),
                    matches!(&begin, BeginMiss::Compile(guard) if guard._permit.is_some()),
                    refused()
                )
            }
            other => panic!("unknown KACHE_TEST_ORPHAN_WAIT {other}"),
        };
        fs::write(cache.join("orphan-result.tmp"), line).unwrap();
        fs::rename(cache.join("orphan-result.tmp"), cache.join("orphan-result")).unwrap();
    }

    /// Runs a waiter whose parent this test kills once `ready`; returns its result line.
    #[cfg(unix)]
    fn orphan_waiter(cache: &Path, mode: &str, mut ready: impl FnMut() -> bool) -> String {
        let mut parent = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "scheduler::tests::orphaning_parent_fixture",
                "--ignored",
                "--nocapture",
            ])
            .env("KACHE_TEST_SCHEDULER_ROOT", cache)
            .env("KACHE_TEST_ORPHAN_WAIT", mode)
            // Null stdio keeps the nested test binaries' harness output out of
            // this run; the waiter inherits it through the parent.
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let fail = |parent: &mut std::process::Child, message: &str| -> ! {
            let _ = parent.kill();
            let _ = parent.wait();
            // The waiter has its own timeout. A recorded PID may already
            // belong to a different process by the time cleanup runs.
            panic!("{message}");
        };
        // Two debug test-binary launches can take seconds (see wait_ready).
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !ready() {
            if parent.try_wait().unwrap().is_some() {
                fail(&mut parent, "the orphaning parent exited early");
            }
            if std::time::Instant::now() >= deadline {
                fail(&mut parent, "the waiter never became ready");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        if parent.try_wait().unwrap().is_some() {
            fail(&mut parent, "the orphaning parent exited early");
        }
        parent.kill().unwrap();
        parent.wait().unwrap();
        let result = cache.join("orphan-result");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !result.exists() {
            if std::time::Instant::now() >= deadline {
                fail(&mut parent, "the orphaned waiter kept waiting");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        fs::read_to_string(result).unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn a_waiter_whose_parent_dies_leaves_the_queue_and_runs_nothing() {
        let dir = temp_cache();
        let cache = dir.path();
        let holder = test_scheduler(cache, 1).acquire_permit(1).unwrap();
        let result = orphan_waiter(cache, "permit", || queued(cache).len() == 1);
        assert_eq!(result, "admitted=false spawn=Some(Interrupted)");
        assert!(
            queued(cache).is_empty(),
            "the waiter removed its own ticket"
        );
        assert_eq!(
            fs::read_dir(scheduler_root(cache).join("waiters"))
                .unwrap()
                .count(),
            0
        );
        drop(holder);
    }

    #[cfg(unix)]
    #[test]
    fn a_flight_waiter_whose_parent_dies_stops_without_compiling() {
        let dir = temp_cache();
        let cache = dir.path();
        let scheduler = test_scheduler(cache, 1);
        let identity = FlightIdentity::cc("orphan").with_key("key");
        let flight = StoreLock::try_acquire(&scheduler.flight_path(&identity))
            .unwrap()
            .unwrap();
        let result = orphan_waiter(cache, "flight", || cache.join("orphan-ready").exists());
        assert_eq!(result, "recheck=false permit=false spawn=Some(Interrupted)");
        assert!(queued(cache).is_empty());
        drop(flight);
    }

    /// A ticket held by this thread, as a waiter that last looked at `seen`.
    fn hold_ticket(
        cache: &Path,
        rank: u64,
        kind: queue::Kind,
        need: u32,
        seen: SystemTime,
    ) -> queue::Ticket {
        queue::Ticket::create(
            &scheduler_root(cache),
            queue::Entry::new(rank, kind, need, Priority::Background),
            seen,
        )
        .unwrap()
    }

    #[test]
    fn a_waiter_that_has_not_looked_for_a_while_is_skipped() {
        let dir = temp_cache();
        let cache = dir.path();
        let scheduler = budget_scheduler(cache, 1);
        let fresh = hold_ticket(cache, 0, queue::Kind::Compile, 1, SystemTime::now());
        assert!(
            scheduler.acquire_permit(1).is_none(),
            "a live ticket ahead takes the free slot first"
        );
        drop(fresh);
        let _starved = hold_ticket(
            cache,
            0,
            queue::Kind::Compile,
            1,
            SystemTime::now() - Duration::from_secs(3),
        );
        assert!(scheduler.acquire_permit(1).is_some());
        assert_eq!(queued(cache).len(), 1, "it keeps its place for later");
    }

    #[test]
    fn slots_held_without_a_ticket_still_count() {
        let dir = temp_cache();
        let cache = dir.path();
        let scheduler = budget_scheduler(cache, 2);
        // What a wrapper from before the queue holds: the slot lock alone.
        let older = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        let _ahead = hold_ticket(cache, 0, queue::Kind::Compile, 1, SystemTime::now());
        assert!(
            scheduler.acquire_permit(1).is_none(),
            "slot 1 is the ticket's, slot 0 the older wrapper's"
        );
        drop(older);
        let permit = scheduler.acquire_permit(1).unwrap();
        assert_eq!(permit._slots[0].0, 1, "slot 0 is left for the ticket ahead");
    }

    #[test]
    fn a_held_queue_lock_falls_back_to_first_come() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 1);
        let _queue = StoreLock::try_acquire(&queue::lock_path(&scheduler.root))
            .unwrap()
            .unwrap();
        let started = std::time::Instant::now();
        assert!(scheduler.acquire_permit(1).is_some());
        assert!(started.elapsed() >= BUDGET, "it waited for the queue first");
        assert!(queued(dir.path()).is_empty());
    }

    #[test]
    fn an_unusable_queue_falls_back_to_first_come() {
        let dir = temp_cache();
        let scheduler = budget_scheduler(dir.path(), 1);
        fs::write(queue::queue_dir(&scheduler.root), b"not a directory").unwrap();
        let busy = StoreLock::try_acquire(&scheduler.permit_path(0))
            .unwrap()
            .unwrap();
        assert!(scheduler.acquire_permit(1).is_none());
        drop(busy);
        assert!(scheduler.acquire_permit(1).is_some());
    }

    #[test]
    fn cancellation_while_the_queue_is_locked_takes_no_slot() {
        let dir = temp_cache();
        let cache = dir.path().to_path_buf();
        let _queue = StoreLock::try_acquire(&queue::lock_path(&scheduler_root(&cache)))
            .unwrap()
            .unwrap();
        let token = crate::invocation::process::Cancellation::default();
        let waiter = {
            let token = token.clone();
            std::thread::spawn(move || {
                let _scope = crate::invocation::process::CancellationScope::enter(Some(token));
                test_scheduler(&cache, 1).acquire_permit(1).is_some()
            })
        };
        std::thread::sleep(Duration::from_millis(30));
        token.cancel();
        assert!(!waiter.join().unwrap());
    }

    #[test]
    fn an_elastic_lease_leaves_the_slots_queued_tests_need() {
        let dir = temp_cache();
        let cache = dir.path();
        let scheduler = budget_scheduler(cache, 8);
        let now = SystemTime::now();
        let _ahead = hold_ticket(cache, 0, queue::Kind::Test, 2, now);
        let _behind = hold_ticket(cache, u64::MAX / 2, queue::Kind::Test, 1, now);
        let lease = scheduler.acquire_test_lease(TestWant::Elastic(1)).unwrap();
        // Slots 2 and 3 for the ticket ahead, 4 for the lease, 5 for the one
        // behind; 6 and 7 are spare.
        let slots: Vec<u32> = lease._slots.iter().map(|(index, _)| *index).collect();
        assert_eq!(slots, [4, 6, 7]);
    }

    #[test]
    fn a_compile_runs_beside_a_test_that_saves_test_slots() {
        let dir = temp_cache();
        let cache = dir.path();
        let scheduler = budget_scheduler(cache, 4);
        let _lease = scheduler.acquire_test_lease(TestWant::Fixed(2)).unwrap();
        let waiting = hold_ticket(cache, 0, queue::Kind::Test, 3, SystemTime::now());
        for _ in 0..queue::pass_budget(4) {
            queue::record_pass(&scheduler.root, waiting.entry()).unwrap();
        }
        let permit = scheduler
            .acquire_permit(1)
            .expect("the reserve stays a compile's");
        assert_eq!(permit._slots[0].0, 0);
        assert!(
            scheduler.acquire_test_lease(TestWant::Fixed(1)).is_none(),
            "slot 3 is saved for the waiting test"
        );
    }

    #[test]
    fn a_heavy_compile_counts_slots_saved_for_a_test_as_held_by_tests() {
        let dir = temp_cache();
        let cache = dir.path();
        // Pool 4: slot 0 is the compile reserve, slots 1..4 are test slots.
        let scheduler = test_scheduler(cache, 4);
        // A running test the compile below may be blocking, through a nested
        // build or a shared flight.
        let running = scheduler.acquire_test_lease(TestWant::Fixed(1)).unwrap();
        assert_eq!(running.marker_path(), tests_dir(&scheduler.root).join("1"));
        // A test that waits for three slots and has been passed out of budget
        // saves slots 2 and 3.
        let waiting = hold_ticket(cache, 0, queue::Kind::Test, 3, SystemTime::now());
        for _ in 0..queue::pass_budget(4) {
            queue::record_pass(&scheduler.root, waiting.entry()).unwrap();
        }
        let started = std::time::Instant::now();
        let permit = scheduler
            .acquire_permit(3)
            .expect("a heavy compile must fit in what tests leave: the reserve");
        let slots: Vec<u32> = permit._slots.iter().map(|(index, _)| *index).collect();
        assert_eq!(slots, [0]);
        // Well before the waiting ticket goes stale and stops saving slots.
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_pool_of_one_admits_queued_requests_in_turn() {
        let dir = temp_cache();
        let cache = dir.path();
        let holder = Requester::running(cache, 1, 1, Priority::Foreground);
        let waiters: Vec<_> = (1..=3)
            .map(|queued| Requester::queued(cache, 1, 1, Priority::Foreground, queued))
            .collect();
        holder.finish();
        for waiter in waiters {
            waiter.admitted(Duration::from_secs(5));
            waiter.finish();
        }
        assert!(queued(cache).is_empty());
    }
}

#[cfg(test)]
#[path = "scheduler/evidence_tests.rs"]
mod evidence_tests;
