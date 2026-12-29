//! Conservative policy for isolated incremental rustc passthroughs.
//!
//! An unchanged checkout checks the artifact cache. After a build of a Cargo
//! unit (a hit or a miss) and a later miss in the same target where only its
//! sources or externs changed (including watched source files), however
//! far apart, the miss may seed a private incremental directory. Successful
//! seeds enable a small, time-bounded run of early passthroughs before Kache
//! probes the cache again. A run ends early when the unit's sources move back
//! to the last state that went through the cache, as after a revert or a
//! branch switch. An explicit crate force-list can request the same managed
//! directory without the learning step. A changed primary source can also
//! prepare a compatible donor before key discovery. Every decision is
//! target-local and protected by a cross-process lock held for the complete
//! compiler invocation.
//!
//! A compile error keeps the private state. rustc compiles in a copy of its
//! newest finalized session and finalizes the copy after codegen succeeds.
//! Cross-worktree imports keep independent files because codegen can rewrite
//! data inherited from a finalized session. A crash, a signal, an unknown exit
//! or an error about rustc's incremental files resets the unit (see
//! [`compile_outcome`]). A crash over imported state also retires the seed it
//! came from, as does an archive or link failure before that state has ever
//! built (see [`seed_origin`]).

use crate::args::RustcArgs;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

mod cleanup;
mod seed_origin;
mod seed_store;
mod source_paths;
mod worktree_seed;
pub(crate) use cleanup::{preview_stale, prune_stale};
pub(crate) use seed_store::{clear_seed_store, seed_store_bytes, seed_store_profile};
pub(crate) use source_paths::SourcePaths;
pub(crate) use worktree_seed::{
    compiler_supports_automatic_seed, may_show_private_cwd, private_cwd,
};

/// Sibling of Cargo's `<profile>/incremental` that holds every managed unit.
const AUTO_ROOT: &str = "incremental.kache-auto";
// Older state may share writable files across checkouts. Never reuse or import it.
const POLICY_VERSION: &str = "v2";
const STATE_SCHEMA: u32 = 1;
/// How long an active unit may sit idle and still skip the cache: a person
/// between two edits, not a return to the checkout after a break.
const ACTIVE_IDLE_SECS: u64 = 15 * 60;
const MAX_ACTIVE_LEASES: u8 = 8;
const MAX_STATE_BYTES: u64 = 64 * 1024;
const MAX_DEP_INFO_BYTES: u64 = 1 << 20;
/// Sources an active lease may hash before it skips the cached-source check.
const MAX_SOURCE_BYTES: u64 = 64 << 20;

/// One standard Cargo unit that is safe to manage automatically.
#[derive(Clone, Debug)]
pub(crate) struct AdaptiveUnit {
    source_file: Option<PathBuf>,
    /// Cargo's dep-info for this unit, rewritten by every compile or restore.
    dep_info: Option<PathBuf>,
    /// Resolves the relative source paths rustc writes into dep-info.
    invocation_cwd: Option<PathBuf>,
    original_incremental: PathBuf,
    policy_guard: Vec<u8>,
    unit_key: String,
    unit_dir: PathBuf,
    state_path: PathBuf,
    lock_path: PathBuf,
    rustc_dir: PathBuf,
}

/// Why the policy granted a compiler lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LeaseKind {
    /// A proven-active unit skipped cache-key work.
    Active,
    /// A seed lease, including a cold attempt awaiting key qualification.
    Seed,
    /// The wrapper chose an intentional or force-listed passthrough.
    Immediate,
}

/// Exclusive ownership of one unit's private incremental state.
///
/// The lock is deliberately retained until [`Lease::finish`]. Dropping a
/// lease without finishing leaves an `in_flight` marker. Kache cannot tell
/// how an abandoned compile ended, so the next process discards the possibly
/// partial rustc state and falls back to the normal cache path.
#[must_use = "the lease must be finished after the compiler exits"]
pub(crate) struct Lease {
    unit: AdaptiveUnit,
    kind: LeaseKind,
    completion: Completion,
    worktree_seed_key: Option<String>,
    /// See [`Lease::map_paths`].
    machine_remaps: Vec<String>,
    leaves_checkout: bool,
    /// The donor profile whose state this lease imported.
    worktree_seed_donor: Option<PathBuf>,
    worktree_bootstrap: bool,
    /// Where a successful portable compile keeps its session for checkouts
    /// with no donor of their own.
    seed_store: Option<seed_store::SeedStore>,
    /// A deferred seed compiling into scratch while its marker flushes.
    deferred_graph: Option<DeferredGraph>,
    _lock: UnitLock,
}

/// Scratch for a deferred seed's graph. No lease reuses it, so rustc may
/// write there before the in-flight record is durable.
const DEFERRED_GRAPH: &str = "rustc.deferred";

struct DeferredGraph {
    marker_flush: std::thread::JoinHandle<bool>,
    /// Where the graph moves once the marker is durable.
    rustc_dir: PathBuf,
}

struct UnitLock(File);

impl Drop for UnitLock {
    fn drop(&mut self) {
        // Closing our descriptor is insufficient if a concurrent fork still
        // holds a duplicate. Release ownership before that child reaches exec.
        let _ = self.0.unlock();
    }
}

#[derive(Debug)]
enum Completion {
    /// A cold compile whose emitted-dep-info key has not qualified as a seed.
    DeferredSeed {
        previous: DiskState,
    },
    /// `previous` is the state the seed found, restored if it fails.
    Seed {
        observation: Observation,
        previous: DiskState,
    },
    Active {
        state: DiskState,
    },
    Immediate {
        restore: Option<DiskState>,
    },
}

/// How a compile under a lease ended, for its private rustc state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CompileOutcome {
    /// rustc exited 0.
    Success,
    /// rustc exited 1 without blaming its incremental files: compile or lint
    /// errors, its own Ctrl-C exit, or a Windows forced termination. rustc
    /// finalizes a session only after codegen succeeds, and nothing later in
    /// the process changes it. The newest finalized session is then the
    /// previous one or, after a linker error or a late exit, a new and
    /// complete one.
    CompileError,
    /// rustc exited 1 because its archive, LTO or link step failed. The code
    /// is at fault, as after a [`Self::CompileError`], unless the objects came
    /// from a seed that has not built here yet.
    LinkError,
    /// rustc broke: an internal compiler error (101), a fatal signal or
    /// Windows exception, or an error about the incremental files. The state
    /// it read may be the cause.
    Crash,
    /// Nothing judged the state: the compiler was killed from outside, could
    /// not run, or Kache gave the attempt up.
    Abnormal,
}

/// `signal`: the Unix signal that ended the compiler; `exit_code` then reads 1.
pub(crate) fn compile_outcome(exit_code: i32, signal: Option<i32>, stderr: &str) -> CompileOutcome {
    let outcome = match (signal, exit_code) {
        (Some(signal), _) if crash_signal(signal) => CompileOutcome::Crash,
        (None, 0) => CompileOutcome::Success,
        (None, 1) if reports_incremental_failure(stderr) => CompileOutcome::Crash,
        (None, 1) if stderr.lines().any(reports_link_failure) => CompileOutcome::LinkError,
        (None, 1) => CompileOutcome::CompileError,
        (None, 101) => CompileOutcome::Crash,
        (None, code) if windows_exception(code) => CompileOutcome::Crash,
        _ => CompileOutcome::Abnormal,
    };
    match outcome {
        CompileOutcome::Crash if reports_full_disk(stderr) => CompileOutcome::Abnormal,
        CompileOutcome::LinkError if reports_full_disk(stderr) => CompileOutcome::CompileError,
        outcome => outcome,
    }
}

/// A full disk breaks a compile over any state. Windows translates the
/// message, never the code.
fn reports_full_disk(stderr: &str) -> bool {
    stderr.contains("No space left on device") || stderr.contains("(os error 112)")
}

/// Signals a process raises by failing. SIGINT, SIGTERM and SIGKILL (also the
/// kernel's out-of-memory choice) come from outside.
fn crash_signal(signal: i32) -> bool {
    #[cfg(unix)]
    return matches!(
        signal,
        libc::SIGABRT | libc::SIGBUS | libc::SIGFPE | libc::SIGILL | libc::SIGSEGV | libc::SIGTRAP
    );
    #[cfg(not(unix))]
    {
        let _ = signal;
        false
    }
}

/// An NTSTATUS error such as an access violation, except the Ctrl-C exit.
/// Unix exit codes are never this large.
fn windows_exception(code: i32) -> bool {
    const STATUS_CONTROL_C_EXIT: u32 = 0xC000_013A;
    let status = code as u32;
    status >> 28 == 0xC && status != STATUS_CONTROL_C_EXIT
}

/// Whether rustc reported that its incremental files failed.
fn reports_incremental_failure(stderr: &str) -> bool {
    stderr.lines().any(blames_incremental_state)
}

/// Cargo asks for JSON, so a diagnostic is judged by its own level and
/// message: quoted source and `--explain` text do not count, and warnings (no
/// hard links here, a session rustc could not delete) do not stop the
/// compile. Any other line counts unless it is a warning.
fn blames_incremental_state(line: &str) -> bool {
    // Most lines name neither marker; only the rest are parsed.
    if !names_incremental_state(line) {
        return false;
    }
    match serde_json::from_str::<serde_json::Value>(line) {
        Ok(json) => {
            let field = |name: &str| json.get(name).and_then(serde_json::Value::as_str);
            field("level") != Some("warning")
                && field("message").is_some_and(names_incremental_state)
        }
        Err(_) => !crate::term::strip_sgr(line).starts_with("warning"),
    }
}

/// How rustc starts an error from its archive, LTO and link steps.
const LINK_FAILURES: [&str; 6] = [
    "linking with `",
    "failed to build archive at `",
    "failed to get bitcode from object file for LTO",
    "failed to load bitcode of module",
    "failed to parse bitcode for LTO module",
    "failed to prepare thin LTO",
];

/// These errors have neither a code nor a place in the source, unlike the
/// errors rustc finds in the code, a `compile_error!` that quotes one
/// included. rustc links only code without such errors.
fn reports_link_failure(line: &str) -> bool {
    let link_failure = |text: &str| LINK_FAILURES.iter().any(|start| text.starts_with(start));
    if !LINK_FAILURES.iter().any(|start| line.contains(start)) {
        return false;
    }
    match serde_json::from_str::<serde_json::Value>(line) {
        Ok(json) => {
            json["level"] == "error"
                && json["code"].is_null()
                && json["spans"].as_array().is_none_or(Vec::is_empty)
                && json["message"].as_str().is_some_and(link_failure)
        }
        Err(_) => crate::term::strip_sgr(line)
            .strip_prefix("error: ")
            .is_some_and(link_failure),
    }
}

/// rustc's session, lock and file errors say "incremental compilation" or
/// name a path under the policy root.
fn names_incremental_state(text: &str) -> bool {
    text.contains("incremental compilation") || text.contains(AUTO_ROOT)
}

/// Stable and mutation-varying portions of one computed Kache key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct KeyFingerprint {
    cache_key: String,
    stable: String,
    sources_externs: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    cache_key: String,
    stable: String,
    sources_externs: String,
    at_secs: u64,
    /// A cheap edit signal for a private compile, never an artifact key.
    #[serde(default)]
    primary_source: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Learning,
    Seed,
    Active,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DiskState {
    schema: u32,
    unit_key: String,
    phase: Phase,
    observation: Option<Observation>,
    active_leases: u8,
    last_used_secs: u64,
    in_flight: bool,
    /// [`AdaptiveUnit::source_set_digest`] of the last build that went
    /// through the cache, so an active unit returning to it looks it up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cached_sources: Option<String>,
    /// Crate root at the last cached build, before any private edits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cached_primary: Option<String>,
    /// The same digest at the unit's last private compile. Sources that did
    /// not move since then (a dependency-only rebuild) keep the fast path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_sources: Option<String>,
}

enum LoadedState {
    Missing,
    Valid(Box<DiskState>),
    /// The file is present and readable but its contents are wrong: not a
    /// regular file, oversized, unparsable, or failing validation. Callers
    /// reset the unit — the state is evidence of corruption and relearning is
    /// the only safe response.
    Corrupt,
    /// The environment refused the read: descriptor exhaustion, permissions,
    /// I/O errors. Says nothing about the state's contents, so callers must
    /// decline the current compile WITHOUT resetting — under transient
    /// pressure (a parallel build hitting EMFILE, #756) destroying learned
    /// state would turn a momentary refusal into a permanent relearn.
    Unavailable,
}

impl AdaptiveUnit {
    /// Recognize the deliberately narrow layout supported by managed
    /// incremental modes.
    ///
    /// Cargo passes `-C incremental` only to path packages (workspace members
    /// and path dependencies) in profiles with incremental on, whether or not
    /// the command selects them. That argument, not `CARGO_PRIMARY_PACKAGE`,
    /// marks a unit someone may be editing.
    /// Eligible invocations must have a stable Cargo unit id and exactly:
    /// `<profile>/deps` (or the unit's own `out` in Cargo's per-unit layout)
    /// plus `<profile>/incremental`, both absolute. Units Cargo gives no extra
    /// filename are identified by `-C metadata` instead (see
    /// [`unhashed_unit_id`]); build scripts stay out.
    pub(crate) fn eligible(args: &RustcArgs, policy_guard: &[u8]) -> Option<Self> {
        if !args.is_primary {
            return None;
        }
        let unit_id = args.unit_id().or_else(|| unhashed_unit_id(args))?;
        if !(8..=64).contains(&unit_id.len())
            || !unit_id.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return None;
        }

        let out_dir = args.out_dir.as_ref()?;
        let original_incremental = args.incremental.as_ref()?;
        if !safe_absolute_path(out_dir) {
            return None;
        }
        let profile = crate::cargo_layout::deps_profile(out_dir)?;
        if original_incremental != &profile.join("incremental") {
            return None;
        }
        if !real_directory(profile) || !real_directory(out_dir) {
            return None;
        }
        if path_exists(original_incremental) && !real_directory(original_incremental) {
            return None;
        }

        let unit_key = unit_key(args, original_incremental, policy_guard);
        let unit_dir = profile.join(AUTO_ROOT).join(POLICY_VERSION).join(&unit_key);
        Some(Self {
            source_file: args
                .source_file
                .as_ref()
                .and_then(|path| args.invocation_env().resolve(path)),
            dep_info: args.dep_info_path(),
            invocation_cwd: args.invocation_env().cwd().map(Path::to_path_buf),
            original_incremental: original_incremental.clone(),
            policy_guard: policy_guard.to_vec(),
            state_path: unit_dir.join("state.json"),
            lock_path: unit_dir.join("unit.lock"),
            rustc_dir: unit_dir.join("rustc"),
            unit_key,
            unit_dir,
        })
    }

    /// Try the cheap pre-key path for a previously activated unit.
    pub(crate) fn try_active(&self) -> Option<Lease> {
        self.try_active_at(now_secs())
    }

    /// Try an intentional passthrough without teaching or activating policy.
    pub(crate) fn try_immediate(&self) -> Option<Lease> {
        self.try_immediate_at(now_secs())
    }

    /// A changed primary source can select a private compile before dep-info
    /// discovery. The caller must import a compatible donor or cancel this
    /// lease with CompileError before running any compiler.
    pub(crate) fn try_source_changed_seed(&self) -> Option<Lease> {
        if definitely_missing(&self.state_path) {
            return None;
        }
        let current = self.primary_source_fingerprint()?;
        let lock = self.lock()?;
        let previous = match self.load_state() {
            LoadedState::Valid(state) if !state.in_flight && state.phase == Phase::Learning => {
                *state
            }
            _ => return None,
        };
        let mut observation = previous.observation.clone()?;
        if observation.primary_source.as_deref()? == current {
            return None;
        }
        observation.primary_source = Some(current);
        let now = now_secs();
        observation.at_secs = now;
        if !ensure_real_directory(&self.rustc_dir)
            || !worktree_seed::empty_directory(&self.rustc_dir)
        {
            return None;
        }
        let busy = DiskState {
            schema: STATE_SCHEMA,
            unit_key: self.unit_key.clone(),
            phase: Phase::Seed,
            observation: Some(observation.clone()),
            active_leases: 0,
            last_used_secs: now,
            in_flight: true,
            cached_sources: previous.cached_sources.clone(),
            cached_primary: None,
            last_sources: None,
        };
        if !self.store_state(&busy, true) {
            return None;
        }
        Some(Lease {
            unit: self.clone(),
            kind: LeaseKind::Seed,
            completion: Completion::Seed {
                observation,
                previous,
            },
            worktree_seed_key: None,
            machine_remaps: Vec::new(),
            leaves_checkout: false,
            worktree_seed_donor: None,
            worktree_bootstrap: false,
            seed_store: None,
            deferred_graph: None,
            _lock: lock,
        })
    }

    fn primary_source_fingerprint(&self) -> Option<String> {
        let mut input = File::open(self.source_file.as_ref()?).ok()?;
        if !input.metadata().ok()?.is_file() {
            return None;
        }
        let mut hash = blake3::Hasher::new();
        let read = std::io::copy(
            &mut std::io::Read::take(&mut input, MAX_SOURCE_BYTES + 1),
            &mut hash,
        )
        .ok()?;
        if read > MAX_SOURCE_BYTES {
            return None;
        }
        Some(hash.finalize().to_hex().to_string())
    }

    /// Content digest of the sources the unit's dep-info names. It only
    /// decides whether an active unit looks up the cache; it never keys one.
    fn source_set_digest(&self) -> Option<String> {
        self.source_digests().map(|(sources, _)| sources)
    }

    fn source_digests(&self) -> Option<(String, Option<String>)> {
        let dep_info = File::open(self.dep_info.as_ref()?).ok()?;
        if dep_info.metadata().ok()?.len() > MAX_DEP_INFO_BYTES {
            return None;
        }
        let dep_info = std::io::read_to_string(dep_info).ok()?;
        let sources = crate::cache_key::parse_dep_info(&dep_info);
        // Contents only, sorted: a restore may spell the same paths differently.
        let mut contents = Vec::with_capacity(sources.len());
        let mut primary = None;
        let mut budget = MAX_SOURCE_BYTES;
        for source in sources {
            let path = if source.is_absolute() {
                source
            } else {
                self.invocation_cwd.as_ref()?.join(source)
            };
            // The last compile's dep-info can name a module a branch switch
            // deleted; the files that remain still identify the return.
            let mut input = match File::open(&path) {
                Ok(input) => input,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return None,
            };
            if !input.metadata().ok()?.is_file() {
                return None;
            }
            let mut content = blake3::Hasher::new();
            let read = std::io::copy(
                &mut std::io::Read::take(&mut input, budget + 1),
                &mut content,
            )
            .ok()?;
            budget = budget.checked_sub(read)?;
            let digest = content.finalize();
            if self.source_file.as_ref() == Some(&path) {
                primary = Some(digest.to_hex().to_string());
            }
            contents.push(*digest.as_bytes());
        }
        if contents.is_empty() {
            return None;
        }
        contents.sort_unstable();
        let mut hash = blake3::Hasher::new();
        for content in &contents {
            hash.update(content);
        }
        Some((hash.finalize().to_hex().to_string(), primary))
    }

    fn observation(&self, fingerprint: &KeyFingerprint, now: u64) -> Observation {
        let mut observation = fingerprint.at(now);
        observation.primary_source = self.primary_source_fingerprint();
        observation
    }

    /// On a normal cache miss, try to seed or renew incremental state.
    pub(crate) fn try_seed(
        &self,
        cache_key: &str,
        fields: &BTreeMap<String, String>,
    ) -> Option<Lease> {
        self.try_seed_at(cache_key, fields, now_secs())
    }

    #[cfg(test)]
    pub(crate) fn try_deferred_seed(&self) -> Option<Lease> {
        self.reserve_deferred_seed()?()
    }

    /// Hold the learning observation across discovery. Only a compile needs
    /// to publish the in-flight marker and prepare a private graph.
    pub(crate) fn reserve_deferred_seed(&self) -> Option<impl FnOnce() -> Option<Lease> + '_> {
        if definitely_missing(&self.state_path) {
            return None;
        }
        let lock = self.lock()?;
        let previous = match self.load_state() {
            LoadedState::Valid(state) if !state.in_flight => *state,
            LoadedState::Missing | LoadedState::Unavailable => return None,
            LoadedState::Valid(_) | LoadedState::Corrupt => {
                reset_locked(self);
                return None;
            }
        };
        if previous.phase != Phase::Learning {
            return None;
        }
        Some(move || self.start_deferred_seed(lock, previous))
    }

    fn start_deferred_seed(&self, lock: UnitLock, previous: DiskState) -> Option<Lease> {
        let mut busy = previous.clone();
        busy.in_flight = true;
        // The old graph must remain whole if publishing the marker fails.
        // Without one, rustc writes to scratch while the marker flushes.
        let mut unit = self.clone();
        let deferred_graph = if definitely_missing(&self.rustc_dir) {
            unit.rustc_dir = self.unit_dir.join(DEFERRED_GRAPH);
            Some(DeferredGraph {
                marker_flush: self.publish_in_flight_record_unflushed()?,
                rustc_dir: self.rustc_dir.clone(),
            })
        } else if self.store_state(&busy, true) {
            None
        } else {
            return None;
        };
        let unit = unit;
        if !remove_path_safely(&unit.rustc_dir) {
            // Leave the marker beside any partial removal so a later caller
            // resets it rather than borrowing an incomplete graph.
            return None;
        }
        if !seed_origin::SeedOrigin::forget(&unit) || !ensure_real_directory(&unit.rustc_dir) {
            return None;
        }
        Some(Lease {
            unit,
            kind: LeaseKind::Seed,
            completion: Completion::DeferredSeed { previous },
            worktree_seed_key: None,
            machine_remaps: Vec::new(),
            leaves_checkout: false,
            worktree_seed_donor: None,
            worktree_bootstrap: false,
            seed_store: None,
            deferred_graph,
            _lock: lock,
        })
    }

    /// Record a build that did not use incremental state: a miss compiled
    /// through the normal path, or a cache hit.
    pub(crate) fn observe_build(&self, cache_key: &str, fields: &BTreeMap<String, String>) -> bool {
        self.observe_build_at(cache_key, fields, now_secs())
    }

    /// Whether policy state exists that a seed on this invocation could use.
    /// Only a state file that is definitely missing reads as none, so an
    /// unreadable one keeps the unit keying first.
    pub(crate) fn has_policy_state(&self) -> bool {
        !definitely_missing(&self.state_path)
    }

    /// A cache hit disproves the need for automatic passthrough. Remove both
    /// policy state and its private rustc state while holding the unit lock.
    pub(crate) fn reset(&self) -> bool {
        if definitely_missing(&self.state_path) && definitely_missing(&self.rustc_dir) {
            return true;
        }
        let lock = match self.lock() {
            Some(lock) => lock,
            None => return false,
        };
        let reset = reset_locked(self);
        drop(lock);
        reset
    }

    fn try_active_at(&self, now: u64) -> Option<Lease> {
        // Do not create policy directories on an ordinary first compile.
        // A racing observer can safely teach this process on the next build.
        if definitely_missing(&self.state_path) {
            return None;
        }
        let lock = self.lock()?;
        let state = match self.load_state() {
            LoadedState::Valid(state) if !state.in_flight => *state,
            LoadedState::Missing | LoadedState::Unavailable => return None,
            LoadedState::Valid(_) | LoadedState::Corrupt => {
                reset_locked(self);
                return None;
            }
        };
        if !active_lease_allowed(&state, now, nonempty_real_directory(&self.rustc_dir)) {
            return None;
        }
        // A revert or branch switch back to cached sources restores this unit
        // and lets its dependents hit; the key path keeps this state on a miss.
        let mut busy = state;
        if self.returned_to_cached_sources(&mut busy) {
            return None;
        }

        busy.active_leases += 1;
        busy.in_flight = true;
        if !self.store_state(&busy, true) {
            reset_locked(self);
            return None;
        }
        Some(Lease {
            unit: self.clone(),
            kind: LeaseKind::Active,
            completion: Completion::Active {
                state: busy.clone(),
            },
            worktree_seed_key: None,
            machine_remaps: Vec::new(),
            leaves_checkout: false,
            worktree_seed_donor: None,
            worktree_bootstrap: false,
            seed_store: None,
            deferred_graph: None,
            _lock: lock,
        })
    }

    fn returned_to_cached_sources(&self, state: &mut DiskState) -> bool {
        let Some(cached) = &state.cached_sources else {
            return false;
        };
        let primary = if let Some((current, primary)) = self.source_digests() {
            if current == *cached && state.last_sources.as_ref() != Some(cached) {
                return true;
            }
            state.last_sources = Some(current);
            primary
        } else if state.cached_primary.is_some()
            && self
                .dep_info
                .as_ref()
                .is_some_and(|path| matches!(path.try_exists(), Ok(false)))
        {
            // Cargo can remove the previous dep-info before invoking rustc.
            self.primary_source_fingerprint()
        } else {
            return false;
        };
        // The previous compile's dep-info can omit a module the crate root
        // just reintroduced. Only a full key lookup can validate that module.
        if let Some(observation) = &mut state.observation
            && let Some(primary) = primary
        {
            let previous = observation.primary_source.replace(primary);
            return observation.primary_source == state.cached_primary
                && previous != state.cached_primary;
        }
        false
    }

    fn try_immediate_at(&self, _now: u64) -> Option<Lease> {
        let lock = self.lock()?;
        let restore = match self.load_state() {
            LoadedState::Missing => None,
            LoadedState::Valid(state) if !state.in_flight => Some(*state),
            // Decline rather than start fresh over a file that may be intact.
            LoadedState::Unavailable => return None,
            LoadedState::Valid(_) | LoadedState::Corrupt => {
                reset_locked(self);
                return None;
            }
        };
        if !ensure_real_directory(&self.rustc_dir) {
            return None;
        }

        let mut busy = restore.clone().unwrap_or_else(|| DiskState {
            schema: STATE_SCHEMA,
            unit_key: self.unit_key.clone(),
            phase: Phase::Learning,
            observation: None,
            active_leases: 0,
            last_used_secs: 0,
            in_flight: false,
            cached_sources: None,
            cached_primary: None,
            last_sources: None,
        });
        busy.in_flight = true;
        if !self.store_state(&busy, true) {
            reset_locked(self);
            return None;
        }
        Some(Lease {
            unit: self.clone(),
            kind: LeaseKind::Immediate,
            completion: Completion::Immediate { restore },
            worktree_seed_key: None,
            machine_remaps: Vec::new(),
            leaves_checkout: false,
            worktree_seed_donor: None,
            worktree_bootstrap: false,
            seed_store: None,
            deferred_graph: None,
            _lock: lock,
        })
    }

    fn try_seed_at(
        &self,
        cache_key: &str,
        fields: &BTreeMap<String, String>,
        now: u64,
    ) -> Option<Lease> {
        let fingerprint = key_fingerprint(cache_key, fields)?;
        let lock = self.lock()?;
        let previous = match self.load_state() {
            LoadedState::Valid(state) if !state.in_flight => *state,
            LoadedState::Missing | LoadedState::Unavailable => return None,
            LoadedState::Valid(_) | LoadedState::Corrupt => {
                reset_locked(self);
                return None;
            }
        };
        if !matches!(previous.phase, Phase::Learning | Phase::Active) {
            reset_locked(self);
            return None;
        }
        let prior_observation = previous.observation.as_ref()?;
        if !qualifying_pair(prior_observation, &fingerprint) {
            return None;
        }
        if !ensure_real_directory(&self.rustc_dir) {
            return None;
        }

        let observation = self.observation(&fingerprint, now);
        let busy = DiskState {
            schema: STATE_SCHEMA,
            unit_key: self.unit_key.clone(),
            phase: Phase::Seed,
            observation: Some(observation.clone()),
            active_leases: 0,
            last_used_secs: now,
            in_flight: true,
            cached_sources: previous.cached_sources.clone(),
            cached_primary: None,
            last_sources: None,
        };
        if !self.store_state(&busy, true) {
            reset_locked(self);
            return None;
        }
        Some(Lease {
            unit: self.clone(),
            kind: LeaseKind::Seed,
            completion: Completion::Seed {
                observation,
                previous,
            },
            worktree_seed_key: None,
            machine_remaps: Vec::new(),
            leaves_checkout: false,
            worktree_seed_donor: None,
            worktree_bootstrap: false,
            seed_store: None,
            deferred_graph: None,
            _lock: lock,
        })
    }

    fn observe_build_at(
        &self,
        cache_key: &str,
        fields: &BTreeMap<String, String>,
        now: u64,
    ) -> bool {
        let Some(fingerprint) = key_fingerprint(cache_key, fields) else {
            return false;
        };
        let Some(lock) = self.lock() else {
            return false;
        };

        // A normal compile did not consume this private state. Clear it so a
        // future seed never starts from state associated with rejected stable
        // fields, a failed process, or corrupt metadata.
        if !reset_locked(self) {
            return false;
        }
        let observation = self.observation(&fingerprint, now);
        let learning = DiskState {
            schema: STATE_SCHEMA,
            unit_key: self.unit_key.clone(),
            phase: Phase::Learning,
            cached_primary: observation.primary_source.clone(),
            observation: Some(observation),
            active_leases: 0,
            last_used_secs: now,
            in_flight: false,
            cached_sources: self.source_set_digest(),
            last_sources: None,
        };
        let stored = self.store_state(&learning, false);
        drop(lock);
        stored
    }

    fn lock(&self) -> Option<UnitLock> {
        if !self.ensure_layout() {
            return None;
        }
        if unsafe_file(&self.lock_path) {
            return None;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&self.lock_path)
            .ok()?;
        let meta = fs::symlink_metadata(&self.lock_path).ok()?;
        if !meta.is_file() {
            return None;
        }
        match file.try_lock() {
            Ok(()) => Some(UnitLock(file)),
            Err(std::fs::TryLockError::WouldBlock | std::fs::TryLockError::Error(_)) => None,
        }
    }

    fn ensure_layout(&self) -> bool {
        let Some(profile) = self
            .unit_dir
            .parent()
            .and_then(Path::parent)
            .and_then(Path::parent)
        else {
            return false;
        };
        if !real_directory(profile)
            || (path_exists(&self.original_incremental)
                && !real_directory(&self.original_incremental))
        {
            return false;
        }
        let auto_root = profile.join(AUTO_ROOT);
        let version_root = auto_root.join(POLICY_VERSION);
        ensure_real_directory(&auto_root)
            && ensure_real_directory(&version_root)
            && ensure_real_directory(&self.unit_dir)
    }

    fn load_state(&self) -> LoadedState {
        let meta = match fs::symlink_metadata(&self.state_path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return LoadedState::Missing;
            }
            // A metadata error other than NotFound (EMFILE, EACCES, EIO) is
            // the environment failing, not the file being wrong.
            Err(_) => return LoadedState::Unavailable,
        };
        if !meta.is_file() || meta.len() > MAX_STATE_BYTES {
            return LoadedState::Corrupt;
        }
        // Read and parse failures are distinct: a failed read is the
        // environment (folding it into Corrupt is what let a transient EMFILE
        // under a parallel test suite destroy learned state, #756); bytes that
        // do not parse are the file itself being wrong.
        let Ok(bytes) = fs::read(&self.state_path) else {
            return LoadedState::Unavailable;
        };
        let state: DiskState = match serde_json::from_slice(&bytes) {
            Ok(state) => state,
            Err(_) => return LoadedState::Corrupt,
        };
        if !valid_state(&state, &self.unit_key) {
            return LoadedState::Corrupt;
        }
        LoadedState::Valid(Box::new(state))
    }

    /// In-flight and reset markers are durable before any compiler or cleanup
    /// runs. Losing a completion recovers that marker and discards the graph.
    /// Observations follow a reset that already removed the private state.
    fn store_state(&self, state: &DiskState, durable: bool) -> bool {
        if !valid_state(state, &self.unit_key) || unsafe_file(&self.state_path) {
            return false;
        }
        #[cfg(unix)]
        if durable && state.in_flight && self.publish_in_flight_record() {
            return true;
        }
        let Ok(bytes) = serde_json::to_vec(state) else {
            return false;
        };
        let stored =
            crate::atomic::atomic_replace_deferrable(&self.state_path, &bytes, durable).is_ok();
        #[cfg(unix)]
        if !state.in_flight {
            let _ = self.prepare_in_flight_record();
        }
        stored
    }

    /// Prepare immutable marker bytes while recording an ordinary build.
    /// Publishing another link then needs only a directory flush. A live
    /// lease retains its observation and counters in Completion; recovery
    /// discards any in-flight graph before consulting those fields.
    #[cfg(unix)]
    fn prepare_in_flight_record(&self) -> Option<PathBuf> {
        use std::os::unix::fs::PermissionsExt;

        let path = self.unit_dir.join("in-flight.json");
        let bytes = serde_json::to_vec(&self.in_flight_marker()).ok()?;
        if fs::symlink_metadata(&path)
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
        {
            let _ = crate::atomic::atomic_write_and_replace_with(
                &path,
                true,
                |stage| {
                    fs::write(stage, &bytes)?;
                    fs::set_permissions(stage, fs::Permissions::from_mode(0o400))?;
                    Ok(())
                },
                |_| Ok(()),
            );
        }
        let metadata = fs::symlink_metadata(&path).ok()?;
        if !metadata.is_file()
            || !metadata.permissions().readonly()
            || metadata.len() != bytes.len() as u64
        {
            return None;
        }
        if fs::read(&path).ok()? != bytes {
            return None;
        }
        Some(path)
    }

    #[cfg(unix)]
    fn publish_in_flight_record(&self) -> bool {
        // The new state.json entry must be durable before the caller starts
        // rustc or removes a graph.
        self.link_in_flight_record() && crate::atomic::fsync_dir(&self.unit_dir).is_ok()
    }

    /// Publish the in-flight record and flush it on another thread. Other
    /// platforms store it durably first.
    fn publish_in_flight_record_unflushed(&self) -> Option<std::thread::JoinHandle<bool>> {
        #[cfg(not(unix))]
        return self
            .store_state(&self.in_flight_marker(), true)
            .then(|| std::thread::spawn(|| true));
        #[cfg(unix)]
        {
            if unsafe_file(&self.state_path) || !self.link_in_flight_record() {
                return None;
            }
            let unit_dir = self.unit_dir.clone();
            Some(std::thread::spawn(move || {
                crate::atomic::fsync_dir(&unit_dir).is_ok()
            }))
        }
    }

    /// Marker data was flushed when created, so only its directory entry
    /// still needs a flush.
    #[cfg(unix)]
    fn link_in_flight_record(&self) -> bool {
        let Some(source) = self.prepare_in_flight_record() else {
            return false;
        };
        let Ok(stage) = tempfile::Builder::new()
            .prefix("in-flight-")
            .tempdir_in(&self.unit_dir)
        else {
            return false;
        };
        let linked = stage.path().join("state.json");
        if fs::hard_link(source, &linked).is_err() {
            return false;
        }
        fs::rename(linked, &self.state_path).is_ok()
    }

    /// The state every lease resets, written before private rustc state is
    /// removed (see [`reset_locked`]).
    fn in_flight_marker(&self) -> DiskState {
        DiskState {
            schema: STATE_SCHEMA,
            unit_key: self.unit_key.clone(),
            phase: Phase::Learning,
            observation: None,
            active_leases: 0,
            last_used_secs: 0,
            in_flight: true,
            cached_sources: None,
            cached_primary: None,
            last_sources: None,
        }
    }
}

impl Lease {
    pub(crate) fn kind(&self) -> LeaseKind {
        self.kind
    }

    /// Qualify a cold compile using its exact emitted-dep-info key, after the
    /// wrapper has proven a local cache miss. Other leases cannot qualify.
    pub(crate) fn qualify_deferred_seed(
        &mut self,
        cache_key: &str,
        fields: &BTreeMap<String, String>,
    ) -> bool {
        self.qualify_deferred_seed_at(cache_key, fields, now_secs())
    }

    fn qualify_deferred_seed_at(
        &mut self,
        cache_key: &str,
        fields: &BTreeMap<String, String>,
        now: u64,
    ) -> bool {
        let Completion::DeferredSeed { previous } = &self.completion else {
            return false;
        };
        let Some(fingerprint) = key_fingerprint(cache_key, fields) else {
            return false;
        };
        let Some(prior_observation) = previous.observation.as_ref() else {
            return false;
        };
        if !qualifying_pair(prior_observation, &fingerprint) {
            return false;
        }

        let observation = self.unit.observation(&fingerprint, now);
        let busy = DiskState {
            schema: STATE_SCHEMA,
            unit_key: self.unit.unit_key.clone(),
            phase: Phase::Seed,
            observation: Some(observation.clone()),
            active_leases: 0,
            last_used_secs: now,
            in_flight: true,
            cached_sources: previous.cached_sources.clone(),
            cached_primary: None,
            last_sources: None,
        };
        // The in-flight record already on disk covers this graph, and the
        // write replaces it with another in-flight state, so it needs no flush.
        if !self.unit.store_state(&busy, false) {
            return false;
        }
        self.completion = Completion::Seed {
            observation,
            previous: previous.clone(),
        };
        true
    }

    /// Rewrite every accepted rustc incremental spelling to this lease's
    /// private directory. If a caller accidentally supplies different args,
    /// fail closed by stripping incremental flags instead of borrowing state
    /// belonging to another unit.
    pub(crate) fn compiler_args(&self, args: &RustcArgs) -> Vec<String> {
        // A later compile may use different path handling. Only a successful
        // experimental compile may publish another donor marker.
        if !remove_path_safely(&self.unit.unit_dir.join(worktree_seed::MARKER)) {
            return strip_incremental(&args.all_args);
        }
        if args.incremental.as_ref() == Some(&self.unit.original_incremental)
            && unit_key(
                args,
                &self.unit.original_incremental,
                &self.unit.policy_guard,
            ) == self.unit.unit_key
            && let Some(rewritten) = rewrite_incremental(&args.all_args, &self.unit.rustc_dir)
        {
            return rewritten;
        }
        strip_incremental(&args.all_args)
    }

    /// Finish a compiler lease and atomically publish the next policy state.
    /// Returns whether the unit kept its private rustc state.
    pub(crate) fn finish(self, outcome: CompileOutcome) -> bool {
        self.finish_at(outcome, now_secs())
    }

    fn finish_at(mut self, outcome: CompileOutcome, now: u64) -> bool {
        let origin = seed_origin::SeedOrigin::load(&self.unit);
        let outcome = match (outcome, &origin) {
            // Keeping these objects would fail every later build too.
            (CompileOutcome::LinkError, Some(origin)) if !origin.built() => CompileOutcome::Crash,
            _ => outcome,
        };
        // A marker that may not have reached disk cannot cover this graph.
        let mut promote_to = None;
        if let Some(deferred) = self.deferred_graph.take() {
            if !deferred.marker_flush.join().unwrap_or(false) {
                let _ = reset_locked(&self.unit);
                return false;
            }
            promote_to = Some(deferred.rustc_dir);
        }
        let keep = match outcome {
            // A success that wrote no incremental files proves nothing reusable.
            CompileOutcome::Success => nonempty_real_directory(&self.unit.rustc_dir),
            // The newest finalized session is complete whenever rustc exits 1
            // (see `CompileOutcome::CompileError`). An empty directory is kept
            // too: an active lease still requires files.
            CompileOutcome::CompileError | CompileOutcome::LinkError => true,
            CompileOutcome::Crash | CompileOutcome::Abnormal => false,
        };
        // Before the reset below forgets which seed this state came from.
        if outcome == CompileOutcome::Crash
            && let Some(origin) = &origin
        {
            origin.retire(self.seed_store.as_ref().map(|store| store.profile()));
        }
        let next = match (self.completion, outcome) {
            (Completion::DeferredSeed { previous }, _) => {
                // Unqualified success stored no artifact. Clear learning while
                // still holding the lock so the next build can store normally.
                // A cancelled hit or failed compile retains the observation.
                if reset_locked(&self.unit)
                    && outcome != CompileOutcome::Success
                    && !self.unit.store_state(&previous, true)
                {
                    reset_locked(&self.unit);
                }
                return false;
            }
            _ if !keep => {
                let _ = reset_locked(&self.unit);
                return false;
            }
            (
                Completion::Seed {
                    observation,
                    previous,
                },
                CompileOutcome::Success,
            ) => Some(DiskState {
                schema: STATE_SCHEMA,
                unit_key: self.unit.unit_key.clone(),
                phase: Phase::Active,
                observation: Some(observation),
                active_leases: 0,
                last_used_secs: now,
                in_flight: false,
                last_sources: previous
                    .cached_sources
                    .as_ref()
                    .and_then(|_| self.unit.source_set_digest()),
                cached_sources: previous.cached_sources,
                cached_primary: previous.cached_primary,
            }),
            // A failed seed leaves the unit as it found it; the next miss seeds again.
            (Completion::Seed { previous, .. }, _) => Some(previous),
            (Completion::Active { mut state }, _) => {
                state.in_flight = false;
                state.last_used_secs = now;
                Some(state)
            }
            (Completion::Immediate { restore }, _) => restore,
        };

        // The marker is durable now, so the graph may leave scratch.
        if let (Some(_), Some(rustc_dir)) = (&next, promote_to) {
            if fs::rename(&self.unit.rustc_dir, &rustc_dir).is_err() {
                let _ = reset_locked(&self.unit);
                return false;
            }
            self.unit.rustc_dir = rustc_dir;
        }
        let kept = match next {
            // The durable busy marker already protects this graph. A lost
            // completion must reset it, so no second flush is needed here.
            Some(state) if self.unit.store_state(&state, false) => true,
            None => remove_path_safely(&self.unit.state_path),
            Some(_) => {
                reset_locked(&self.unit);
                false
            }
        };
        if kept && outcome == CompileOutcome::Success {
            if let Some(origin) = origin {
                origin.mark_built(&self.unit);
            }
            worktree_seed::publish(&self.unit, self.worktree_seed_key.as_deref());
            seed_store::publish(
                &self.unit,
                self.worktree_seed_key.as_deref(),
                self.seed_store.as_ref(),
            );
        }
        kept
    }
}

impl KeyFingerprint {
    fn at(&self, at_secs: u64) -> Observation {
        Observation {
            cache_key: self.cache_key.clone(),
            stable: self.stable.clone(),
            sources_externs: self.sources_externs.clone(),
            at_secs,
            primary_source: None,
        }
    }
}

/// Split Kache's grouped key digests into stable and mutation-varying parts.
/// Missing/empty grouped data is not evidence and therefore cannot teach the
/// automatic policy.
pub(crate) fn key_fingerprint(
    cache_key: &str,
    fields: &BTreeMap<String, String>,
) -> Option<KeyFingerprint> {
    if !valid_hex_digest(cache_key) || fields.is_empty() {
        return None;
    }
    let mut stable = blake3::Hasher::new();
    stable.update(b"kache-auto-stable-v1\0");
    let mut dynamic = blake3::Hasher::new();
    dynamic.update(b"kache-auto-sources-externs-v1\0");
    let mut stable_count = 0usize;
    let mut dynamic_count = 0usize;
    for (name, value) in fields {
        // A watched source edit also moves this digest. A declared input
        // change alone does not show that rustc saw an edit.
        if name == "build_script_inputs" {
            continue;
        }
        let target = if matches!(name.as_str(), "sources" | "externs") {
            dynamic_count += 1;
            &mut dynamic
        } else {
            stable_count += 1;
            &mut stable
        };
        fold(target, name.as_bytes());
        fold(target, value.as_bytes());
    }
    if stable_count == 0 || dynamic_count == 0 {
        return None;
    }
    Some(KeyFingerprint {
        cache_key: cache_key.to_owned(),
        stable: stable.finalize().to_hex().to_string(),
        sources_externs: dynamic.finalize().to_hex().to_string(),
    })
}

/// Require a source or dependency edit, even when a watched input changed too.
fn qualifying_pair(previous: &Observation, current: &KeyFingerprint) -> bool {
    previous.cache_key != current.cache_key
        && previous.stable == current.stable
        && previous.sources_externs != current.sources_externs
}

fn recent(then: u64, now: u64, window: u64) -> bool {
    now.checked_sub(then).is_some_and(|age| age <= window)
}

fn active_lease_allowed(state: &DiskState, now: u64, rustc_state_ready: bool) -> bool {
    state.phase == Phase::Active
        && state.observation.is_some()
        && state.active_leases < MAX_ACTIVE_LEASES
        && recent(state.last_used_secs, now, ACTIVE_IDLE_SECS)
        && rustc_state_ready
}

fn valid_state(state: &DiskState, unit_key: &str) -> bool {
    if state.schema != STATE_SCHEMA || state.unit_key != unit_key {
        return false;
    }
    if let Some(observation) = &state.observation
        && (!valid_hex_digest(&observation.cache_key)
            || !valid_hex_digest(&observation.stable)
            || !valid_hex_digest(&observation.sources_externs)
            || observation
                .primary_source
                .as_deref()
                .is_some_and(|hash| !valid_hex_digest(hash)))
    {
        return false;
    }
    if [
        &state.cached_sources,
        &state.last_sources,
        &state.cached_primary,
    ]
    .into_iter()
    .flatten()
    .any(|hash| !valid_hex_digest(hash))
    {
        return false;
    }
    match state.phase {
        Phase::Learning => state.observation.is_some() || state.in_flight,
        Phase::Seed => state.observation.is_some() && state.in_flight,
        Phase::Active => state.observation.is_some() && state.active_leases <= MAX_ACTIVE_LEASES,
    }
}

/// The `-C metadata` hash of a unit Cargo gives no `-C extra-filename`: a
/// `cdylib`, `dylib` or `staticlib`, and from Cargo 1.100 a `[[bin]]` or
/// binary example. Build scripts are bins without an extra filename too.
/// Cargo sets `CARGO_BIN_NAME` only for binaries, but an exported value is
/// inherited by every unit, so it must also name this crate.
fn unhashed_unit_id(args: &RustcArgs) -> Option<String> {
    let library = args.has_crate_type(|kind| matches!(kind, "cdylib" | "dylib" | "staticlib"));
    let binary = args.has_crate_type(|kind| kind == "bin")
        && !args.has_crate_type(|kind| kind != "bin")
        && args
            .invocation_env()
            .var_os("CARGO_BIN_NAME")
            .and_then(|name| name.to_str().map(|name| name.replace('-', "_")))
            .is_some_and(|name| args.crate_name.as_deref() == Some(name.as_str()));
    if !library && !binary {
        return None;
    }
    args.get_codegen_opt("metadata").map(str::to_string)
}

fn unit_key(args: &RustcArgs, original_incremental: &Path, policy_guard: &[u8]) -> String {
    let mut hasher = blake3::Hasher::new();
    fold(&mut hasher, b"kache-incremental-policy");
    fold(&mut hasher, POLICY_VERSION.as_bytes());
    fold(&mut hasher, policy_guard);
    fold(
        &mut hasher,
        original_incremental.as_os_str().as_encoded_bytes(),
    );
    fold(&mut hasher, args.rustc.as_os_str().as_encoded_bytes());
    fold_compiler_stamp(&mut hasher, &args.rustc);
    match &args.inner_rustc {
        Some(inner) => {
            fold(&mut hasher, b"inner");
            fold(&mut hasher, inner.as_os_str().as_encoded_bytes());
            fold_compiler_stamp(&mut hasher, inner);
        }
        None => fold(&mut hasher, b"no-inner"),
    }
    for argument in strip_incremental_refs(args.args_without_diagnostic_presentation()) {
        fold(&mut hasher, argument.as_bytes());
    }
    fold(
        &mut hasher,
        if args.skip_path_remap() {
            b"skip-path-remap"
        } else {
            b"use-path-remap"
        },
    );
    hasher.finalize().to_hex().to_string()
}

fn fold_compiler_stamp(hasher: &mut blake3::Hasher, compiler: &Path) {
    let Ok(metadata) = fs::metadata(compiler) else {
        fold(hasher, b"compiler-metadata-unavailable");
        return;
    };
    fold(hasher, &metadata.len().to_le_bytes());
    let modified = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    fold(hasher, &modified.to_le_bytes());
}

fn fold(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}

fn rewrite_incremental(args: &[String], destination: &Path) -> Option<Vec<String>> {
    let destination = destination.to_str()?;
    let mut rewritten = Vec::with_capacity(args.len());
    let mut found = false;
    let mut arguments = args.iter().peekable();
    while let Some(argument) = arguments.next() {
        if argument.starts_with("-Cincremental=") {
            rewritten.push(format!("-Cincremental={destination}"));
            found = true;
            continue;
        }
        if argument.starts_with("--codegen=incremental=") {
            rewritten.push(format!("--codegen=incremental={destination}"));
            found = true;
            continue;
        }
        if matches!(argument.as_str(), "-C" | "--codegen")
            && arguments
                .peek()
                .is_some_and(|next| next.starts_with("incremental="))
        {
            rewritten.push(argument.clone());
            let _incremental_value = arguments.next();
            rewritten.push(format!("incremental={destination}"));
            found = true;
            continue;
        }
        rewritten.push(argument.clone());
    }
    found.then_some(rewritten)
}

fn strip_incremental(args: &[String]) -> Vec<String> {
    strip_incremental_refs(args).into_iter().cloned().collect()
}

fn strip_incremental_refs<'a>(args: impl IntoIterator<Item = &'a String>) -> Vec<&'a String> {
    let mut arguments = args.into_iter().peekable();
    let mut stripped = Vec::with_capacity(arguments.size_hint().1.unwrap_or_default());
    while let Some(argument) = arguments.next() {
        if argument.starts_with("-Cincremental=") || argument.starts_with("--codegen=incremental=")
        {
            continue;
        }
        if matches!(argument.as_str(), "-C" | "--codegen")
            && arguments
                .peek()
                .is_some_and(|next| next.starts_with("incremental="))
        {
            let _incremental_value = arguments.next();
            continue;
        }
        stripped.push(argument);
    }
    stripped
}

fn reset_locked(unit: &AdaptiveUnit) -> bool {
    if !remove_path_safely(&unit.unit_dir.join(worktree_seed::MARKER)) {
        return false;
    }
    // Removing private rustc state can fail or stop part-way, for example on
    // Ctrl-C. Mark the unit in flight first, durably, so what survives is a
    // state every lease resets, never an old active one beside a partial
    // directory. The marker stays when the removal fails. Without the marker
    // nothing is removed: a whole directory beside its own state is safe to
    // lease. A state path that is not a regular file needs no marker, because
    // every lease already treats it as corrupt.
    if !definitely_missing(&unit.rustc_dir)
        && !unsafe_file(&unit.state_path)
        && !unit.store_state(&unit.in_flight_marker(), true)
    {
        return false;
    }
    if !remove_path_safely(&unit.rustc_dir)
        || !remove_path_safely(&unit.unit_dir.join(DEFERRED_GRAPH))
        || !seed_origin::SeedOrigin::forget(unit)
    {
        return false;
    }
    remove_path_safely(&unit.state_path)
}

fn remove_path_safely(path: &Path) -> bool {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            let file_type = meta.file_type();
            match (
                file_type.is_symlink() || file_type.is_file(),
                file_type.is_dir(),
            ) {
                (true, _) => fs::remove_file(path).is_ok(),
                (false, true) => fs::remove_dir_all(path).is_ok(),
                (false, false) => false,
            }
        }
        Err(error) => matches!(error.kind(), std::io::ErrorKind::NotFound),
    }
}

/// Create `path` unless it exists. A directory another process created first
/// counts, so concurrent first builds do not lose the unit's lock. A symlink
/// never counts. Whatever the creation returned, only the path decides.
fn ensure_real_directory(path: &Path) -> bool {
    let _ = fs::create_dir(path);
    real_directory(path)
}

fn real_directory(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir())
}

fn nonempty_real_directory(path: &Path) -> bool {
    real_directory(path) && fs::read_dir(path).is_ok_and(|mut entries| entries.next().is_some())
}

fn unsafe_file(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| !meta.is_file())
}

fn path_exists(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn definitely_missing(path: &Path) -> bool {
    fs::symlink_metadata(path).is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
}

fn safe_absolute_path(path: &Path) -> bool {
    path.is_absolute()
        && path.components().all(|component| {
            matches!(
                component,
                Component::Prefix(_) | Component::RootDir | Component::Normal(_)
            )
        })
}

fn valid_hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn cache_key(label: &str) -> String {
        blake3::hash(label.as_bytes()).to_hex().to_string()
    }

    fn fields(stable: &str, sources: &str, externs: &str) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("args".to_string(), stable.to_string()),
            ("compiler".to_string(), "compiler".to_string()),
            ("externs".to_string(), externs.to_string()),
            ("sources".to_string(), sources.to_string()),
        ])
    }

    fn fixture() -> (TempDir, RustcArgs, AdaptiveUnit) {
        let temp = tempfile::tempdir().unwrap();
        let profile = temp.path().join("target/debug");
        let deps = profile.join("deps");
        let incremental = profile.join("incremental");
        fs::create_dir_all(&deps).unwrap();
        fs::create_dir(&incremental).unwrap();

        let args = RustcArgs::parse(&[
            "/toolchain/bin/rustc".into(),
            "--crate-name".into(),
            "sample".into(),
            "src/lib.rs".into(),
            "--out-dir".into(),
            deps.to_string_lossy().into_owned(),
            "-C".into(),
            format!("incremental={}", incremental.display()),
            "-Cextra-filename=-1234abcd".into(),
        ])
        .unwrap();
        let unit = AdaptiveUnit::eligible(&args, b"").unwrap();
        (temp, args, unit)
    }

    fn teach(unit: &AdaptiveUnit, at: u64) {
        assert!(unit.observe_build_at(
            &cache_key("first"),
            &fields("stable", "source-a", "extern-a"),
            at,
        ));
    }

    fn read_state(unit: &AdaptiveUnit) -> DiskState {
        serde_json::from_slice(&fs::read(&unit.state_path).unwrap()).unwrap()
    }

    fn write_state(unit: &AdaptiveUnit, state: &DiskState) {
        crate::atomic::atomic_replace_deferrable(
            &unit.state_path,
            &serde_json::to_vec(state).unwrap(),
            false,
        )
        .unwrap();
    }

    fn activate(unit: &AdaptiveUnit, at: u64) {
        teach(unit, at);
        let lease = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                at + 1,
            )
            .unwrap();
        fs::write(lease.unit.rustc_dir.join("dep-graph.bin"), b"seed").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, at + 2));
    }

    #[test]
    fn primary_source_uses_the_invocation_directory() {
        let (temp, args, _) = fixture();
        let argv: Vec<_> = std::iter::once(args.rustc.to_string_lossy().into_owned())
            .chain(args.all_args.clone())
            .collect();
        for cwd in [Some(temp.path().to_owned()), None] {
            let env = crate::invocation::InvocationEnv::from_parts(
                [("CARGO_PRIMARY_PACKAGE", "1")],
                cwd.clone(),
                None,
                temp.path().to_owned(),
            );
            let parsed = RustcArgs::parse_for(&argv, &env).unwrap();
            let unit = AdaptiveUnit::eligible(&parsed, b"").unwrap();
            assert_eq!(unit.source_file, cwd.map(|path| path.join("src/lib.rs")));
        }
    }

    #[cfg(unix)]
    #[test]
    fn leases_reuse_prepared_in_flight_bytes_and_keep_completions_private() {
        use std::os::unix::fs::MetadataExt;

        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let record = unit.unit_dir.join("in-flight.json");
        let metadata = fs::metadata(&record).unwrap();
        assert!(metadata.permissions().readonly());
        let inode = metadata.ino();
        let bytes = fs::read(&record).unwrap();
        let lease = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                101,
            )
            .unwrap();
        assert_eq!(fs::metadata(&unit.state_path).unwrap().ino(), inode);
        assert!(read_state(&unit).in_flight);
        fs::write(unit.rustc_dir.join("dep-graph.bin"), b"seed").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 102));
        assert_ne!(fs::metadata(&unit.state_path).unwrap().ino(), inode);
        for at in [103, 105] {
            let lease = unit.try_active_at(at).unwrap();
            assert_eq!(fs::metadata(&unit.state_path).unwrap().ino(), inode);
            assert!(lease.finish_at(CompileOutcome::Success, at + 1));
        }
        assert_eq!(fs::read(record).unwrap(), bytes);
        let completed = read_state(&unit);
        assert!(!completed.in_flight);
        assert_eq!(completed.phase, Phase::Active);
        assert_eq!(completed.active_leases, 2);
    }

    #[cfg(unix)]
    #[test]
    fn malformed_in_flight_records_keep_the_original_durable_write_path() {
        use std::os::unix::fs::PermissionsExt;

        for defect in ["directory", "symlink", "writable", "size", "content"] {
            let (temp, _args, unit) = fixture();
            teach(&unit, 100);
            let record = unit.unit_dir.join("in-flight.json");
            let valid = fs::read(&record).unwrap();
            fs::remove_file(&record).unwrap();
            let foreign = temp.path().join("foreign.json");
            fs::write(&foreign, &valid).unwrap();
            match defect {
                "directory" => fs::create_dir(&record).unwrap(),
                "symlink" => std::os::unix::fs::symlink(&foreign, &record).unwrap(),
                _ => {
                    let mut bytes = valid.clone();
                    if defect == "size" {
                        bytes.push(b' ');
                    }
                    if defect == "content" {
                        bytes[0] = b'x';
                    }
                    fs::write(&record, bytes).unwrap();
                    fs::set_permissions(
                        &record,
                        fs::Permissions::from_mode(if defect == "writable" {
                            0o600
                        } else {
                            0o400
                        }),
                    )
                    .unwrap();
                }
            }
            let lease = unit
                .try_seed_at(
                    &cache_key("second"),
                    &fields("stable", "source-b", "extern-a"),
                    101,
                )
                .unwrap();
            let state = read_state(&unit);
            assert!(state.in_flight, "{defect}");
            assert_eq!(state.phase, Phase::Seed, "{defect}");
            assert!(state.observation.is_some(), "{defect}");
            assert_eq!(fs::read(foreign).unwrap(), valid);
            assert!(lease.finish_at(CompileOutcome::CompileError, 102));
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_directory_flush_falls_back_to_flushing_the_full_record() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let record = unit.unit_dir.join("in-flight.json");
        let inode = fs::metadata(record).unwrap().ino();
        // Write/search permit linking and renaming; read is needed to open
        // the directory for its flush. Restore access before any assertion.
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o300)).unwrap();
        let lease = unit.try_seed_at(
            &cache_key("second"),
            &fields("stable", "source-b", "extern-a"),
            101,
        );
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o700)).unwrap();
        let lease = lease.unwrap();
        assert_ne!(fs::metadata(&unit.state_path).unwrap().ino(), inode);
        let state = read_state(&unit);
        assert_eq!(state.phase, Phase::Seed);
        assert!(state.in_flight);
        assert!(lease.finish_at(CompileOutcome::CompileError, 102));
    }

    #[test]
    fn discovery_without_compilation_never_publishes_a_seed() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let original = fs::read(&unit.state_path).unwrap();
        let reservation = unit.reserve_deferred_seed().unwrap();
        assert!(unit.lock().is_none());
        assert_eq!(fs::read(&unit.state_path).unwrap(), original);
        assert!(!unit.unit_dir.join(DEFERRED_GRAPH).exists());
        assert!(!unit.rustc_dir.exists());
        drop(reservation);
        assert_eq!(fs::read(&unit.state_path).unwrap(), original);
        assert!(unit.lock().is_some());
    }

    #[test]
    fn deferred_seed_starts_cold_and_rewrites_only_its_own_unit() {
        let (_temp, args, unit) = fixture();
        teach(&unit, 100);
        fs::create_dir(&unit.rustc_dir).unwrap();
        fs::create_dir(unit.rustc_dir.join("old-session")).unwrap();
        fs::write(unit.rustc_dir.join("old-session/dep-graph.bin"), b"old").unwrap();
        fs::write(unit.original_incremental.join("cargo-graph.bin"), b"cargo").unwrap();

        let lease = unit.try_deferred_seed().unwrap();
        assert_eq!(lease.kind(), LeaseKind::Seed);
        assert!(matches!(lease.completion, Completion::DeferredSeed { .. }));
        assert!(real_directory(&unit.rustc_dir));
        assert_eq!(fs::read_dir(&unit.rustc_dir).unwrap().count(), 0);
        let busy = read_state(&unit);
        assert!(busy.in_flight);
        let Completion::DeferredSeed { previous } = &lease.completion else {
            panic!("expected deferred seed");
        };
        assert_eq!(
            previous.observation.as_ref().unwrap().cache_key,
            cache_key("first")
        );
        let rewritten = lease.compiler_args(&args);
        assert!(rewritten.contains(&format!("incremental={}", unit.rustc_dir.display())));
        assert_eq!(
            fs::read(unit.original_incremental.join("cargo-graph.bin")).unwrap(),
            b"cargo"
        );

        let mut other = args.clone();
        other.extra_filename = Some("-abcdef12".into());
        other
            .all_args
            .retain(|arg| !arg.starts_with("-Cextra-filename="));
        other.all_args.push("-Cextra-filename=-abcdef12".into());
        assert!(
            !lease
                .compiler_args(&other)
                .iter()
                .any(|arg| arg.contains("incremental="))
        );
        assert!(!lease.finish_at(CompileOutcome::Success, 101));
    }

    /// A deferred seed starts over, so an earlier import is not to blame.
    #[test]
    fn deferred_seed_forgets_where_the_discarded_graph_came_from() {
        use seed_origin::{SeedHome, SeedOrigin};
        let (temp, _args, unit) = fixture();
        teach(&unit, 10);
        fs::create_dir(&unit.rustc_dir).unwrap();
        fs::write(temp.path().join(worktree_seed::MARKER), b"key").unwrap();
        let origin = SeedOrigin::of(SeedHome::Store, temp.path(), "key").unwrap();
        assert!(origin.store(&unit));
        let lease = unit.try_deferred_seed().unwrap();
        assert_eq!(SeedOrigin::load(&unit), None);
        assert!(!lease.finish(CompileOutcome::Abnormal));
    }

    #[test]
    fn deferred_seed_declines_missing_and_active_state() {
        let (_temp, _args, unit) = fixture();
        assert!(unit.try_deferred_seed().is_none());
        assert!(
            !path_exists(&unit.unit_dir),
            "a missing observation creates no layout"
        );

        activate(&unit, 100);
        let active = fs::read(&unit.state_path).unwrap();
        assert!(unit.try_deferred_seed().is_none());
        assert_eq!(fs::read(&unit.state_path).unwrap(), active);
        assert_eq!(
            fs::read(unit.rustc_dir.join("dep-graph.bin")).unwrap(),
            b"seed"
        );
    }

    #[test]
    fn deferred_seed_resets_corrupt_and_in_flight_state() {
        for mode in ["corrupt", "learning", "seed", "active"] {
            let (_temp, _args, unit) = fixture();
            teach(&unit, 100);
            fs::create_dir(&unit.rustc_dir).unwrap();
            fs::write(unit.rustc_dir.join("partial"), b"partial").unwrap();
            if mode == "corrupt" {
                fs::write(&unit.state_path, b"invalid json").unwrap();
            } else {
                let mut state = read_state(&unit);
                state.phase = match mode {
                    "learning" => Phase::Learning,
                    "seed" => Phase::Seed,
                    "active" => Phase::Active,
                    _ => unreachable!(),
                };
                state.in_flight = true;
                write_state(&unit, &state);
            }
            assert!(unit.try_deferred_seed().is_none(), "{mode}");
            assert!(!path_exists(&unit.rustc_dir), "{mode}");
            assert!(!path_exists(&unit.state_path), "{mode}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn deferred_seed_preserves_unavailable_state() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let before = fs::read(&unit.state_path).unwrap();
        fs::create_dir(&unit.rustc_dir).unwrap();
        fs::write(unit.rustc_dir.join("old"), b"whole").unwrap();
        let permissions = fs::metadata(&unit.state_path).unwrap().permissions();
        fs::set_permissions(&unit.state_path, fs::Permissions::from_mode(0o000)).unwrap();
        let unavailable = matches!(unit.load_state(), LoadedState::Unavailable);
        let refused = unit.try_deferred_seed().is_none();
        fs::set_permissions(&unit.state_path, permissions).unwrap();

        assert!(unavailable);
        assert!(refused);
        assert_eq!(fs::read(&unit.state_path).unwrap(), before);
        assert_eq!(fs::read(unit.rustc_dir.join("old")).unwrap(), b"whole");
    }

    #[cfg(unix)]
    #[test]
    fn deferred_seed_marker_failure_preserves_the_old_directory() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let before = fs::read(&unit.state_path).unwrap();
        fs::create_dir(&unit.rustc_dir).unwrap();
        fs::write(unit.rustc_dir.join("old"), b"whole").unwrap();
        let start = unit.reserve_deferred_seed().unwrap();
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o500)).unwrap();
        let refused = start().is_none();
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o700)).unwrap();

        assert!(refused);
        assert!(unit.lock().is_some());
        assert_eq!(fs::read(&unit.state_path).unwrap(), before);
        assert_eq!(fs::read(unit.rustc_dir.join("old")).unwrap(), b"whole");
    }

    #[cfg(unix)]
    #[test]
    fn deferred_seed_failed_cleanup_keeps_the_in_flight_marker() {
        use std::os::unix::net::UnixListener;
        let (temp, _args, mut unit) = fixture();
        unit.rustc_dir = temp.path().join("blocked-deferred-rustc");
        teach(&unit, 100);
        let _socket = UnixListener::bind(&unit.rustc_dir).unwrap();

        assert!(unit.try_deferred_seed().is_none());
        let marker = read_state(&unit);
        assert_eq!(marker.phase, Phase::Learning);
        assert!(marker.in_flight);
        assert!(path_exists(&unit.rustc_dir));
        assert!(unit.try_deferred_seed().is_none());
    }

    #[test]
    fn deferred_seed_requires_a_qualifying_exact_key() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let mut lease = unit.try_deferred_seed().unwrap();
        let marker = fs::read(&unit.state_path).unwrap();
        for (key, grouped) in [
            ("invalid".into(), fields("stable", "source-b", "extern-a")),
            (cache_key("second"), BTreeMap::new()),
            (
                cache_key("second"),
                BTreeMap::from([("sources".into(), "source-b".into())]),
            ),
            (
                cache_key("second"),
                BTreeMap::from([("args".into(), "stable".into())]),
            ),
            (cache_key("first"), fields("stable", "source-b", "extern-a")),
            (
                cache_key("second"),
                fields("changed", "source-b", "extern-a"),
            ),
            (
                cache_key("second"),
                fields("stable", "source-a", "extern-a"),
            ),
        ] {
            assert!(!lease.qualify_deferred_seed_at(&key, &grouped, 101));
            assert!(matches!(lease.completion, Completion::DeferredSeed { .. }));
            assert_eq!(fs::read(&unit.state_path).unwrap(), marker);
        }
        assert!(lease.qualify_deferred_seed_at(
            &cache_key("second"),
            &fields("stable", "source-b", "extern-a"),
            102,
        ));
        let seed = read_state(&unit);
        assert!(seed.in_flight);
        let Completion::Seed { observation, .. } = &lease.completion else {
            panic!("expected qualified seed");
        };
        assert_eq!(observation.cache_key, cache_key("second"));
        assert_eq!(observation.at_secs, 102);
        assert!(matches!(lease.completion, Completion::Seed { .. }));
        assert!(!lease.qualify_deferred_seed_at(
            &cache_key("third"),
            &fields("stable", "source-c", "extern-a"),
            103,
        ));
        assert!(!lease.finish_at(CompileOutcome::Abnormal, 104));
    }

    fn qualify(lease: &mut Lease) {
        fs::write(lease.unit.rustc_dir.join("dep-graph.bin"), b"new").unwrap();
        assert!(lease.qualify_deferred_seed_at(
            &cache_key("second"),
            &fields("stable", "source-b", "extern-a"),
            101,
        ));
    }

    #[test]
    fn a_deferred_seed_without_a_graph_compiles_into_scratch() {
        let (_temp, args, unit) = fixture();
        teach(&unit, 100);
        let scratch = unit.unit_dir.join(DEFERRED_GRAPH);
        fs::create_dir(&scratch).unwrap();
        fs::write(scratch.join("stale"), b"crashed").unwrap();

        let mut lease = unit.try_deferred_seed().unwrap();
        assert!(read_state(&unit).in_flight);
        assert_eq!(lease.unit.rustc_dir, scratch);
        assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
        assert!(!path_exists(&unit.rustc_dir));
        let rewritten = lease.compiler_args(&args);
        assert!(rewritten.contains(&format!("incremental={}", scratch.display())));

        qualify(&mut lease);
        assert!(lease.finish_at(CompileOutcome::Success, 102));
        assert!(!path_exists(&scratch));
        assert_eq!(
            fs::read(unit.rustc_dir.join("dep-graph.bin")).unwrap(),
            b"new"
        );
        let state = read_state(&unit);
        assert_eq!(state.phase, Phase::Active);
        assert!(!state.in_flight);
    }

    #[test]
    fn a_deferred_seed_over_a_graph_flushes_before_rustc_starts() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        fs::create_dir(&unit.rustc_dir).unwrap();
        let lease = unit.try_deferred_seed().unwrap();
        assert!(read_state(&unit).in_flight);
        assert!(lease.deferred_graph.is_none());
        assert_eq!(lease.unit.rustc_dir, unit.rustc_dir);
        assert!(!lease.finish_at(CompileOutcome::Success, 101));
    }

    #[test]
    fn a_marker_that_failed_to_flush_discards_the_scratch_graph() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let mut lease = unit.try_deferred_seed().unwrap();
        qualify(&mut lease);
        let deferred = lease.deferred_graph.as_mut().unwrap();
        let flushed = std::mem::replace(&mut deferred.marker_flush, std::thread::spawn(|| false));
        assert!(flushed.join().unwrap());

        assert!(!lease.finish_at(CompileOutcome::Success, 102));
        assert!(!path_exists(&unit.unit_dir.join(DEFERRED_GRAPH)));
        assert!(!path_exists(&unit.rustc_dir));
        assert!(!path_exists(&unit.state_path));
    }

    #[test]
    fn a_scratch_graph_that_cannot_move_is_discarded() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let mut lease = unit.try_deferred_seed().unwrap();
        qualify(&mut lease);
        fs::create_dir(&unit.rustc_dir).unwrap();
        fs::write(unit.rustc_dir.join("blocker"), b"x").unwrap();

        assert!(!lease.finish_at(CompileOutcome::Success, 102));
        assert!(!path_exists(&unit.unit_dir.join(DEFERRED_GRAPH)));
        assert!(!path_exists(&unit.state_path));
    }

    #[test]
    fn an_unqualified_deferred_seed_leaves_no_scratch() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let lease = unit.try_deferred_seed().unwrap();
        fs::write(lease.unit.rustc_dir.join("dep-graph.bin"), b"new").unwrap();

        assert!(!lease.finish_at(CompileOutcome::CompileError, 101));
        assert!(!path_exists(&unit.unit_dir.join(DEFERRED_GRAPH)));
        assert!(!path_exists(&unit.rustc_dir));
        assert_eq!(read_state(&unit).phase, Phase::Learning);
    }

    #[cfg(unix)]
    #[test]
    fn deferred_seed_qualification_write_failure_stays_unqualified() {
        use std::os::unix::fs::PermissionsExt;
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let mut lease = unit.try_deferred_seed().unwrap();
        let marker = fs::read(&unit.state_path).unwrap();
        fs::write(lease.unit.rustc_dir.join("dep-graph.bin"), b"new").unwrap();
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o500)).unwrap();
        let qualified = lease.qualify_deferred_seed_at(
            &cache_key("second"),
            &fields("stable", "source-b", "extern-a"),
            101,
        );
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o700)).unwrap();

        assert!(!qualified);
        assert!(matches!(lease.completion, Completion::DeferredSeed { .. }));
        assert_eq!(fs::read(&unit.state_path).unwrap(), marker);
        assert!(!lease.finish_at(CompileOutcome::Success, 102));
        assert!(!path_exists(&unit.rustc_dir));
        assert!(!path_exists(&unit.state_path));
    }

    #[cfg(unix)]
    #[test]
    fn unqualified_deferred_cleanup_failure_never_restores_learning_over_partial_state() {
        use std::os::unix::ffi::OsStrExt;
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let lease = unit.try_deferred_seed().unwrap();
        let scratch = lease.unit.rustc_dir.clone();
        fs::remove_dir(&scratch).unwrap();
        // Neither a file nor a directory, so cleanup cannot remove it.
        let fifo = std::ffi::CString::new(scratch.as_os_str().as_bytes()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);

        assert!(!lease.finish_at(CompileOutcome::Success, 101));
        assert!(read_state(&unit).in_flight);
        assert!(path_exists(&scratch));
        assert!(unit.try_deferred_seed().is_none());
        assert!(unit.try_active_at(102).is_none());
    }

    #[test]
    fn ordinary_leases_cannot_be_qualified_as_deferred_seeds() {
        for kind in [LeaseKind::Seed, LeaseKind::Active, LeaseKind::Immediate] {
            let (_temp, _args, unit) = fixture();
            teach(&unit, 100);
            let mut lease = match kind {
                LeaseKind::Seed => unit
                    .try_seed_at(
                        &cache_key("second"),
                        &fields("stable", "source-b", "extern-a"),
                        101,
                    )
                    .unwrap(),
                LeaseKind::Active => {
                    activate(&unit, 100);
                    unit.try_active_at(103).unwrap()
                }
                LeaseKind::Immediate => unit.try_immediate_at(101).unwrap(),
            };
            let before = fs::read(&unit.state_path).unwrap();
            assert!(!lease.qualify_deferred_seed(
                &cache_key("third"),
                &fields("stable", "source-c", "extern-a"),
            ));
            assert_eq!(lease.kind(), kind);
            assert_eq!(fs::read(&unit.state_path).unwrap(), before);
            assert!(!lease.finish_at(CompileOutcome::Abnormal, 104));
        }
    }

    #[test]
    fn unqualified_deferred_seed_clears_success_and_restores_learning_on_failure() {
        for outcome in [
            CompileOutcome::Success,
            CompileOutcome::CompileError,
            CompileOutcome::Abnormal,
        ] {
            for wrote_graph in [false, true] {
                let (_temp, _args, unit) = fixture();
                teach(&unit, 100);
                let before = fs::read(&unit.state_path).unwrap();
                let lease = unit.try_deferred_seed().unwrap();
                if wrote_graph {
                    fs::write(lease.unit.rustc_dir.join("dep-graph.bin"), b"new").unwrap();
                }
                assert!(
                    !lease.finish_at(outcome, 101),
                    "{outcome:?}, graph {wrote_graph}"
                );
                assert!(!path_exists(&unit.rustc_dir));
                assert!(unit.try_active_at(102).is_none());
                if outcome == CompileOutcome::Success {
                    assert!(!path_exists(&unit.state_path));
                    assert!(unit.try_deferred_seed().is_none());
                    assert!(!unit.has_policy_state());
                } else {
                    assert_eq!(fs::read(&unit.state_path).unwrap(), before);
                    assert!(unit.try_deferred_seed().is_some(), "learning must survive");
                }
            }
        }
    }

    #[test]
    fn qualified_deferred_seed_uses_normal_seed_completion() {
        for outcome in [
            CompileOutcome::Success,
            CompileOutcome::CompileError,
            CompileOutcome::Abnormal,
        ] {
            for wrote_graph in [false, true] {
                let (_temp, _args, unit) = fixture();
                teach(&unit, 100);
                let before = fs::read(&unit.state_path).unwrap();
                let mut lease = unit.try_deferred_seed().unwrap();
                if wrote_graph {
                    fs::write(lease.unit.rustc_dir.join("dep-graph.bin"), b"new").unwrap();
                }
                assert!(lease.qualify_deferred_seed(
                    &cache_key("second"),
                    &fields("stable", "source-b", "extern-a"),
                ));
                let kept = lease.finish_at(outcome, 101);
                match outcome {
                    CompileOutcome::Success if wrote_graph => {
                        assert!(kept);
                        let active = read_state(&unit);
                        assert_eq!(active.phase, Phase::Active);
                        assert!(!active.in_flight);
                        assert_eq!(active.observation.unwrap().cache_key, cache_key("second"));
                        assert!(unit.try_active_at(102).is_some());
                    }
                    CompileOutcome::CompileError => {
                        assert!(kept);
                        assert_eq!(fs::read(&unit.state_path).unwrap(), before);
                        assert!(real_directory(&unit.rustc_dir));
                        assert!(unit.try_active_at(102).is_none());
                    }
                    _ => {
                        assert!(!kept);
                        assert!(!path_exists(&unit.state_path));
                        assert!(!path_exists(&unit.rustc_dir));
                    }
                }
            }
        }
    }

    #[test]
    fn abandoned_deferred_attempts_leave_markers_that_decline_and_reset() {
        for qualify in [false, true] {
            let (_temp, _args, unit) = fixture();
            teach(&unit, 100);
            let mut lease = unit.try_deferred_seed().unwrap();
            fs::write(lease.unit.rustc_dir.join("partial"), b"partial").unwrap();
            if qualify {
                assert!(lease.qualify_deferred_seed_at(
                    &cache_key("second"),
                    &fields("stable", "source-b", "extern-a"),
                    101,
                ));
            }
            drop(lease);
            assert!(read_state(&unit).in_flight);
            assert!(unit.try_deferred_seed().is_none());
            assert!(!path_exists(&unit.state_path));
            assert!(!path_exists(&unit.rustc_dir));
            assert!(unit.try_active_at(102).is_none());
        }
    }

    #[test]
    fn deferred_seed_holds_and_releases_its_lock_across_processes() {
        let probe = |unit: &AdaptiveUnit, available: bool| {
            let result = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "incremental_policy::tests::deferred_seed_lock_probe",
                    "--ignored",
                ])
                .env("KACHE_DEFERRED_TEST_LOCK", &unit.lock_path)
                .env("KACHE_DEFERRED_TEST_AVAILABLE", available.to_string())
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        };
        for finish in [false, true] {
            let (_temp, _args, unit) = fixture();
            teach(&unit, 100);
            let lease = unit.try_deferred_seed().unwrap();
            let inherited = lease._lock.0.try_clone().unwrap();
            probe(&unit, false);
            assert!(unit.try_deferred_seed().is_none());
            assert!(unit.try_immediate_at(101).is_none());
            if finish {
                assert!(!lease.finish_at(CompileOutcome::Success, 102));
            } else {
                drop(lease);
            }
            probe(&unit, true);
            drop(inherited);
        }
    }

    #[test]
    #[ignore = "spawned by deferred_seed_holds_and_releases_its_lock_across_processes"]
    fn deferred_seed_lock_probe() {
        let path = std::env::var_os("KACHE_DEFERRED_TEST_LOCK").unwrap();
        let available = std::env::var("KACHE_DEFERRED_TEST_AVAILABLE").unwrap() == "true";
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let acquired = match file.try_lock() {
            Ok(()) => true,
            Err(std::fs::TryLockError::WouldBlock) => false,
            Err(error) => panic!("lock probe failed: {error:?}"),
        };
        assert_eq!(acquired, available);
    }

    #[test]
    fn unit_lock_release_does_not_wait_for_inherited_descriptors() {
        let (_temp, _args, unit) = fixture();
        let owner = unit.lock().unwrap();
        // A concurrent fork can inherit the same open file description until
        // exec closes it. A duplicate reproduces that lifetime without timing.
        let inherited = owner.0.try_clone().unwrap();
        assert!(unit.lock().is_none(), "the owner still holds the lock");
        drop(owner);
        let next = unit
            .lock()
            .expect("release must not wait for an inherited fd");
        drop(next);
        drop(inherited);
    }

    #[test]
    fn finished_and_abandoned_leases_release_inherited_locks() {
        for finish in [false, true] {
            let (_temp, _args, unit) = fixture();
            let lease = unit.try_immediate_at(100).unwrap();
            let inherited = lease._lock.0.try_clone().unwrap();
            assert!(unit.lock().is_none(), "a live lease remains exclusive");
            if finish {
                fs::write(unit.rustc_dir.join("dep-graph.bin"), b"compiled").unwrap();
                assert!(lease.finish_at(CompileOutcome::Success, 101));
            } else {
                drop(lease);
            }
            let next = unit.lock().expect("the lease must release its lock");
            drop(next);
            drop(inherited);
        }
    }

    #[test]
    fn a_per_unit_out_dir_is_eligible_but_its_build_script_is_not() {
        let temp = tempfile::tempdir().unwrap();
        let profile = temp.path().join("target/debug");
        let out = profile.join("build/sample/1234abcd1234abcd/out");
        let incremental = profile.join("incremental");
        fs::create_dir_all(&out).unwrap();
        fs::create_dir(&incremental).unwrap();
        let eligible = |crate_name: &str, extra: &[&str], bin_name: Option<&str>| {
            let mut argv: Vec<String> = vec![
                "/toolchain/bin/rustc".into(),
                "--crate-name".into(),
                crate_name.into(),
                "src/main.rs".into(),
                "--out-dir".into(),
                out.to_string_lossy().into_owned(),
                "-C".into(),
                format!("incremental={}", incremental.display()),
            ];
            argv.extend(extra.iter().map(|arg| arg.to_string()));
            let env = crate::invocation::InvocationEnv::from_parts(
                bin_name.map(|name| ("CARGO_BIN_NAME", name)),
                None,
                None,
                temp.path().to_path_buf(),
            );
            AdaptiveUnit::eligible(&RustcArgs::parse_for(&argv, &env).unwrap(), b"")
        };
        let unit = eligible("sample", &["-Cextra-filename=-1234abcd"], None).unwrap();
        assert!(
            unit.unit_dir
                .starts_with(profile.join("incremental.kache-auto")),
            "{}",
            unit.unit_dir.display()
        );

        // Cargo 1.100 compiles a `[[bin]]` and a build script with the same
        // flags: `--crate-type bin`, `-C metadata`, no extra filename.
        let bin = ["--crate-type", "bin", "-Cmetadata=732051ce89cf3fe3"];
        assert!(
            eligible("sample", &bin, Some("sample")).is_some(),
            "a [[bin]] is identified by -C metadata"
        );
        assert!(
            eligible(
                "sample",
                &["--crate-type", "bin,bin", bin[2]],
                Some("sample")
            )
            .is_some(),
            "rustc deduplicates repeated crate types"
        );
        assert!(
            eligible("build_script_build", &bin, Some("build-script-build")).is_some(),
            "a [[bin]] may share a build script's crate name"
        );
        for inherited in [None, Some("outer")] {
            assert!(
                eligible("build_script_build", &bin, inherited).is_none(),
                "a build script, even under an exported CARGO_BIN_NAME={inherited:?}"
            );
        }
        assert!(
            eligible("sample", &["--crate-type", "bin"], Some("sample")).is_none(),
            "a bin without -C metadata has no unit id"
        );
    }

    #[test]
    fn an_unhashed_library_is_identified_by_its_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let profile = temp.path().join("target/debug");
        let deps = profile.join("deps");
        let incremental = profile.join("incremental");
        fs::create_dir_all(&deps).unwrap();
        fs::create_dir(&incremental).unwrap();
        let argv = |crate_name: &str, extra: &[&str]| {
            let mut argv: Vec<String> = vec![
                "/toolchain/bin/rustc".into(),
                "--crate-name".into(),
                crate_name.into(),
                "src/lib.rs".into(),
                "--out-dir".into(),
                deps.to_string_lossy().into_owned(),
                "-C".into(),
                format!("incremental={}", incremental.display()),
            ];
            argv.extend(extra.iter().map(|arg| arg.to_string()));
            RustcArgs::parse(&argv).unwrap()
        };
        let metadata = "-Cmetadata=0123456789abcdef";

        for crate_types in [
            &["--crate-type", "cdylib"][..],
            &["--crate-type", "staticlib"][..],
            &[
                "--crate-type",
                "lib",
                "--crate-type",
                "staticlib",
                "--crate-type",
                "cdylib",
            ][..],
            &["--crate-type", "dylib"][..],
            &["--crate-type", "lib,staticlib"][..],
        ] {
            let mut extra = crate_types.to_vec();
            extra.push(metadata);
            assert!(
                AdaptiveUnit::eligible(&argv("sample", &extra), b"").is_some(),
                "{crate_types:?} without an extra filename is identified by -C metadata"
            );
        }

        assert!(
            AdaptiveUnit::eligible(&argv("sample", &["--crate-type", "cdylib"]), b"").is_none(),
            "a cdylib without -C metadata has no unit id"
        );
        assert!(
            AdaptiveUnit::eligible(
                &argv("sample", &["--crate-type", "cdylib", "-Cmetadata=not-hex"]),
                b""
            )
            .is_none(),
            "a non-hex -C metadata is rejected, like a non-hex extra filename"
        );
        assert!(
            AdaptiveUnit::eligible(
                &argv("build_script_build", &["--crate-type", "bin", metadata]),
                b""
            )
            .is_none(),
            "a build script stays out of adaptive incremental mode, even with -C metadata"
        );
        assert!(
            AdaptiveUnit::eligible(&argv("sample", &["--crate-type", "lib", metadata]), b"")
                .is_none(),
            "a plain lib is identified only by its extra filename"
        );
    }

    #[test]
    fn eligibility_is_narrow() {
        let (_temp, mut args, unit) = fixture();
        assert!(unit.unit_dir.ends_with(&unit.unit_key));

        let mut registry_like = args.clone();
        registry_like.incremental = None;
        assert!(
            AdaptiveUnit::eligible(&registry_like, b"").is_none(),
            "a unit Cargo compiles without -C incremental (registry, git) is never managed"
        );

        args.extra_filename = Some("-unstable".into());
        assert!(AdaptiveUnit::eligible(&args, b"").is_none());

        args.extra_filename = Some("-1234abcd".into());
        args.out_dir = args
            .out_dir
            .as_ref()
            .map(|path| path.with_file_name("build"));
        assert!(AdaptiveUnit::eligible(&args, b"").is_none());

        let (_temp, mut args, _unit) = fixture();
        args.incremental = args
            .out_dir
            .as_ref()
            .and_then(|out_dir| out_dir.parent())
            .map(|profile| profile.join("incremental/unit"));
        assert!(
            AdaptiveUnit::eligible(&args, b"").is_none(),
            "only the profile's exact incremental sibling is eligible"
        );

        args.incremental = Some(PathBuf::from("relative/incremental"));
        assert!(
            AdaptiveUnit::eligible(&args, b"").is_none(),
            "relative incremental state must fail closed"
        );
    }

    #[test]
    fn immediate_lease_contention_falls_back() {
        let (_temp, _args, unit) = fixture();
        let first = unit.try_immediate_at(10).unwrap();
        assert!(
            unit.try_immediate_at(10).is_none(),
            "a concurrent compiler must not share the private rustc directory"
        );
        assert!(!first.finish_at(CompileOutcome::Abnormal, 11));
    }

    #[test]
    fn policy_guard_changes_the_private_state_identity() {
        let (_temp, args, _) = fixture();
        let first = AdaptiveUnit::eligible(&args, b"env-a").unwrap();
        let second = AdaptiveUnit::eligible(&args, b"env-b").unwrap();
        assert_ne!(first.unit_key, second.unit_key);
        assert_ne!(first.rustc_dir, second.rustc_dir);
    }

    #[test]
    fn diagnostic_presentation_reuses_one_incremental_unit_and_keeps_compiler_argv() {
        let (_temp, args, unit) = fixture();
        for (flag, value) in [
            ("--diagnostic-width", "100"),
            ("--diagnostic-width", "160"),
            ("--error-format", "json"),
            ("--json", "diagnostic-rendered-ansi,artifacts"),
            ("--color", "always"),
        ] {
            for presentation in [
                vec![format!("{flag}={value}")],
                vec![flag.into(), value.into()],
            ] {
                let mut argv = vec![args.rustc.to_string_lossy().into_owned()];
                argv.extend(args.all_args.clone());
                argv.extend(presentation.clone());
                let mut changed = RustcArgs::parse(&argv).unwrap();
                changed.path_normalize_disabled = args.path_normalize_disabled;
                let same = AdaptiveUnit::eligible(&changed, b"").unwrap();
                assert_eq!(same.unit_dir, unit.unit_dir, "{presentation:?}");
                assert_eq!(changed.diagnostic_flags, [format!("{flag}={value}")]);
                let lease = unit.try_immediate_at(100).unwrap();
                let forwarded = lease.compiler_args(&changed);
                assert!(forwarded.ends_with(&presentation), "{forwarded:?}");
                fs::write(lease.unit.rustc_dir.join("graph.bin"), b"graph").unwrap();
                assert!(lease.finish_at(CompileOutcome::Success, 101));
            }
        }
        for extra in [
            vec!["--cfg", "feature=\"other\""],
            vec!["-C", "opt-level=2"],
            vec!["-D", "warnings"],
            vec!["--target", "other-target"],
        ] {
            let mut changed = args.clone();
            changed
                .all_args
                .extend(extra.iter().map(|arg| arg.to_string()));
            assert_ne!(
                AdaptiveUnit::eligible(&changed, b"").unwrap().unit_dir,
                unit.unit_dir
            );
        }
    }

    #[test]
    fn formatting_spellings_inside_other_option_values_still_distinguish_units() {
        let (_temp, args, _) = fixture();
        for (flag, first, second) in [
            ("--remap-path-prefix", "--color=/first", "--color=/second"),
            ("--remap-path-prefix", "--json=/first", "--json=/second"),
        ] {
            let parse = |value: &str| {
                let mut argv = vec![args.rustc.to_string_lossy().into_owned()];
                argv.extend(args.all_args.clone());
                argv.extend([flag.to_string(), value.to_string()]);
                let mut parsed = RustcArgs::parse(&argv).unwrap();
                parsed.path_normalize_disabled = args.path_normalize_disabled;
                parsed
            };
            let first = AdaptiveUnit::eligible(&parse(first), b"").unwrap();
            let second = AdaptiveUnit::eligible(&parse(second), b"").unwrap();
            assert_ne!(first.unit_key, second.unit_key, "{flag}");
        }
    }

    fn stale_graph(unit: &AdaptiveUnit, last_used: u64) -> Vec<u8> {
        teach(unit, last_used);
        fs::create_dir(&unit.rustc_dir).unwrap();
        fs::write(unit.rustc_dir.join("graph.bin"), b"payload").unwrap();
        filetime::set_file_mtime(
            &unit.unit_dir,
            filetime::FileTime::from_unix_time(last_used as i64, 0),
        )
        .unwrap();
        fs::read(&unit.state_path).unwrap()
    }

    #[test]
    fn stale_graph_cleanup_previews_then_reclaims_data_and_keeps_the_lock_inode() {
        let (temp, _args, unit) = fixture();
        let before = stale_graph(&unit, 100);
        let cache = temp.path().join("cache");
        let target = temp.path().join("target");
        let window = std::time::Duration::from_secs(10);
        let at = UNIX_EPOCH + std::time::Duration::from_secs(110);
        let preview = preview_stale(&target, window, at);
        assert_eq!(preview.units, 1);
        assert_eq!(preview.bytes, before.len() as u64 + 7);
        assert!(!cache.exists(), "preview must not create a reservation");
        assert_eq!(fs::read(&unit.state_path).unwrap(), before);
        assert_eq!(
            fs::read(unit.rustc_dir.join("graph.bin")).unwrap(),
            b"payload"
        );
        let old_lock = File::open(&unit.lock_path).unwrap();
        let removed = prune_stale(&cache, &target, window, at);
        assert_eq!(removed, preview);
        assert!(!unit.rustc_dir.exists());
        assert!(!unit.state_path.exists());
        assert!(unit.lock_path.is_file());
        old_lock.try_lock().unwrap();
        assert!(
            unit.lock().is_none(),
            "cleanup must preserve the lock inode"
        );
        old_lock.unlock().unwrap();
        let lease = unit.try_immediate_at(111).expect("unit can be used again");
        fs::write(lease.unit.rustc_dir.join("rebuilt.bin"), b"rebuilt").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 112));
        assert_eq!(prune_stale(&cache, &target, window, at).units, 0);
        assert_eq!(
            fs::read(unit.rustc_dir.join("rebuilt.bin")).unwrap(),
            b"rebuilt"
        );
    }

    #[test]
    fn managed_graph_cleanup_protects_recent_future_busy_and_unknown_state() {
        for protected in [
            "recent-directory",
            "recent-clock",
            "future-directory",
            "future-clock",
            "unit-lock",
            "cargo-lock",
            "cargo-command",
            "missing-lock",
            "corrupt",
        ] {
            let (temp, _args, unit) = fixture();
            stale_graph(&unit, 100);
            let target = temp.path().join("target");
            let mut held = None;
            let mut cargo = None;
            let mut command = None;
            match protected {
                "recent-directory" | "future-directory" => {
                    let seconds = if protected == "recent-directory" {
                        109
                    } else {
                        111
                    };
                    filetime::set_file_mtime(
                        &unit.unit_dir,
                        filetime::FileTime::from_unix_time(seconds, 0),
                    )
                    .unwrap();
                }
                "recent-clock" | "future-clock" => {
                    let mut state = read_state(&unit);
                    state.last_used_secs = if protected == "recent-clock" {
                        109
                    } else {
                        111
                    };
                    write_state(&unit, &state);
                }
                "unit-lock" => held = Some(unit.lock().unwrap()),
                "cargo-lock" => {
                    cargo = Some(crate::unit_prune::hold(&target.join("debug")).unwrap())
                }
                "cargo-command" => {
                    command = Some(
                        crate::target_use::shared(
                            &temp.path().join("cache"),
                            "test cargo",
                            &mut Vec::new(),
                        )
                        .unwrap(),
                    );
                }
                "missing-lock" => {
                    fs::remove_file(&unit.lock_path).unwrap();
                    filetime::set_file_mtime(
                        &unit.unit_dir,
                        filetime::FileTime::from_unix_time(100, 0),
                    )
                    .unwrap();
                    assert_eq!(
                        preview_stale(
                            &target,
                            std::time::Duration::from_secs(10),
                            UNIX_EPOCH + std::time::Duration::from_secs(110)
                        )
                        .units,
                        0
                    );
                }
                "corrupt" => fs::write(&unit.state_path, b"unknown schema").unwrap(),
                _ => unreachable!(),
            }
            let before = fs::read(&unit.state_path).unwrap();
            let result = prune_stale(
                &temp.path().join("cache"),
                &target,
                std::time::Duration::from_secs(10),
                UNIX_EPOCH + std::time::Duration::from_secs(110),
            );
            assert_eq!(result.units, 0, "{protected}");
            assert_eq!(
                fs::read(unit.rustc_dir.join("graph.bin")).unwrap(),
                b"payload",
                "{protected}"
            );
            assert_eq!(fs::read(&unit.state_path).unwrap(), before, "{protected}");
            if protected == "missing-lock" {
                assert!(
                    !unit.lock_path.exists(),
                    "cleanup must not invent a missing lock"
                );
            }
            drop((held, cargo, command));
        }
    }

    #[test]
    fn idle_immediate_graphs_without_state_or_cargo_fingerprints_are_reclaimed() {
        let (temp, _args, unit) = fixture();
        let lease = unit.try_immediate_at(100).unwrap();
        fs::write(unit.rustc_dir.join("graph.bin"), b"payload").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 101));
        assert!(!unit.state_path.exists());
        filetime::set_file_mtime(&unit.unit_dir, filetime::FileTime::from_unix_time(100, 0))
            .unwrap();
        let result = prune_stale(
            &temp.path().join("cache"),
            &temp.path().join("target"),
            std::time::Duration::from_secs(10),
            UNIX_EPOCH + std::time::Duration::from_secs(110),
        );
        assert_eq!(result.units, 1);
        assert_eq!(result.bytes, 7);
        assert!(!unit.rustc_dir.exists());
    }

    #[cfg(unix)]
    #[test]
    fn managed_graph_cleanup_does_not_follow_symlinked_roots_units_or_graphs() {
        use std::os::unix::fs::symlink;
        for component in ["target", "auto-root", "unit", "graph"] {
            let (temp, _args, unit) = fixture();
            stale_graph(&unit, 100);
            let target = temp.path().join("target");
            let path = match component {
                "target" => target.clone(),
                "auto-root" => target.join("debug").join(AUTO_ROOT),
                "unit" => unit.unit_dir.clone(),
                "graph" => unit.rustc_dir.clone(),
                _ => unreachable!(),
            };
            let outside = temp.path().join("outside");
            fs::rename(&path, &outside).unwrap();
            symlink(&outside, &path).unwrap();
            filetime::set_file_mtime(&unit.unit_dir, filetime::FileTime::from_unix_time(100, 0))
                .unwrap();
            let window = std::time::Duration::from_secs(10);
            let at = UNIX_EPOCH + std::time::Duration::from_secs(110);
            assert_eq!(preview_stale(&target, window, at).units, 0, "{component}");
            let result = prune_stale(&temp.path().join("cache"), &target, window, at);
            assert_eq!(result.units, 0, "{component}");
            assert!(path.symlink_metadata().unwrap().file_type().is_symlink());
            assert!(outside.is_dir());
            let payload = if component == "target" {
                outside
                    .join("debug")
                    .join(AUTO_ROOT)
                    .join(POLICY_VERSION)
                    .join(&unit.unit_key)
                    .join("rustc/graph.bin")
            } else if component == "graph" {
                outside.join("graph.bin")
            } else if component == "unit" {
                outside.join("rustc/graph.bin")
            } else {
                outside
                    .join(POLICY_VERSION)
                    .join(&unit.unit_key)
                    .join("rustc/graph.bin")
            };
            assert_eq!(fs::read(payload).unwrap(), b"payload");
        }
    }

    #[test]
    fn managed_cleanup_handles_cross_targets_and_ignores_unowned_layouts() {
        for layout in ["cross-target", "unknown-key", "target-root"] {
            let (temp, _args, unit) = fixture();
            stale_graph(&unit, 100);
            let target = temp.path().join("target");
            let graph = match layout {
                "cross-target" => {
                    let triple = target.join("x86_64-unknown-test");
                    fs::create_dir(&triple).unwrap();
                    fs::rename(target.join("debug"), triple.join("debug")).unwrap();
                    triple
                        .join("debug")
                        .join(AUTO_ROOT)
                        .join(POLICY_VERSION)
                        .join(&unit.unit_key)
                        .join("rustc")
                }
                "unknown-key" => {
                    fs::remove_file(&unit.state_path).unwrap();
                    let unowned = unit.unit_dir.with_file_name("notes");
                    fs::rename(&unit.unit_dir, &unowned).unwrap();
                    filetime::set_file_mtime(&unowned, filetime::FileTime::from_unix_time(100, 0))
                        .unwrap();
                    unowned.join("rustc")
                }
                "target-root" => {
                    fs::rename(target.join("debug").join(AUTO_ROOT), target.join(AUTO_ROOT))
                        .unwrap();
                    target
                        .join(AUTO_ROOT)
                        .join(POLICY_VERSION)
                        .join(&unit.unit_key)
                        .join("rustc")
                }
                _ => unreachable!(),
            };
            let window = std::time::Duration::from_secs(10);
            let at = UNIX_EPOCH + std::time::Duration::from_secs(110);
            let expected = usize::from(layout == "cross-target");
            assert_eq!(
                preview_stale(&target, window, at).units,
                expected,
                "{layout}"
            );
            assert_eq!(
                prune_stale(&temp.path().join("cache"), &target, window, at).units,
                expected,
                "{layout}"
            );
            assert_eq!(!graph.exists(), layout == "cross-target", "{layout}");
        }
    }

    #[test]
    fn compiler_args_rewrite_all_four_forms() {
        let (_temp, mut args, _unit) = fixture();
        let incremental = args.incremental.as_ref().unwrap().display();
        args.all_args = vec![
            format!("-Cincremental={incremental}"),
            "-C".into(),
            format!("incremental={incremental}"),
            format!("--codegen=incremental={incremental}"),
            "--codegen".into(),
            format!("incremental={incremental}"),
            "--test".into(),
            "-Cextra-filename=-1234abcd".into(),
        ];
        let unit = AdaptiveUnit::eligible(&args, b"").unwrap();
        let lease = unit.try_immediate_at(10).unwrap();
        let destination = lease.unit.rustc_dir.display().to_string();
        let rewritten = lease.compiler_args(&args);
        assert_eq!(rewritten.len(), args.all_args.len());
        assert_eq!(
            rewritten
                .iter()
                .filter(|arg| arg.contains("incremental="))
                .count(),
            4
        );
        assert!(
            rewritten
                .iter()
                .filter(|arg| arg.contains("incremental="))
                .all(|arg| arg.ends_with(&destination))
        );
        fs::write(lease.unit.rustc_dir.join("state"), b"ok").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 11));
    }

    /// A unit in `checkout/` whose Cargo dep-info names two source files.
    fn fixture_with_sources() -> (TempDir, PathBuf, AdaptiveUnit) {
        let temp = tempfile::tempdir().unwrap();
        let checkout = temp.path().join("checkout");
        let deps = checkout.join("target/debug/deps");
        let incremental = checkout.join("target/debug/incremental");
        fs::create_dir_all(checkout.join("src")).unwrap();
        fs::create_dir_all(&deps).unwrap();
        fs::create_dir(&incremental).unwrap();
        fs::write(checkout.join("src/lib.rs"), "mod a;").unwrap();
        fs::write(checkout.join("src/a.rs"), "cached").unwrap();
        fs::write(
            deps.join("sample-1234abcd.d"),
            format!(
                "{}: src/lib.rs src/a.rs\n\nsrc/lib.rs:\nsrc/a.rs:\n",
                deps.join("sample-1234abcd.d").display()
            ),
        )
        .unwrap();
        let argv = [
            "/toolchain/bin/rustc".to_string(),
            "--crate-name".into(),
            "sample".into(),
            "--emit=dep-info,metadata,link".into(),
            "src/lib.rs".into(),
            "--out-dir".into(),
            deps.to_string_lossy().into_owned(),
            "-C".into(),
            format!("incremental={}", incremental.display()),
            "-Cextra-filename=-1234abcd".into(),
        ];
        let env = crate::invocation::InvocationEnv::from_parts(
            [("CARGO_PRIMARY_PACKAGE", "1")],
            Some(checkout.clone()),
            None,
            temp.path().to_owned(),
        );
        let args = RustcArgs::parse_for(&argv, &env).unwrap();
        let unit = AdaptiveUnit::eligible(&args, b"").unwrap();
        (temp, checkout, unit)
    }

    #[test]
    fn incomplete_dep_info_needs_a_transition_back_to_the_cached_root() {
        let (_temp, checkout, unit) = fixture_with_sources();
        teach(&unit, 100);
        let mut state = read_state(&unit);
        let root = checkout.join("src/lib.rs");
        fs::write(unit.dep_info.as_ref().unwrap(), "out.d: src/lib.rs\n").unwrap();
        assert!(!unit.returned_to_cached_sources(&mut state));

        fs::write(&root, "mod a {}").unwrap();
        assert!(!unit.returned_to_cached_sources(&mut state));
        fs::write(&root, "mod a;").unwrap();
        let mut legacy = state.clone();
        legacy.cached_primary = None;
        assert!(!unit.returned_to_cached_sources(&mut legacy));
        assert!(unit.returned_to_cached_sources(&mut state));
        fs::remove_file(unit.dep_info.as_ref().unwrap()).unwrap();
        fs::write(&root, "mod a {}").unwrap();
        assert!(!unit.returned_to_cached_sources(&mut state));
        fs::write(&root, "mod a;").unwrap();

        // A corrupt dep-info file must not consume the transition. Only a
        // missing file permits falling back to the crate root alone.
        let dep_info = unit.dep_info.as_ref().unwrap();
        fs::write(dep_info, [0xff]).unwrap();
        assert!(!unit.returned_to_cached_sources(&mut state));
        fs::remove_file(dep_info).unwrap();
        assert!(unit.returned_to_cached_sources(&mut state));
    }

    #[test]
    fn an_active_unit_back_at_cached_sources_looks_up_the_cache() {
        let (_temp, checkout, unit) = fixture_with_sources();
        let edit = |text: &str| fs::write(checkout.join("src/a.rs"), text).unwrap();
        teach(&unit, 100);
        edit("first edit");
        let seed = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                101,
            )
            .unwrap();
        fs::write(seed.unit.rustc_dir.join("dep-graph.bin"), b"seed").unwrap();
        assert!(seed.finish_at(CompileOutcome::Success, 102));

        edit("second edit");
        let lease = unit
            .try_active_at(103)
            .expect("a real edit keeps the fast path");
        assert!(lease.finish_at(CompileOutcome::Success, 104));

        edit("cached");
        assert!(unit.try_active_at(105).is_none());
        let state = read_state(&unit);
        assert_eq!((state.phase, state.in_flight), (Phase::Active, false));
        assert!(nonempty_real_directory(&unit.rustc_dir));
    }

    #[test]
    fn a_dependency_only_rebuild_keeps_the_fast_path() {
        let (_temp, checkout, unit) = fixture_with_sources();
        teach(&unit, 100);
        // Only an extern changed: the unit's own sources still match the cache.
        let seed = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-a", "extern-b"),
                101,
            )
            .unwrap();
        fs::write(seed.unit.rustc_dir.join("dep-graph.bin"), b"seed").unwrap();
        assert!(seed.finish_at(CompileOutcome::Success, 102));
        for at in [103, 105] {
            let lease = unit
                .try_active_at(at)
                .expect("unchanged sources stay active");
            assert!(lease.finish_at(CompileOutcome::Success, at + 1));
        }

        // Moving away and back is a return to the cached sources.
        fs::write(checkout.join("src/a.rs"), "edited").unwrap();
        let lease = unit.try_active_at(107).unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 108));
        fs::write(checkout.join("src/a.rs"), "cached").unwrap();
        assert!(unit.try_active_at(109).is_none());
    }

    #[test]
    fn source_set_digest_covers_only_a_complete_readable_dep_info() {
        let (_temp, checkout, mut unit) = fixture_with_sources();
        let dep_info = unit.dep_info.clone().unwrap();
        let write = |text: &str| fs::write(&dep_info, text).unwrap();
        let relative = "out.d: src/lib.rs src/a.rs\n";
        write(relative);
        let digest = unit.source_set_digest().unwrap();
        assert_eq!(read_state_after_teach(&unit), Some(digest.clone()));

        fs::write(checkout.join("src/a.rs"), "edited").unwrap();
        let from_edit = unit.source_set_digest();
        assert_ne!(from_edit, Some(digest));

        // The size cap is inclusive.
        let at_cap = MAX_DEP_INFO_BYTES as usize;
        write(&format!(
            "{relative}#{}",
            "x".repeat(at_cap - relative.len() - 1)
        ));
        assert!(unit.source_set_digest().is_some());
        write(&format!(
            "{relative}#{}",
            "x".repeat(at_cap - relative.len())
        ));
        assert!(unit.source_set_digest().is_none());

        // A deleted file drops out of the set; nothing left is no digest.
        write("out.d: src/lib.rs src/a.rs src/deleted.rs\n");
        assert_eq!(unit.source_set_digest(), from_edit);
        for unusable in ["out.d:\n", "out.d: src/deleted.rs\n", "out.d: src\n"] {
            write(unusable);
            assert!(unit.source_set_digest().is_none(), "{unusable:?}");
        }
        // Only a missing file is skipped; any other open error gives up.
        #[cfg(unix)]
        {
            write("out.d: src/lib.rs src/lib.rs/below\n");
            assert!(unit.source_set_digest().is_none());
        }

        // The budget on source bytes is inclusive.
        let big = checkout.join("src/big.rs");
        unit.source_file = Some(big.clone());
        let sized = |len: u64| File::create(&big).unwrap().set_len(len).unwrap();
        write("out.d: src/big.rs\n");
        sized(MAX_SOURCE_BYTES);
        assert!(unit.source_set_digest().is_some());
        assert!(unit.primary_source_fingerprint().is_some());
        sized(MAX_SOURCE_BYTES + 1);
        assert!(unit.source_set_digest().is_none());
        assert!(unit.primary_source_fingerprint().is_none());

        // Spelling does not matter, but relative paths need the invocation
        // directory.
        write(relative);
        let from_relative = unit.source_set_digest();
        write(&format!(
            "out.d: {} {}\n",
            checkout.join("src/a.rs").display(),
            checkout.join("src/lib.rs").display()
        ));
        assert_eq!(unit.source_set_digest(), from_relative);
        unit.invocation_cwd = None;
        assert_eq!(unit.source_set_digest(), from_relative);
        write(relative);
        assert!(unit.source_set_digest().is_none());
    }

    fn read_state_after_teach(unit: &AdaptiveUnit) -> Option<String> {
        teach(unit, 100);
        read_state(unit).cached_sources
    }

    #[test]
    fn second_distinct_dynamic_miss_seeds_then_activates() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let lease = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                120,
            )
            .unwrap();
        assert_eq!(lease.kind(), LeaseKind::Seed);
        fs::write(lease.unit.rustc_dir.join("query-cache.bin"), b"seed").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 121));

        let active = unit.try_active_at(122).unwrap();
        assert_eq!(active.kind(), LeaseKind::Active);
        let busy = read_state(&unit);
        assert!(busy.in_flight);
        let Completion::Active { state } = &active.completion else {
            panic!("expected active lease");
        };
        assert_eq!(state.active_leases, 1);
        assert!(active.finish_at(CompileOutcome::Success, 123));
    }

    #[test]
    fn state_size_limit_is_inclusive_and_rejects_oversize_data() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);

        let original = fs::read(&unit.state_path).unwrap();
        let mut bytes = original.clone();
        bytes.resize(2_048, b' ');
        fs::write(&unit.state_path, &bytes).unwrap();
        assert!(matches!(unit.load_state(), LoadedState::Valid(_)));

        let mut bytes = original;
        assert!(bytes.len() < MAX_STATE_BYTES as usize);
        bytes.resize(MAX_STATE_BYTES as usize, b' ');
        fs::write(&unit.state_path, &bytes).unwrap();

        assert!(matches!(unit.load_state(), LoadedState::Valid(_)));

        bytes.push(b' ');
        fs::write(&unit.state_path, bytes).unwrap();
        assert!(matches!(unit.load_state(), LoadedState::Corrupt));
    }

    #[test]
    fn state_io_errors_are_unavailable_not_missing_or_corrupt() {
        let (_temp, _args, mut unit) = fixture();
        unit.state_path = unit.unit_dir.join("invalid\0state");
        assert!(matches!(unit.load_state(), LoadedState::Unavailable));
    }

    /// A state file the environment refuses to read (EMFILE under a parallel
    /// suite, EACCES) is not corruption evidence: the policy must decline the
    /// compile and leave the learned state alone. Folding the two together is
    /// how transient descriptor exhaustion inside the Nix build sandbox reset
    /// a freshly seeded unit and failed the suite (#756).
    #[cfg(unix)]
    #[test]
    fn unreadable_state_declines_without_destroying_learned_state() {
        use std::os::unix::fs::PermissionsExt;
        // Root reads through mode 000, which would void the simulation.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("skipping: running as root, chmod 000 does not deny reads");
            return;
        }
        let (_temp, _args, unit) = fixture();
        activate(&unit, 100);

        let readable = fs::metadata(&unit.state_path).unwrap().permissions();
        fs::set_permissions(&unit.state_path, fs::Permissions::from_mode(0o000)).unwrap();

        assert!(matches!(unit.load_state(), LoadedState::Unavailable));
        // Every load_state caller must decline without resetting, not just
        // the active path: a deleted Unavailable arm in any of them falls
        // through to the Corrupt arm and destroys the state file.
        assert!(
            unit.try_active_at(103).is_none(),
            "active: decline while the state cannot be read"
        );
        assert!(
            unit.try_seed_at(
                &cache_key("third"),
                &fields("stable", "source-c", "extern-a"),
                103,
            )
            .is_none(),
            "seed: decline while the state cannot be read"
        );
        assert!(
            unit.try_immediate_at(103).is_none(),
            "immediate: decline while the state cannot be read"
        );
        assert!(
            path_exists(&unit.state_path),
            "a refused read must not reset the unit"
        );

        // Pressure gone: the learned state is intact and still activates.
        fs::set_permissions(&unit.state_path, readable).unwrap();
        let lease = unit
            .try_active_at(104)
            .expect("learned state survived the transient refusal");
        assert_eq!(lease.kind(), LeaseKind::Active);
        assert!(lease.finish_at(CompileOutcome::Success, 105));
    }

    #[test]
    fn eligibility_and_layout_require_real_directories() {
        let (_temp, args, _unit) = fixture();
        let out_dir = args.out_dir.as_ref().unwrap();
        fs::remove_dir(out_dir).unwrap();
        fs::write(out_dir, b"not a directory").unwrap();
        assert!(AdaptiveUnit::eligible(&args, b"").is_none());

        let (_temp, _args, unit) = fixture();
        fs::remove_dir(&unit.original_incremental).unwrap();
        fs::write(&unit.original_incremental, b"not a directory").unwrap();
        assert!(!unit.ensure_layout());
    }

    #[test]
    fn stale_active_in_flight_state_cannot_grant_a_lease() {
        let (_temp, _args, unit) = fixture();
        activate(&unit, 10);
        let mut state = read_state(&unit);
        state.in_flight = true;
        write_state(&unit, &state);

        assert!(unit.try_active_at(13).is_none());
    }

    #[test]
    fn losing_a_completion_recovers_the_busy_marker_and_discards_the_graph() {
        for kind in [LeaseKind::Seed, LeaseKind::Active, LeaseKind::Immediate] {
            for outcome in [CompileOutcome::Success, CompileOutcome::CompileError] {
                let (_temp, _args, unit) = fixture();
                let lease = match kind {
                    LeaseKind::Seed => {
                        teach(&unit, 10);
                        unit.try_seed_at(
                            &cache_key("second"),
                            &fields("stable", "source-b", "extern-a"),
                            11,
                        )
                    }
                    LeaseKind::Active => {
                        activate(&unit, 10);
                        unit.try_active_at(13)
                    }
                    LeaseKind::Immediate => unit.try_immediate_at(13),
                }
                .unwrap();
                let busy = fs::read(&unit.state_path).unwrap();
                assert!(read_state(&unit).in_flight);
                fs::write(unit.rustc_dir.join("dep-graph.bin"), b"completed").unwrap();
                assert!(lease.finish_at(outcome, 14));

                // Model a power loss that retained the durable pre-compile
                // marker but lost the later atomic completion rename.
                crate::atomic::atomic_replace_deferrable(&unit.state_path, &busy, false).unwrap();
                assert!(unit.try_active_at(15).is_none());
                assert!(!path_exists(&unit.rustc_dir));
                assert!(unit.try_immediate_at(16).is_some());
            }
        }
    }

    #[test]
    fn stale_learning_in_flight_state_cannot_seed() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        let mut state = read_state(&unit);
        state.in_flight = true;
        write_state(&unit, &state);

        assert!(
            unit.try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                11,
            )
            .is_none()
        );
    }

    #[test]
    fn immediate_lease_restores_existing_learning_state() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        let original = fs::read(&unit.state_path).unwrap();

        let lease = unit.try_immediate_at(11).unwrap();
        fs::write(lease.unit.rustc_dir.join("state"), b"ok").unwrap();
        assert!(lease.finish_at(CompileOutcome::Success, 12));

        assert_eq!(fs::read(&unit.state_path).unwrap(), original);
    }

    #[test]
    fn seed_requires_dynamic_only_change() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        assert!(
            unit.try_seed_at(
                &cache_key("same-dynamic"),
                &fields("stable", "source-a", "extern-a"),
                101,
            )
            .is_none()
        );
        assert!(
            unit.try_seed_at(
                &cache_key("stable-changed"),
                &fields("different", "source-b", "extern-a"),
                101,
            )
            .is_none()
        );
    }

    fn with_declared_inputs(
        mut fields: BTreeMap<String, String>,
        digest: &str,
    ) -> BTreeMap<String, String> {
        fields.insert("build_script_inputs".to_string(), digest.to_string());
        fields
    }

    #[test]
    fn a_declared_input_change_needs_a_source_or_dependency_edit() {
        let (_temp, _args, unit) = fixture();
        assert!(unit.observe_build_at(
            &cache_key("first"),
            &with_declared_inputs(fields("stable", "source-a", "extern-a"), "inputs-a"),
            100,
        ));
        assert!(
            unit.try_seed_at(
                &cache_key("declared-only"),
                &with_declared_inputs(fields("stable", "source-a", "extern-a"), "inputs-b"),
                101,
            )
            .is_none()
        );
        let lease = unit
            .try_seed_at(
                &cache_key("second"),
                &with_declared_inputs(fields("stable", "source-b", "extern-a"), "inputs-b"),
                101,
            )
            .expect("an edit under a watched path is an edit");
        assert_eq!(lease.kind(), LeaseKind::Seed);
    }

    #[test]
    fn a_second_edit_an_hour_later_still_seeds() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let lease = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                100 + 3600,
            )
            .unwrap();
        assert_eq!(lease.kind(), LeaseKind::Seed);
    }

    #[test]
    fn active_lease_bounds_and_idle_are_checked() {
        let observation = Observation {
            cache_key: cache_key("active"),
            stable: cache_key("stable"),
            sources_externs: cache_key("dynamic"),
            at_secs: 100,
            primary_source: None,
        };
        let mut state = DiskState {
            schema: STATE_SCHEMA,
            unit_key: cache_key("unit"),
            phase: Phase::Active,
            observation: Some(observation),
            active_leases: MAX_ACTIVE_LEASES - 1,
            last_used_secs: 100,
            in_flight: false,
            cached_sources: None,
            cached_primary: None,
            last_sources: None,
        };

        assert!(active_lease_allowed(&state, 100 + ACTIVE_IDLE_SECS, true));
        assert!(
            active_lease_allowed(&state, 100 + 10 * 60, true),
            "ten minutes between two edits keeps the unit active"
        );
        state.active_leases = MAX_ACTIVE_LEASES;
        assert!(!active_lease_allowed(&state, 100 + ACTIVE_IDLE_SECS, true));
        state.active_leases = 0;
        assert!(!active_lease_allowed(&state, 101 + ACTIVE_IDLE_SECS, true));
        assert!(!active_lease_allowed(&state, 100, false));
    }

    #[test]
    fn seed_success_without_incremental_files_does_not_activate() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        let lease = unit
            .try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                11,
            )
            .unwrap();
        assert!(!lease.finish_at(CompileOutcome::Success, 12));
        assert!(unit.try_active_at(13).is_none());
        assert!(!unit.state_path.exists());
    }

    #[test]
    fn compile_outcome_trusts_only_an_ordinary_error() {
        use CompileOutcome::{Abnormal, CompileError, Crash, LinkError, Success};
        // rustc 1.99 `--error-format=json` lines, shortened. The type error
        // quotes the phrase outside its message: in source and explanation.
        const TYPE_ERROR: &str = r#"{"$message_type":"diagnostic","message":"mismatched types","code":{"code":"E0308","explanation":"Expected type did not match the received type, with or without incremental compilation.\n"},"level":"error","spans":[],"children":[],"rendered":"error[E0308]: mismatched types\n --> src/lib.rs:1:26\n  |\n1 | pub fn answer() -> u64 { \"incremental compilation\" }\n"}"#;
        const LOCK_FAILED: &str = r#"{"$message_type":"diagnostic","message":"incremental compilation: could not create session directory lock file: Permission denied (os error 13)","code":null,"level":"error","spans":[],"children":[],"rendered":"error: incremental compilation: could not create session directory lock file: Permission denied (os error 13)\n\n"}"#;
        const LOCK_FAILED_WITH_WARNING_CHILD: &str = r#"{"$message_type":"diagnostic","message":"incremental compilation: could not create session directory lock file: Permission denied (os error 13)","code":null,"level":"error","spans":[],"children":[{"message":"the filesystem for the incremental path at /t/debug/incremental.kache-auto/v1/u/rustc/c does not appear to support locking","code":null,"level":"warning","spans":[],"children":[],"rendered":null}],"rendered":"error: incremental compilation: could not create session directory lock file: Permission denied (os error 13)\n\n"}"#;
        const DEP_GRAPH_MOVE_FAILED: &str = r#"{"$message_type":"diagnostic","message":"failed to move dependency graph from `/t/debug/incremental.kache-auto/v1/u/rustc/c/s-a-working/dep-graph.part.bin` to `/t/debug/incremental.kache-auto/v1/u/rustc/c/s-a-working/dep-graph.bin`: No space left on device (os error 28)","code":null,"level":"error","spans":[],"children":[],"rendered":"error: failed to move dependency graph\n\n"}"#;
        // Printed for every session on FAT32, where every type error follows it.
        const NO_HARD_LINKS: &str = r#"{"$message_type":"diagnostic","message":"hard linking files in the incremental compilation cache failed. copying files instead. consider moving the cache directory to a file system which supports hard linking in session dir `/t/debug/incremental.kache-auto/v1/u/rustc/c/s-a-working`","code":null,"level":"warning","spans":[],"children":[],"rendered":"warning: hard linking files in the incremental compilation cache failed\n\n"}"#;
        // rustc 1.100.1 over a truncated object, and over an undefined symbol.
        const ARCHIVE_FAILED: &str = r#"{"$message_type":"diagnostic","message":"failed to build archive at `target/debug/deps/libbig.rlib`: LLVM error: truncated or malformed object (reloff field of section 0 in LC_SEGMENT_64 command 0 extends past the end of the file)","code":null,"level":"error","spans":[],"children":[],"rendered":"error: failed to build archive\n\n"}"#;
        const LINK_FAILED: &str = r#"{"$message_type":"diagnostic","message":"linking with `cc` failed: exit status: 1","code":null,"level":"error","spans":[],"children":[],"rendered":"error: linking with `cc` failed: exit status: 1\n\n"}"#;
        // Text about linking that is not a failed link step.
        const QUOTED: &str = r#"{"$message_type":"diagnostic","message":"linking with `cc` failed: not really","code":null,"level":"error","spans":[{"file_name":"src/lib.rs"}],"children":[],"rendered":""}"#;
        const CODED: &str = r#"{"$message_type":"diagnostic","message":"linking with `cc` failed","code":{"code":"E0000"},"level":"error","spans":[],"children":[],"rendered":""}"#;
        const WARNED: &str = r#"{"$message_type":"diagnostic","message":"linking with `cc` failed","code":null,"level":"warning","spans":[],"children":[],"rendered":""}"#;
        const MENTIONED: &str = r#"{"$message_type":"diagnostic","message":"mismatched types","code":null,"level":"error","spans":[],"children":[],"rendered":"linking with `cc` failed"}"#;
        let no_hard_links_then_type_error = format!("{NO_HARD_LINKS}\n{TYPE_ERROR}\n");

        for (exit_code, signal, stderr, expected) in [
            (0, None, "", Success),
            (1, None, TYPE_ERROR, CompileError),
            // rustc's own Ctrl-C exit, or a Windows forced termination.
            (1, None, "", CompileError),
            // Ctrl-C, the out-of-memory killer and a cancelled build.
            (1, Some(2), "", Abnormal),
            (1, Some(9), "", Abnormal),
            (1, Some(15), "", Abnormal),
            // An internal compiler error.
            (101, None, "", Crash),
            (2, None, "", Abnormal),
            (1, None, ARCHIVE_FAILED, LinkError),
            (1, None, LINK_FAILED, LinkError),
            (0, None, LINK_FAILED, Success),
            (1, None, QUOTED, CompileError),
            (1, None, CODED, CompileError),
            (1, None, WARNED, CompileError),
            (1, None, MENTIONED, CompileError),
            (
                1,
                None,
                "error: linking with `cc` failed: exit status: 1",
                LinkError,
            ),
            (
                1,
                None,
                "\x1b[1m\x1b[91merror\x1b[0m\x1b[1m: linking with `cc` failed: exit status: 1\x1b[0m",
                LinkError,
            ),
            (
                1,
                None,
                "error: linking with `cc` failed: exit status: 1\n\
                 = note: ld: write() failed: No space left on device",
                CompileError,
            ),
            (
                1,
                None,
                "3 | // error: linking with `cc` failed",
                CompileError,
            ),
            // STATUS_ACCESS_VIOLATION.
            (0xC000_0005_u32 as i32, None, "", Crash),
            // A Windows console Ctrl-C, and codes that are no exception.
            (0xC000_013A_u32 as i32, None, "", Abnormal),
            (0x4000_0005, None, "", Abnormal),
            (1, None, LOCK_FAILED, Crash),
            (1, None, LOCK_FAILED_WITH_WARNING_CHILD, Crash),
            // A full disk says nothing about the state.
            (1, None, DEP_GRAPH_MOVE_FAILED, Abnormal),
            (101, None, "panicked: No space left on device", Abnormal),
            (
                1,
                None,
                "error: incremental compilation: Espace insuffisant (os error 112)",
                Abnormal,
            ),
            (
                1,
                None,
                no_hard_links_then_type_error.as_str(),
                CompileError,
            ),
            (
                1,
                None,
                "error: incremental compilation: could not create session directory lock file",
                Crash,
            ),
            (
                1,
                None,
                "warning: hard linking files in the incremental compilation cache failed\n\
                 error[E0308]: mismatched types",
                CompileError,
            ),
            (
                1,
                None,
                "\x1b[1m\x1b[33mwarning\x1b[0m\x1b[1m: hard linking files in the incremental compilation cache failed",
                CompileError,
            ),
        ] {
            assert_eq!(
                compile_outcome(exit_code, signal, stderr),
                expected,
                "exit {exit_code}, signal {signal:?}, stderr {stderr:?}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_signal_raised_by_the_compiler_is_a_crash() {
        for signal in [
            libc::SIGABRT,
            libc::SIGBUS,
            libc::SIGFPE,
            libc::SIGILL,
            libc::SIGSEGV,
            libc::SIGTRAP,
        ] {
            assert_eq!(
                compile_outcome(1, Some(signal), ""),
                CompileOutcome::Crash,
                "signal {signal}"
            );
        }
    }

    #[test]
    fn active_compile_error_keeps_the_lease_and_rustc_state() {
        let (_temp, _args, unit) = fixture();
        activate(&unit, 10);
        let lease = unit.try_active_at(12).unwrap();
        fs::create_dir(unit.rustc_dir.join("s-working")).unwrap();

        assert!(lease.finish_at(CompileOutcome::CompileError, 13));
        let state = read_state(&unit);
        assert_eq!(state.phase, Phase::Active);
        assert!(!state.in_flight);
        assert_eq!(
            state.active_leases, 1,
            "a failed compile still uses a lease"
        );
        assert_eq!(state.last_used_secs, 13);
        assert!(unit.rustc_dir.join("dep-graph.bin").is_file());
        assert!(unit.try_active_at(14).is_some());
    }

    #[test]
    fn failed_seed_restores_the_state_it_found() {
        for session_started in [false, true] {
            let (_temp, _args, unit) = fixture();
            teach(&unit, 100);
            let learned = fs::read(&unit.state_path).unwrap();
            let lease = unit
                .try_seed_at(
                    &cache_key("broken"),
                    &fields("stable", "source-b", "extern-a"),
                    120,
                )
                .unwrap();
            if session_started {
                fs::create_dir(unit.rustc_dir.join("s-working")).unwrap();
            }

            assert!(lease.finish_at(CompileOutcome::CompileError, 121));
            assert_eq!(fs::read(&unit.state_path).unwrap(), learned);
            assert!(unit.rustc_dir.is_dir());
            assert!(unit.try_active_at(122).is_none());
            let fixed = unit
                .try_seed_at(
                    &cache_key("fixed"),
                    &fields("stable", "source-c", "extern-a"),
                    123,
                )
                .expect("the fix seeds");
            assert_eq!(fixed.kind(), LeaseKind::Seed);
        }
    }

    #[test]
    fn failed_reseed_keeps_the_active_rustc_state() {
        let (_temp, _args, unit) = fixture();
        activate(&unit, 10);
        let mut exhausted = read_state(&unit);
        exhausted.active_leases = MAX_ACTIVE_LEASES;
        write_state(&unit, &exhausted);
        let saved = fs::read(&unit.state_path).unwrap();
        assert!(unit.try_active_at(11).is_none());

        let lease = unit
            .try_seed_at(
                &cache_key("third"),
                &fields("stable", "source-c", "extern-a"),
                20,
            )
            .unwrap();
        assert!(lease.finish_at(CompileOutcome::CompileError, 21));
        assert_eq!(fs::read(&unit.state_path).unwrap(), saved);
        assert!(unit.rustc_dir.join("dep-graph.bin").is_file());
    }

    #[test]
    fn immediate_compile_error_restores_metadata_and_keeps_rustc_state() {
        for learned in [false, true] {
            let (_temp, _args, unit) = fixture();
            if learned {
                teach(&unit, 10);
            }
            let before = fs::read(&unit.state_path).ok();
            let lease = unit.try_immediate_at(11).unwrap();
            fs::write(unit.rustc_dir.join("dep-graph.bin"), b"compiled").unwrap();

            assert!(lease.finish(CompileOutcome::CompileError));
            assert_eq!(fs::read(&unit.state_path).ok(), before);
            assert!(unit.rustc_dir.join("dep-graph.bin").is_file());
        }
    }

    #[test]
    fn abnormal_exit_resets_every_lane() {
        for kind in [LeaseKind::Active, LeaseKind::Seed, LeaseKind::Immediate] {
            let (_temp, _args, unit) = fixture();
            activate(&unit, 10);
            let lease = match kind {
                LeaseKind::Active => unit.try_active_at(12),
                LeaseKind::Seed => unit.try_seed_at(
                    &cache_key("third"),
                    &fields("stable", "source-c", "extern-a"),
                    12,
                ),
                LeaseKind::Immediate => unit.try_immediate_at(12),
            }
            .unwrap();
            assert_eq!(lease.kind(), kind);

            assert!(!lease.finish_at(CompileOutcome::Abnormal, 13));
            assert!(!unit.state_path.exists(), "{kind:?}");
            assert!(!unit.rustc_dir.exists(), "{kind:?}");
        }
    }

    #[test]
    fn cache_hit_reset_removes_state_and_rustc() {
        let (_temp, _args, unit) = fixture();
        activate(&unit, 10);
        assert!(unit.state_path.exists());
        assert!(unit.rustc_dir.exists());
        assert!(unit.reset());
        assert!(!unit.state_path.exists());
        assert!(!unit.rustc_dir.exists());
    }

    #[test]
    fn cache_hit_reset_removes_state_when_rustc_directory_is_missing() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        assert!(unit.state_path.exists());
        assert!(!unit.rustc_dir.exists());

        assert!(unit.reset());
        assert!(!unit.state_path.exists());
    }

    #[test]
    fn a_unit_remembers_where_its_sources_lie_without_their_dep_info() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 100);
        let lease = unit.try_immediate_at(101).unwrap();
        assert_eq!(lease.source_paths(None), SourcePaths::default());
        for (in_temp, leaves_checkout) in
            [(true, false), (true, true), (false, true), (false, false)]
        {
            let seen = SourcePaths {
                in_temp,
                leaves_checkout,
            };
            assert_eq!(lease.source_paths(Some(seen)), seen);
            assert_eq!(lease.source_paths(None), seen);
        }
    }

    #[test]
    fn a_changed_primary_source_can_prepare_only_a_learning_seed() {
        let (temp, _args, mut unit) = fixture();
        let source = temp.path().join("edited.rs");
        fs::write(&source, b"original").unwrap();
        unit.source_file = Some(source.clone());
        teach(&unit, 100);
        let original = fs::read(&unit.state_path).unwrap();
        assert!(unit.try_source_changed_seed().is_none());
        fs::write(&source, b"original").unwrap();
        assert!(unit.try_source_changed_seed().is_none());
        fs::write(&source, b"edited").unwrap();
        let lease = unit.try_source_changed_seed().unwrap();
        assert_eq!(lease.kind(), LeaseKind::Seed);
        assert!(
            unit.try_source_changed_seed().is_none(),
            "receiver lock is held"
        );
        assert!(lease.finish(CompileOutcome::CompileError));
        assert_eq!(fs::read(&unit.state_path).unwrap(), original);
        let lease = unit.try_source_changed_seed().unwrap();
        fs::write(unit.rustc_dir.join("graph"), b"imported").unwrap();
        assert!(lease.finish(CompileOutcome::Success));
        assert_eq!(read_state(&unit).phase, Phase::Active);
        assert!(
            unit.try_source_changed_seed().is_none(),
            "active lease limits still apply"
        );
        assert!(unit.reset());
        assert!(unit.try_source_changed_seed().is_none(), "no observation");
    }

    #[test]
    fn changed_source_cannot_borrow_busy_or_active_state_even_with_an_empty_graph() {
        for (phase, in_flight) in [
            (Phase::Learning, true),
            (Phase::Seed, true),
            (Phase::Active, false),
            (Phase::Active, true),
        ] {
            let (temp, _args, mut unit) = fixture();
            let source = temp.path().join("edited.rs");
            fs::write(&source, b"original").unwrap();
            unit.source_file = Some(source.clone());
            teach(&unit, 100);
            let mut state = read_state(&unit);
            state.phase = phase;
            state.in_flight = in_flight;
            write_state(&unit, &state);
            fs::create_dir(&unit.rustc_dir).unwrap();
            fs::write(source, b"edited").unwrap();
            let before = fs::read(&unit.state_path).unwrap();
            assert!(
                unit.try_source_changed_seed().is_none(),
                "{phase:?}, {in_flight}"
            );
            assert_eq!(fs::read(&unit.state_path).unwrap(), before);
        }
    }

    #[test]
    fn only_recorded_policy_state_can_seed() {
        let (_temp, _args, unit) = fixture();
        assert!(!unit.has_policy_state());
        assert!(
            unit.try_seed_at(
                &cache_key("second"),
                &fields("stable", "source-b", "extern-a"),
                101,
            )
            .is_none(),
            "without state no seed can run, so the compile need not wait for its key"
        );
        teach(&unit, 100);
        assert!(unit.has_policy_state());
        assert!(unit.reset());
        assert!(!unit.has_policy_state());
    }

    #[test]
    fn invalid_state_is_not_stored() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        let original = fs::read(&unit.state_path).unwrap();
        let mut invalid = read_state(&unit);
        invalid.schema += 1;

        assert!(!unit.store_state(&invalid, true));
        assert_eq!(fs::read(&unit.state_path).unwrap(), original);
    }

    #[test]
    fn state_validation_enforces_each_phase_invariant() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        let mut state = read_state(&unit);

        state.phase = Phase::Learning;
        state.observation = None;
        state.in_flight = false;
        assert!(!valid_state(&state, &unit.unit_key));
        state.in_flight = true;
        assert!(valid_state(&state, &unit.unit_key));
        state.observation = Some(
            KeyFingerprint {
                cache_key: cache_key("learning"),
                stable: cache_key("stable"),
                sources_externs: cache_key("dynamic"),
            }
            .at(10),
        );
        state.in_flight = false;
        assert!(valid_state(&state, &unit.unit_key));

        let digests: [fn(&mut DiskState) -> &mut Option<String>; 3] = [
            |s| &mut s.cached_sources,
            |s| &mut s.last_sources,
            |s| &mut s.cached_primary,
        ];
        for field in digests {
            *field(&mut state) = Some("not-hex".into());
            assert!(!valid_state(&state, &unit.unit_key));
            *field(&mut state) = Some(cache_key("sources"));
            assert!(valid_state(&state, &unit.unit_key));
        }

        state.phase = Phase::Seed;
        assert!(!valid_state(&state, &unit.unit_key));
        state.in_flight = true;
        assert!(valid_state(&state, &unit.unit_key));
        state.observation = None;
        assert!(!valid_state(&state, &unit.unit_key));

        state.phase = Phase::Active;
        state.active_leases = 0;
        assert!(!valid_state(&state, &unit.unit_key));
        state.observation = Some(
            KeyFingerprint {
                cache_key: cache_key("active"),
                stable: cache_key("stable"),
                sources_externs: cache_key("dynamic"),
            }
            .at(10),
        );
        state.active_leases = MAX_ACTIVE_LEASES;
        assert!(valid_state(&state, &unit.unit_key));
        state.active_leases = MAX_ACTIVE_LEASES + 1;
        assert!(!valid_state(&state, &unit.unit_key));
    }

    #[test]
    fn state_validation_rejects_each_invalid_observation_digest() {
        let (_temp, _args, unit) = fixture();
        teach(&unit, 10);
        let state = read_state(&unit);

        for field in ["cache", "stable", "dynamic", "primary_source"] {
            let mut invalid = state.clone();
            let observation = invalid.observation.as_mut().unwrap();
            match field {
                "cache" => observation.cache_key = "not-a-digest".into(),
                "stable" => observation.stable = "not-a-digest".into(),
                "dynamic" => observation.sources_externs = "not-a-digest".into(),
                "primary_source" => observation.primary_source = Some("not-a-digest".into()),
                _ => unreachable!(),
            }
            assert!(!valid_state(&invalid, &unit.unit_key), "accepted {field}");
        }
    }

    #[test]
    fn corrupt_or_interrupted_state_fails_closed() {
        for interrupted in [false, true] {
            let (_temp, _args, unit) = fixture();
            assert!(unit.ensure_layout());
            fs::create_dir(&unit.rustc_dir).unwrap();
            fs::write(unit.rustc_dir.join("partial"), b"bad").unwrap();
            if interrupted {
                let state = DiskState {
                    schema: STATE_SCHEMA,
                    unit_key: unit.unit_key.clone(),
                    phase: Phase::Learning,
                    observation: None,
                    active_leases: 0,
                    last_used_secs: 11,
                    in_flight: true,
                    cached_sources: None,
                    cached_primary: None,
                    last_sources: None,
                };
                fs::write(&unit.state_path, serde_json::to_vec(&state).unwrap()).unwrap();
            } else {
                fs::write(&unit.state_path, b"{not json").unwrap();
            }

            let lease = if interrupted {
                unit.try_immediate_at(12)
            } else {
                unit.try_active_at(12)
            };
            assert!(lease.is_none());
            // Lock/reset can fail transiently under host resource pressure.
            // Either cleanup completed, or the blocking marker remains;
            // partial rustc state must never survive without that marker.
            assert!(unit.state_path.exists() || !unit.rustc_dir.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn failed_rustc_cleanup_keeps_the_fail_closed_marker() {
        use std::os::unix::net::UnixListener;

        let (temp, _args, mut unit) = fixture();
        // Keep the socket path below the small sockaddr_un limit on macOS.
        unit.rustc_dir = temp.path().join("blocked-rustc-state");
        assert!(unit.ensure_layout());
        let lease = unit.try_immediate_at(10).unwrap();
        drop(lease);
        assert!(unit.state_path.exists());

        // A Unix socket is neither a regular file nor a directory, so the
        // conservative remover deliberately refuses it.
        fs::remove_dir(&unit.rustc_dir).unwrap();
        let _socket = UnixListener::bind(&unit.rustc_dir).unwrap();
        assert!(!reset_locked(&unit));
        assert!(unit.state_path.exists());
        assert!(unit.try_immediate_at(11).is_none());
    }

    /// An active unit leaves its edit loop through an observation, which
    /// removes its rustc state first. A removal that fails part-way, or that
    /// Ctrl-C cuts short, must not leave the old active state beside what
    /// remains: the next build would lease a partial session.
    #[cfg(unix)]
    #[test]
    fn a_failed_rustc_removal_never_leaves_a_leasable_state() {
        use std::os::unix::fs::PermissionsExt;
        // Root unlinks through mode 0500, which would void the simulation.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("skipping: running as root, chmod 0500 does not deny unlinks");
            return;
        }
        let (_temp, _args, unit) = fixture();
        activate(&unit, 10);
        let stuck = unit.rustc_dir.join("s-stuck");
        fs::create_dir(&stuck).unwrap();
        fs::write(stuck.join("work-product.o"), b"object").unwrap();
        fs::set_permissions(&stuck, fs::Permissions::from_mode(0o500)).unwrap();

        let observed = unit.observe_build_at(
            &cache_key("hit"),
            &fields("stable", "source-c", "extern-a"),
            12,
        );
        let leased = unit.try_active_at(13);
        fs::set_permissions(&stuck, fs::Permissions::from_mode(0o700)).unwrap();

        assert!(!observed, "the removal failed, so nothing was observed");
        assert!(
            nonempty_real_directory(&unit.rustc_dir),
            "the simulation must leave part of the rustc state behind"
        );
        assert!(
            leased.is_none(),
            "a partial rustc directory must not be leased"
        );
    }

    /// Without its in-flight marker a reset removes nothing, so a removal cut
    /// short can never leave part of the rustc state beside an active state.
    #[cfg(unix)]
    #[test]
    fn a_reset_that_cannot_mark_the_unit_removes_nothing() {
        use std::os::unix::fs::PermissionsExt;
        // Root writes through mode 0500, which would void the simulation.
        if unsafe { libc::geteuid() } == 0 {
            eprintln!("skipping: running as root, chmod 0500 does not deny writes");
            return;
        }
        let (_temp, _args, unit) = fixture();
        activate(&unit, 10);
        let active = fs::read(&unit.state_path).unwrap();
        // The marker is written through a temporary file beside state.json.
        // rustc/ itself stays writable.
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o500)).unwrap();
        let observed = unit.observe_build_at(
            &cache_key("hit"),
            &fields("stable", "source-c", "extern-a"),
            12,
        );
        fs::set_permissions(&unit.unit_dir, fs::Permissions::from_mode(0o700)).unwrap();

        assert!(!observed, "the marker failed, so nothing was observed");
        assert_eq!(fs::read(&unit.state_path).unwrap(), active);
        assert!(
            unit.rustc_dir.join("dep-graph.bin").is_file(),
            "rustc/ must stay whole beside the state it belongs to"
        );
        let lease = unit
            .try_active_at(13)
            .expect("a whole rustc directory may still be leased");
        assert!(lease.finish_at(CompileOutcome::Success, 14));
    }

    /// Every lease treats a state path that is not a regular file as corrupt,
    /// so a reset removes it, and any rustc state, without a marker.
    #[test]
    fn a_reset_removes_a_state_path_that_is_not_a_file() {
        for rustc_state in [false, true] {
            let (_temp, _args, unit) = fixture();
            assert!(unit.ensure_layout());
            fs::create_dir(&unit.state_path).unwrap();
            if rustc_state {
                fs::create_dir(&unit.rustc_dir).unwrap();
                fs::write(unit.rustc_dir.join("dep-graph.bin"), b"old").unwrap();
            }
            assert!(unit.reset(), "rustc state: {rustc_state}");
            assert!(!path_exists(&unit.state_path), "rustc state: {rustc_state}");
            assert!(!path_exists(&unit.rustc_dir), "rustc state: {rustc_state}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_managed_paths_fail_closed() {
        use std::os::unix::fs::symlink;

        let (_temp, args, unit) = fixture();
        let incremental = args.incremental.as_ref().unwrap();
        fs::remove_dir(incremental).unwrap();
        symlink("elsewhere", incremental).unwrap();
        assert!(AdaptiveUnit::eligible(&args, b"").is_none());

        fs::remove_file(incremental).unwrap();
        fs::create_dir(incremental).unwrap();
        let auto_root = unit.unit_dir.parent().unwrap().parent().unwrap();
        symlink("elsewhere", auto_root).unwrap();
        assert!(unit.try_immediate_at(10).is_none());
    }

    #[test]
    fn invalid_fingerprint_data_cannot_train_policy() {
        let (_temp, _args, unit) = fixture();
        assert!(!unit.observe_build_at("short", &fields("a", "b", "c"), 1));
        assert!(key_fingerprint("short", &fields("a", "b", "c")).is_none());
        assert!(key_fingerprint(&cache_key("ok"), &BTreeMap::new()).is_none());
        assert!(
            key_fingerprint(
                &cache_key("ok"),
                &BTreeMap::from([("sources".to_string(), "only".to_string())]),
            )
            .is_none()
        );
    }

    #[test]
    fn compiler_metadata_contributes_to_unit_identity() {
        let (temp, mut args, unit) = fixture();
        let compiler = temp.path().join("rustc");
        fs::write(&compiler, b"one").unwrap();
        args.rustc = compiler.clone();
        let first = unit_key(&args, &unit.original_incremental, b"");

        fs::write(&compiler, b"different length").unwrap();
        let second = unit_key(&args, &unit.original_incremental, b"");
        assert_ne!(first, second);
    }

    #[test]
    fn stripping_incremental_flags_preserves_every_other_argument() {
        for (input, expected) in [
            (
                &["-Cincremental=first", "--crate-name", "sample"][..],
                &["--crate-name", "sample"][..],
            ),
            (
                &["--codegen=incremental=second", "--crate-name", "sample"][..],
                &["--crate-name", "sample"][..],
            ),
            (
                &["-C", "incremental=third", "--crate-name", "sample"][..],
                &["--crate-name", "sample"][..],
            ),
            (
                &["--codegen", "incremental=fourth", "--crate-name", "sample"][..],
                &["--crate-name", "sample"][..],
            ),
            (
                &["--cfg", "incremental=kept", "sentinel"][..],
                &["--cfg", "incremental=kept", "sentinel"][..],
            ),
            (
                &["-C", "opt-level=2", "sentinel"][..],
                &["-C", "opt-level=2", "sentinel"][..],
            ),
        ] {
            let args: Vec<String> = input.iter().map(|arg| (*arg).to_owned()).collect();
            assert_eq!(strip_incremental(&args), expected, "input: {input:?}");
        }
    }

    #[test]
    fn path_and_digest_guards_reject_each_invalid_shape() {
        let temp = tempfile::tempdir().unwrap();
        let regular = temp.path().join("regular");
        let directory = temp.path().join("directory");
        let missing = temp.path().join("missing");
        fs::write(&regular, b"file").unwrap();
        fs::create_dir(&directory).unwrap();

        assert!(!unsafe_file(&regular));
        assert!(unsafe_file(&directory));
        assert!(!unsafe_file(&missing));
        assert!(definitely_missing(&missing));
        assert!(ensure_real_directory(&missing));
        assert!(real_directory(&missing));
        assert!(!definitely_missing(&missing));
        assert!(
            ensure_real_directory(&missing),
            "a directory that already exists, as when another build created it first, counts"
        );
        assert!(!ensure_real_directory(&regular));

        assert!(safe_absolute_path(&regular));
        assert!(!safe_absolute_path(Path::new("relative/path")));
        assert!(!safe_absolute_path(&temp.path().join("a/../b")));

        assert!(valid_hex_digest(&"a".repeat(64)));
        assert!(!valid_hex_digest("a"));
        assert!(!valid_hex_digest(&format!("{}g", "a".repeat(63))));
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let observed = now_secs();
        let after = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!((before..=after).contains(&observed));

        assert!(remove_path_safely(&regular));
        assert!(remove_path_safely(&directory));
        assert!(!regular.exists());
        assert!(!directory.exists());
        assert!(remove_path_safely(&regular));
        assert!(!remove_path_safely(Path::new("\0")));
    }

    #[cfg(unix)]
    #[test]
    fn managed_symlinks_are_removed_without_following_them() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target");
        let link = temp.path().join("link");
        fs::write(&target, b"keep").unwrap();
        symlink(&target, &link).unwrap();

        assert!(unsafe_file(&link));
        assert!(remove_path_safely(&link));
        assert!(!link.exists());
        assert_eq!(fs::read(&target).unwrap(), b"keep");
    }
}
