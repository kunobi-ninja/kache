//! Build sessions and miss causes for the monitor.
//!
//! The event log is one flat stream across every workspace and every
//! `cargo build` on the machine. A person watching it wants two things the
//! stream does not give directly: "which build is this row from" and "why did
//! that build miss". This module answers both as pure functions over the
//! events the monitor already holds, so `tui` only renders.
//!
//! # Sessions
//!
//! A session is one build: every event sharing a `session_id` (minted per
//! build by the wrapper, kunobi-ninja/kache#583). Events without one, from
//! older wrappers or non-cargo invocations, are grouped the way `kache report`
//! groups them: by build root, split wherever the root sat idle for at least
//! the wrapper's own session timeout.
//!
//! # Causes
//!
//! A miss row says what happened; the cause says why, using what the wrapper
//! recorded on the event. Precedence follows `kache why-miss`: a failed store
//! or a rejected lookup outranks everything, because either is a caching
//! failure to act on. Below that, a recorded dependency cascade names the
//! crate that actually changed (`miss_chain`), so forty downstream misses read
//! as one line. Then the crate's own changed key groups, then "no earlier
//! compile in the loaded history", and last "unexplained", which is what the
//! monitor says when the wrapper recorded nothing it could reason from.
//!
//! Everything here describes the loaded history, never more: with `--since`
//! the history starts at the cutoff, and the wording says so.

use crate::events::{BuildEvent, EventResult};
use crate::miss_chain;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

/// How long after its last event a session with nothing in flight still
/// counts as live. Long enough to bridge cargo's own gaps between compiles,
/// short enough that a finished build stops claiming the top row.
pub(crate) const LIVE_GRACE: Duration = Duration::from_secs(30);

/// The most misses one session's cause analysis walks. The cascade walk is
/// per miss and scans history, so a 3,000-crate cold build must not stall
/// the draw loop; the analysis says when it was capped.
pub(crate) const MAX_ANALYZED_MISSES: usize = 400;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionState {
    Live,
    Finished,
}

impl SessionState {
    pub(crate) fn label(self) -> &'static str {
        match self {
            SessionState::Live => "running",
            SessionState::Finished => "done",
        }
    }
}

/// Per-session counts and timings. Everything a row or a cost strip shows.
/// Sums saturate: a corrupt event with an absurd duration must not take the
/// monitor down, and a saturated total is visibly wrong rather than wrapped.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Tally {
    pub hits: u64,
    pub misses: u64,
    pub dups: u64,
    /// Passthroughs that were real compiles kache declined to cache.
    pub passthroughs: u64,
    /// Passthroughs that were queries (`--print`, `-vV`, `cc -###`), not
    /// compiles. Counted apart so they never read as a caching failure.
    pub probes: u64,
    pub skipped: u64,
    pub errors: u64,
    /// Compile time the hits did not have to spend (the entry's recorded
    /// compile cost).
    pub saved_ms: u64,
    /// Compile time spent in misses and dups.
    pub miss_ms: u64,
    /// Time kache itself spent around the compiler on lookups: the whole of
    /// a hit, and everything but the compile of a miss or dup. Passthroughs
    /// carry no compile timing, so they are left out rather than counted as
    /// pure overhead.
    pub overhead_ms: u64,
    /// Summed invocation time of those same lookups, the denominator for the
    /// overhead share. Invocations overlap under `-j`, so this is not the
    /// build's wall time.
    pub lookup_elapsed_ms: u64,
    pub reflinked_bytes: u64,
    pub hardlinked_bytes: u64,
    pub copied_bytes: u64,
}

/// Outcomes that consulted the cache: the only ones a hit rate, an overhead
/// share, or a chronic-miss count may be built from.
fn is_lookup(event: &BuildEvent) -> bool {
    matches!(
        crate::events::cache_outcome(event),
        EventResult::LocalHit
            | EventResult::PrefetchHit
            | EventResult::RemoteHit
            | EventResult::Miss
            | EventResult::Dup
    )
}

fn is_miss(event: &BuildEvent) -> bool {
    matches!(
        crate::events::cache_outcome(event),
        EventResult::Miss | EventResult::Dup
    )
}

impl Tally {
    pub(crate) fn add(&mut self, event: &BuildEvent) {
        match crate::events::cache_outcome(event) {
            EventResult::LocalHit | EventResult::PrefetchHit | EventResult::RemoteHit => {
                self.hits = self.hits.saturating_add(1);
                self.saved_ms = self.saved_ms.saturating_add(event.compile_time_ms);
            }
            EventResult::Miss => {
                self.misses = self.misses.saturating_add(1);
                self.miss_ms = self
                    .miss_ms
                    .saturating_add(crate::events::miss_compile_ms(event));
            }
            EventResult::Dup => {
                self.dups = self.dups.saturating_add(1);
                self.miss_ms = self
                    .miss_ms
                    .saturating_add(crate::events::miss_compile_ms(event));
            }
            EventResult::Passthrough if is_probe(event) => {
                self.probes = self.probes.saturating_add(1);
            }
            EventResult::Passthrough => {
                self.passthroughs = self.passthroughs.saturating_add(1);
            }
            EventResult::Skipped => self.skipped = self.skipped.saturating_add(1),
            EventResult::Error => self.errors = self.errors.saturating_add(1),
        }
        if is_lookup(event) {
            self.overhead_ms = self.overhead_ms.saturating_add(event.overhead_ms());
            self.lookup_elapsed_ms = self.lookup_elapsed_ms.saturating_add(event.elapsed_ms);
        }
        self.reflinked_bytes = self.reflinked_bytes.saturating_add(event.reflinked_bytes);
        self.hardlinked_bytes = self.hardlinked_bytes.saturating_add(event.hardlinked_bytes);
        self.copied_bytes = self.copied_bytes.saturating_add(event.copied_bytes);
    }

    /// Misses and dups together: compiles that entered the cache and lost.
    pub(crate) fn compiled(&self) -> u64 {
        self.misses.saturating_add(self.dups)
    }

    /// Lookups that hit, over lookups alone. Passthroughs and probes never
    /// consulted the cache, so they are not in the denominator; folding them
    /// in would report a number no cache could move.
    #[cfg(test)]
    pub(crate) fn hit_rate(&self) -> Option<f64> {
        let lookups = self.hits.saturating_add(self.compiled());
        (lookups > 0).then(|| self.hits as f64 * 100.0 / lookups as f64)
    }

    pub(crate) fn restored_bytes(&self) -> u64 {
        self.reflinked_bytes
            .saturating_add(self.hardlinked_bytes)
            .saturating_add(self.copied_bytes)
    }

    /// Share of restored bytes that were physically copied, as a percentage.
    /// Anything much above zero on a CoW filesystem is worth a look.
    pub(crate) fn copy_share(&self) -> Option<f64> {
        let total = self.restored_bytes();
        (total > 0).then(|| self.copied_bytes as f64 * 100.0 / total as f64)
    }

    /// kache's own time as a share of the lookups' summed invocation time,
    /// as a percentage.
    pub(crate) fn overhead_share(&self) -> Option<f64> {
        (self.lookup_elapsed_ms > 0)
            .then(|| self.overhead_ms as f64 * 100.0 / self.lookup_elapsed_ms as f64)
    }
}

/// One build, as far as the events show it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Session {
    /// Stable identity across redraws: `id:<session_id>` for a recorded
    /// session, `inferred:<root>:<ordinal>` for one grouped by idle gap. The
    /// prefixes keep the two from ever colliding.
    pub key: String,
    pub root: String,
    /// Grouped by idle gap rather than by a recorded id.
    pub inferred: bool,
    pub started: jiff::Timestamp,
    pub last_activity: jiff::Timestamp,
    /// Indices into the monitor's event list, in log order.
    pub events: Vec<usize>,
    pub tally: Tally,
    pub state: SessionState,
}

impl Session {
    /// The last path component of the root, which is what a reader
    /// recognizes; the whole root when there is no component to take.
    pub(crate) fn workspace_name(&self) -> &str {
        if self.root.is_empty() {
            return "(unknown root)";
        }
        std::path::Path::new(&self.root)
            .file_name()
            .and_then(std::ffi::OsStr::to_str)
            .filter(|name| !name.is_empty())
            .unwrap_or(&self.root)
    }

    /// The recorded session id behind the key.
    #[cfg(test)]
    pub(crate) fn recorded_id(&self) -> Option<&str> {
        self.key.strip_prefix("id:")
    }

    /// The newest event index, the tie-breaker for "newest first".
    fn last_index(&self) -> usize {
        self.events.last().copied().unwrap_or(0)
    }
}

fn is_probe(event: &BuildEvent) -> bool {
    matches!(event.result, EventResult::Passthrough)
        && event
            .passthrough_reason
            .split('|')
            .next()
            .unwrap_or("")
            .trim()
            == "not-a-compile"
}

fn event_start(event: &BuildEvent) -> jiff::Timestamp {
    let elapsed = i64::try_from(event.elapsed_ms).unwrap_or(i64::MAX);
    event
        .ts
        .checked_sub(jiff::SignedDuration::from_millis(elapsed))
        .unwrap_or(event.ts)
}

/// Group `events` into sessions, newest first with running builds on top.
/// [`group`] and [`refresh_state`] in one call; the monitor calls the two
/// apart so it can skip the regrouping on ticks where the log did not grow.
#[cfg(test)]
pub(crate) fn group_sessions(
    events: &[BuildEvent],
    now: jiff::Timestamp,
    live_roots: &HashSet<String>,
    idle_gap: Duration,
) -> Vec<Session> {
    let mut sessions = group(events, idle_gap);
    refresh_state(&mut sessions, now, live_roots);
    sessions
}

/// Group `events` into sessions, in order of first appearance and with no
/// state yet. Depends on the events alone, so the caller can keep the result
/// while the log does not grow and only [`refresh_state`] it each tick.
///
/// `idle_gap` splits inferred sessions; pass the wrapper's own session
/// timeout so the monitor and `kache report` agree on what one build is.
pub(crate) fn group(events: &[BuildEvent], idle_gap: Duration) -> Vec<Session> {
    let mut sessions: Vec<Session> = Vec::new();
    let mut by_id: HashMap<&str, usize> = HashMap::new();
    let mut inferred_by_root: HashMap<&str, usize> = HashMap::new();
    let idle_gap = jiff::SignedDuration::try_from(idle_gap).unwrap_or(jiff::SignedDuration::MAX);

    for (index, event) in events.iter().enumerate() {
        let slot = if !event.session_id.is_empty() {
            *by_id.entry(event.session_id.as_str()).or_insert_with(|| {
                sessions.push(Session {
                    key: format!("id:{}", event.session_id),
                    root: event.root.clone(),
                    inferred: false,
                    started: event_start(event),
                    last_activity: event.ts,
                    events: Vec::new(),
                    tally: Tally::default(),
                    state: SessionState::Finished,
                });
                sessions.len() - 1
            })
        } else {
            let current = inferred_by_root.get(event.root.as_str()).copied();
            match current {
                // Same rule as `kache report`: a gap of at least the timeout
                // is a new build. A backwards timestamp (clock step) joins
                // the current session rather than opening a phantom one.
                Some(slot) if event.ts.duration_since(sessions[slot].last_activity) < idle_gap => {
                    slot
                }
                _ => {
                    // The key carries the session's ordinal, so two
                    // idle-split sessions of one root never collide, and it
                    // stays stable while the log only grows.
                    let ordinal = sessions.len();
                    sessions.push(Session {
                        key: format!("inferred:{}:{ordinal}", event.root),
                        root: event.root.clone(),
                        inferred: true,
                        started: event_start(event),
                        last_activity: event.ts,
                        events: Vec::new(),
                        tally: Tally::default(),
                        state: SessionState::Finished,
                    });
                    inferred_by_root.insert(event.root.as_str(), sessions.len() - 1);
                    sessions.len() - 1
                }
            }
        };
        let session = &mut sessions[slot];
        session.events.push(index);
        session.tally.add(event);
        session.started = session.started.min(event_start(event));
        session.last_activity = session.last_activity.max(event.ts);
        // A recorded id can outlive a root change only in a broken log; the
        // first root wins and later ones are ignored rather than flapping.
        if session.root.is_empty() {
            session.root = event.root.clone();
        }
    }
    sessions
}

/// Decide which sessions are live and sort them: running builds first, then
/// newest activity first, ties broken by log position.
///
/// `live_roots` are the build roots with a compile in flight right now (the
/// daemon registry or tailed heartbeats). A root names a tree, not a build,
/// so it can only keep the root's newest session live; it never revives an
/// older build of the same tree. Only time between the last event and `now`
/// counts as recent: an event stamped in the future is a clock problem, not
/// a running build.
pub(crate) fn refresh_state(
    sessions: &mut [Session],
    now: jiff::Timestamp,
    live_roots: &HashSet<String>,
) {
    // Owned keys: the map outlives the shared borrow it is built from.
    let mut newest_by_root: HashMap<String, usize> = HashMap::new();
    for session in sessions.iter() {
        if session.root.is_empty() {
            continue;
        }
        let last = session.last_index();
        newest_by_root
            .entry(session.root.clone())
            .and_modify(|newest| *newest = (*newest).max(last))
            .or_insert(last);
    }
    let grace = jiff::SignedDuration::try_from(LIVE_GRACE).unwrap_or(jiff::SignedDuration::MAX);
    for session in sessions.iter_mut() {
        let age = now.duration_since(session.last_activity);
        let recent = age >= jiff::SignedDuration::ZERO && age < grace;
        let compiling = live_roots.contains(&session.root)
            && newest_by_root.get(&session.root) == Some(&session.last_index());
        session.state = if recent || compiling {
            SessionState::Live
        } else {
            SessionState::Finished
        };
    }
    // The build somebody is watching is the reason they opened the monitor.
    sessions.sort_by(|a, b| {
        (a.state != SessionState::Live)
            .cmp(&(b.state != SessionState::Live))
            .then_with(|| b.last_activity.cmp(&a.last_activity))
            .then_with(|| b.last_index().cmp(&a.last_index()))
            .then_with(|| a.key.cmp(&b.key))
    });
}

/// Why a miss missed, in `why-miss` precedence.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Cause {
    /// `Store::put` failed after the compile (kunobi-ninja/kache#629). The
    /// output was built and not cached.
    StoreFailed(String),
    /// The compile finished but its output was ineligible for storage.
    StoreDeclined(String),
    /// An entry for this exact key existed but could not serve the
    /// invocation (kunobi-ninja/kache#655).
    LookupRejected(String),
    /// The exact key was stored or served earlier, so nothing in its inputs
    /// changed: the entry was evicted, or never reached this machine.
    Evicted,
    /// Downstream of dependencies whose artifacts changed; `root` names the
    /// crates at the bottom of the cascade, resolved ones first
    /// (kunobi-ninja/kache#609). `complete` is false when the walk was cut
    /// short or left a branch unresolved, so the names are contributors,
    /// not the whole story.
    Downstream { root: String, complete: bool },
    /// This crate's own key inputs changed; the groups that moved.
    OwnInputs(Vec<String>),
    /// The first build of this crate in its tree, whose own key inputs differ
    /// from the same unit built in another checkout (`baseline_root`). Two
    /// checkouts of one commit hash the same inputs, so for them each group
    /// here carries a path or a timestamp that came from the checkout.
    OtherCheckout {
        groups: Vec<String>,
        baseline_root: String,
    },
    /// The unit was built before under another Cargo file-name hash, in
    /// another tree (`baseline_root`) or, without one, in this tree. Every
    /// crate above one with another name gets another name too, so they share
    /// this cause. `other_groups` are inputs that differ besides.
    OtherFileName {
        baseline_root: Option<String>,
        other_groups: Vec<String>,
    },
    /// No earlier compile of this crate in this build tree is in the loaded
    /// history. A cold cache or the `--since` cutoff; the events cannot tell.
    NoHistory,
    /// The crate compiled in this build tree before, but never as this Cargo
    /// unit. Cargo gives a crate a new unit (`-C extra-filename`) when its
    /// dependencies, features, profile or target change, and every crate
    /// built on it gets one too, so there is no earlier compile to diff.
    NewUnit,
    /// A C or C++ compile of an object the same Kache version compiled before
    /// under another key. Its events do not record which input changed.
    CcInputs,
    /// A C or C++ compile of a file compiled before, with no earlier compile
    /// that is certain to be of the same object by the same Kache version.
    CcInconclusive,
    /// What was recorded does not explain the miss: the last compile of the
    /// unit recorded no details or had the same key, or there is no unit id or
    /// build tree to find it by.
    NoRecordedDiff,
    /// Earlier compiles exist but this one recorded no details to compare:
    /// recording was off, the event predates it, or Kache records none for
    /// this kind of compile.
    Unexplained,
}

impl Cause {
    /// One line a reader can act on.
    pub(crate) fn describe(&self) -> String {
        match self {
            Cause::StoreDeclined(reason) => format!("store declined: {reason}"),
            Cause::StoreFailed(reason) => format!("compiled but not cached: {reason}"),
            Cause::LookupRejected(reason) => format!("entry rejected at lookup: {reason}"),
            Cause::Evicted => {
                "built before with this exact key, but the entry was gone".to_string()
            }
            Cause::Downstream {
                root,
                complete: true,
            } => format!("downstream of {root}"),
            Cause::Downstream {
                root,
                complete: false,
            } => format!("downstream of {root} (and more; cascade not fully resolved)"),
            Cause::OwnInputs(groups) => {
                format!("own inputs changed: {}", group_names(groups))
            }
            Cause::OtherCheckout {
                groups,
                baseline_root,
            } => format!(
                "differs from the build in {baseline_root}: {}",
                group_names(groups)
            ),
            Cause::OtherFileName {
                baseline_root,
                other_groups,
            } => {
                let mut words = match baseline_root {
                    Some(root) => {
                        format!("Cargo's file-name hash differs from the build in {root}")
                    }
                    None => "Cargo's file-name hash differs from an earlier build of this tree"
                        .to_string(),
                };
                if !other_groups.is_empty() {
                    words.push_str("; also differs: ");
                    words.push_str(&group_names(other_groups));
                }
                words
            }
            Cause::NoHistory => "no earlier compile in the loaded history".to_string(),
            Cause::NewUnit => {
                "first compile of this Cargo unit: dependencies, features, profile, version, rustflags or command differ".to_string()
            }
            Cause::CcInputs => {
                "C or C++ object compiled before under another key".to_string()
            }
            Cause::NoRecordedDiff | Cause::CcInconclusive => {
                "no input change found in recorded details".to_string()
            }
            Cause::Unexplained => "miss details were not recorded".to_string(),
        }
    }

    /// Whether the cause leaves the miss without an explanation.
    pub(crate) fn is_unexplained(&self) -> bool {
        matches!(
            self,
            Cause::Unexplained | Cause::NoRecordedDiff | Cause::CcInconclusive
        )
    }

    /// Whether the cause is a caching failure rather than a changed input:
    /// something to fix, not something that changed.
    pub(crate) fn is_failure(&self) -> bool {
        matches!(
            self,
            Cause::StoreFailed(_) | Cause::LookupRejected(_) | Cause::Evicted
        )
    }
}

/// The group the wrapper records when the keys differ but no recorded group
/// does. The key salt, extra inputs and configured environment variables are
/// folded in after the groups.
pub(crate) const SALT_OR_EXTRA_INPUTS: &str = "salt_or_extra_inputs";

/// Key input groups on one line, by their recorded names except the one that
/// is not a group.
pub(crate) fn group_names(groups: &[String]) -> String {
    let names: Vec<&str> = groups
        .iter()
        .map(|group| match group.as_str() {
            SALT_OR_EXTRA_INPUTS => "an input outside the recorded groups",
            other => other,
        })
        .collect();
    names.join(", ")
}

/// Misses sharing one cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CauseGroup {
    pub cause: Cause,
    pub count: usize,
    /// Compile time these misses cost.
    pub compile_ms: u64,
    /// Up to three crate names, in log order, so the group is recognizable.
    /// `kache --json explain` reports these as `crates`.
    pub examples: Vec<String>,
    /// Up to three crate names, costliest first (log order on a tie), for
    /// the human reports.
    pub costliest_examples: Vec<String>,
}

/// Passthroughs sharing one reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PassthroughGroup {
    pub kind: String,
    pub reason: String,
    pub count: usize,
    pub probe: bool,
    pub fixed_in: Option<&'static str>,
}

impl PassthroughGroup {
    pub(crate) fn words(&self) -> String {
        self.fixed_in.map_or_else(
            || passthrough_words(&format!("{}|{}", self.kind, self.reason)),
            fixed_bug_words,
        )
    }
}

/// A crate that keeps missing across builds of the same tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Chronic {
    pub crate_name: String,
    /// Builds in which it missed, over builds in which it was looked up.
    pub missed: usize,
    pub seen: usize,
    /// Its latest lookup in the loaded history ended in a store failure.
    pub last_store_failed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Analysis {
    pub causes: Vec<CauseGroup>,
    pub passthroughs: Vec<PassthroughGroup>,
    pub chronic: Vec<Chronic>,
    pub misses_total: usize,
    pub misses_analyzed: usize,
    /// Some miss in the session (analyzed or not) carried dependency
    /// digests, so cascade roots were possible. When false and there were
    /// misses, the reader should be told what recording is missing.
    pub cascade_recorded: bool,
    pub unrecorded_rustc: usize,
    /// The crate whose analyzed miss cost the most compile time, the first
    /// one in log order on a tie.
    pub costliest: Option<String>,
}

/// Explain the selected session's misses and passthroughs.
///
/// `events` is the monitor's whole list, in log order, because the cascade
/// walk and the history test both look at events before the session.
/// `sessions` is every session, for the chronic-miss count.
pub(crate) fn analyze_session(
    events: &[BuildEvent],
    session: &Session,
    sessions: &[Session],
) -> Analysis {
    let misses: Vec<usize> = session
        .events
        .iter()
        .copied()
        .filter(|&i| is_miss(&events[i]))
        .collect();
    let misses_total = misses.len();
    let cascade_recorded = misses.iter().any(|&i| events[i].key_externs_recorded);
    // Newest misses are the ones a reader is looking at; when capped, keep
    // those and drop the oldest.
    let analyzed: Vec<usize> = misses
        .iter()
        .copied()
        .skip(misses_total.saturating_sub(MAX_ANALYZED_MISSES))
        .collect();

    let history = History::of(events);

    let mut unrecorded_rustc = 0;
    let mut groups: BTreeMap<Cause, (CauseGroup, Vec<(String, u64)>)> = BTreeMap::new();
    for &index in &analyzed {
        let event = &events[index];
        let cause = cause_of(events, index, &history);
        // Only rustc records key groups even with explain_miss off.
        // Build script runs and rustdoc leave them empty.
        if cause == Cause::Unexplained && !event.key_fields.is_empty() {
            unrecorded_rustc += 1;
        }
        let (group, crates) = groups.entry(cause.clone()).or_insert_with(|| {
            (
                CauseGroup {
                    cause,
                    count: 0,
                    compile_ms: 0,
                    examples: Vec::new(),
                    costliest_examples: Vec::new(),
                },
                Vec::new(),
            )
        });
        group.count += 1;
        let compile_ms = crate::events::miss_compile_ms(event);
        group.compile_ms = group.compile_ms.saturating_add(compile_ms);
        add_crate_cost(crates, &event.crate_name, compile_ms);
    }
    let mut causes: Vec<CauseGroup> = groups
        .into_values()
        .map(|(mut group, crates)| {
            group.examples = crates
                .iter()
                .take(3)
                .map(|(name, _)| name.clone())
                .collect();
            group.costliest_examples = costliest_names(crates, 3);
            group
        })
        .collect();
    sort_costliest_first(&mut causes);
    let costliest = costliest_miss(analyzed.iter().map(|&index| &events[index]));

    let mut passes = BTreeMap::new();
    for &index in &session.events {
        let event = &events[index];
        if !matches!(event.result, EventResult::Passthrough) {
            continue;
        }
        let (kind, reason) = passthrough_parts(&event.passthrough_reason);
        let fixed_in = passthrough_fixed_in(&event.passthrough_reason, &event.version);
        let key = match fixed_in {
            Some(version) => ("", "", Some(version)),
            None => (kind, reason, None),
        };
        let group = passes
            .entry((key.0.to_string(), key.1.to_string(), key.2))
            .or_insert_with(|| PassthroughGroup {
                kind: kind.to_string(),
                reason: reason.to_string(),
                count: 0,
                probe: is_probe(event),
                fixed_in,
            });
        group.count += 1;
    }
    let mut passthroughs: Vec<PassthroughGroup> = passes.into_values().collect();
    // Real compiles before probes, then most frequent first: the reason worth
    // acting on is the common one that was a compile.
    passthroughs.sort_by(|a, b| {
        a.probe
            .cmp(&b.probe)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.reason.cmp(&b.reason))
    });

    Analysis {
        causes,
        passthroughs,
        chronic: chronic_misses(events, sessions, &session.root),
        misses_total,
        misses_analyzed: analyzed.len(),
        cascade_recorded,
        unrecorded_rustc,
        costliest,
    }
}

/// Add one miss's compile time to its crate's running total, keeping the
/// crates in the order they first missed.
fn add_crate_cost(crates: &mut Vec<(String, u64)>, name: &str, compile_ms: u64) {
    match crates.iter_mut().find(|(crate_name, _)| crate_name == name) {
        Some((_, total)) => *total = total.saturating_add(compile_ms),
        None => crates.push((name.to_string(), compile_ms)),
    }
}

/// The `n` costliest crate names, keeping log order on a tie.
fn costliest_names(mut crates: Vec<(String, u64)>, n: usize) -> Vec<String> {
    crates.sort_by_key(|(_, compile_ms)| std::cmp::Reverse(*compile_ms));
    crates.into_iter().take(n).map(|(name, _)| name).collect()
}

/// Cause groups by the compile time they cost, then by count.
pub(crate) fn sort_costliest_first(causes: &mut [CauseGroup]) {
    causes.sort_by(|a, b| {
        b.compile_ms
            .cmp(&a.compile_ms)
            .then_with(|| b.count.cmp(&a.count))
            .then_with(|| a.cause.cmp(&b.cause))
    });
}

/// The crate of the miss that cost the most compile time; the first one on
/// a tie.
fn costliest_miss<'a>(misses: impl Iterator<Item = &'a BuildEvent>) -> Option<String> {
    let mut costliest: Option<&BuildEvent> = None;
    for miss in misses {
        if costliest.is_none_or(|best| {
            crate::events::miss_compile_ms(miss) > crate::events::miss_compile_ms(best)
        }) {
            costliest = Some(miss);
        }
    }
    costliest.map(|miss| miss.crate_name.clone())
}

/// The `kind|detail` split kache writes into passthrough reasons, with the
/// legacy `refused: ...` form mapped to an empty kind.
pub(crate) fn passthrough_parts(reason: &str) -> (&str, &str) {
    let reason = reason.trim();
    if reason.is_empty() {
        return ("", "unknown");
    }
    match reason.split_once('|') {
        Some((kind, detail)) => (kind.trim(), detail.trim()),
        None => ("", reason.strip_prefix("refused: ").unwrap_or(reason)),
    }
}

/// A passthrough reason in one line: `kind: detail`, or plain words for a
/// reason that has no kind.
pub(crate) fn passthrough_words(reason: &str) -> String {
    if let Some(bug) = known_bug(reason) {
        let (kind, _) = passthrough_parts(reason);
        return if kind.is_empty() {
            bug.current_words.to_string()
        } else {
            format!("{kind}: {}", bug.current_words)
        };
    }
    crate::report::uncached_reason_words(reason)
}

struct KnownBug {
    prefix: &'static str,
    current_words: &'static str,
    description: &'static str,
    recovery: &'static str,
    fixed_in: &'static str,
    fixed_version: semver::Version,
}

static KNOWN_BUGS: std::sync::LazyLock<[KnownBug; 1]> = std::sync::LazyLock::new(|| {
    let fixed_in = "2.0.0-rc.3";
    [KnownBug {
        prefix: "build-script cache bypassed: no such column: prediction_json in ",
        current_words: "build-script cache bypassed: incompatible prediction metadata in the cache index",
        description: "prediction metadata migration failed",
        recovery: "predictions rebuild automatically",
        fixed_in,
        fixed_version: semver::Version::parse(fixed_in).unwrap(),
    }]
});

fn known_bug(reason: &str) -> Option<&'static KnownBug> {
    let (_, detail) = passthrough_parts(reason);
    KNOWN_BUGS.iter().find(|bug| detail.starts_with(bug.prefix))
}

pub(crate) fn producer_version(version: &str) -> Option<semver::Version> {
    semver::Version::parse(version)
        .ok()
        .filter(|version| *version > semver::Version::new(0, 0, 0))
}

pub(crate) fn fixed_bug_words(fixed_in: &str) -> String {
    KNOWN_BUGS
        .iter()
        .find(|bug| bug.fixed_in == fixed_in)
        .map_or_else(
            || format!("failure fixed in Kache {fixed_in}"),
            |bug| {
                format!(
                    "{} (fixed in Kache {fixed_in}; {})",
                    bug.description, bug.recovery
                )
            },
        )
}

/// Recognize the prediction migration bug only in records from before its fix.
/// Missing or invalid producer versions cannot establish that a failure is old.
pub(crate) fn passthrough_fixed_in(reason: &str, version: &str) -> Option<&'static str> {
    let bug = known_bug(reason)?;
    let version = producer_version(version)?;
    (version < bug.fixed_version).then_some(bug.fixed_in)
}

/// What the log knew before each event, built in one pass so every miss is
/// classified without rescanning the prefix.
struct History<'a> {
    /// First compile of each crate, C or C++ object or build script in each
    /// build tree ([`compiled_as`]).
    first_compile: HashMap<(&'a str, &'a str, &'a str), usize>,
    /// First event that stored or served each cache key.
    first_stored: HashMap<&'a str, usize>,
    /// For each event, the last earlier event of the same Cargo unit, or the
    /// last keyed one of the same C or C++ object, in the same build tree.
    /// `None` when the event names neither for certain.
    previous_unit: Vec<Option<usize>>,
}

impl<'a> History<'a> {
    fn of(events: &'a [BuildEvent]) -> Self {
        let mut first_compile = HashMap::new();
        let mut first_stored = HashMap::new();
        let mut last_unit = HashMap::new();
        let mut previous_unit = Vec::with_capacity(events.len());
        for (index, event) in events.iter().enumerate() {
            // A relative object name can be another object: the event does not
            // record the directory it is relative to.
            let object_known = !event.cache_key.is_empty()
                && std::path::Path::new(&event.object_output).is_absolute();
            let id = if object_known {
                event.object_output.as_str()
            } else {
                event.unit_id.as_str()
            };
            let unit =
                (!id.is_empty()).then_some((event.root.as_str(), event.crate_name.as_str(), id));
            previous_unit.push(unit.and_then(|unit| last_unit.insert(unit, index)));
            let compiled = is_lookup(event)
                || (matches!(event.result, EventResult::Passthrough) && !is_probe(event));
            if compiled && !event.root.is_empty() {
                first_compile.entry(compiled_as(event)).or_insert(index);
            }
            if stored_or_served(event) {
                first_stored
                    .entry(event.cache_key.as_str())
                    .or_insert(index);
            }
        }
        Self {
            first_compile,
            first_stored,
            previous_unit,
        }
    }

    /// Whether a lookup before `index` stored or served `key`.
    fn stored_before(&self, key: &str, index: usize) -> bool {
        !key.is_empty()
            && self
                .first_stored
                .get(key)
                .is_some_and(|&first| first < index)
    }
}

/// What an event compiled, for telling a repeat from a first compile: build
/// tree, crate, and what tells compiles of one crate name apart. A build
/// script's C and C++ compiles all carry its package's name, and every build
/// script run carries the same one.
fn compiled_as(event: &BuildEvent) -> (&str, &str, &str) {
    let within_crate = if event.crate_name == crate::build_script::CRATE_NAME {
        &event.package
    } else {
        &event.object_output
    };
    (&event.root, &event.crate_name, within_crate)
}

/// Whether the event is a C or C++ compile: it names its object file or, when
/// the command did not, its source file, whose name has a dot no Rust crate
/// name can have.
pub(crate) fn is_c_compile(event: &BuildEvent) -> bool {
    !event.object_output.is_empty() || event.crate_name.contains('.')
}

/// A lookup that left its key in the store: a hit, or a miss whose result
/// was stored.
fn stored_or_served(event: &BuildEvent) -> bool {
    match event.result {
        EventResult::LocalHit | EventResult::PrefetchHit | EventResult::RemoteHit => true,
        EventResult::Miss => event.store_error.is_empty(),
        _ => false,
    }
}

/// The cause of one miss, as the build report gives it.
pub(crate) fn miss_cause(events: &[BuildEvent], index: usize) -> Cause {
    cause_of(events, index, &History::of(events))
}

fn cause_of(events: &[BuildEvent], index: usize, history: &History) -> Cause {
    let event = &events[index];
    if event.result == EventResult::Skipped {
        return Cause::StoreDeclined(event.skip_reason.clone());
    }
    if !event.store_error.is_empty() {
        return Cause::StoreFailed(event.store_error.clone());
    }
    if !event.lookup_rejection.is_empty() {
        return Cause::LookupRejected(event.lookup_rejection.clone());
    }
    // A duplicate store is a concurrent compile of a key another build just
    // stored; only a plain miss of a known key means the entry went away.
    if matches!(event.result, EventResult::Miss) && history.stored_before(&event.cache_key, index) {
        return Cause::Evicted;
    }
    if let Some(chain) = miss_chain::analyze(events, index)
        && !chain.roots.is_empty()
    {
        // The walk ranks roots by how many branches converge on them. Every
        // root is named, resolved ones first, so a miss below two changed
        // crates does not read as below one; and the line admits when that
        // is not the whole story: a branch unresolved, or the walk cut short.
        let mut names: Vec<&str> = Vec::new();
        for root in chain
            .roots
            .iter()
            .filter(|root| root.kind.is_resolved())
            .chain(chain.roots.iter().filter(|root| !root.kind.is_resolved()))
        {
            if !names.contains(&root.crate_name.as_str()) {
                names.push(root.crate_name.as_str());
            }
        }
        // The walk itself caps the roots it returns; the renderer clips the
        // line, so every name is kept.
        let root = names.join(", ");
        let complete =
            chain.truncated.is_none() && chain.roots.iter().all(|root| root.kind.is_resolved());
        return Cause::Downstream { root, complete };
    }
    if !event.key_diff.is_empty() {
        let mut groups = event.key_diff.clone();
        groups.sort();
        groups.dedup();
        return Cause::OwnInputs(groups);
    }
    // The wrapper diffs only against the unit's last hit. A unit that missed
    // last time too is diffed here against that compile's recorded groups.
    let previous_unit = history.previous_unit[index];
    if let Some(groups) = previous_unit.and_then(|before| changed_groups(&events[before], event)) {
        return Cause::OwnInputs(groups);
    }
    // The first compile in a new worktree has no same-tree diff; another build
    // tree of the same unit can still name the inputs that differ.
    if let Some(checkout) = miss_chain::compare_checkout(events, index)
        && checkout.verdict == miss_chain::CheckoutVerdict::OwnInputs
    {
        return Cause::OtherCheckout {
            groups: checkout.groups,
            baseline_root: checkout.baseline_root,
        };
    }
    if let Some(renamed) = miss_chain::renamed_unit(events, index) {
        return Cause::OtherFileName {
            baseline_root: renamed.baseline_root,
            other_groups: renamed.other_groups,
        };
    }
    if event.root.is_empty() {
        // "Here" has no identity; two unknown-root events with one crate
        // name may be unrelated workspaces.
        return unexplained_cause(event);
    }
    let seen_before = history
        .first_compile
        .get(&compiled_as(event))
        .is_some_and(|&first| first < index);
    if !seen_before {
        Cause::NoHistory
    } else if is_c_compile(event) {
        // Another Kache version can compute another key from the same inputs.
        let rekeyed = previous_unit.is_some_and(|before| {
            let before = &events[before];
            before.cache_key != event.cache_key && before.version == event.version
        });
        let same_key =
            previous_unit.is_some_and(|before| events[before].cache_key == event.cache_key);
        if rekeyed {
            Cause::CcInputs
        } else if same_key {
            Cause::NoRecordedDiff
        } else {
            Cause::CcInconclusive
        }
    } else if event.unit_id.is_empty() || previous_unit.is_some() {
        unexplained_cause(event)
    } else if events[..index].iter().any(|before| {
        before.root == event.root
            && before.crate_name == event.crate_name
            && !before.unit_id.is_empty()
    }) {
        Cause::NewUnit
    } else {
        // The earlier compiles recorded no unit: this can be the same one.
        Cause::NoRecordedDiff
    }
}

/// The cause of a miss nothing recorded explains. Whether recording more would
/// have helped depends on this compile. Its key groups do not tell: Kache
/// records them with `explain_miss` off too.
fn unexplained_cause(event: &BuildEvent) -> Cause {
    if event.key_externs_recorded {
        Cause::NoRecordedDiff
    } else {
        Cause::Unexplained
    }
}

/// The recorded key groups that differ between two compiles, sorted. A group
/// only one of them has counts, except the two that say how messages were
/// rendered: older releases do not record them, and a compile that rendered
/// nothing has none.
pub(crate) fn differing_groups(
    before: &std::collections::BTreeMap<String, String>,
    now: &std::collections::BTreeMap<String, String>,
) -> Vec<String> {
    let groups: std::collections::BTreeSet<&String> = before.keys().chain(now.keys()).collect();
    groups
        .into_iter()
        .filter(|group| match (before.get(*group), now.get(*group)) {
            (Some(before), Some(now)) => before != now,
            _ => !matches!(
                group.as_str(),
                "diagnostic_width" | "diagnostic_presentation"
            ),
        })
        .cloned()
        .collect()
}

/// The key groups whose digests differ between two compiles of one unit,
/// sorted, or [`SALT_OR_EXTRA_INPUTS`] when they all match and the keys do
/// not. `None` when the keys match too, either compile recorded no groups, or
/// only one was stored under a key bound to its checkout.
fn changed_groups(before: &BuildEvent, now: &BuildEvent) -> Option<Vec<String>> {
    if before.key_fields.is_empty() || now.key_fields.is_empty() {
        return None;
    }
    let groups = differing_groups(&before.key_fields, &now.key_fields);
    if !groups.is_empty() {
        return Some(groups);
    }
    let (before, now) = (&before.cache_key, &now.cache_key);
    let comparable = !before.is_empty()
        && !now.is_empty()
        && kache_format::is_checkout_key(before) == kache_format::is_checkout_key(now);
    (comparable && before != now).then(|| vec![SALT_OR_EXTRA_INPUTS.to_string()])
}

/// Misses in `indices` with no known cause, whether or not they recorded
/// their details.
pub(crate) fn unexplained_misses(events: &[BuildEvent], indices: &[usize]) -> usize {
    count_causes(events, indices, Cause::is_unexplained)
}

/// Misses in `indices` that recorded no details to compare.
pub(crate) fn unrecorded_misses(events: &[BuildEvent], indices: &[usize]) -> usize {
    count_causes(events, indices, |cause| *cause == Cause::Unexplained)
}

fn count_causes(
    events: &[BuildEvent],
    indices: &[usize],
    counted: impl Fn(&Cause) -> bool,
) -> usize {
    let history = History::of(events);
    indices
        .iter()
        .filter(|&&index| is_miss(&events[index]) && counted(&cause_of(events, index, &history)))
        .count()
}

/// Misses in `indices` that differ from the same unit built in another
/// checkout, with that checkout when every one of them names the same.
pub(crate) fn other_checkout_misses(
    events: &[BuildEvent],
    indices: &[usize],
) -> (usize, Option<String>) {
    let history = History::of(events);
    let mut count = 0;
    let mut baseline: Option<String> = None;
    let mut several = false;
    for &index in indices {
        if !is_miss(&events[index]) {
            continue;
        }
        if let Cause::OtherCheckout { baseline_root, .. }
        | Cause::OtherFileName {
            baseline_root: Some(baseline_root),
            ..
        } = cause_of(events, index, &history)
        {
            count += 1;
            match &baseline {
                None => baseline = Some(baseline_root),
                Some(seen) if *seen != baseline_root => several = true,
                Some(_) => {}
            }
        }
    }
    (count, baseline.filter(|_| !several))
}

/// Lookups in `indices` that missed.
pub(crate) fn miss_count(events: &[BuildEvent], indices: &[usize]) -> usize {
    indices
        .iter()
        .filter(|&&index| is_miss(&events[index]))
        .count()
}

/// Crates in `root` that missed in at least three of its builds, or in two
/// with a store failure on the latest lookup, most often first. Only
/// lookups count as a build "seeing" a crate: a build that only ran a query
/// never tried the cache. Capped so the panel stays a list, not a log.
fn chronic_misses(events: &[BuildEvent], sessions: &[Session], root: &str) -> Vec<Chronic> {
    if root.is_empty() {
        return Vec::new();
    }
    struct Seen {
        seen: usize,
        missed: usize,
    }
    let mut by_crate: BTreeMap<&str, Seen> = BTreeMap::new();
    for session in sessions {
        if session.root != root {
            continue;
        }
        let mut looked_up: HashSet<&str> = HashSet::new();
        let mut missed: HashSet<&str> = HashSet::new();
        for &index in &session.events {
            let event = &events[index];
            if !is_lookup(event) {
                continue;
            }
            looked_up.insert(event.crate_name.as_str());
            if is_miss(event) {
                missed.insert(event.crate_name.as_str());
            }
        }
        for name in looked_up {
            let entry = by_crate.entry(name).or_insert(Seen { seen: 0, missed: 0 });
            entry.seen += 1;
            if missed.contains(name) {
                entry.missed += 1;
            }
        }
    }
    // The newest lookup per crate, by log position: sessions are sorted
    // running-first, which is not chronological, so walk the log instead
    // and let the last write win.
    let mut latest_failed: HashMap<&str, bool> = HashMap::new();
    for event in events {
        if event.root == root && is_lookup(event) {
            latest_failed.insert(
                event.crate_name.as_str(),
                is_miss(event) && !event.store_error.is_empty(),
            );
        }
    }
    let mut chronic: Vec<Chronic> = by_crate
        .into_iter()
        .map(|(name, seen)| Chronic {
            crate_name: name.to_string(),
            missed: seen.missed,
            seen: seen.seen,
            last_store_failed: latest_failed.get(name).copied().unwrap_or(false),
        })
        .filter(|c| c.missed >= 3 || (c.missed >= 2 && c.last_store_failed))
        .collect();
    chronic.sort_by(|a, b| {
        b.last_store_failed
            .cmp(&a.last_store_failed)
            .then_with(|| b.missed.cmp(&a.missed))
            .then_with(|| a.crate_name.cmp(&b.crate_name))
    });
    chronic.truncate(8);
    chronic
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(secs: i64) -> jiff::Timestamp {
        jiff::Timestamp::from_second(1_700_000_000 + secs).unwrap()
    }

    fn event(
        crate_name: &str,
        result: EventResult,
        at: i64,
        root: &str,
        session: &str,
    ) -> BuildEvent {
        let mut e = BuildEvent::new_for_test(crate_name, result);
        e.ts = ts(at);
        e.root = root.to_string();
        e.session_id = session.to_string();
        e.elapsed_ms = 100;
        e.compile_time_ms = match result {
            EventResult::Miss | EventResult::Dup => 1_000,
            EventResult::LocalHit | EventResult::PrefetchHit | EventResult::RemoteHit => 5_000,
            _ => 0,
        };
        e
    }

    fn no_live() -> HashSet<String> {
        HashSet::new()
    }

    fn gap() -> Duration {
        Duration::from_secs(300)
    }

    #[test]
    fn a_miss_of_a_key_stored_before_is_an_eviction() {
        let keyed = |result: EventResult, at: i64, key: &str| {
            let mut e = event("a", result, at, "/w", "s1");
            e.cache_key = key.to_string();
            e
        };
        let mut failed = keyed(EventResult::Miss, 3, "k2");
        failed.store_error = "disk full".to_string();
        let events = vec![
            keyed(EventResult::LocalHit, 1, "k1"),
            keyed(EventResult::Miss, 2, "k1"),
            failed,
            keyed(EventResult::Miss, 4, "k2"),
            keyed(EventResult::Dup, 5, "k1"),
            keyed(EventResult::Miss, 6, "k3"),
            keyed(EventResult::Miss, 7, "k3"),
            keyed(EventResult::Miss, 8, ""),
            keyed(EventResult::Miss, 9, ""),
        ];
        let history = History::of(&events);
        let cause = |index| cause_of(&events, index, &history);
        assert_eq!(cause(1), Cause::Evicted, "served before, missed now");
        assert_ne!(
            cause(3),
            Cause::Evicted,
            "a failed store left nothing to evict"
        );
        assert_ne!(
            cause(4),
            Cause::Evicted,
            "a duplicate store is not a lost entry"
        );
        assert_ne!(cause(5), Cause::Evicted, "the first stored miss");
        assert_eq!(cause(6), Cause::Evicted, "stored by the miss before it");
        assert_ne!(cause(8), Cause::Evicted, "no key, no identity");
        assert!(Cause::Evicted.is_failure());
        assert!(Cause::Evicted.describe().contains("exact key"));
    }

    #[test]
    fn unexplained_misses_count_a_repeat_and_an_empty_root() {
        let mut stored = event("b", EventResult::Miss, 3, "/w", "s1");
        stored.store_error = "disk full".to_string();
        let events = vec![
            event("a", EventResult::Miss, 1, "/w", "s1"),
            event("a", EventResult::Miss, 2, "/w", "s1"),
            stored,
            event("c", EventResult::Miss, 4, "", "s1"),
        ];
        let all: Vec<usize> = (0..events.len()).collect();
        assert_eq!(unexplained_misses(&events, &all), 2);
        assert_eq!(miss_count(&events, &all), 4);
        assert_eq!(unexplained_misses(&events, &[0]), 0);
    }

    #[test]
    fn a_probe_does_not_make_the_following_miss_unexplained() {
        let mut probe = event("a", EventResult::Passthrough, 1, "/w", "s1");
        probe.passthrough_reason = "not-a-compile|--print cfg".to_string();
        let events = vec![probe, event("a", EventResult::Miss, 2, "/w", "s1")];
        let all: Vec<usize> = (0..events.len()).collect();
        assert_eq!(unexplained_misses(&events, &all), 0);
        assert_eq!(miss_count(&events, &all), 1);
    }

    #[test]
    fn state_labels_are_the_words_on_screen() {
        assert_eq!(SessionState::Live.label(), "running");
        assert_eq!(SessionState::Finished.label(), "done");
    }

    #[test]
    fn recorded_ids_group_and_running_sessions_sort_first() {
        let events = vec![
            event("a", EventResult::Miss, 0, "/w/one", "s1"),
            event("b", EventResult::LocalHit, 1, "/w/one", "s1"),
            event("c", EventResult::Miss, 500, "/w/two", "s2"),
            event("d", EventResult::Passthrough, 501, "/w/two", "s2"),
        ];
        // s1 is old and idle; s2 finished 100s ago but its root is compiling.
        let live: HashSet<String> = ["/w/two".to_string()].into_iter().collect();
        let sessions = group_sessions(&events, ts(601), &live, gap());
        assert_eq!(sessions.len(), 2);
        assert_eq!(sessions[0].key, "id:s2");
        assert_eq!(sessions[0].recorded_id(), Some("s2"));
        assert_eq!(sessions[0].state, SessionState::Live);
        assert_eq!(sessions[0].workspace_name(), "two");
        assert_eq!(sessions[0].tally.passthroughs, 1);
        assert_eq!(sessions[1].key, "id:s1");
        assert_eq!(sessions[1].state, SessionState::Finished);
        assert_eq!(sessions[1].tally.hits, 1);
        assert_eq!(sessions[1].tally.misses, 1);
        assert_eq!(sessions[1].tally.saved_ms, 5_000);
        assert_eq!(sessions[1].tally.miss_ms, 1_000);
        assert_eq!(sessions[1].tally.hit_rate(), Some(50.0));
        assert_eq!(sessions[1].events, vec![0, 1]);
    }

    /// A root names a tree, not a build: activity there keeps only the
    /// tree's newest session live, never an older build of the same tree.
    #[test]
    fn a_live_root_revives_only_its_newest_session() {
        let events = vec![
            event("a", EventResult::Miss, 0, "/w", "old"),
            event("b", EventResult::Miss, 5_000, "/w", "new"),
        ];
        let live: HashSet<String> = ["/w".to_string()].into_iter().collect();
        let sessions = group_sessions(&events, ts(10_000), &live, gap());
        assert_eq!(sessions[0].key, "id:new");
        assert_eq!(sessions[0].state, SessionState::Live);
        assert_eq!(sessions[1].key, "id:old");
        assert_eq!(sessions[1].state, SessionState::Finished);
    }

    #[test]
    fn recent_activity_alone_keeps_a_session_live_but_the_future_does_not() {
        let events = vec![event("a", EventResult::Miss, 0, "/w", "s1")];
        let sessions = group_sessions(&events, ts(10), &no_live(), gap());
        assert_eq!(sessions[0].state, SessionState::Live);
        let sessions = group_sessions(&events, ts(30), &no_live(), gap());
        assert_eq!(
            sessions[0].state,
            SessionState::Finished,
            "the grace is exclusive"
        );
        // Stamped 10s in the future: a clock problem, not a running build.
        let sessions = group_sessions(&events, ts(-10), &no_live(), gap());
        assert_eq!(sessions[0].state, SessionState::Finished);
    }

    #[test]
    fn events_without_ids_split_by_idle_gap_per_root() {
        let events = vec![
            event("a", EventResult::Miss, 0, "/w", ""),
            event("b", EventResult::Miss, 100, "/w", ""),
            event("x", EventResult::Miss, 150, "/other", ""),
            // 299s after b: still the same build.
            event("b2", EventResult::Miss, 399, "/w", ""),
            // 300s after b2: a new build of /w (the gap is "at least").
            event("c", EventResult::LocalHit, 699, "/w", ""),
            event("d", EventResult::LocalHit, 700, "/w", ""),
        ];
        let sessions = group_sessions(&events, ts(10_000), &no_live(), gap());
        assert_eq!(sessions.len(), 3);
        assert!(sessions.iter().all(|s| s.inferred));
        assert!(sessions.iter().all(|s| s.recorded_id().is_none()));
        let keys: Vec<&str> = sessions.iter().map(|s| s.key.as_str()).collect();
        assert_eq!(
            keys.len(),
            keys.iter().collect::<HashSet<_>>().len(),
            "keys are unique"
        );
        assert_eq!(sessions[0].events, vec![4, 5], "newest first");
        assert_eq!(
            sessions[0].started,
            ts(699) - jiff::SignedDuration::from_millis(100)
        );
        assert_eq!(sessions[1].events, vec![0, 1, 3], "last active at 399s");
        assert_eq!(sessions[2].events, vec![2], "last active at 150s");
    }

    #[test]
    fn keys_are_stable_as_the_log_grows_and_ties_follow_log_order() {
        let mut events = vec![
            event("a", EventResult::Miss, 0, "/w", ""),
            event("x", EventResult::Miss, 1, "/other", ""),
        ];
        let before: Vec<String> = group_sessions(&events, ts(2), &no_live(), gap())
            .into_iter()
            .map(|s| s.key)
            .collect();
        events.push(event("b", EventResult::Miss, 2, "/w", ""));
        events.push(event("c", EventResult::Miss, 900, "/w", ""));
        let after: Vec<String> = group_sessions(&events, ts(901), &no_live(), gap())
            .into_iter()
            .map(|s| s.key)
            .collect();
        for key in &before {
            assert!(after.contains(key), "{key} vanished: {after:?}");
        }
        assert_eq!(after.len(), 3);

        // Same timestamp, two sessions: the one that logged last is newest.
        let events = vec![
            event("a", EventResult::Miss, 5, "/w", "zzz"),
            event("b", EventResult::Miss, 5, "/w", "aaa"),
        ];
        let sessions = group_sessions(&events, ts(10_000), &no_live(), gap());
        assert_eq!(sessions[0].key, "id:aaa");
    }

    /// Regrouping only when the log grew, and refreshing state every tick,
    /// gives the same answer as grouping from scratch.
    #[test]
    fn refresh_state_matches_a_fresh_grouping() {
        let events = vec![
            event("a", EventResult::Miss, 0, "/w", "s1"),
            event("b", EventResult::Miss, 100, "/v", "s2"),
        ];
        let mut cached = group(&events, gap());
        refresh_state(&mut cached, ts(101), &no_live());
        assert_eq!(cached, group_sessions(&events, ts(101), &no_live(), gap()));
        // Later, s1's root is compiling: it moves back to the top.
        let live: HashSet<String> = ["/w".to_string()].into_iter().collect();
        refresh_state(&mut cached, ts(5_000), &live);
        assert_eq!(cached, group_sessions(&events, ts(5_000), &live, gap()));
        assert_eq!(cached[0].key, "id:s1");
    }

    #[test]
    fn session_rates_and_causes_include_a_declined_store() {
        let mut declined = event("a", EventResult::Skipped, 0, "/w", "s");
        declined.cache_key = "key".into();
        declined.skip_reason = "admission-threshold".into();
        declined.elapsed_ms = 700;
        declined.compile_time_ms = 0;
        let mut keyless = declined.clone();
        keyless.cache_key.clear();
        let events = [
            declined,
            keyless,
            event("b", EventResult::LocalHit, 1, "/w", "s"),
        ];
        let sessions = group(&events, gap());
        let session = &sessions[0];
        assert_eq!(session.tally.hit_rate(), Some(50.0));
        assert_eq!(session.tally.miss_ms, 700);
        assert_eq!(session.tally.lookup_elapsed_ms, 800);
        assert_eq!(session.tally.skipped, 1);
        let analysis = analyze_session(&events, session, &sessions);
        assert_eq!(analysis.misses_total, 1);
        assert_eq!(analysis.causes[0].compile_ms, 700);
        assert_eq!(
            analysis.causes[0].cause.describe(),
            "store declined: admission-threshold"
        );
        assert!(!analysis.causes[0].cause.is_failure());
        assert!(!stored_or_served(&events[0]));
    }

    #[test]
    fn tally_separates_probes_rates_only_lookups_and_saturates() {
        let mut t = Tally::default();
        let mut probe = event("rustc", EventResult::Passthrough, 0, "/w", "s");
        probe.passthrough_reason = "not-a-compile|--print cfg".to_string();
        let mut pass = event("cc", EventResult::Passthrough, 0, "/w", "s");
        pass.passthrough_reason = "unsupported|cc flag -march".to_string();
        t.add(&probe);
        t.add(&pass);
        assert_eq!((t.probes, t.passthroughs), (1, 1));
        assert_eq!(t.hit_rate(), None, "no lookups, no rate");
        assert_eq!(t.overhead_ms, 0, "passthroughs are not overhead");
        assert_eq!(t.overhead_share(), None);
        let mut hit = event("a", EventResult::LocalHit, 0, "/w", "s");
        hit.reflinked_bytes = 900;
        hit.copied_bytes = 100;
        t.add(&hit);
        t.add(&event("b", EventResult::Dup, 0, "/w", "s"));
        assert_eq!(t.hit_rate(), Some(50.0));
        assert_eq!(t.copy_share(), Some(10.0));
        assert_eq!(t.restored_bytes(), 1000);
        // A hit's whole elapsed time is overhead; the dup's 100ms elapsed
        // minus 1000ms compile clamps to zero.
        assert_eq!(t.overhead_ms, 100);
        assert_eq!(t.lookup_elapsed_ms, 200);
        assert_eq!(t.overhead_share(), Some(50.0));

        let mut huge = event("z", EventResult::LocalHit, 0, "/w", "s");
        huge.compile_time_ms = u64::MAX;
        t.add(&huge);
        t.add(&huge);
        assert_eq!(t.saved_ms, u64::MAX, "saturated, not wrapped");
        assert_eq!(
            Tally::default().copy_share(),
            None,
            "nothing restored, no share"
        );
    }

    fn analyze_one(events: &[BuildEvent]) -> Analysis {
        let sessions = group_sessions(events, ts(1_000_000), &no_live(), gap());
        let selected = sessions.iter().find(|s| s.key == "id:now").unwrap();
        analyze_session(events, selected, &sessions)
    }

    #[test]
    fn causes_and_their_crates_rank_by_compile_time() {
        let costed = |name: &str, ms: u64, diff: &str| {
            let mut miss = event(name, EventResult::Miss, 100, "/w", "now");
            miss.compile_time_ms = ms;
            miss.key_diff = vec![diff.to_string()];
            miss
        };
        let events = vec![
            // Three cheap misses that changed flags, first in the log.
            costed("cheap1", 10, "args"),
            costed("cheap2", 20, "args"),
            costed("cheap3", 30, "args"),
            // One costly miss per crate whose sources changed.
            costed("first", 100, "sources"),
            costed("big", 5_000, "sources"),
            costed("tiny", 1, "sources"),
            costed("mid", 3_000, "sources"),
            costed("first", 4_000, "sources"),
        ];
        let analysis = analyze_one(&events);
        assert_eq!(
            analysis.causes[0].cause,
            Cause::OwnInputs(vec!["sources".into()]),
            "the costlier cause leads though it has fewer crates"
        );
        assert_eq!(analysis.causes[0].count, 5);
        assert_eq!(
            analysis.causes[0].costliest_examples,
            vec!["big", "first", "mid"]
        );
        assert_eq!(
            analysis.causes[1].costliest_examples,
            vec!["cheap3", "cheap2", "cheap1"]
        );
        // The JSON `crates` keep their log order.
        assert_eq!(analysis.causes[0].examples, vec!["first", "big", "tiny"]);
        assert_eq!(
            analysis.causes[1].examples,
            vec!["cheap1", "cheap2", "cheap3"]
        );
        assert_eq!(analysis.costliest.as_deref(), Some("big"));
        assert_eq!(costliest_miss(std::iter::empty()), None);
    }

    #[test]
    fn cost_ties_keep_log_order() {
        let mut crates = Vec::new();
        add_crate_cost(&mut crates, "a", 5);
        add_crate_cost(&mut crates, "b", 7);
        add_crate_cost(&mut crates, "a", 2);
        add_crate_cost(&mut crates, "c", 1);
        assert_eq!(
            crates,
            vec![
                ("a".to_string(), 7),
                ("b".to_string(), 7),
                ("c".to_string(), 1)
            ]
        );
        assert_eq!(costliest_names(crates.clone(), 2), vec!["a", "b"]);
        assert_eq!(costliest_names(crates, 5), vec!["a", "b", "c"]);

        let mut one = event("one", EventResult::Miss, 100, "/w", "now");
        one.compile_time_ms = 50;
        let mut two = one.clone();
        two.crate_name = "two".into();
        let mut three = one.clone();
        three.crate_name = "three".into();
        three.compile_time_ms = 49;
        assert_eq!(
            costliest_miss([&one, &two, &three].into_iter()).as_deref(),
            Some("one")
        );
        three.compile_time_ms = 51;
        assert_eq!(
            costliest_miss([&one, &two, &three].into_iter()).as_deref(),
            Some("three")
        );

        let group = |count, compile_ms, cause| CauseGroup {
            cause,
            count,
            compile_ms,
            examples: Vec::new(),
            costliest_examples: Vec::new(),
        };
        let mut causes = vec![
            group(9, 10, Cause::NoHistory),
            group(1, 20, Cause::Evicted),
            group(2, 10, Cause::Unexplained),
            group(2, 10, Cause::LookupRejected("x".into())),
        ];
        sort_costliest_first(&mut causes);
        let order: Vec<&Cause> = causes.iter().map(|group| &group.cause).collect();
        assert_eq!(
            order,
            [
                &Cause::Evicted,
                &Cause::NoHistory,
                &Cause::LookupRejected("x".into()),
                &Cause::Unexplained,
            ]
        );
    }

    #[test]
    fn passthrough_reasons_read_as_words() {
        assert_eq!(
            passthrough_words("unsupported|cc link mode"),
            "unsupported: cc link mode"
        );
        assert_eq!(
            passthrough_words("adaptive seed"),
            "edit rebuild: rustc rebuilt the edited crate incrementally (adaptive seed)"
        );
        assert_eq!(passthrough_words("refused: odd flag"), "odd flag");
        assert_eq!(fixed_bug_words("9.0.0"), "failure fixed in Kache 9.0.0");
        assert_eq!(
            fixed_bug_words("2.0.0-rc.3"),
            "prediction metadata migration failed (fixed in Kache 2.0.0-rc.3; predictions rebuild automatically)"
        );
    }

    #[test]
    fn causes_follow_why_miss_precedence() {
        let mut store_failed = event("sf", EventResult::Miss, 100, "/w", "now");
        store_failed.store_error = "disk full".to_string();
        store_failed.key_diff = vec!["sources".to_string()];
        let mut rejected = event("rj", EventResult::Miss, 101, "/w", "now");
        rejected.lookup_rejection = "artifact set incomplete".to_string();
        let mut own = event("own", EventResult::Miss, 102, "/w", "now");
        own.key_diff = vec![
            "sources".to_string(),
            "args".to_string(),
            "sources".to_string(),
        ];
        let mut unknown_root = event("nowhere", EventResult::Miss, 106, "", "now");
        unknown_root.root.clear();
        let events = vec![
            event("seen", EventResult::LocalHit, 0, "/w", "before"),
            // A real passthrough compile counts as history; a probe does not.
            {
                let mut e = event("passed", EventResult::Passthrough, 1, "/w", "before");
                e.passthrough_reason = "unsupported|flag".to_string();
                e
            },
            {
                let mut e = event("probed", EventResult::Passthrough, 2, "/w", "before");
                e.passthrough_reason = "not-a-compile|--print".to_string();
                e
            },
            store_failed,
            rejected,
            own,
            event("first", EventResult::Miss, 103, "/w", "now"),
            event("seen", EventResult::Miss, 104, "/w", "now"),
            event("passed", EventResult::Miss, 105, "/w", "now"),
            event("probed", EventResult::Miss, 105, "/w", "now"),
            unknown_root,
        ];
        let analysis = analyze_one(&events);
        let by_cause: BTreeMap<&Cause, usize> = analysis
            .causes
            .iter()
            .map(|g| (&g.cause, g.count))
            .collect();
        assert_eq!(by_cause[&Cause::StoreFailed("disk full".into())], 1);
        assert_eq!(
            by_cause[&Cause::LookupRejected("artifact set incomplete".into())],
            1
        );
        assert_eq!(
            by_cause[&Cause::OwnInputs(vec!["args".into(), "sources".into()])],
            1
        );
        let examples = |cause: &Cause| -> Vec<String> {
            analysis
                .causes
                .iter()
                .find(|g| &g.cause == cause)
                .map(|g| g.examples.clone())
                .unwrap_or_default()
        };
        assert_eq!(by_cause[&Cause::NoHistory], 2, "{by_cause:?}");
        assert_eq!(
            examples(&Cause::NoHistory),
            vec!["first", "probed"],
            "a probe is not a prior compile"
        );
        assert_eq!(by_cause[&Cause::Unexplained], 3, "{by_cause:?}");
        assert_eq!(
            examples(&Cause::Unexplained),
            vec!["seen", "passed", "nowhere"],
            "a real passthrough compile is; an unknown root is never a first build"
        );
        assert_eq!(analysis.misses_total, 8);
        assert!(!analysis.cascade_recorded);
        assert!(Cause::StoreFailed(String::new()).is_failure());
        assert!(!Cause::NoHistory.is_failure());
        assert_eq!(
            Cause::NoHistory.describe(),
            "no earlier compile in the loaded history"
        );
    }

    /// A unit with no earlier hit is diffed against its last compile, even a
    /// miss, and a crate that compiled before under another Cargo unit gets
    /// its own cause. Neither reads as details that were not recorded.
    #[test]
    fn misses_without_an_earlier_hit_are_explained_from_the_unit_history() {
        let unit = |e: BuildEvent, unit: &str, sources: &str| {
            let mut e = with_fields(e, &[("args", "a1"), ("sources", sources)]);
            e.unit_id = unit.to_string();
            e
        };
        let events = vec![
            unit(
                event("edited", EventResult::Miss, 0, "/w", "before"),
                "u1",
                "s1",
            ),
            unit(
                event("rewired", EventResult::Miss, 0, "/w", "before"),
                "u2",
                "s1",
            ),
            unit(
                event("again", EventResult::Miss, 0, "/w", "before"),
                "u3",
                "s1",
            ),
            // Only its sources changed, and the last compile of its unit missed.
            unit(
                event("edited", EventResult::Miss, 100, "/w", "now"),
                "u1",
                "s2",
            ),
            // A dependency changed, so Cargo gave it a new unit.
            unit(
                event("rewired", EventResult::Miss, 100, "/w", "now"),
                "u9",
                "s1",
            ),
            // The same unit with the same recorded groups: nothing to name.
            unit(
                event("again", EventResult::Dup, 100, "/w", "now"),
                "u3",
                "s1",
            ),
        ];
        let analysis = analyze_one(&events);
        let cause = |name: &str| -> Cause {
            analysis
                .causes
                .iter()
                .find(|g| g.examples.iter().any(|e| e == name))
                .map(|g| g.cause.clone())
                .unwrap()
        };
        assert_eq!(cause("edited"), Cause::OwnInputs(vec!["sources".into()]));
        assert_eq!(cause("rewired"), Cause::NewUnit);
        // An earlier compile that recorded no unit can be of the same one.
        let mut unnamed = events.clone();
        unnamed[1].unit_id.clear();
        assert_eq!(
            cause_of(&unnamed, 4, &History::of(&unnamed)),
            Cause::NoRecordedDiff
        );
        assert_eq!(cause("again"), Cause::Unexplained);
        let now: Vec<usize> = (3..events.len()).collect();
        assert_eq!(unexplained_misses(&events, &now), 1);
        assert_eq!(unrecorded_misses(&events, &now), 1);
        // The same compile with its details recorded: recording more would not
        // help, and it is still without a cause.
        let mut recorded = events.clone();
        recorded[5].key_externs_recorded = true;
        let analysis = analyze_one(&recorded);
        assert!(
            analysis
                .causes
                .iter()
                .any(|g| g.cause == Cause::NoRecordedDiff && g.examples == ["again"]),
            "{:?}",
            analysis.causes
        );
        assert_eq!(unexplained_misses(&recorded, &now), 1);
        assert_eq!(unrecorded_misses(&recorded, &now), 0);
        assert_eq!(
            Cause::NewUnit.describe(),
            "first compile of this Cargo unit: dependencies, features, profile, version, rustflags or command differ"
        );
        assert_eq!(
            Cause::NoRecordedDiff.describe(),
            "no input change found in recorded details"
        );
        assert!(Cause::NoRecordedDiff.is_unexplained());
        assert!(Cause::CcInconclusive.is_unexplained());
        assert!(Cause::Unexplained.is_unexplained());
        assert!(!Cause::NewUnit.is_unexplained());
    }

    /// Misses that recorded their own details do not report missing recording
    /// when no comparison can be made.
    #[test]
    fn recorded_misses_without_a_diff_do_not_report_missing_details() {
        let mut no_root_recorded = event("nr_rec", EventResult::Miss, 10, "", "now");
        no_root_recorded.key_externs_recorded = true;
        let no_root_unrecorded = event("nr_raw", EventResult::Miss, 10, "", "now");

        let before_no_fields = event("prev_empty", EventResult::Miss, 0, "/w", "before");
        let mut after_externs_only = event("prev_empty", EventResult::Miss, 10, "/w", "now");
        after_externs_only.key_externs_recorded = true;

        let mut before_unit_empty = event("no_uid", EventResult::Miss, 0, "/w", "before");
        before_unit_empty.unit_id.clear();
        let after_fields_only = with_fields(
            event("no_uid", EventResult::Miss, 10, "/w", "now"),
            &[("args", "a1")],
        );

        let before_unit_empty_raw = event("no_uid_raw", EventResult::Miss, 0, "/w", "before");
        let after_unit_empty_raw = event("no_uid_raw", EventResult::Miss, 10, "/w", "now");

        let events = vec![
            before_no_fields,
            before_unit_empty,
            before_unit_empty_raw,
            no_root_recorded,
            no_root_unrecorded,
            after_externs_only,
            after_fields_only,
            after_unit_empty_raw,
        ];
        let analysis = analyze_one(&events);
        let cause = |name: &str| -> Cause {
            analysis
                .causes
                .iter()
                .find(|g| g.examples.iter().any(|e| e == name))
                .map(|g| g.cause.clone())
                .unwrap()
        };
        assert_eq!(cause("nr_rec"), Cause::NoRecordedDiff);
        assert_eq!(cause("nr_raw"), Cause::Unexplained);
        assert_eq!(cause("prev_empty"), Cause::NoRecordedDiff);
        // Key groups alone are what a build without `explain_miss` records.
        assert_eq!(cause("no_uid"), Cause::Unexplained);
        assert_eq!(cause("no_uid_raw"), Cause::Unexplained);
        assert_eq!(unexplained_misses(&events, &[3, 4, 5, 6, 7]), 5);
    }

    /// A repeat C or C++ miss says what can have changed. Objects of one build
    /// script share its package's name, which the Rust crate has too, so only
    /// an earlier compile of the same object makes a miss a repeat.
    #[test]
    fn a_repeat_c_miss_gets_its_own_cause() {
        let cc = |name: &str, object: &str, session: &str, at: i64, key: &str| {
            let mut e = event(name, EventResult::Dup, at, "/w", session);
            // `/w` alone is not absolute on Windows.
            let drive = if cfg!(windows) && object.starts_with('/') {
                "C:"
            } else {
                ""
            };
            e.object_output = format!("{drive}{object}");
            e.cache_key = key.to_string();
            e
        };
        let script = |package: &str, session: &str, at: i64, key: &str| {
            let mut e = event(
                crate::build_script::CRATE_NAME,
                EventResult::Dup,
                at,
                "/w",
                session,
            );
            e.package = package.to_string();
            e.cache_key = key.to_string();
            e
        };
        let events = vec![
            cc("native_sys", "/w/a.o", "before", 0, "a1"),
            cc("native_sys", "/w/same.o", "before", 1, "s1"),
            cc("util.c", "util.o", "before", 2, "u1"),
            script("one", "before", 3, "b1"),
            cc("native_sys", "/w/a.o", "now", 100, "a2"),
            cc("native_sys", "/w/new.o", "now", 101, "n1"),
            cc("native_sys", "/w/same.o", "now", 102, "s1"),
            cc("util.c", "util.o", "now", 103, "u2"),
            event("native_sys", EventResult::Miss, 104, "/w", "now"),
            script("one", "now", 105, "b2"),
            script("two", "now", 106, "b3"),
        ];
        let history = History::of(&events);
        let causes: Vec<Cause> = (4..events.len())
            .map(|index| cause_of(&events, index, &history))
            .collect();
        assert_eq!(
            causes,
            [
                Cause::CcInputs,
                Cause::NoHistory,
                Cause::NoRecordedDiff,
                // A relative name: `cd b2` may have come before it.
                Cause::CcInconclusive,
                Cause::NoHistory,
                Cause::Unexplained,
                Cause::NoHistory,
            ]
        );
        // What the last compile must be for its key to say anything.
        let mut now = cc("a.c", "/w/a.o", "now", 100, "a2");
        now.version = "2.6.0".to_string();
        let after = |change: &dyn Fn(&mut BuildEvent)| {
            let mut before = cc("a.c", "/w/a.o", "before", 0, "a1");
            before.version = "2.6.0".to_string();
            change(&mut before);
            let events = [before, now.clone()];
            cause_of(&events, 1, &History::of(&events))
        };
        assert_eq!(after(&|_| {}), Cause::CcInputs);
        assert_eq!(
            after(&|e| {
                e.result = EventResult::Passthrough;
                e.cache_key.clear();
            }),
            Cause::CcInconclusive,
            "a passthrough computed no key"
        );
        assert_eq!(
            after(&|e| e.version = "2.5.1".to_string()),
            Cause::CcInconclusive,
            "an upgrade can change the key by itself"
        );
        // A passthrough in between does not hide the keyed compile.
        let mut keyed = cc("a.c", "/w/a.o", "before", 0, "a1");
        keyed.version = "2.6.0".to_string();
        let mut passed = cc("a.c", "/w/a.o", "before", 1, "");
        passed.result = EventResult::Passthrough;
        let events = [keyed, passed, now];
        assert_eq!(cause_of(&events, 2, &History::of(&events)), Cause::CcInputs);
    }

    /// Groups that only one of two compiles recorded count as changed.
    #[test]
    fn changed_groups_cover_groups_on_either_side() {
        let before = with_fields(
            event("c", EventResult::Miss, 0, "/w", "a"),
            &[("args", "1"), ("link", "1")],
        );
        let now = with_fields(
            event("c", EventResult::Miss, 1, "/w", "b"),
            &[("args", "1"), ("sources", "1")],
        );
        assert_eq!(
            changed_groups(&before, &now),
            Some(vec!["link".to_string(), "sources".to_string()])
        );
        assert_eq!(changed_groups(&before, &before), None);
        // The same groups under another key: something outside every group.
        let keyed = |key: &str| {
            let mut e = before.clone();
            e.cache_key = key.to_string();
            e
        };
        let salted = Some(vec!["salt_or_extra_inputs".to_string()]);
        assert_eq!(changed_groups(&keyed("k1"), &keyed("k2")), salted);
        assert_eq!(changed_groups(&keyed("k1"), &keyed("k1")), None);
        assert_eq!(changed_groups(&keyed(""), &keyed("k2")), None);
        assert_eq!(changed_groups(&keyed("k1"), &keyed("")), None);
        // A key bound to the checkout differs from the shared one by itself.
        let bound = |digit: &str| format!("checkout-{}", digit.repeat(64));
        assert_eq!(changed_groups(&keyed("k1"), &keyed(&bound("a"))), None);
        assert_eq!(
            changed_groups(&keyed(&bound("a")), &keyed(&bound("b"))),
            salted
        );
        // `explain_miss` was off for one of them: nothing to compare.
        let unrecorded = event("c", EventResult::Miss, 0, "/w", "a");
        assert_eq!(changed_groups(&unrecorded, &now), None);
        assert_eq!(changed_groups(&before, &unrecorded), None);
    }

    /// A rendering group on one side only is a compile that did not record it,
    /// not a change.
    #[test]
    fn a_rendering_group_on_one_side_is_not_a_change() {
        for group in ["diagnostic_presentation", "diagnostic_width"] {
            let compile = |key: &str, fields: &[(&str, &str)]| {
                let mut e = with_fields(event("c", EventResult::Miss, 0, "/w", "a"), fields);
                e.cache_key = key.to_string();
                e
            };
            let with = compile("k1", &[("sources", "1"), (group, "80")]);
            let without = compile("k2", &[("sources", "1")]);
            let edited = compile("k3", &[("sources", "2")]);
            let wider = compile("k4", &[("sources", "1"), (group, "120")]);
            let changed = |a: &BuildEvent, b: &BuildEvent| changed_groups(a, b).unwrap();
            for (a, b) in [(&with, &without), (&without, &with)] {
                assert_eq!(changed(a, b), ["salt_or_extra_inputs"], "{group}");
            }
            for (a, b) in [(&with, &edited), (&edited, &with)] {
                assert_eq!(changed(a, b), ["sources"], "{group}");
            }
            assert_eq!(changed(&with, &wider), [group]);
        }
    }

    /// A changed key salt moves the key and no recorded group.
    #[test]
    fn a_change_outside_every_group_reads_in_plain_words() {
        let build = |session: &str, at: i64, key: &str| {
            let mut e = with_fields(
                with_externs(event("a", EventResult::Miss, at, "/w", session), &[]),
                &[("args", "a1"), ("sources", "s1")],
            );
            e.unit_id = "u1".to_string();
            e.cache_key = key.to_string();
            e
        };
        let analysis = analyze_one(&[build("before", 0, "k1"), build("now", 100, "k2")]);
        assert_eq!(
            analysis.causes[0].cause.describe(),
            "own inputs changed: an input outside the recorded groups"
        );
    }

    fn with_externs(mut e: BuildEvent, externs: &[(&str, &str)]) -> BuildEvent {
        e.key_externs = externs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        e.key_externs_recorded = true;
        e
    }

    fn with_fields(mut e: BuildEvent, fields: &[(&str, &str)]) -> BuildEvent {
        e.key_fields = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        e
    }

    /// Forty crates downstream of one changed leaf collapse to one cause
    /// naming the leaf, and the leaf itself is its own cause.
    #[test]
    fn a_cascade_collapses_to_its_root() {
        let mut events = vec![with_fields(
            with_externs(event("leaf", EventResult::LocalHit, 0, "/w", "before"), &[]),
            &[("sources", "1111")],
        )];
        for i in 0..40 {
            events.push(with_externs(
                event(&format!("app{i}"), EventResult::LocalHit, 1, "/w", "before"),
                &[("leaf", "aaaa")],
            ));
        }
        let mut leaf_miss = with_fields(
            with_externs(event("leaf", EventResult::Miss, 100, "/w", "now"), &[]),
            &[("sources", "2222")],
        );
        leaf_miss.key_diff = vec!["sources".to_string()];
        events.push(leaf_miss);
        for i in 0..40 {
            events.push(with_externs(
                event(&format!("app{i}"), EventResult::Miss, 101, "/w", "now"),
                &[("leaf", "bbbb")],
            ));
        }
        let analysis = analyze_one(&events);
        assert!(analysis.cascade_recorded);
        assert_eq!(analysis.misses_total, 41);
        assert_eq!(analysis.causes.len(), 2, "{:?}", analysis.causes);
        assert_eq!(
            analysis.causes[0].cause,
            Cause::Downstream {
                root: "leaf".into(),
                complete: true
            }
        );
        assert_eq!(analysis.causes[0].count, 40);
        assert_eq!(analysis.causes[0].examples, vec!["app0", "app1", "app2"]);
        assert_eq!(
            analysis.causes[1].cause,
            Cause::OwnInputs(vec!["sources".into()])
        );
        assert_eq!(analysis.causes[0].cause.describe(), "downstream of leaf");
    }

    /// The first build in a new worktree has no earlier compile in its own
    /// tree. Its cascade is still named by comparing with the same units in
    /// the checkout that built them before.
    #[test]
    fn a_first_build_in_another_checkout_names_the_crate_that_changed() {
        let unit = |mut e: BuildEvent, unit: &str| {
            e.unit_id = unit.to_string();
            e
        };
        let build = |root: &str, session: &str, at: i64, sources: &str, leaf_out: &str| {
            let mut app = unit(
                with_externs(
                    event("app", EventResult::Miss, at + 1, root, session),
                    &[("leaf", leaf_out)],
                ),
                "uapp",
            );
            app.extern_units = [("leaf".to_string(), "uleaf".to_string())]
                .into_iter()
                .collect();
            vec![
                unit(
                    with_fields(
                        with_externs(event("leaf", EventResult::Miss, at, root, session), &[]),
                        &[("sources", sources)],
                    ),
                    "uleaf",
                ),
                app,
            ]
        };
        let mut events = build("/first", "before", 0, "1111", "aaaa");
        events.extend(build("/second", "now", 100, "2222", "bbbb"));

        let analysis = analyze_one(&events);
        let cause_of_crate = |name: &str| {
            analysis
                .causes
                .iter()
                .find(|g| g.examples.iter().any(|e| e == name))
                .map(|g| g.cause.clone())
        };
        assert_eq!(
            cause_of_crate("app"),
            Some(Cause::Downstream {
                root: "leaf".into(),
                complete: true
            }),
            "{:?}",
            analysis.causes
        );
        assert_eq!(
            cause_of_crate("leaf"),
            Some(Cause::OtherCheckout {
                groups: vec!["sources".into()],
                baseline_root: "/first".into(),
            }),
            "{:?}",
            analysis.causes
        );
        assert_eq!(
            cause_of_crate("leaf").unwrap().describe(),
            "differs from the build in /first: sources"
        );

        // `kache doctor` counts the second tree's misses that trace to the
        // first: the leaf, not the crate downstream of it.
        let second: Vec<usize> = (0..events.len())
            .filter(|&i| events[i].root == "/second")
            .collect();
        assert_eq!(
            other_checkout_misses(&events, &second),
            (1, Some("/first".to_string()))
        );

        // Same inputs in both trees: nothing to name, so no cause is invented.
        let mut events = build("/first", "before", 0, "1111", "aaaa");
        events.extend(build("/second", "now", 100, "1111", "bbbb"));
        let second: Vec<usize> = (0..events.len())
            .filter(|&i| events[i].root == "/second")
            .collect();
        assert_eq!(other_checkout_misses(&events, &second), (0, None));

        let analysis = analyze_one(&events);
        let leaf = analysis
            .causes
            .iter()
            .find(|g| g.examples.iter().any(|e| e == "leaf"))
            .unwrap();
        assert_eq!(leaf.cause, Cause::NoHistory);

        // Each crate last built in a different checkout: both counted, and no
        // single checkout to name.
        let single = |name: &str, root: &str, session: &str, at: i64, sources: &str| {
            let mut e = unit(
                with_fields(
                    with_externs(event(name, EventResult::Miss, at, root, session), &[]),
                    &[("sources", sources)],
                ),
                &format!("u{name}"),
            );
            e.key_externs_recorded = true;
            e
        };
        let events = vec![
            single("one", "/first", "a", 0, "1111"),
            single("two", "/third", "b", 10, "3333"),
            single("one", "/second", "now", 100, "2222"),
            single("two", "/second", "now", 101, "4444"),
        ];
        assert_eq!(other_checkout_misses(&events, &[2, 3]), (2, None));

        // Both crates last built in the same other checkout: that one is named.
        let events = vec![
            single("one", "/first", "a", 0, "1111"),
            single("two", "/first", "a", 10, "3333"),
            single("one", "/second", "now", 100, "2222"),
            single("two", "/second", "now", 101, "4444"),
        ];
        assert_eq!(
            other_checkout_misses(&events, &[2, 3]),
            (2, Some("/first".to_string()))
        );
    }

    /// Other rustflags rename every unit. The leaf and the crates above it are
    /// one cause, not one each.
    #[test]
    fn different_rustflags_are_one_cause_for_the_whole_graph() {
        let build = |root: &str, session: &str, at: i64, tag: &str| {
            let unit = |name: &str, at: i64, externs: &[(&str, &str)]| {
                let args = format!("args-{tag}");
                let mut e = with_fields(
                    with_externs(event(name, EventResult::Miss, at, root, session), externs),
                    &[("args", &args), ("sources", "s1")],
                );
                e.unit_id = format!("{name}-{tag}");
                e.unit_metadata = format!("{name}-metadata");
                e.cache_key = format!("{name}-key-{tag}");
                e
            };
            let leaf_out = format!("leaf-out-{tag}");
            let mut app = unit("app", at + 1, &[("leaf", &leaf_out)]);
            app.extern_units = [("leaf".to_string(), format!("leaf-{tag}"))].into();
            [unit("leaf", at, &[]), app]
        };
        let mut events = build("/first", "before", 0, "1").to_vec();
        events.extend(build("/second", "now", 100, "2"));

        let analysis = analyze_one(&events);
        assert_eq!(analysis.causes.len(), 1, "{:?}", analysis.causes);
        assert_eq!(
            analysis.causes[0].cause,
            Cause::OtherFileName {
                baseline_root: Some("/first".into()),
                other_groups: Vec::new(),
            }
        );
        assert_eq!(analysis.causes[0].examples, ["leaf", "app"]);
        assert_eq!(
            analysis.causes[0].cause.describe(),
            "Cargo's file-name hash differs from the build in /first"
        );
        assert_eq!(
            other_checkout_misses(&events, &[2, 3]),
            (2, Some("/first".to_string()))
        );
        // The same change within one tree is no difference between checkouts.
        let mut events = build("/first", "before", 0, "1").to_vec();
        events.extend(build("/first", "now", 100, "2"));
        assert_eq!(
            analyze_one(&events).causes[0].cause.describe(),
            "Cargo's file-name hash differs from an earlier build of this tree"
        );
        assert_eq!(other_checkout_misses(&events, &[2, 3]), (0, None));
        let edited = Cause::OtherFileName {
            baseline_root: Some("/first".into()),
            other_groups: vec!["sources".into()],
        };
        assert!(edited.describe().ends_with("; also differs: sources"));
    }

    /// A miss below two changed leaves names both, not the first one the
    /// walk happened to rank higher.
    #[test]
    fn a_cascade_with_two_roots_names_both() {
        let leaf = |name: &str, result, at, session, sources: &str| {
            with_fields(
                with_externs(event(name, result, at, "/w", session), &[]),
                &[("sources", sources)],
            )
        };
        let events = vec![
            leaf("alpha", EventResult::LocalHit, 0, "before", "a1"),
            leaf("beta", EventResult::LocalHit, 1, "before", "b1"),
            with_externs(
                event("app", EventResult::LocalHit, 2, "/w", "before"),
                &[("alpha", "aaaa"), ("beta", "bbbb")],
            ),
            leaf("alpha", EventResult::Miss, 100, "now", "a2"),
            leaf("beta", EventResult::Miss, 101, "now", "b2"),
            with_externs(
                event("app", EventResult::Miss, 102, "/w", "now"),
                &[("alpha", "aaa2"), ("beta", "bbb2")],
            ),
        ];
        let analysis = analyze_one(&events);
        let downstream = analysis
            .causes
            .iter()
            .find(|g| matches!(g.cause, Cause::Downstream { .. }))
            .unwrap_or_else(|| panic!("{:?}", analysis.causes));
        assert_eq!(
            downstream.cause,
            Cause::Downstream {
                root: "alpha, beta".into(),
                complete: true
            }
        );
    }

    /// A cascade whose walk dead-ends says so rather than naming the one
    /// endpoint it reached as the whole explanation.
    #[test]
    fn an_unresolved_cascade_is_not_presented_as_complete() {
        // `dep` changed, but has no compile of its own in the window: the
        // walk reaches it and cannot explain it.
        let events = vec![
            with_externs(
                event("app", EventResult::LocalHit, 0, "/w", "before"),
                &[("dep", "aaaa")],
            ),
            with_externs(
                event("app", EventResult::Miss, 100, "/w", "now"),
                &[("dep", "bbbb")],
            ),
        ];
        let analysis = analyze_one(&events);
        assert_eq!(analysis.causes.len(), 1);
        match &analysis.causes[0].cause {
            Cause::Downstream { root, complete } => {
                assert_eq!(root, "dep");
                assert!(!complete);
            }
            other => panic!("{other:?}"),
        }
        assert!(
            analysis.causes[0]
                .cause
                .describe()
                .contains("not fully resolved")
        );
    }

    /// The recording flag describes the whole session, not the analyzed
    /// sample, so a capped analysis never tells a user to switch on what
    /// they already have.
    #[test]
    fn cascade_recorded_looks_past_the_cap() {
        let mut events = vec![with_externs(
            event("first", EventResult::Miss, 0, "/w", "now"),
            &[],
        )];
        for i in 1..=MAX_ANALYZED_MISSES {
            events.push(event(
                &format!("c{i}"),
                EventResult::Miss,
                i as i64,
                "/w",
                "now",
            ));
        }
        let analysis = analyze_one(&events);
        assert_eq!(analysis.misses_analyzed, MAX_ANALYZED_MISSES);
        assert_eq!(analysis.misses_total, MAX_ANALYZED_MISSES + 1);
        assert!(analysis.cascade_recorded);
    }

    #[test]
    fn passthroughs_rank_compiles_before_probes() {
        let mut probe = event("rustc", EventResult::Passthrough, 100, "/w", "now");
        probe.passthrough_reason = "not-a-compile|--print cfg".to_string();
        let mut cc = event("cc", EventResult::Passthrough, 101, "/w", "now");
        cc.passthrough_reason = "unsupported|cc flag -march".to_string();
        let mut legacy = event("old", EventResult::Passthrough, 102, "/w", "now");
        legacy.passthrough_reason = "refused: linker invocation".to_string();
        let events = vec![probe.clone(), probe.clone(), probe, cc, legacy];
        let analysis = analyze_one(&events);
        let listed: Vec<(&str, &str, usize, bool)> = analysis
            .passthroughs
            .iter()
            .map(|g| (g.kind.as_str(), g.reason.as_str(), g.count, g.probe))
            .collect();
        assert_eq!(
            listed,
            vec![
                ("unsupported", "cc flag -march", 1, false),
                ("", "linker invocation", 1, false),
                ("not-a-compile", "--print cfg", 3, true),
            ]
        );
        assert_eq!(passthrough_parts(""), ("", "unknown"));
    }

    /// Chronic misses are per tree, count only builds that looked the crate
    /// up, and take "latest" from log order, which session order is not.
    #[test]
    fn chronic_misses_need_repeats_across_builds_of_one_tree() {
        let mut events = Vec::new();
        for (n, session) in ["s1", "s2", "s3", "s4"].iter().enumerate() {
            let at = n as i64 * 1000;
            events.push(event("flaky", EventResult::Miss, at, "/w", session));
            events.push(event("stable", EventResult::LocalHit, at, "/w", session));
            let mut broken = event("broken", EventResult::Miss, at, "/w", session);
            if n >= 2 {
                broken.store_error = "read-only store".to_string();
            }
            events.push(broken);
            if n == 0 {
                events.push(event("once", EventResult::Miss, at, "/w", session));
            }
            // Missed twice with a failure, then recovered: not chronic.
            let mut healed = event("healed", EventResult::Miss, at, "/w", session);
            if n < 2 {
                healed.store_error = "disk full".to_string();
            } else {
                healed.result = EventResult::LocalHit;
                healed.compile_time_ms = 5_000;
            }
            events.push(healed);
            // Looked up only by probes in later builds: those builds never
            // tried the cache for it, so they do not dilute its count.
            let mut queried = event("queried", EventResult::Miss, at, "/w", session);
            if n >= 3 {
                queried.result = EventResult::Passthrough;
                queried.passthrough_reason = "not-a-compile|--print".to_string();
            }
            events.push(queried);
        }
        // Missed twice, the latest with a store failure: chronic on that
        // ground alone. Missed once with a failure: not yet.
        for session in ["s3", "s4"] {
            let mut twice = event("twice", EventResult::Miss, 8_000, "/w", session);
            twice.store_error = "disk full".to_string();
            events.push(twice);
        }
        let mut once_failed = event("once_failed", EventResult::Miss, 8_500, "/w", "s4");
        once_failed.store_error = "disk full".to_string();
        events.push(once_failed);
        // A later query for a failed crate is not a lookup: it must not
        // clear the failure flag.
        let mut queried_broken = event("broken", EventResult::Passthrough, 8_700, "/w", "s4");
        queried_broken.passthrough_reason = "not-a-compile|--print".to_string();
        events.push(queried_broken);
        // The same crate missing in three other trees is their problem.
        for (n, root) in ["/a", "/b", "/c"].iter().enumerate() {
            events.push(event(
                "elsewhere",
                EventResult::Miss,
                9_000 + n as i64,
                root,
                "x",
            ));
        }
        let sessions = group_sessions(&events, ts(1_000_000), &no_live(), gap());
        let selected = sessions.iter().find(|s| s.key == "id:s4").unwrap();
        let analysis = analyze_session(&events, selected, &sessions);
        let names: Vec<(&str, usize, usize, bool)> = analysis
            .chronic
            .iter()
            .map(|c| (c.crate_name.as_str(), c.missed, c.seen, c.last_store_failed))
            .collect();
        assert_eq!(
            names,
            vec![
                ("broken", 4, 4, true),
                ("twice", 2, 2, true),
                ("flaky", 4, 4, false),
                ("queried", 3, 3, false),
            ],
            "once, once_failed, stable, healed, and elsewhere are not chronic"
        );
        // A session with no root has nothing to compare against.
        let mut rootless = event("r", EventResult::Miss, 1, "", "nr");
        rootless.root.clear();
        let events = vec![rootless];
        let sessions = group_sessions(&events, ts(1_000_000), &no_live(), gap());
        assert!(
            analyze_session(&events, &sessions[0], &sessions)
                .chronic
                .is_empty()
        );
    }

    #[test]
    fn analysis_caps_the_walk_and_says_so() {
        let mut events = Vec::new();
        for i in 0..(MAX_ANALYZED_MISSES + 10) {
            events.push(event(
                &format!("c{i}"),
                EventResult::Miss,
                i as i64,
                "/w",
                "now",
            ));
        }
        let analysis = analyze_one(&events);
        assert_eq!(analysis.misses_total, MAX_ANALYZED_MISSES + 10);
        assert_eq!(analysis.misses_analyzed, MAX_ANALYZED_MISSES);
    }
}
