//! `kache explain` with no crate: why the latest build missed, cause by
//! cause, costliest first, with what would remove each cause.

use crate::config::Config;
use crate::events::{self, BuildEvent};
use crate::term::{self, Align};
use crate::tui_sessions::{self, Analysis, Cause, SALT_OR_EXTRA_INPUTS, Session};
use anyhow::Result;
use std::path::Path;
use std::time::Duration;

/// The latest build of a tree, and the one before it when there is one.
pub(crate) struct Builds<'a> {
    pub latest: &'a Session,
    pub earlier: Option<&'a Session>,
}

/// The newest session, limited to `root` when given, and the newest earlier
/// session of the same root.
pub(crate) fn latest_builds<'a>(sessions: &'a [Session], root: Option<&str>) -> Option<Builds<'a>> {
    let selected = |session: &&Session| root.is_none_or(|root| session.root == root);
    let latest = sessions.iter().filter(selected).max_by_key(|session| {
        (
            session.last_activity,
            session.events.last().copied().unwrap_or(0),
        )
    })?;
    let earlier = sessions
        .iter()
        .filter(|session| session.root == latest.root && session.key != latest.key)
        .filter(|session| session.last_activity <= latest.last_activity)
        .max_by_key(|session| {
            (
                session.last_activity,
                session.events.last().copied().unwrap_or(0),
            )
        });
    Some(Builds { latest, earlier })
}

/// The final key proves the output matched a checkout path. It cannot
/// tell us whether other inputs also changed.
pub(crate) fn checkout_hint<'a>(events: impl Iterator<Item = &'a BuildEvent>) -> Option<String> {
    let crates: std::collections::BTreeSet<_> = events
        .filter(|event| {
            matches!(
                event.result,
                events::EventResult::Miss | events::EventResult::Dup
            )
        })
        .filter(|event| kache_format::is_checkout_key(&event.cache_key))
        .map(|event| event.crate_name.as_str())
        .collect();
    (!crates.is_empty()).then(|| format!(
        "{}: the output contains a checkout path. Kache uses a separate local key that other checkouts cannot reuse.",
        crates.into_iter().collect::<Vec<_>>().join(", ")
    ))
}

/// What would remove a cause, in one line. `recording` says that other misses
/// of the build recorded their details, so `explain_miss` is on already.
pub(crate) fn fix(cause: &Cause, max_size: u64, recording: bool) -> String {
    match cause {
        Cause::StoreDeclined(_) => {
            "`kache explain <crate>` shows why this compile was left out of the cache".to_string()
        }
        Cause::StoreFailed(_) => {
            "the result could not be written; check free space and run `kache doctor`".to_string()
        }
        Cause::LookupRejected(_) => {
            "an entry with this key was refused; `kache doctor --verify` checks the store"
                .to_string()
        }
        Cause::Evicted => format!(
            "the entry was evicted or never reached this machine; a cache larger than {} keeps more",
            term::bytes(max_size)
        ),
        Cause::Downstream { root, .. } => format!(
            "every crate built on {root} recompiled after it changed; an edit low in the dependency graph rebuilds the most"
        ),
        Cause::OwnInputs(groups) => {
            let changed = changed_inputs(groups);
            // Nothing more is recorded about an input outside every group.
            if *groups == [SALT_OR_EXTRA_INPUTS] {
                changed
            } else {
                format!("{changed}; `kache explain <crate>` names the exact input")
            }
        }
        Cause::OtherCheckout { groups, .. } => checkout_fix(groups),
        Cause::OtherFileName { .. } => FILE_NAME_FIX.to_string(),
        Cause::NoHistory => {
            "no earlier compile was retained; later builds can reuse a stored result".to_string()
        }
        Cause::NewUnit => {
            "a dependency, feature, profile, version, rustflags or Cargo command change gives every crate built on it a new unit; later builds of the same unit reuse the result"
                .to_string()
        }
        Cause::CcInputs => {
            "Kache does not record which input changed: it can be the source, a header, a flag, the compiler, `KACHE_KEY_SALT` or a variable named in `KACHE_KEY_ENV_VARS`. To find it, compare the `[key:...]` lines of two builds run with `KACHE_LOG=trace`"
                .to_string()
        }
        Cause::CcInconclusive => {
            "no earlier compile is certain to be of the same object by the same Kache version. If one is, the source, a header, a flag, the compiler, `KACHE_KEY_SALT` or a variable named in `KACHE_KEY_ENV_VARS` can differ. To find it, compare the `[key:...]` lines of two builds run with `KACHE_LOG=trace`"
                .to_string()
        }
        Cause::NoRecordedDiff => {
            "the recorded details do not say what changed; `kache explain <crate>` shows its key, its stored entries and its recent compiles"
                .to_string()
        }
        Cause::Unexplained if recording => {
            "`explain_miss` is on, but these compiles recorded no details: they ran before it was turned on, or are build scripts or rustdoc, for which Kache records none"
                .to_string()
        }
        Cause::Unexplained => {
            "`kache config set cache.explain_miss true` records details for future builds; earlier details cannot be reconstructed"
                .to_string()
        }
    }
}

/// [`fix`] for one cause of this build. Turning on `explain_miss` cannot help
/// when no rustc compile lacks its details.
fn group_fix(cause: &Cause, max_size: u64, analysis: &Analysis) -> String {
    let recording = analysis.cascade_recorded;
    match (cause, recording, analysis.unrecorded_rustc) {
        (Cause::Unexplained, false, 0) => {
            "Kache records no miss details for build scripts or rustdoc".to_string()
        }
        _ => fix(cause, max_size, recording),
    }
}

/// What another file-name hash means, and what can remove it.
pub(crate) const FILE_NAME_FIX: &str = "the rustflags or `cargo rustc` arguments differ, for this crate or one it is built on; if they hold a path, such as `-L <checkout>/...`, use one that is the same in both builds";

/// What would let a second checkout reuse what another one built, from the
/// key input groups that differ between them.
///
/// A group says only that something in it differs. The exact input, which
/// `kache explain <crate>` names, decides the fix: a path into the checkout
/// that kache has no mapping for wants `KACHE_BASE_DIR`, which adds nothing for
/// the workspace and target directory kache already maps; a C or C++ library a build
/// script generated with the checkout's path or a timestamp in it wants prefix
/// maps and reproducible timestamps; a flag, variable or file that really
/// differs wants nothing from kache. So the advice leads with that command and
/// names each fix with the evidence it fits.
fn checkout_fix(groups: &[String]) -> String {
    let has = |name: &str| groups.iter().any(|group| group == name);
    let mut advice: Vec<String> = Vec::new();
    if ["sources", "env_deps", "args", "link"]
        .iter()
        .any(|g| has(g))
    {
        advice.push(
            "a path into this checkout but outside the workspace and the target directory, which kache already maps: set `KACHE_BASE_DIR` to the checkout root"
                .to_string(),
        );
    }
    if has("sources") || has("link") {
        advice.push(
            "a C or C++ library a build script generated: use `-ffile-prefix-map=$PWD=.` in `CFLAGS` and `CXXFLAGS` for embedded paths; for archive timestamps use GNU ar's `D` mode (`HOST_ARFLAGS=D` for native builds using `cc`) or `ZERO_AR_DATE=1` with Apple tools"
                .to_string(),
        );
    }
    if has("remap") {
        advice.push(
            "path remapping is on in one checkout and off in the other (`KACHE_RUSTC_PATH_NORMALIZE`)"
                .to_string(),
        );
    }
    let mut message =
        "`kache explain <crate>` names the input that differs from the other checkout".to_string();
    if !advice.is_empty() {
        message.push_str("; if it is ");
        message.push_str(&advice.join("; if it is "));
    }
    let other: Vec<&str> = groups
        .iter()
        .filter(|group| !["sources", "env_deps", "args", "link", "remap"].contains(&group.as_str()))
        .map(|group| input_words(group))
        .collect();
    if !other.is_empty() {
        message.push_str("; also ");
        message.push_str(&other.join(", "));
    }
    message
}

/// What changed, in words, for the key input groups that differ.
pub(crate) fn changed_inputs(groups: &[String]) -> String {
    let changed: Vec<&str> = groups.iter().map(|group| input_words(group)).collect();
    changed.join(", ")
}

/// A cache-key input group in words.
fn input_words(group: &str) -> &str {
    match group {
        "sources" => "its source files changed",
        "args" => "compiler flags, profile, features or target changed",
        "diagnostics" => "the requested diagnostic presentation changed",
        "diagnostic_width" => "the terminal width its warnings were rendered for changed",
        "diagnostic_presentation" => {
            "the terminal width, or the diagnostic or lint flags its messages were rendered with, changed"
        }
        "env_deps" => "an environment variable it reads changed",
        "env_cfg" => "an environment variable in its build configuration changed",
        "externs" => "a dependency it links against changed",
        "package_metadata" => "a field of its Cargo.toml changed",
        "link" => "its linker or link inputs changed",
        "remap" => "its path remapping changed",
        "crate" => "its name, edition or crate type changed",
        "build_script_inputs" => "a file or variable its build script declared changed",
        SALT_OR_EXTRA_INPUTS => {
            "every input group both compiles recorded matches; it can be the key salt (`KACHE_KEY_SALT`), an extra input (`extra_inputs`), a variable named in `KACHE_KEY_ENV_VARS` or, if only one recorded it, the terminal width"
        }
        other => other,
    }
}

/// The `kache explain` report for the latest build. Pure.
pub(crate) fn render(
    builds: &Builds,
    analysis: &Analysis,
    events: &[BuildEvent],
    max_size: u64,
) -> Vec<String> {
    let latest = builds.latest;
    let mut lines = vec![term::heading(format!(
        "kache · explain · latest build of {}",
        term::home_path(Path::new(&latest.root))
    ))];
    lines.push(format!(
        "Recorded build: {}",
        kache_protocol::time::rfc3339(latest.last_activity)
    ));
    lines.push(format!(
        "Recorded with Kache {}. Installed: {}.",
        recorded_versions(latest, events).join(", "),
        crate::VERSION
    ));
    lines.push(String::new());

    let misses = analysis.misses_total;
    let unrecorded = tui_sessions::unrecorded_misses(events, &latest.events);
    let mut rows = vec![(
        "Misses",
        term::count(misses as u64),
        builds.earlier.map_or_else(
            || "no earlier build of this tree".to_string(),
            |earlier| {
                format!(
                    "{} in the build before",
                    term::count(tui_sessions::miss_count(events, &earlier.events) as u64)
                )
            },
        ),
    )];
    if unrecorded > 0 {
        rows.push((
            "Details missing",
            term::percent(percent(unrecorded, misses)),
            String::new(),
        ));
    }
    lines.extend(term::named_sections(&[("Builds", rows)]));

    lines.extend(checkout_hint(latest.events.iter().map(|&i| &events[i])));

    let mut causes = analysis.causes.clone();
    tui_sessions::sort_costliest_first(&mut causes);
    if !causes.is_empty() {
        let body: Vec<Vec<String>> = causes
            .iter()
            .map(|group| {
                vec![
                    term::duration_ms(group.compile_ms),
                    term::count(group.count as u64),
                    group.cause.describe(),
                    group.costliest_examples.join(", "),
                ]
            })
            .collect();
        lines.push(String::new());
        lines.push(term::heading("Why it missed, costliest first"));
        lines.extend(term::table(
            &["COMPILE", "COUNT", "WHY", "CRATES"],
            &[Align::Right, Align::Right, Align::Left, Align::Left],
            &body,
        ));
        lines.push(String::new());
        lines.push(term::heading("What would help"));
        let mut seen = Vec::new();
        for group in &causes {
            let fix = group_fix(&group.cause, max_size, analysis);
            if !seen.contains(&fix) {
                lines.push(format!("  - {}: {fix}", group.cause.describe()));
                seen.push(fix);
            }
        }
    }
    if analysis.misses_analyzed < analysis.misses_total {
        lines.push(format!(
            "  The newest {} of {} misses are shown.",
            term::count(analysis.misses_analyzed as u64),
            term::count(analysis.misses_total as u64)
        ));
    }

    if !analysis.chronic.is_empty() {
        lines.push(String::new());
        lines.push("Keeps missing".to_string());
        for chronic in &analysis.chronic {
            lines.push(format!(
                "  {}   missed in {} of {} builds{}",
                chronic.crate_name,
                chronic.missed,
                chronic.seen,
                if chronic.last_store_failed {
                    ", and its last result failed to store"
                } else {
                    ""
                }
            ));
        }
    }

    let (probes, real): (Vec<_>, Vec<_>) = analysis
        .passthroughs
        .iter()
        .filter(|group| group.fixed_in.is_none())
        .partition(|group| group.probe);
    if !real.is_empty() || !probes.is_empty() {
        let mut body: Vec<Vec<String>> = real
            .iter()
            .map(|group| {
                vec![
                    term::count(group.count as u64),
                    tui_sessions::passthrough_words(&format!("{}|{}", group.kind, group.reason)),
                ]
            })
            .collect();
        let probe_count: usize = probes.iter().map(|group| group.count).sum();
        if probe_count > 0 {
            body.push(vec![
                term::count(probe_count as u64),
                "compiler queries; nothing to cache, expected".to_string(),
            ]);
        }
        lines.push(String::new());
        lines.push("Not cached".to_string());
        lines.extend(term::table(
            &["COUNT", "WHY"],
            &[Align::Right, Align::Left],
            &body,
        ));
    }

    append_historical_bugs(
        &mut lines,
        analysis
            .passthroughs
            .iter()
            .filter_map(|group| group.fixed_in.map(|version| (version, group.count))),
    );

    lines.push(String::new());
    let costliest = analysis
        .costliest
        .as_ref()
        .map(|name| format!("`kache explain {name}` for the costliest miss; "))
        .unwrap_or_default();
    lines.push(format!(
        "{costliest}the build's timeline: `kache stats --format trace -o trace.json`"
    ));
    lines
}

fn percent(part: usize, whole: usize) -> f64 {
    if whole == 0 {
        0.0
    } else {
        part as f64 / whole as f64 * 100.0
    }
}

fn recorded_versions(session: &Session, events: &[BuildEvent]) -> Vec<String> {
    session
        .events
        .iter()
        .map(|&index| producer_words(&events[index].version))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn producer_words(version: &str) -> String {
    tui_sessions::producer_version(version)
        .map_or_else(|| "unknown".to_string(), |_| version.to_string())
}

fn append_historical_bugs<'a>(
    lines: &mut Vec<String>,
    groups: impl IntoIterator<Item = (&'a str, usize)>,
) {
    let mut counts = std::collections::BTreeMap::new();
    for (version, count) in groups {
        *counts.entry(version).or_insert(0) += count;
    }
    let rows = counts
        .into_iter()
        .map(|(version, count)| {
            vec![
                term::count(count as u64),
                tui_sessions::fixed_bug_words(version),
            ]
        })
        .collect::<Vec<_>>();
    if rows.is_empty() {
        return;
    }
    lines.push(String::new());
    lines.push(term::heading("Earlier Kache bugs"));
    lines.extend(term::table(
        &["COUNT", "WHAT HAPPENED"],
        &[Align::Right, Align::Left],
        &rows,
    ));
    lines.push(
        "Keep the compiled cache; these records describe failures before the fix.".to_string(),
    );
}

/// `kache explain` with no crate. Always succeeds when the log reads; a
/// script that wants a failing exit when misses grow uses `kache diff`.
pub fn run(config: &Config, root: Option<&Path>, json: bool) -> Result<()> {
    let events = events::read_events(&config.event_log_path())?;
    let root = root.map(crate::report::normalize_filter_root);
    let sessions = tui_sessions::group(
        &events,
        Duration::from_secs(crate::wrapper::BUILD_SESSION_SECS),
    );
    let Some(builds) = latest_builds(&sessions, root.as_deref()) else {
        if json {
            #[derive(serde::Serialize)]
            struct Body {
                message: &'static str,
            }
            return crate::machine::emit("explain", Body { message: NO_BUILD }, Vec::new());
        }
        println!("{NO_BUILD}");
        return Ok(());
    };
    let mut analysis = tui_sessions::analyze_session(&events, builds.latest, &sessions);
    // A build whose only misses are of a kind that never records details says
    // nothing about the setting; the config and the build's hits do.
    analysis.cascade_recorded |= config.explain_miss
        || builds
            .latest
            .events
            .iter()
            .any(|&index| events[index].key_externs_recorded);
    if json {
        let body = json_body(&builds, &analysis, &events, config.max_size);
        return crate::machine::emit("explain", body, Vec::new());
    }
    for line in render(&builds, &analysis, &events, config.max_size) {
        println!("{line}");
    }
    Ok(())
}

const NO_BUILD: &str = "no recorded build to explain";

/// List all recorded bypasses in the selected scope, without a top-N limit.
pub fn run_all(config: &Config, root: Option<&Path>, json: bool) -> Result<()> {
    let mut events = events::read_events_since(&config.event_log_path(), jiff::Timestamp::MIN)?;
    let root = root.map(crate::report::normalize_filter_root);
    if let Some(root) = &root {
        events.retain(|event| event.root == *root);
    }
    let bypass = crate::report::build_bypass_analysis(&events, usize::MAX);
    let body = SkipsBody {
        scope: "retained history",
        root,
        passthroughs: bypass.passthroughs,
        skipped: bypass.skipped,
        probes: bypass.probes,
        reasons: bypass.reasons,
        entries: bypass.slowest,
    };
    if json {
        return crate::machine::emit("explain", body, Vec::new());
    }
    for line in render_skips(&body) {
        println!("{line}");
    }
    Ok(())
}

#[derive(serde::Serialize)]
struct SkipsBody {
    scope: &'static str,
    root: Option<String>,
    passthroughs: usize,
    skipped: usize,
    probes: usize,
    reasons: Vec<crate::report::BypassReason>,
    entries: Vec<crate::report::BypassDetail>,
}

fn render_skips(body: &SkipsBody) -> Vec<String> {
    let mut lines = vec![
        term::heading(format!("kache · explain · skips · {}", body.scope)),
        String::new(),
    ];
    if let Some(root) = &body.root {
        lines.push(format!("Build tree: {}", term::home_path(Path::new(root))));
    }
    lines.push(format!(
        "{} passthroughs, {} skipped, {} compiler queries (nothing to cache).",
        term::count(body.passthroughs as u64),
        term::count(body.skipped as u64),
        term::count(body.probes as u64),
    ));
    lines.push(
        "These records describe past builds. Rebuild to check the installed version.".to_string(),
    );
    lines.push(format!("Installed Kache: {}.", crate::VERSION));
    if body.entries.is_empty() {
        lines.push("No skips or passthroughs recorded in this scope.".to_string());
        return lines;
    }
    let reasons = body
        .reasons
        .iter()
        .filter(|reason| reason.fixed_in.is_none())
        .map(|reason| {
            vec![
                term::count(reason.count as u64),
                reason.result.clone(),
                reason.route.clone(),
                tui_sessions::passthrough_words(&reason.reason),
            ]
        })
        .collect::<Vec<_>>();
    if !reasons.is_empty() {
        lines.push(String::new());
        lines.push(term::heading("Reasons"));
        lines.extend(term::table(
            &["COUNT", "RESULT", "ROUTE", "WHY"],
            &[Align::Right, Align::Left, Align::Left, Align::Left],
            &reasons,
        ));
    }
    append_historical_bugs(
        &mut lines,
        body.reasons.iter().filter_map(|reason| {
            reason
                .fixed_in
                .as_deref()
                .map(|version| (version, reason.count))
        }),
    );
    lines.push(String::new());
    lines.push(term::heading("Every skip and passthrough, slowest first"));
    let entries = body
        .entries
        .iter()
        .map(|entry| {
            vec![
                entry.timestamp.clone(),
                producer_words(&entry.version),
                entry.crate_name.clone(),
                term::home_path(Path::new(&entry.root)),
                entry.result.clone(),
                term::duration_ms(entry.elapsed_ms),
                crate::report::bypass_detail_words(
                    entry,
                    entry.fixed_in.as_deref().map_or_else(
                        || tui_sessions::passthrough_words(&entry.reason),
                        tui_sessions::fixed_bug_words,
                    ),
                ),
            ]
        })
        .collect::<Vec<_>>();
    lines.extend(term::table(
        &["WHEN", "KACHE", "CRATE", "ROOT", "RESULT", "TIME", "WHY"],
        &[
            Align::Left,
            Align::Left,
            Align::Left,
            Align::Left,
            Align::Left,
            Align::Right,
            Align::Left,
        ],
        &entries,
    ));
    lines.push(String::new());
    lines.push(
        "Only retained event-log history is available; deleted events cannot be recovered."
            .to_string(),
    );
    lines
}

/// One cause in `kache --json explain`.
#[derive(Debug, serde::Serialize)]
pub(crate) struct CauseBody {
    pub why: String,
    pub fix: String,
    pub failure: bool,
    pub count: usize,
    pub compile_ms: u64,
    /// Up to three crates, in log order.
    pub crates: Vec<String>,
    /// Up to three crates, costliest first.
    pub costliest_crates: Vec<String>,
}

/// One reason a compilation was not cached.
#[derive(Debug, serde::Serialize)]
pub(crate) struct NotCached {
    pub kind: String,
    pub reason: String,
    pub count: usize,
    pub expected: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fixed_in: Option<&'static str>,
}

/// A crate that keeps missing across builds of the tree.
#[derive(Debug, serde::Serialize)]
pub(crate) struct KeepsMissing {
    pub crate_name: String,
    pub missed: usize,
    pub seen: usize,
}

/// The body of `kache --json explain` with no crate.
#[derive(Debug, serde::Serialize)]
pub(crate) struct Body {
    pub root: String,
    pub recorded_at: String,
    pub recorded_versions: Vec<String>,
    pub installed_version: &'static str,
    pub misses: usize,
    pub earlier_misses: Option<usize>,
    pub unexplained: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkout_hint: Option<String>,
    pub causes: Vec<CauseBody>,
    pub not_cached: Vec<NotCached>,
    pub keeps_missing: Vec<KeepsMissing>,
}

/// The JSON report for the latest build, causes costliest first. Pure.
pub(crate) fn json_body(
    builds: &Builds,
    analysis: &Analysis,
    events: &[BuildEvent],
    max_size: u64,
) -> Body {
    let mut causes = analysis.causes.clone();
    causes.sort_by(|a, b| {
        b.compile_ms
            .cmp(&a.compile_ms)
            .then_with(|| a.cause.cmp(&b.cause))
    });
    Body {
        root: builds.latest.root.clone(),
        recorded_at: kache_protocol::time::rfc3339(builds.latest.last_activity),
        recorded_versions: recorded_versions(builds.latest, events),
        installed_version: crate::VERSION,
        misses: analysis.misses_total,
        earlier_misses: builds
            .earlier
            .map(|earlier| tui_sessions::miss_count(events, &earlier.events)),
        unexplained: tui_sessions::unexplained_misses(events, &builds.latest.events),
        checkout_hint: checkout_hint(builds.latest.events.iter().map(|&i| &events[i])),
        causes: causes
            .iter()
            .map(|group| CauseBody {
                why: group.cause.describe(),
                fix: group_fix(&group.cause, max_size, analysis),
                failure: group.cause.is_failure(),
                count: group.count,
                compile_ms: group.compile_ms,
                crates: group.examples.clone(),
                costliest_crates: group.costliest_examples.clone(),
            })
            .collect(),
        not_cached: analysis
            .passthroughs
            .iter()
            .map(|group| NotCached {
                kind: group.kind.clone(),
                reason: group.reason.clone(),
                count: group.count,
                expected: group.probe,
                fixed_in: group.fixed_in,
            })
            .collect(),
        keeps_missing: analysis
            .chronic
            .iter()
            .map(|chronic| KeepsMissing {
                crate_name: chronic.crate_name.clone(),
                missed: chronic.missed,
                seen: chronic.seen,
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::EventResult;

    fn ev(name: &str, result: EventResult, session: &str, secs: i64, key: &str) -> BuildEvent {
        let mut event = BuildEvent::new_for_test(name, result);
        event.root = "/w".to_string();
        event.session_id = session.to_string();
        event.ts = jiff::Timestamp::from_second(1_700_000_000 + secs).unwrap();
        event.cache_key = key.to_string();
        event.compile_time_ms = 1_000;
        event
    }

    fn sessions(events: &[BuildEvent]) -> Vec<Session> {
        tui_sessions::group(events, Duration::from_secs(300))
    }

    #[test]
    fn the_latest_build_and_the_one_before_come_from_one_tree() {
        let mut other = ev("z", EventResult::Miss, "o1", 50, "zk");
        other.root = "/other".to_string();
        let events = vec![
            ev("a", EventResult::Miss, "s1", 1, "k1"),
            ev("a", EventResult::LocalHit, "s2", 20, "k1"),
            other,
        ];
        let all = sessions(&events);
        let builds = latest_builds(&all, None).unwrap();
        assert_eq!(builds.latest.root, "/other", "newest anywhere");
        assert!(builds.earlier.is_none(), "no earlier build of /other");
        let builds = latest_builds(&all, Some("/w")).unwrap();
        assert_eq!(builds.latest.key, "id:s2");
        assert_eq!(builds.earlier.unwrap().key, "id:s1");
        assert!(latest_builds(&all, Some("/none")).is_none());
        assert!(latest_builds(&[], None).is_none());
    }

    #[test]
    fn every_cause_says_what_would_help() {
        let max = 5 << 30;
        assert!(
            fix(&Cause::StoreDeclined("x".into()), max, false).contains("kache explain <crate>")
        );
        assert!(fix(&Cause::StoreFailed("x".into()), max, false).contains("kache doctor"));
        assert!(fix(&Cause::LookupRejected("x".into()), max, false).contains("--verify"));
        assert!(fix(&Cause::Evicted, max, false).contains("larger than 5.0 GiB"));
        assert!(
            fix(
                &Cause::Downstream {
                    root: "serde".into(),
                    complete: true
                },
                max,
                false
            )
            .starts_with("every crate built on serde")
        );
        assert_eq!(
            fix(
                &Cause::OwnInputs(vec!["sources".into(), "env_deps".into()]),
                max,
                false
            ),
            "its source files changed, an environment variable it reads changed; `kache explain <crate>` names the exact input"
        );
        let salt = fix(
            &Cause::OwnInputs(vec!["salt_or_extra_inputs".into()]),
            max,
            false,
        );
        assert!(salt.contains("the key salt (`KACHE_KEY_SALT`)"), "{salt}");
        assert!(!salt.contains("names the exact input"), "{salt}");
        assert!(!salt.contains("likely"), "{salt}");
        assert!(fix(&Cause::NoHistory, max, false).starts_with("no earlier compile was retained"));
        let file_name = fix(
            &Cause::OtherFileName {
                baseline_root: Some("/a".into()),
                other_groups: Vec::new(),
            },
            max,
            false,
        );
        assert!(
            file_name.starts_with("the rustflags or `cargo rustc` arguments differ"),
            "{file_name}"
        );
        assert!(!file_name.contains("probably"), "{file_name}");
        assert!(fix(&Cause::NewUnit, max, false).starts_with(
            "a dependency, feature, profile, version, rustflags or Cargo command change gives every crate"
        ));
        let checkout = |groups: &[&str]| {
            fix(
                &Cause::OtherCheckout {
                    groups: groups.iter().map(|g| g.to_string()).collect(),
                    baseline_root: "/a".into(),
                },
                max,
                false,
            )
        };
        // Wording: which advice each differing group earns. Whether a base
        // directory or a prefix map actually equalizes the keys is the cache
        // key's own tests; this says only that the advice points at them for
        // the groups they can affect, and nowhere else.
        let env = checkout(&["env_deps"]);
        assert!(
            env.starts_with("`kache explain <crate>` names the input"),
            "{env}"
        );
        assert!(env.contains("if it is a path into this checkout"), "{env}");
        assert!(env.contains("KACHE_BASE_DIR"), "{env}");
        assert!(
            env.contains("outside the workspace and the target directory"),
            "{env}"
        );
        assert!(!env.contains("-ffile-prefix-map"), "{env}");
        for group in ["sources", "link"] {
            let text = checkout(&[group]);
            assert!(text.contains("KACHE_BASE_DIR"), "{text}");
            assert!(text.contains("if it is a C or C++ library"), "{text}");
            assert!(text.contains("-ffile-prefix-map=$PWD=."), "{text}");
            assert!(text.contains("GNU ar's `D` mode"), "{text}");
            assert!(text.contains("HOST_ARFLAGS=D"), "{text}");
            assert!(text.contains("ZERO_AR_DATE=1"), "{text}");
            assert!(text.contains("with Apple tools"), "{text}");
        }
        assert!(checkout(&["args"]).contains("KACHE_BASE_DIR"));
        let remap = checkout(&["remap"]);
        assert!(remap.contains("KACHE_RUSTC_PATH_NORMALIZE"), "{remap}");
        assert!(!remap.contains("KACHE_BASE_DIR"), "{remap}");
        // A group no path explains is named, with no path advice.
        let edition = checkout(&["crate"]);
        assert!(
            edition.contains("also its name, edition or crate type changed"),
            "{edition}"
        );
        assert!(!edition.contains("KACHE_BASE_DIR"), "{edition}");
        let recorded_fix = fix(&Cause::NoRecordedDiff, max, false);
        assert!(recorded_fix.contains("recorded details"), "{recorded_fix}");
        assert!(!recorded_fix.contains("explain_miss"), "{recorded_fix}");
        assert!(fix(&Cause::Unexplained, max, false).contains("config set cache.explain_miss"));
        let cc = fix(&Cause::CcInputs, max, false);
        assert!(cc.contains("it can be the source"), "{cc}");
        assert!(cc.contains("`KACHE_KEY_SALT`"), "{cc}");
        let unsure = fix(&Cause::CcInconclusive, max, false);
        assert!(unsure.contains("`KACHE_LOG=trace`"), "{unsure}");
        assert!(unsure.contains("a flag, the compiler"), "{unsure}");
        for text in [
            recorded_fix,
            cc,
            unsure,
            fix(&Cause::Unexplained, max, true),
        ] {
            assert!(!text.contains("config set"), "already on: {text}");
        }
        for (group, words) in [
            ("args", "flags"),
            ("diagnostics", "diagnostic presentation"),
            ("diagnostic_width", "terminal width"),
            ("diagnostic_presentation", "terminal width, or"),
            ("env_cfg", "build configuration"),
            ("externs", "dependency"),
            ("link", "linker"),
            ("remap", "remapping"),
            ("crate", "edition"),
            ("build_script_inputs", "build script declared"),
            ("package_metadata", "Cargo.toml"),
        ] {
            assert!(input_words(group).contains(words), "{group}");
        }
        assert_eq!(input_words("outcome_lints"), "outcome_lints");
    }

    #[test]
    fn checkout_hint_uses_only_valid_keys_on_this_builds_misses() {
        let key = format!("checkout-{}", "a".repeat(64));
        let mut events = vec![
            ev("older", EventResult::Miss, "before", 0, &key),
            ev("hit", EventResult::LocalHit, "now", 10, &key),
            ev("shared", EventResult::Miss, "now", 11, &"b".repeat(64)),
            ev("broken", EventResult::Miss, "now", 12, "checkout-short"),
            ev("unknown", EventResult::Miss, "now", 13, ""),
        ];
        assert_eq!(checkout_hint(events[1..].iter()), None);
        events.push(ev("lib", EventResult::Miss, "now", 14, &key));
        events.push(ev("app", EventResult::Dup, "now", 15, &key));
        let all = sessions(&events);
        let builds = latest_builds(&all, None).unwrap();
        let analysis = tui_sessions::analyze_session(&events, builds.latest, &all);
        let hint = "app, lib: the output contains a checkout path. Kache uses a separate local key that other checkouts cannot reuse.";
        assert!(
            render(&builds, &analysis, &events, 0)
                .iter()
                .any(|line| line == hint)
        );
        assert_eq!(
            json_body(&builds, &analysis, &events, 0)
                .checkout_hint
                .as_deref(),
            Some(hint)
        );
    }

    #[test]
    fn the_report_ranks_causes_by_compile_time_and_names_the_next_step() {
        let mut changed = ev("cheap", EventResult::Miss, "s2", 21, "c2");
        changed.key_diff = vec!["sources".to_string()];
        changed.compile_time_ms = 100;
        let mut evicted = ev("costly", EventResult::Miss, "s2", 22, "k1");
        evicted.compile_time_ms = 9_000;
        let mut probe = ev("probe", EventResult::Passthrough, "s2", 23, "");
        probe.passthrough_reason = "not-a-compile|--print cfg".to_string();
        let mut link = ev("app", EventResult::Passthrough, "s2", 24, "");
        link.passthrough_reason = "unsupported|cc link mode".to_string();
        let events = vec![
            ev("costly", EventResult::LocalHit, "s1", 1, "k1"),
            ev("cheap", EventResult::Miss, "s1", 2, "c1"),
            changed,
            evicted,
            probe,
            link,
        ];
        let all = sessions(&events);
        let builds = latest_builds(&all, None).unwrap();
        let analysis = tui_sessions::analyze_session(&events, builds.latest, &all);
        let lines = render(&builds, &analysis, &events, 5 << 30);
        let text = lines.join("\n");
        assert_eq!(lines[0], "kache · explain · latest build of /w");
        assert!(
            text.contains("  Misses   2   1 in the build before"),
            "{text}"
        );
        assert!(!text.contains("Details missing"), "{text}");
        let costly = lines.iter().position(|l| l.contains("costly")).unwrap();
        let cheap = lines.iter().position(|l| l.contains("cheap")).unwrap();
        assert!(costly < cheap, "costliest first: {text}");
        assert!(lines[costly].contains("exact key"), "{text}");
        assert!(text.contains("What would help"), "{text}");
        assert!(text.contains("larger than 5.0 GiB"), "{text}");
        assert!(text.contains("unsupported: cc link mode"), "{text}");
        assert!(
            text.contains("compiler queries; nothing to cache, expected"),
            "{text}"
        );
        assert_eq!(
            lines.last().unwrap(),
            "`kache explain costly` for the costliest miss; the build's timeline: `kache stats --format trace -o trace.json`"
        );
    }

    #[test]
    fn the_footer_names_the_costliest_miss_not_the_first() {
        let costed = |name: &str, secs, ms| {
            let mut miss = ev(name, EventResult::Miss, "s1", secs, name);
            miss.compile_time_ms = ms;
            miss.key_diff = vec!["sources".to_string()];
            miss
        };
        let mut edit = ev("edit", EventResult::Passthrough, "s1", 4, "");
        edit.passthrough_reason = "adaptive active".to_string();
        let events = vec![
            costed("early", 1, 100),
            costed("heavy", 2, 9_000),
            costed("late", 3, 200),
            edit,
        ];
        let (lines, body) = report(&events);
        // JSON keeps the crates in log order and adds the costliest apart.
        assert_eq!(body.causes[0].crates, ["early", "heavy", "late"]);
        assert_eq!(body.causes[0].costliest_crates, ["heavy", "late", "early"]);
        let text = lines.join("\n");
        assert!(text.contains("Why it missed, costliest first"), "{text}");
        assert!(text.contains("heavy, late, early"), "{text}");
        assert!(
            text.contains("edit rebuild: rustc rebuilt a crate still being edited incrementally"),
            "{text}"
        );
        assert!(
            lines
                .last()
                .unwrap()
                .starts_with("`kache explain heavy` for the costliest miss; "),
            "{text}"
        );
    }

    #[test]
    fn a_build_with_no_misses_and_no_history_says_so() {
        let events = vec![ev("a", EventResult::LocalHit, "s1", 1, "k1")];
        let all = sessions(&events);
        let builds = latest_builds(&all, None).unwrap();
        let analysis = tui_sessions::analyze_session(&events, builds.latest, &all);
        let text = render(&builds, &analysis, &events, 1 << 30).join("\n");
        assert!(text.contains("no earlier build of this tree"), "{text}");
        assert!(!text.contains("Details missing"), "{text}");
        assert!(!text.contains("Why it missed"), "{text}");
        assert!(text.ends_with("the build's timeline: `kache stats --format trace -o trace.json`"));
        assert_eq!(percent(1, 4), 25.0);
        assert_eq!(percent(1, 0), 0.0);
    }

    fn report(events: &[BuildEvent]) -> (Vec<String>, Body) {
        let all = sessions(events);
        let builds = latest_builds(&all, None).unwrap();
        let analysis = tui_sessions::analyze_session(events, builds.latest, &all);
        (
            render(&builds, &analysis, events, 1 << 30),
            json_body(&builds, &analysis, events, 1 << 30),
        )
    }

    #[test]
    fn fixed_prediction_errors_are_separate_without_hiding_current_failures() {
        let reason = "refused|build-script cache bypassed: no such column: prediction_json in SELECT schema, prediction_json, last_used FROM input_predictions WHERE identity = ?1";
        let events = ["1.2.2", "2.0.0-rc.2", "2.0.0-rc.3", "", "0.0.0"]
            .into_iter()
            .enumerate()
            .map(|(index, version)| {
                let mut event = ev(
                    "build_script_run",
                    EventResult::Passthrough,
                    "s1",
                    index as i64,
                    "",
                );
                event.version = version.to_string();
                event.passthrough_reason = reason.to_string();
                event
            })
            .collect::<Vec<_>>();
        let (lines, body) = report(&events);
        let text = lines.join("\n");
        let (current, historical) = text.split_once("Earlier Kache bugs").unwrap();
        assert!(current.contains("Not cached"), "{text}");
        assert!(
            current.contains("incompatible prediction metadata"),
            "{text}"
        );
        assert!(!current.contains("fixed in Kache"), "{text}");
        assert!(historical.contains("fixed in Kache 2.0.0-rc.3"), "{text}");
        assert!(historical.contains("Keep the compiled cache"), "{text}");
        assert_eq!(
            body.recorded_versions,
            ["1.2.2", "2.0.0-rc.2", "2.0.0-rc.3", "unknown"]
        );
        assert_eq!(body.installed_version, crate::VERSION);
        assert!(text.contains(&format!("Installed: {}.", crate::VERSION)));
        assert_eq!(body.not_cached.len(), 2);
        let fixed = body
            .not_cached
            .iter()
            .find(|group| group.fixed_in.is_some())
            .unwrap();
        let unfixed = body
            .not_cached
            .iter()
            .find(|group| group.fixed_in.is_none())
            .unwrap();
        assert_eq!(fixed.fixed_in, Some("2.0.0-rc.3"));
        assert_eq!(fixed.count, 2);
        assert_eq!(unfixed.count, 3);
        assert_eq!(format!("{}|{}", fixed.kind, fixed.reason), reason);

        let (only_old, _) = report(&events[..2]);
        let old_text = only_old.join("\n");
        assert!(!old_text.contains("Not cached"), "{old_text}");
        assert!(old_text.contains("Earlier Kache bugs"), "{old_text}");

        let (only_current, _) = report(&events[2..]);
        let current_text = only_current.join("\n");
        assert!(current_text.contains("Not cached"), "{current_text}");
        assert!(
            !current_text.contains("Earlier Kache bugs"),
            "{current_text}"
        );
    }

    #[test]
    fn prediction_bug_classification_requires_an_affected_producer() {
        let reason = "refused|build-script cache bypassed: no such column: prediction_json in SELECT schema FROM input_predictions";
        for version in ["1.2.2", "2.0.0-rc.1", "2.0.0-rc.2+local"] {
            assert_eq!(
                tui_sessions::passthrough_fixed_in(reason, version),
                Some("2.0.0-rc.3"),
                "{version}"
            );
        }
        for version in [
            "",
            "unknown",
            "0.0.0",
            "0.0.0-dev",
            "2.0.0-rc.3",
            "2.0.0-rc.4",
            "2.0.0",
            "3.0.0",
        ] {
            assert_eq!(
                tui_sessions::passthrough_fixed_in(reason, version),
                None,
                "{version}"
            );
        }
        assert_eq!(
            tui_sessions::passthrough_fixed_in("refused|other error", "2.0.0-rc.2"),
            None
        );
    }

    #[test]
    fn historical_variants_share_one_row_and_unknown_versions_are_omitted() {
        let select = "build-script cache bypassed: no such column: prediction_json in SELECT schema FROM input_predictions";
        let insert = "build-script cache bypassed: no such column: prediction_json in INSERT OR REPLACE INTO input_predictions";
        let reasons = [
            format!("refused|{select}"),
            format!("refused: {select}"),
            format!("refused|{insert}"),
            format!("refused: {insert}"),
        ];
        let mut events = reasons
            .iter()
            .enumerate()
            .map(|(index, reason)| {
                let mut event = ev(
                    "build_script_run",
                    EventResult::Passthrough,
                    "s1",
                    index as i64,
                    "",
                );
                event.version = "2.0.0-rc.2".into();
                event.passthrough_reason = reason.clone();
                event
            })
            .collect::<Vec<_>>();
        let (_, old) = report(&events);
        assert_eq!(old.not_cached.len(), 1);
        assert_eq!(old.not_cached[0].count, 4);
        let old_bypass = crate::report::build_bypass_analysis(&events, usize::MAX);
        let old_skips = SkipsBody {
            scope: "all history",
            root: None,
            passthroughs: 4,
            skipped: 0,
            probes: 0,
            reasons: old_bypass.reasons,
            entries: old_bypass.slowest,
        };
        let old_text = render_skips(&old_skips).join("\n");
        assert!(!old_text.contains("Reasons"), "{old_text}");
        let old_summary = old_text.split("Every skip").next().unwrap();
        assert_eq!(
            old_summary.matches("fixed in Kache").count(),
            1,
            "{old_summary}"
        );

        for version in ["2.0.0-rc.3", "0.0.0-dev", "invalid"] {
            let mut event = events[0].clone();
            event.version = version.into();
            events.push(event);
        }
        let (lines, body) = report(&events);
        assert_eq!(body.not_cached.len(), 2);
        assert_eq!(lines.join("\n").matches("fixed in Kache").count(), 1);
        assert_eq!(
            body.recorded_versions,
            ["2.0.0-rc.2", "2.0.0-rc.3", "unknown"]
        );
        let json = serde_json::to_value(&body).unwrap();
        let current = json["not_cached"]
            .as_array()
            .unwrap()
            .iter()
            .find(|group| group.get("fixed_in").is_none())
            .unwrap();
        assert_eq!(current["count"], 3);
        let all = sessions(&events);
        let analysis = tui_sessions::analyze_session(&events, &all[0], &all);
        assert_eq!(analysis.passthroughs.len(), 2);
        assert!(
            analysis
                .passthroughs
                .iter()
                .find(|group| group.fixed_in.is_some())
                .unwrap()
                .words()
                .contains("fixed in Kache 2.0.0-rc.3")
        );
        let bypass = crate::report::build_bypass_analysis(&events, usize::MAX);
        let unknown = bypass
            .slowest
            .iter()
            .filter(|detail| detail.version.is_empty())
            .collect::<Vec<_>>();
        assert_eq!(unknown.len(), 2);
        for detail in unknown {
            assert!(
                serde_json::to_value(detail)
                    .unwrap()
                    .get("version")
                    .is_none()
            );
        }
        assert_eq!(
            bypass
                .slowest
                .iter()
                .filter(|detail| reasons.contains(&detail.reason))
                .count(),
            7
        );
    }

    #[test]
    fn historical_summary_combines_routes_without_losing_counts() {
        let mut lines = Vec::new();
        append_historical_bugs(&mut lines, [("2.0.0-rc.3", 2), ("2.0.0-rc.3", 3)]);
        let text = lines.join("\n");
        assert_eq!(text.matches("fixed in Kache").count(), 1);
        assert!(
            lines.iter().any(|line| line.trim_start().starts_with("5 ")),
            "{text}"
        );
    }

    #[test]
    fn missing_details_are_a_recording_gap_and_historical_errors_remain_in_json() {
        let mut bypass = ev("build_script_run", EventResult::Passthrough, "s2", 22, "");
        let sql_error = "build-script cache bypassed: no such column: prediction_json in SELECT schema, prediction_json, last_used FROM input_predictions WHERE identity = ?1 at offset 15";
        bypass.passthrough_reason = format!("refused|{sql_error}");
        let mut missed = ev("a", EventResult::Miss, "s2", 21, "new");
        missed.key_fields.insert("args".into(), "digest".into());
        let events = vec![ev("a", EventResult::Miss, "s1", 1, "old"), missed, bypass];
        let (lines, body) = report(&events);
        let text = lines.join("\n");
        assert!(
            text.contains("Recorded build: 2023-11-14T22:13:42+00:00"),
            "{text}"
        );
        assert!(text.contains("Details missing"), "{text}");
        assert!(text.contains("miss details were not recorded"), "{text}");
        assert!(
            text.contains("earlier details cannot be reconstructed"),
            "{text}"
        );
        assert!(
            text.contains("kache config set cache.explain_miss true"),
            "{text}"
        );
        assert!(
            text.contains("incompatible prediction metadata in the cache index"),
            "{text}"
        );
        assert!(!text.contains("SELECT"), "{text}");
        assert_eq!(body.recorded_at, "2023-11-14T22:13:42+00:00");
        assert_eq!(body.unexplained, 1);
        assert!(!body.causes[0].failure);
        assert_eq!(body.not_cached[0].reason, sql_error);
        assert_eq!(
            tui_sessions::passthrough_words(
                "refused|build-script cache bypassed: no such column: other in SELECT other"
            ),
            "refused: build-script cache bypassed: no such column: other in SELECT other"
        );
    }

    /// The advice to turn on `explain_miss` is for builds that ran without it.
    #[test]
    fn a_build_that_recorded_its_details_gets_no_advice_to_record_them() {
        let recorded = |session: &str, secs: i64| {
            let mut e = ev("a", EventResult::Dup, session, secs, "k");
            e.key_externs_recorded = true;
            e
        };
        let mut events = vec![recorded("s1", 1), recorded("s2", 21)];
        let (lines, body) = report(&events);
        let text = lines.join("\n");
        assert!(
            text.contains("no input change found in recorded details"),
            "{text}"
        );
        assert!(!text.contains("Details missing"), "{text}");
        assert!(!text.contains("explain_miss"), "{text}");
        assert_eq!(body.unexplained, 1);

        // A kind of compile that never records details, in the same build.
        events.insert(1, ev("docs", EventResult::Miss, "s1", 2, "d1"));
        events.push(ev("docs", EventResult::Miss, "s2", 22, "d2"));
        let (lines, _) = report(&events);
        let text = lines.join("\n");
        assert!(text.contains("Details missing"), "{text}");
        assert!(text.contains("`explain_miss` is on"), "{text}");
        assert!(!text.contains("config set"), "{text}");
    }

    #[test]
    fn a_build_with_only_build_script_misses_gets_no_advice_to_record_them() {
        let name = crate::build_script::CRATE_NAME;
        let (lines, body) = report(&[
            ev(name, EventResult::Miss, "s1", 1, "old"),
            ev(name, EventResult::Miss, "s2", 21, "new"),
        ]);
        let text = lines.join("\n");
        let expected = "Kache records no miss details for build scripts or rustdoc";
        assert!(text.contains(expected), "{text}");
        assert!(!text.contains("explain_miss"), "{text}");
        assert_eq!(body.causes[0].fix, expected);
    }

    #[test]
    fn recorded_details_without_diff_never_suggest_enabling_explain_miss() {
        let mut before = ev("a", EventResult::Miss, "s1", 1, "old");
        before.unit_id = "u1".into();
        let mut after = ev("a", EventResult::Miss, "s2", 21, "new");
        after.unit_id = "u1".into();
        after.key_externs_recorded = true;
        let (lines, body) = report(&[before, after]);
        let text = lines.join("\n");
        assert!(
            text.contains("no input change found in recorded details"),
            "{text}"
        );
        assert!(!text.contains("miss details were not recorded"), "{text}");
        assert!(
            !text.contains("kache config set cache.explain_miss true"),
            "{text}"
        );
        assert_eq!(body.unexplained, 1);
    }

    #[test]
    fn the_json_body_carries_the_same_report() {
        let mut evicted = ev("costly", EventResult::Miss, "s2", 22, "k1");
        evicted.compile_time_ms = 9_000;
        let mut cheap = ev("cheap", EventResult::Miss, "s2", 21, "c2");
        cheap.key_diff = vec!["sources".to_string()];
        let mut probe = ev("probe", EventResult::Passthrough, "s2", 23, "");
        probe.passthrough_reason = "not-a-compile|--print cfg".to_string();
        let events = vec![
            ev("costly", EventResult::LocalHit, "s1", 1, "k1"),
            ev("cheap", EventResult::Miss, "s1", 2, "c1"),
            cheap,
            evicted,
            probe,
        ];
        let (_, body) = report(&events);
        assert_eq!(body.root, "/w");
        assert_eq!(body.misses, 2);
        assert_eq!(body.earlier_misses, Some(1));
        assert_eq!(body.causes[0].crates, ["costly"], "costliest first");
        assert_eq!(body.causes[0].costliest_crates, ["costly"]);
        assert!(body.causes[0].failure);
        assert!(body.causes[0].fix.contains("1.0 GiB"));
        assert_eq!(body.causes[1].compile_ms, 1_000);
        assert!(!body.causes[1].failure);
        assert_eq!(body.not_cached.len(), 1);
        assert!(body.not_cached[0].expected);
        assert!(body.keeps_missing.is_empty());
    }

    #[test]
    fn not_cached_lists_real_reasons_and_probes_apart() {
        let mut probe = ev("probe", EventResult::Passthrough, "s1", 1, "");
        probe.passthrough_reason = "not-a-compile|--print cfg".to_string();
        let (only_probes, _) = report(&[probe]);
        let text = only_probes.join("\n");
        assert!(text.contains("Not cached"), "{text}");
        assert!(
            text.contains("compiler queries; nothing to cache, expected"),
            "{text}"
        );

        let mut link = ev("app", EventResult::Passthrough, "s1", 1, "");
        link.passthrough_reason = "unsupported|cc link mode".to_string();
        let (only_real, _) = report(&[link]);
        let text = only_real.join("\n");
        assert!(text.contains("unsupported: cc link mode"), "{text}");
        assert!(!text.contains("compiler queries"), "{text}");

        let (neither, _) = report(&[ev("a", EventResult::LocalHit, "s1", 1, "k")]);
        assert!(!neither.join("\n").contains("Not cached"));
    }

    #[test]
    fn a_capped_analysis_says_how_many_misses_it_shows() {
        let events = vec![ev("a", EventResult::Miss, "s1", 1, "k")];
        let all = sessions(&events);
        let builds = latest_builds(&all, None).unwrap();
        let mut analysis = tui_sessions::analyze_session(&events, builds.latest, &all);
        let full = render(&builds, &analysis, &events, 1 << 30).join("\n");
        assert!(!full.contains("misses are shown"), "{full}");
        assert!(!full.contains("Keeps missing"), "{full}");
        analysis.chronic.push(tui_sessions::Chronic {
            crate_name: "flaky".to_string(),
            missed: 3,
            seen: 4,
            last_store_failed: true,
        });
        let chronic = render(&builds, &analysis, &events, 1 << 30).join("\n");
        assert!(
            chronic.contains("Keeps missing\n  flaky   missed in 3 of 4 builds, and its last result failed to store"),
            "{chronic}"
        );
        analysis.misses_total = 3;
        let capped = render(&builds, &analysis, &events, 1 << 30).join("\n");
        assert!(
            capped.contains("The newest 1 of 3 misses are shown."),
            "{capped}"
        );
    }

    #[test]
    fn an_unreadable_log_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().join("cache"));
        std::fs::create_dir_all(config.event_log_path()).unwrap();
        assert!(run(&config, None, false).is_err());
        assert!(run(&config, None, true).is_err());
    }
}
