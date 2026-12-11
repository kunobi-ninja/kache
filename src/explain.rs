//! `kache explain` with no crate: why the latest build missed, cause by
//! cause, costliest first, with what would remove each cause.

use crate::config::Config;
use crate::events::{self, BuildEvent, PathKeptEnvDep, PathKeptReason};
use crate::term::{self, Align};
use crate::tui_sessions::{self, Analysis, Cause, Session};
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

/// What would remove a cause, in one line.
pub(crate) fn fix(cause: &Cause, max_size: u64) -> String {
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
            let changed: Vec<&str> = groups.iter().map(|group| input_words(group)).collect();
            format!(
                "{}; `kache explain <crate>` names the exact input",
                changed.join(", ")
            )
        }
        Cause::OtherCheckout { groups, .. } => checkout_fix(groups),
        Cause::NoHistory => {
            "no earlier compile was retained; later builds can reuse a stored result".to_string()
        }
        Cause::Unexplained => {
            "`kache config set cache.explain_miss true` records details for future builds; earlier details cannot be reconstructed"
                .to_string()
        }
    }
}

/// What would let a second checkout reuse what another one built, from the
/// key input groups that differ between them.
///
/// A group says only that something in it differs. The exact input, which
/// `kache explain <crate>` names, decides the fix: a path into the checkout
/// that kache did not map wants `KACHE_BASE_DIR`; a C or C++ library a build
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
            "a path into this checkout that kache did not map: set `KACHE_BASE_DIR` to the checkout root"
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

/// A cache-key input group in words.
fn input_words(group: &str) -> &str {
    match group {
        "sources" => "its source files changed",
        "args" => "compiler flags, profile, features or target changed",
        "diagnostics" => "the requested diagnostic presentation changed",
        "env_deps" => "an environment variable it reads changed",
        "env_cfg" => "an environment variable in its build configuration changed",
        "externs" => "a dependency it links against changed",
        "link" => "its linker or link inputs changed",
        "remap" => "its path remapping changed",
        "crate" => "its name, edition or crate type changed",
        "build_script_inputs" => "a file or variable its build script declared changed",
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
    let unexplained = tui_sessions::unexplained_misses(events, &latest.events);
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
    if unexplained > 0 {
        rows.push((
            "Details missing",
            term::percent(percent(unexplained, misses)),
            String::new(),
        ));
    }
    lines.extend(term::named_sections(&[("Builds", rows)]));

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
            let fix = fix(&group.cause, max_size);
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

    checkout_path_section(
        &mut lines,
        "Keys with checkout paths",
        "KEY FIELDS (ROOTS)",
        &path_tainted(events, &latest.events),
        tainted_fields_words,
        &["Another checkout computes other keys for these and misses. Kache maps these roots, so each path reached the key without that mapping, for example in a cfg value a build script emits. `kache explain <crate>` names the fields of that crate's miss.".to_string()],
    );
    let kept = path_kept(events, &latest.events, true);
    let mut footer = vec!["The crate builds its checkout path into its output, so kache keeps the path in the key and each checkout gets its own key by design.".to_string()];
    footer.extend(kept_reason_footer(&kept));
    checkout_path_section(
        &mut lines,
        "Keys that keep a checkout path on purpose",
        "VARIABLES (REASON: ROOTS)",
        &kept,
        kept_env_deps_words,
        &footer,
    );
    let unproven = path_kept(events, &latest.events, false);
    let mut footer = vec!["Kache keeps these values literal because it has no proof the crate does not build them into its output, so another checkout misses. Whether the crate uses the value decides the remedy.".to_string()];
    footer.extend(kept_reason_footer(&unproven));
    checkout_path_section(
        &mut lines,
        "Keys that keep a checkout path without proof",
        "VARIABLES (REASON: ROOTS)",
        &unproven,
        kept_env_deps_words,
        &footer,
    );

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
    let analysis = tui_sessions::analyze_session(&events, builds.latest, &sessions);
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

/// A compile of the latest build whose key holds a checkout path: in
/// `path_tainted`, each key field with its roots; in `path_kept` and
/// `path_unproven`, each environment variable with its reason and roots.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct PathTainted<T = Vec<String>> {
    pub crate_name: String,
    /// The package, when the event names one.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub package: String,
    /// The Cargo unit, when the event names one (`[cache] explain_miss`).
    #[serde(skip_serializing_if = "String::is_empty")]
    pub unit_id: String,
    /// In `path_tainted`: each key field holding a path that got past the
    /// mapping, with its roots ([`BuildEvent::path_tainted_fields`]). In
    /// `path_kept` and `path_unproven`: each environment variable whose
    /// value the key keeps literal, with its reason and roots
    /// ([`BuildEvent::path_kept_env_deps`]).
    pub fields: std::collections::BTreeMap<String, T>,
}

/// The env deps of `event` kept literal for a reason whose
/// [`PathKeptReason::by_design`] is `by_design`.
fn kept_env_deps(
    event: &BuildEvent,
    by_design: bool,
) -> std::collections::BTreeMap<String, PathKeptEnvDep> {
    event
        .path_kept_env_deps
        .iter()
        .filter(|(_, dep)| dep.reason.by_design() == by_design)
        .map(|(var, dep)| (var.clone(), dep.clone()))
        .collect()
}

/// The compiles in `build` for which `pick` finds checkout paths, once per
/// unit and set of fields, in log order. A unit is its crate, package and
/// Cargo unit as far as the event names them: every build script compiles
/// as `build_script_build` without a package, so without `explain_miss`
/// build scripts of different packages with the same fields share a row.
fn path_units<T: PartialEq>(
    events: &[BuildEvent],
    build: &[usize],
    pick: impl Fn(&BuildEvent) -> std::collections::BTreeMap<String, T>,
) -> Vec<PathTainted<T>> {
    let mut units: Vec<PathTainted<T>> = Vec::new();
    for event in build.iter().map(|&index| &events[index]) {
        let unit = PathTainted {
            crate_name: event.crate_name.clone(),
            package: event.package.clone(),
            unit_id: event.unit_id.clone(),
            fields: pick(event),
        };
        if !unit.fields.is_empty() && !units.contains(&unit) {
            units.push(unit);
        }
    }
    units
}

/// Compiles whose key holds a path that got past the mapping.
fn path_tainted(events: &[BuildEvent], build: &[usize]) -> Vec<PathTainted> {
    path_units(events, build, |event| event.path_tainted_fields.clone())
}

/// Compiles whose key keeps an env-dep path literal, for a reason whose
/// [`PathKeptReason::by_design`] is `by_design`.
fn path_kept(
    events: &[BuildEvent],
    build: &[usize],
    by_design: bool,
) -> Vec<PathTainted<PathKeptEnvDep>> {
    path_units(events, build, |event| kept_env_deps(event, by_design))
}

/// A section listing `units`, when there are any, with `words` for each
/// unit's fields and the `footer` lines under the table. A unit is named by
/// its crate, and its package and Cargo unit where another row has that
/// crate.
fn checkout_path_section<T>(
    lines: &mut Vec<String>,
    heading: &str,
    column: &str,
    units: &[PathTainted<T>],
    words: impl Fn(&std::collections::BTreeMap<String, T>) -> String,
    footer: &[String],
) {
    if units.is_empty() {
        return;
    }
    let body: Vec<Vec<String>> = units
        .iter()
        .map(|unit| {
            let shared = units
                .iter()
                .filter(|other| other.crate_name == unit.crate_name)
                .count()
                > 1;
            let parts: Vec<&str> = [&unit.package, &unit.unit_id]
                .into_iter()
                .filter(|part| shared && !part.is_empty())
                .map(String::as_str)
                .collect();
            let name = if parts.is_empty() {
                unit.crate_name.clone()
            } else {
                format!("{} ({})", unit.crate_name, parts.join(", "))
            };
            vec![name, words(&unit.fields)]
        })
        .collect();
    lines.push(String::new());
    lines.push(term::heading(heading));
    lines.extend(term::table(
        &["CRATE", column],
        &[Align::Left, Align::Left],
        &body,
    ));
    lines.extend(footer.iter().map(|line| format!("  {line}")));
}

/// One footer line per reason the `units` keep a path for: the reason and
/// what it means for the crate and its remedy.
fn kept_reason_footer(units: &[PathTainted<PathKeptEnvDep>]) -> Vec<String> {
    let reasons: std::collections::BTreeSet<PathKeptReason> = units
        .iter()
        .flat_map(|unit| unit.fields.values().map(|dep| dep.reason))
        .collect();
    reasons
        .into_iter()
        .map(|reason| format!("{}: {}", reason.as_str(), kept_reason_remedy(reason)))
        .collect()
}

/// Why kache keeps an env-dep value with a checkout path literal, and what
/// would give another checkout the same key, if anything can.
pub(crate) fn kept_reason_remedy(reason: PathKeptReason) -> &'static str {
    match reason {
        PathKeptReason::ManifestDir => {
            "kache never maps CARGO_MANIFEST_DIR (#167). The crate builds its checkout path into its output, for example with env!(\"CARGO_MANIFEST_DIR\"), so each checkout gets its own key by design. Any fix is in the crate, such as a path relative to the source file in include_str!; no kache setting maps it."
        }
        PathKeptReason::RuntimeUse => {
            "the crate's source uses the value outside an include, so the crate builds the path into its output and each checkout gets its own key by design. Any fix is in the crate, not in kache config."
        }
        PathKeptReason::NotPathOnly => {
            "kache maps a path variable only when it is OUT_DIR, lies under OUT_DIR or is listed in `[cache] path_only_env_vars`, so it looked for no proof. If the crate reads the variable only to locate an included file, list it there as a plain entry, and kache maps it once the crate's sources show that. If the crate uses the value, as env!(\"CARGO_BIN_EXE_<name>\") does to run a binary, it builds the path in, each checkout gets its own key by design, and any fix is in the crate."
        }
        PathKeptReason::NoIncludeProof => {
            "dep-info lists no file under the value, or no .rs source names the variable inside an include argument, for example when another crate's macro does the include. If you have read the crate and it uses the variable only to locate an included file, a `crate_name:VAR` entry in `[cache] path_only_env_vars` maps it without the check. If it uses the value, it builds the path in, each checkout gets its own key by design, and any fix is in the crate."
        }
        PathKeptReason::ScanError => {
            "kache could not read one of the crate's sources, or one changed while it read it, so it kept the value. The next build that finds the sources settled decides again."
        }
        PathKeptReason::Other => {
            "a newer kache recorded this reason; its documentation explains it."
        }
    }
}

/// Tainted key fields in words: `args (workspace), env_deps (out_dir)`.
pub(crate) fn tainted_fields_words(
    fields: &std::collections::BTreeMap<String, Vec<String>>,
) -> String {
    fields
        .iter()
        .map(|(field, roots)| format!("{field} ({})", roots.join(", ")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Kept env deps in words: `CARGO_MANIFEST_DIR (manifest_dir: workspace)`.
pub(crate) fn kept_env_deps_words(
    env_deps: &std::collections::BTreeMap<String, PathKeptEnvDep>,
) -> String {
    env_deps
        .iter()
        .map(|(var, dep)| format!("{var} ({}: {})", dep.reason.as_str(), dep.roots.join(", ")))
        .collect::<Vec<_>>()
        .join(", ")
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
    pub causes: Vec<CauseBody>,
    pub not_cached: Vec<NotCached>,
    pub keeps_missing: Vec<KeepsMissing>,
    /// Compiles whose key holds a checkout path that got past the mapping.
    /// A CI job can fail when this is not empty.
    pub path_tainted: Vec<PathTainted>,
    /// Compiles whose key keeps a checkout path on purpose because the crate
    /// builds it in, each with the environment variables that hold it.
    pub path_kept: Vec<PathTainted<PathKeptEnvDep>>,
    /// Compiles whose key keeps a checkout path in an environment variable
    /// kache has no proof it may map, each with the variables and reasons.
    pub path_unproven: Vec<PathTainted<PathKeptEnvDep>>,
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
        causes: causes
            .iter()
            .map(|group| CauseBody {
                why: group.cause.describe(),
                fix: fix(&group.cause, max_size),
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
        path_tainted: path_tainted(events, &builds.latest.events),
        path_kept: path_kept(events, &builds.latest.events, true),
        path_unproven: path_kept(events, &builds.latest.events, false),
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
        assert!(fix(&Cause::StoreDeclined("x".into()), max).contains("kache explain <crate>"));
        assert!(fix(&Cause::StoreFailed("x".into()), max).contains("kache doctor"));
        assert!(fix(&Cause::LookupRejected("x".into()), max).contains("--verify"));
        assert!(fix(&Cause::Evicted, max).contains("larger than 5.0 GiB"));
        assert!(
            fix(
                &Cause::Downstream {
                    root: "serde".into(),
                    complete: true
                },
                max
            )
            .starts_with("every crate built on serde")
        );
        assert_eq!(
            fix(
                &Cause::OwnInputs(vec!["sources".into(), "env_deps".into()]),
                max
            ),
            "its source files changed, an environment variable it reads changed; `kache explain <crate>` names the exact input"
        );
        assert!(fix(&Cause::NoHistory, max).starts_with("no earlier compile was retained"));
        let checkout = |groups: &[&str]| {
            fix(
                &Cause::OtherCheckout {
                    groups: groups.iter().map(|g| g.to_string()).collect(),
                    baseline_root: "/a".into(),
                },
                max,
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
        assert!(fix(&Cause::Unexplained, max).contains("explain_miss"));
        for (group, words) in [
            ("args", "flags"),
            ("diagnostics", "diagnostic presentation"),
            ("env_cfg", "build configuration"),
            ("externs", "dependency"),
            ("link", "linker"),
            ("remap", "remapping"),
            ("crate", "edition"),
            ("build_script_inputs", "build script declared"),
        ] {
            assert!(input_words(group).contains(words), "{group}");
        }
        assert_eq!(input_words("outcome_lints"), "outcome_lints");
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
    fn keys_with_checkout_paths_are_listed_once_per_crate_and_fields() {
        let tainted = |name: &str, secs| {
            let mut event = ev(name, EventResult::Miss, "s1", secs, name);
            event.path_tainted_fields = std::collections::BTreeMap::from([
                (
                    "args".to_string(),
                    vec!["cwd".to_string(), "workspace".to_string()],
                ),
                ("link".to_string(), vec!["target_dir".to_string()]),
            ]);
            event
        };
        let events = vec![
            tainted("a", 1),
            tainted("a", 2),
            ev("b", EventResult::Miss, "s1", 3, "b"),
            tainted("c", 4),
        ];
        let (lines, body) = report(&events);
        let text = lines.join("\n");
        assert!(text.contains("Keys with checkout paths"), "{text}");
        assert_eq!(
            text.matches("args (cwd, workspace), link (target_dir)")
                .count(),
            2,
            "{text}"
        );
        let crates: Vec<&str> = body
            .path_tainted
            .iter()
            .map(|unit| unit.crate_name.as_str())
            .collect();
        assert_eq!(crates, ["a", "c"]);
        assert_eq!(body.path_tainted[0].fields, events[0].path_tainted_fields);
        // Every reported root is one kache maps, so the footer names how the
        // path got past the mapping, not a root to add.
        assert!(
            text.contains(
                "Kache maps these roots, so each path reached the key without that mapping, for example in a cfg value a build script emits. `kache explain <crate>` names the fields of that crate's miss."
            ),
            "{text}"
        );
        assert!(!text.contains("KACHE_BASE_DIR"), "{text}");
        assert!(!text.contains("on purpose"), "{text}");
        assert!(!text.contains("without proof"), "{text}");
        assert!(body.path_kept.is_empty());
        assert!(body.path_unproven.is_empty());

        let (lines, body) = report(&events[2..3]);
        assert!(!lines.join("\n").contains("Keys with checkout paths"));
        assert!(body.path_tainted.is_empty());
    }

    /// An env-dep value kept because the crate builds it in is listed apart
    /// from one kept without proof, each by variable and reason with the
    /// remedy for that reason, and both apart from a path that got past the
    /// mapping. Units that share a crate name are told apart by package and
    /// Cargo unit where the event names them.
    #[test]
    fn keys_that_keep_a_checkout_path_are_listed_apart_by_class_reason_and_unit() {
        use crate::events::{PathKeptEnvDep, PathKeptReason};
        let dep = |reason, root: &str| PathKeptEnvDep {
            reason,
            roots: vec![root.to_string()],
        };
        let kept = |name: &str, secs, unit: &str| {
            let mut event = ev(name, EventResult::Miss, "s1", secs, name);
            event.unit_id = unit.to_string();
            event.path_kept_env_deps = std::collections::BTreeMap::from([(
                "CARGO_MANIFEST_DIR".to_string(),
                dep(PathKeptReason::ManifestDir, "workspace"),
            )]);
            event
        };
        let mut app = kept("app", 4, "");
        app.path_tainted_fields =
            std::collections::BTreeMap::from([("args".to_string(), vec!["cwd".to_string()])]);
        app.path_kept_env_deps.insert(
            "CARGO_BIN_EXE_app".to_string(),
            dep(PathKeptReason::NotPathOnly, "profile_dir"),
        );
        let events = vec![
            kept("build_script_build", 1, "aaaa"),
            kept("build_script_build", 2, "bbbb"),
            kept("lib", 3, "cccc"),
            app,
        ];
        let (lines, body) = report(&events);
        let text = lines.join("\n");
        let on_purpose = text
            .find("Keys that keep a checkout path on purpose")
            .expect(&text);
        let unproven = text
            .find("Keys that keep a checkout path without proof")
            .expect(&text);
        assert!(on_purpose < unproven, "{text}");
        let (on_purpose, unproven) = text[on_purpose..].split_at(unproven - on_purpose);
        for row in [
            "build_script_build (aaaa)",
            "build_script_build (bbbb)",
            "CARGO_MANIFEST_DIR (manifest_dir: workspace)",
            "manifest_dir: kache never maps CARGO_MANIFEST_DIR (#167).",
            "Any fix is in the crate, such as a path relative to the source file in include_str!; no kache setting maps it.",
        ] {
            assert!(on_purpose.contains(row), "{row}\n{text}");
        }
        assert!(!on_purpose.contains("lib (cccc)"), "{text}");
        assert!(!on_purpose.contains("CARGO_BIN_EXE_app"), "{text}");
        assert!(!on_purpose.contains("path_only_env_vars"), "{text}");
        for row in [
            "CARGO_BIN_EXE_app (not_path_only: profile_dir)",
            "not_path_only: kache maps a path variable only when",
            "If the crate reads the variable only to locate an included file, list it there as a plain entry",
        ] {
            assert!(unproven.contains(row), "{row}\n{text}");
        }
        assert!(!unproven.contains("manifest_dir:"), "{text}");
        let units = |list: &[PathTainted<PathKeptEnvDep>]| -> Vec<(String, String)> {
            list.iter()
                .map(|unit| (unit.crate_name.clone(), unit.unit_id.clone()))
                .collect()
        };
        assert_eq!(
            units(&body.path_kept),
            [
                ("build_script_build", "aaaa"),
                ("build_script_build", "bbbb"),
                ("lib", "cccc"),
                ("app", ""),
            ]
            .map(|(name, unit)| (name.to_string(), unit.to_string()))
        );
        assert_eq!(
            units(&body.path_unproven),
            [("app".to_string(), String::new())]
        );
        let crates: Vec<&str> = body
            .path_tainted
            .iter()
            .map(|unit| unit.crate_name.as_str())
            .collect();
        assert_eq!(crates, ["app"]);
        let json = serde_json::to_value(&body.path_kept[3]).unwrap();
        assert!(json.get("unit_id").is_none(), "{json}");
        assert_eq!(
            json["fields"]["CARGO_MANIFEST_DIR"],
            serde_json::json!({"reason": "manifest_dir", "roots": ["workspace"]})
        );
        let json = serde_json::to_value(&body.path_unproven[0]).unwrap();
        assert_eq!(
            json["fields"]["CARGO_BIN_EXE_app"]["reason"],
            "not_path_only"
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
        let events = vec![
            ev("a", EventResult::Miss, "s1", 1, "old"),
            ev("a", EventResult::Miss, "s2", 21, "new"),
            bypass,
        ];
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
