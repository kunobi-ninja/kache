//! OTLP JSON gauges for one completed bench run.
//!
//! Built with `serde_json` next to the human-readable report. There is no
//! OpenTelemetry SDK: the file is already the body of an OTLP/HTTP
//! `ExportMetricsServiceRequest`, so a later collector can POST it as-is
//! after adding the CI envelope.
//!
//! Mapping is the §10 table in kartero's 2026-08-27 artifact-transport spec.
//! Gauges only. `run_id` is never emitted. `cicd.*` / `vcs.*` are not
//! asserted here.

use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Major schema version carried in the artifact name (`telemetry-otlp-v1`)
/// and as a resource attribute. A breaking change gets a new number and a
/// new artifact name.
pub const SCHEMA_VERSION: u32 = 1;

/// OTLP metrics request body, one signal, one request.
pub const METRICS_FILE: &str = "metrics.otlp.json";

/// Sidecar so a collector can reject an unknown major version without
/// parsing the request body.
pub const SCHEMA_VERSION_FILE: &str = "schema_version";

const SCOPE_NAME: &str = "kache.bench";

/// One completed bench, already reduced to the fields OTLP is allowed to
/// carry. Callers map `BenchResult` / `PullBenchResult` / `SccacheBenchResult`
/// into this; the writer does not know those types.
pub struct OtlpRun {
    pub project: String,
    pub git_ref: String,
    pub cache_tool: &'static str,
    /// The build of the cache tool that ran, as its `--version` printed it
    /// (`kache 0.19.0`). The same string the bench summary JSON carries as
    /// `cache_tool_version`, so a step in a series can be matched to a tool
    /// release. One value per release, not per run.
    pub cache_tool_version: String,
    pub time_unix_nano: String,
    pub verdict_ok: bool,
    pub speedup: Option<f64>,
    pub cache_size_bytes: u64,
    pub key_stability_pct: Option<f64>,
    pub disk_measured_bytes: Option<u64>,
    /// Every pool the run left on disk, cache and objdirs, each inode once.
    /// Read from the filesystem, so unlike `disk_measured_bytes` it does not
    /// move with other jobs on the same volume. See [`crate::disk_usage`].
    pub disk_footprint_bytes: u64,
    pub phases: Vec<OtlpPhase>,
}

pub struct OtlpPhase {
    pub name: &'static str,
    /// Build wall clock. Exported in seconds with the milliseconds kept: a
    /// whole second is 7% of a 13 s warm build.
    pub wall_ms: u64,
    pub time_saved_s: Option<u64>,
    pub hits: u64,
    pub dups: Option<u64>,
    pub misses: u64,
    pub errors: Option<u64>,
    pub total: Option<u64>,
    pub hit_rate_pct: f64,
    pub weighted_hit_rate_pct: Option<f64>,
    pub leak_warnings: Option<u64>,
    pub objdir_bytes: u64,
    /// The costliest misses this phase, already ordered and truncated by the
    /// caller.
    ///
    /// Emitted per crate because the question these benchmarks exist to answer
    /// -- why is this project's warm build still slow -- has a crate for an
    /// answer, and an aggregate cannot name it. A run where five crates carry
    /// 78 percent of the wall clock and a run where the cost is spread evenly
    /// have the same hit rate and want opposite fixes.
    ///
    /// Bounded by the caller rather than here, because the bound is a
    /// cardinality decision: one series per crate name per project, and crate
    /// names are chosen by the repository being benchmarked.
    ///
    /// `(crate, seconds)`, fractional: a sub-second miss is not a zero.
    pub top_misses: Vec<(String, f64)>,
    /// Compiles kache looked at but never asked the cache about: probes,
    /// queries, and anything it declined.
    ///
    /// The hit rate divides hits by what was *resolved*, so what is never
    /// consulted sits outside it entirely. Without this the denominator cannot
    /// be reconstructed from the metrics, and a fall in coverage looks
    /// identical to a fall in hit rate.
    pub unconsulted: Option<u64>,
    /// Compiles the tool declined to cache and ran straight through, split by
    /// why. `(category, count)`, already bounded by the caller.
    ///
    /// The two categories are not the same kind of thing and want opposite
    /// responses. `not-a-compile` is a query or probe that was never a
    /// compilation, and no amount of work makes it cacheable. `unsupported` is
    /// a real compile the tool could cache and does not model yet -- an
    /// engineering backlog, visible as a number. Summed together they say only
    /// "some things were skipped".
    pub passthrough: Vec<(&'static str, u64)>,
    /// The reasons behind those passthroughs as `(label, compiles,
    /// elapsed_ms)`, costliest first, already bounded by the caller. The label
    /// is `category|detail` with paths removed.
    ///
    /// `passthrough` says how much was declined; this says what to fix first.
    /// A reason that passes through a thousand 20 ms preprocessor runs costs
    /// less than one that passes through a single 100 s compile.
    pub passthrough_reasons: Vec<(String, u64, u64)>,
    /// How busy the host was while this phase built, when it was measured.
    ///
    /// The runners are shared, and the same build has taken 30 to 50 percent
    /// longer on a loaded node. Without this beside the wall clock, a slow
    /// night and a regression are the same number.
    pub load: Option<crate::bench_host::PhaseLoad>,
    /// Where Kache's wrapper spent this phase, for the tool that has one.
    pub wrapper: Option<WrapperBreakdown>,
}

/// Where Kache's wrapper spent a phase, and how the bytes it restored came
/// back. The wall clock says a warm build got slower; this says whether it
/// was keys, the dep-info pre-pass, waiting or restoring.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WrapperBreakdown {
    /// `(stage, ms)` summed over every invocation in the phase, so parallel
    /// invocations add up past the wall clock. The stages partition the
    /// wrapper's time: `key` excludes the dep-info pre-pass, which is its own
    /// stage. `wait` also holds the waits of pass-through, skipped and failed
    /// runs.
    pub stages_ms: Vec<(&'static str, u64)>,
    /// Dep-info pre-passes spawned. Input predictions exist to avoid them.
    pub dep_info_runs: u64,
    /// Sampled checks where a prediction disagreed with the pre-pass.
    pub prediction_mismatches: u64,
    /// `(method, bytes)` restored by reflink, hardlink and copy.
    pub restored_bytes: Vec<(&'static str, u64)>,
}

impl OtlpRun {
    pub fn now_unix_nano() -> String {
        let d = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        d.as_nanos().to_string()
    }

    /// `cache_size_mb` on the report is KiB/1024 rounded to 1 decimal — MiB,
    /// not SI MB. Convert through 1024² so the metric unit can be `By`.
    pub fn bytes_from_mib(mib: f64) -> u64 {
        (mib * 1024.0 * 1024.0).round() as u64
    }

    /// The summary's `cache_tool_version`, or `<tool> unknown` when `--version`
    /// printed nothing usable. An empty string would read as a missing
    /// attribute rather than an unknown build.
    pub fn tool_version_or_unknown(cache_tool: &str, version: Option<&str>) -> String {
        version.map_or_else(|| format!("{cache_tool} unknown"), str::to_string)
    }
}

/// Milliseconds as fractional seconds, the unit every `s` gauge here carries.
pub fn seconds(ms: u64) -> f64 {
    ms as f64 / 1000.0
}

pub fn write_otlp(work_dir: &Path, run: &OtlpRun) -> Result<()> {
    let body = serialize_metrics(run);
    let metrics_path = work_dir.join(METRICS_FILE);
    std::fs::write(
        &metrics_path,
        serde_json::to_string(&body).context("serializing OTLP metrics")? + "\n",
    )
    .with_context(|| format!("writing {}", metrics_path.display()))?;
    let version_path = work_dir.join(SCHEMA_VERSION_FILE);
    std::fs::write(&version_path, format!("{SCHEMA_VERSION}\n"))
        .with_context(|| format!("writing {}", version_path.display()))?;
    Ok(())
}

pub fn serialize_metrics(run: &OtlpRun) -> Value {
    json!({
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    str_attr("kache.telemetry.schema_version", &SCHEMA_VERSION.to_string()),
                    str_attr("kache.bench.git_ref", &run.git_ref),
                    str_attr("kache.bench.cache_tool_version", &run.cache_tool_version),
                ]
            },
            "scopeMetrics": [{
                "scope": {
                    "name": SCOPE_NAME,
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "metrics": metrics_for(run),
            }]
        }]
    })
}

fn metrics_for(run: &OtlpRun) -> Vec<Value> {
    let mut metrics = Vec::new();

    let mut duration_points = Vec::new();
    let mut saved_points = Vec::new();
    let mut unit_points = Vec::new();
    let mut hit_rate_points = Vec::new();
    let mut weighted_points = Vec::new();
    let mut leak_points = Vec::new();
    let mut objdir_points = Vec::new();
    let mut miss_cost_points = Vec::new();
    let mut unconsulted_points = Vec::new();
    let mut passthrough_points = Vec::new();
    let mut reason_compile_points = Vec::new();
    let mut reason_time_points = Vec::new();
    let mut load_points = Vec::new();
    let mut cpu_pressure_points = Vec::new();
    let mut io_pressure_points = Vec::new();
    let mut memory_pressure_points = Vec::new();
    let mut stage_points = Vec::new();
    let mut dep_info_points = Vec::new();
    let mut mismatch_points = Vec::new();
    let mut restore_points = Vec::new();

    for phase in &run.phases {
        let phase_attrs = common_attrs(run, Some(phase.name));
        duration_points.push(as_double(
            seconds(phase.wall_ms),
            &run.time_unix_nano,
            &phase_attrs,
        ));
        if let Some(saved) = phase.time_saved_s {
            saved_points.push(as_double(saved as f64, &run.time_unix_nano, &phase_attrs));
        }
        if let Some(unconsulted) = phase.unconsulted {
            unconsulted_points.push(as_int(unconsulted, &run.time_unix_nano, &phase_attrs));
        }
        // Deliberately not one series per crate. Every other attribute here is
        // a bounded vocabulary -- 18 projects, 3 tools, 3 phases -- and a crate
        // name is not: it comes from the dependency tree of whatever is being
        // benchmarked. `attribute_set_is_the_allowlist` holds that line.
        //
        for (category, count) in &phase.passthrough {
            passthrough_points.push(as_int(
                *count,
                &run.time_unix_nano,
                &unit_attrs(run, phase.name, category),
            ));
        }
        // `kache.bench.reason` is the one attribute whose values come partly
        // from the build: the refusal vocabulary is kache's own, but a flag
        // list or a linker name is not. Paths are removed and the caller caps
        // the reasons per phase, which is what keeps it bounded.
        for (label, compiles, elapsed_ms) in &phase.passthrough_reasons {
            let (category, reason) = label.split_once('|').unwrap_or(("other", label.as_str()));
            let mut attrs = unit_attrs(run, phase.name, category);
            attrs.push(str_attr("kache.bench.reason", reason));
            reason_compile_points.push(as_int(*compiles, &run.time_unix_nano, &attrs));
            reason_time_points.push(as_double(
                *elapsed_ms as f64 / 1000.0,
                &run.time_unix_nano,
                &attrs,
            ));
        }
        // What a metric can carry is the shape: how much of the build the
        // costliest misses account for. A project whose top ten misses are 78
        // percent of the wall clock and one where they are 5 percent have the
        // same hit rate and want opposite fixes, and that difference fits in a
        // number. Which crate it is stays in the bench artifact and the trace,
        // where a name costs nothing.
        if !phase.top_misses.is_empty() {
            let costliest = phase.top_misses.iter().map(|(_, s)| *s).fold(0.0, f64::max);
            let summed: f64 = phase.top_misses.iter().map(|(_, s)| *s).sum();
            miss_cost_points.push(as_double(
                costliest,
                &run.time_unix_nano,
                &unit_attrs(run, phase.name, "costliest"),
            ));
            miss_cost_points.push(as_double(
                summed,
                &run.time_unix_nano,
                &unit_attrs(run, phase.name, "top"),
            ));
        }
        push_unit_points(&mut unit_points, run, phase);
        hit_rate_points.push(as_double(
            phase.hit_rate_pct,
            &run.time_unix_nano,
            &phase_attrs,
        ));
        if let Some(weighted) = phase.weighted_hit_rate_pct {
            weighted_points.push(as_double(weighted, &run.time_unix_nano, &phase_attrs));
        }
        if let Some(leaks) = phase.leak_warnings {
            leak_points.push(as_int(leaks, &run.time_unix_nano, &phase_attrs));
        }
        objdir_points.push(as_int(
            phase.objdir_bytes,
            &run.time_unix_nano,
            &phase_attrs,
        ));
        if let Some(load) = &phase.load {
            // The load the build walked into, not the one it left behind: by
            // the end, the one-minute average is mostly the build itself.
            if let Some([one_minute, _, _]) = load.loadavg_start {
                load_points.push(as_double(one_minute, &run.time_unix_nano, &phase_attrs));
            }
            for (points, stalled_us) in [
                (&mut cpu_pressure_points, load.cpu_pressure_some_us),
                (&mut io_pressure_points, load.io_pressure_some_us),
                (&mut memory_pressure_points, load.memory_pressure_some_us),
            ] {
                if let Some(stalled_us) = stalled_us {
                    points.push(as_double(
                        stalled_us as f64 / 1_000_000.0,
                        &run.time_unix_nano,
                        &phase_attrs,
                    ));
                }
            }
        }
        if let Some(wrapper) = &phase.wrapper {
            for (stage, ms) in &wrapper.stages_ms {
                let mut attrs = phase_attrs.clone();
                attrs.push(str_attr("kache.bench.stage", stage));
                stage_points.push(as_double(seconds(*ms), &run.time_unix_nano, &attrs));
            }
            dep_info_points.push(as_int(
                wrapper.dep_info_runs,
                &run.time_unix_nano,
                &phase_attrs,
            ));
            mismatch_points.push(as_int(
                wrapper.prediction_mismatches,
                &run.time_unix_nano,
                &phase_attrs,
            ));
            for (method, bytes) in &wrapper.restored_bytes {
                let mut attrs = phase_attrs.clone();
                attrs.push(str_attr("kache.bench.method", method));
                restore_points.push(as_int(*bytes, &run.time_unix_nano, &attrs));
            }
        }
    }

    metrics.push(gauge("kache.bench.build.duration", "s", duration_points));
    if !saved_points.is_empty() {
        metrics.push(gauge("kache.bench.compile.time_saved", "s", saved_points));
    }
    if !unit_points.is_empty() {
        metrics.push(gauge("kache.bench.compile.units", "{unit}", unit_points));
    }
    metrics.push(gauge("kache.bench.cache.hit_rate", "%", hit_rate_points));
    if !weighted_points.is_empty() {
        metrics.push(gauge(
            "kache.bench.cache.weighted_hit_rate",
            "%",
            weighted_points,
        ));
    }
    if !leak_points.is_empty() {
        metrics.push(gauge("kache.bench.leak_warnings", "{warning}", leak_points));
    }

    let run_attrs = common_attrs(run, None);
    if let Some(speedup) = run.speedup {
        metrics.push(gauge(
            "kache.bench.speedup",
            "1",
            vec![as_double(speedup, &run.time_unix_nano, &run_attrs)],
        ));
    }
    metrics.push(gauge(
        "kache.bench.cache.size",
        "By",
        vec![as_int(
            run.cache_size_bytes,
            &run.time_unix_nano,
            &run_attrs,
        )],
    ));
    metrics.push(gauge("kache.bench.objdir.size", "By", objdir_points));
    for (name, unit, points) in [
        ("kache.bench.host.load", "{thread}", load_points),
        ("kache.bench.host.pressure.cpu", "s", cpu_pressure_points),
        ("kache.bench.host.pressure.io", "s", io_pressure_points),
        (
            "kache.bench.host.pressure.memory",
            "s",
            memory_pressure_points,
        ),
    ] {
        if !points.is_empty() {
            metrics.push(gauge(name, unit, points));
        }
    }
    for (name, unit, points) in [
        ("kache.bench.wrapper.time", "s", stage_points),
        ("kache.bench.dep_info.runs", "{run}", dep_info_points),
        (
            "kache.bench.prediction.mismatches",
            "{check}",
            mismatch_points,
        ),
        ("kache.bench.restore.bytes", "By", restore_points),
    ] {
        if !points.is_empty() {
            metrics.push(gauge(name, unit, points));
        }
    }
    if !miss_cost_points.is_empty() {
        metrics.push(gauge("kache.bench.miss.cost", "s", miss_cost_points));
    }
    if !passthrough_points.is_empty() {
        metrics.push(gauge(
            "kache.bench.cache.passthrough",
            "{unit}",
            passthrough_points,
        ));
    }
    if !reason_compile_points.is_empty() {
        metrics.push(gauge(
            "kache.bench.passthrough.compiles",
            "{unit}",
            reason_compile_points,
        ));
        metrics.push(gauge(
            "kache.bench.passthrough.time",
            "s",
            reason_time_points,
        ));
    }
    if !unconsulted_points.is_empty() {
        metrics.push(gauge(
            "kache.bench.cache.unconsulted",
            "{unit}",
            unconsulted_points,
        ));
    }
    if let Some(disk) = run.disk_measured_bytes {
        metrics.push(gauge(
            "kache.bench.disk.consumed",
            "By",
            vec![as_int(disk, &run.time_unix_nano, &run_attrs)],
        ));
    }
    metrics.push(gauge(
        "kache.bench.disk.footprint",
        "By",
        vec![as_int(
            run.disk_footprint_bytes,
            &run.time_unix_nano,
            &run_attrs,
        )],
    ));
    if let Some(stable) = run.key_stability_pct {
        metrics.push(gauge(
            "kache.bench.key_stability",
            "%",
            vec![as_double(stable, &run.time_unix_nano, &run_attrs)],
        ));
    }
    metrics.push(gauge(
        "kache.bench.verdict.ok",
        "1",
        vec![as_int(
            u64::from(run.verdict_ok),
            &run.time_unix_nano,
            &run_attrs,
        )],
    ));
    metrics
}

fn push_unit_points(out: &mut Vec<Value>, run: &OtlpRun, phase: &OtlpPhase) {
    let push = |out: &mut Vec<Value>, result: &str, value: u64| {
        let attrs = unit_attrs(run, phase.name, result);
        out.push(as_int(value, &run.time_unix_nano, &attrs));
    };
    push(out, "hit", phase.hits);
    if let Some(dups) = phase.dups {
        push(out, "dup", dups);
    }
    push(out, "miss", phase.misses);
    if let Some(errors) = phase.errors {
        push(out, "error", errors);
    }
    if let Some(total) = phase.total {
        push(out, "total", total);
    }
}

fn common_attrs(run: &OtlpRun, phase: Option<&str>) -> Vec<Value> {
    let mut attrs = vec![
        str_attr("kache.bench.project", &run.project),
        str_attr("kache.bench.cache_tool", run.cache_tool),
    ];
    if let Some(phase) = phase {
        attrs.push(str_attr("kache.bench.phase", phase));
    }
    attrs
}

fn unit_attrs(run: &OtlpRun, phase: &str, result: &str) -> Vec<Value> {
    let mut attrs = common_attrs(run, Some(phase));
    attrs.push(str_attr("kache.bench.result", result));
    attrs
}

fn gauge(name: &str, unit: &str, data_points: Vec<Value>) -> Value {
    json!({
        "name": name,
        "unit": unit,
        "gauge": { "dataPoints": data_points }
    })
}

fn str_attr(key: &str, value: &str) -> Value {
    json!({"key": key, "value": {"stringValue": value}})
}

fn as_double(value: f64, time_unix_nano: &str, attributes: &[Value]) -> Value {
    json!({
        "asDouble": value,
        "timeUnixNano": time_unix_nano,
        "attributes": attributes,
    })
}

fn as_int(value: u64, time_unix_nano: &str, attributes: &[Value]) -> Value {
    json!({
        "asInt": value.to_string(),
        "timeUnixNano": time_unix_nano,
        "attributes": attributes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    pub(super) fn payload_for_kache_run() -> serde_json::Value {
        serialize_metrics(&kache_run())
    }

    fn kache_run() -> OtlpRun {
        OtlpRun {
            project: "bench-firefox".into(),
            git_ref: "FIREFOX_140_0_RELEASE".into(),
            cache_tool: "kache",
            cache_tool_version: "kache 0.19.0".into(),
            time_unix_nano: "1700000000000000000".into(),
            verdict_ok: true,
            speedup: Some(4.2),
            cache_size_bytes: 12 * 1024 * 1024,
            key_stability_pct: Some(96.9),
            disk_measured_bytes: Some(3_000_000_000),
            disk_footprint_bytes: 2_500_000_000,
            phases: vec![
                OtlpPhase {
                    name: "cold",
                    wall_ms: 400_000,
                    time_saved_s: Some(0),
                    hits: 0,
                    dups: Some(0),
                    misses: 500,
                    errors: Some(3),
                    total: Some(503),
                    hit_rate_pct: 0.0,
                    weighted_hit_rate_pct: Some(0.0),
                    leak_warnings: Some(0),
                    objdir_bytes: 8_000_000_000,
                    top_misses: Vec::new(),
                    unconsulted: Some(3),
                    passthrough: Vec::new(),
                    passthrough_reasons: Vec::new(),
                    load: None,
                    wrapper: None,
                },
                OtlpPhase {
                    name: "warm",
                    wall_ms: 95_400,
                    time_saved_s: Some(280),
                    hits: 480,
                    dups: Some(10),
                    misses: 10,
                    errors: Some(0),
                    total: Some(500),
                    hit_rate_pct: 96.0,
                    weighted_hit_rate_pct: Some(97.5),
                    leak_warnings: Some(2),
                    objdir_bytes: 8_100_000_000,
                    top_misses: vec![
                        ("gecko".into(), 97.25),
                        ("style".into(), 42.0),
                        ("tiny".into(), 0.5),
                    ],
                    unconsulted: Some(11),
                    passthrough: vec![("not-a-compile", 12), ("unsupported", 3)],
                    passthrough_reasons: vec![(
                        "unsupported|cc link mode (whole-program caching) — not yet".into(),
                        188,
                        412_000,
                    )],
                    load: None,
                    wrapper: None,
                },
            ],
        }
    }

    fn names(body: &Value) -> Vec<&str> {
        body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["name"].as_str().unwrap())
            .collect()
    }

    fn metric<'a>(body: &'a Value, name: &str) -> &'a Value {
        body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap_or_else(|| panic!("missing metric {name}"))
    }

    fn attr_map(point: &Value) -> std::collections::BTreeMap<String, String> {
        point["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| {
                (
                    a["key"].as_str().unwrap().to_string(),
                    a["value"]["stringValue"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    }

    fn all_attr_keys(body: &Value) -> std::collections::BTreeSet<String> {
        let mut keys = std::collections::BTreeSet::new();
        for attr in body["resourceMetrics"][0]["resource"]["attributes"]
            .as_array()
            .unwrap()
        {
            keys.insert(attr["key"].as_str().unwrap().to_string());
        }
        for metric in body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap()
        {
            for point in metric["gauge"]["dataPoints"].as_array().unwrap() {
                for attr in point["attributes"].as_array().unwrap() {
                    keys.insert(attr["key"].as_str().unwrap().to_string());
                }
            }
        }
        keys
    }

    #[test]
    fn host_load_is_reported_beside_the_phase_it_was_measured_in() {
        let mut run = kache_run();
        // Cold has no reading; warm has CPU and memory pressure but no IO
        // counter, as on a kernel that exposes only part of PSI.
        run.phases[1].load = Some(crate::bench_host::PhaseLoad {
            cpu_pressure_some_us: Some(2_500_000),
            io_pressure_some_us: None,
            memory_pressure_some_us: Some(0),
            loadavg_start: Some([12.5, 9.0, 8.0]),
            loadavg_end: Some([40.0, 20.0, 10.0]),
        });
        let body = serialize_metrics(&run);

        let load = metric(&body, "kache.bench.host.load");
        assert_eq!(load["unit"], "{thread}");
        let points = load["gauge"]["dataPoints"].as_array().unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0]["asDouble"], 12.5);
        assert_eq!(attr_map(&points[0])["kache.bench.phase"], "warm");

        let cpu = metric(&body, "kache.bench.host.pressure.cpu");
        assert_eq!(cpu["unit"], "s");
        assert_eq!(cpu["gauge"]["dataPoints"][0]["asDouble"], 2.5);
        // A measured zero is a reading; a missing counter is not.
        let memory = metric(&body, "kache.bench.host.pressure.memory");
        assert_eq!(memory["gauge"]["dataPoints"][0]["asDouble"], 0.0);
        assert!(!names(&body).contains(&"kache.bench.host.pressure.io"));
    }

    #[test]
    fn the_wrapper_breakdown_is_reported_per_stage_and_method() {
        let mut run = kache_run();
        run.phases[1].wrapper = Some(WrapperBreakdown {
            stages_ms: vec![("key", 4_000), ("dep_info", 800), ("restore", 3_500)],
            dep_info_runs: 19,
            prediction_mismatches: 1,
            restored_bytes: vec![("reflink", 1_000), ("copy", 24)],
        });
        let body = serialize_metrics(&run);

        let stages = metric(&body, "kache.bench.wrapper.time");
        assert_eq!(stages["unit"], "s");
        let points = stages["gauge"]["dataPoints"].as_array().unwrap();
        let by_stage: Vec<(String, f64)> = points
            .iter()
            .map(|p| {
                (
                    attr_map(p)["kache.bench.stage"].to_string(),
                    p["asDouble"].as_f64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            by_stage,
            vec![
                ("key".to_string(), 4.0),
                ("dep_info".to_string(), 0.8),
                ("restore".to_string(), 3.5)
            ]
        );
        assert_eq!(attr_map(&points[0])["kache.bench.phase"], "warm");

        let runs = metric(&body, "kache.bench.dep_info.runs");
        assert_eq!(runs["gauge"]["dataPoints"][0]["asInt"], "19");
        let mismatches = metric(&body, "kache.bench.prediction.mismatches");
        assert_eq!(mismatches["gauge"]["dataPoints"][0]["asInt"], "1");

        let restored = metric(&body, "kache.bench.restore.bytes");
        let points = restored["gauge"]["dataPoints"].as_array().unwrap();
        assert_eq!(points.len(), 2);
        assert_eq!(attr_map(&points[1])["kache.bench.method"], "copy");
        assert_eq!(points[1]["asInt"], "24");
    }

    #[test]
    fn a_run_without_a_wrapper_breakdown_emits_none_of_its_metrics() {
        let body = serialize_metrics(&kache_run());
        for name in [
            "kache.bench.wrapper.time",
            "kache.bench.dep_info.runs",
            "kache.bench.prediction.mismatches",
            "kache.bench.restore.bytes",
        ] {
            assert!(!names(&body).contains(&name), "{name}");
        }
    }

    #[test]
    fn a_run_without_load_readings_emits_no_host_metrics() {
        let body = serialize_metrics(&kache_run());
        assert!(
            names(&body)
                .iter()
                .all(|name| !name.starts_with("kache.bench.host.")),
            "{:?}",
            names(&body)
        );
    }

    #[test]
    fn time_unix_nano_is_a_decimal_string() {
        let body = serialize_metrics(&kache_run());
        let point = &metric(&body, "kache.bench.speedup")["gauge"]["dataPoints"][0];
        assert!(point["timeUnixNano"].is_string());
        assert_eq!(point["timeUnixNano"], "1700000000000000000");
        assert!(point.get("asDouble").is_some());
    }

    #[test]
    fn current_time_unix_nano_is_nonzero_decimal() {
        let timestamp = OtlpRun::now_unix_nano();
        let nanos = timestamp.parse::<u128>().unwrap();
        assert!(nanos > 1_000_000_000_000_000_000);
    }

    #[test]
    fn integer_counts_use_as_int_string() {
        let body = serialize_metrics(&kache_run());
        let point = &metric(&body, "kache.bench.cache.size")["gauge"]["dataPoints"][0];
        assert_eq!(point["asInt"], "12582912");
        assert!(point.get("asDouble").is_none());
    }

    #[test]
    fn disk_footprint_is_emitted_in_bytes() {
        let body = serialize_metrics(&kache_run());
        let footprint = metric(&body, "kache.bench.disk.footprint");
        assert_eq!(footprint["unit"], "By");
        assert_eq!(footprint["gauge"]["dataPoints"][0]["asInt"], "2500000000");
    }

    #[test]
    fn passthrough_reasons_carry_their_category_and_reason() {
        let body = serialize_metrics(&kache_run());
        let compiles = &metric(&body, "kache.bench.passthrough.compiles")["gauge"]["dataPoints"][0];
        let attrs = attr_map(compiles);
        assert_eq!(attrs["kache.bench.phase"], "warm");
        assert_eq!(attrs["kache.bench.result"], "unsupported");
        assert_eq!(
            attrs["kache.bench.reason"],
            "cc link mode (whole-program caching) — not yet"
        );
        assert_eq!(compiles["asInt"], "188");
        let time = metric(&body, "kache.bench.passthrough.time");
        assert_eq!(time["unit"], "s");
        assert_eq!(time["gauge"]["dataPoints"][0]["asDouble"], 412.0);
    }

    #[test]
    fn a_reason_without_a_category_is_filed_as_other() {
        let mut run = kache_run();
        run.phases[1].passthrough_reasons = vec![("legacy reason".into(), 3, 1_500)];
        let body = serialize_metrics(&run);
        let point = &metric(&body, "kache.bench.passthrough.compiles")["gauge"]["dataPoints"][0];
        assert_eq!(attr_map(point)["kache.bench.result"], "other");
        assert_eq!(attr_map(point)["kache.bench.reason"], "legacy reason");
    }

    #[test]
    fn cache_size_is_bytes_not_megabytes() {
        assert_eq!(OtlpRun::bytes_from_mib(1.5), 1_572_864);
    }

    #[test]
    fn run_id_platform_and_cicd_are_absent() {
        let body = serialize_metrics(&kache_run());
        let dumped = body.to_string();
        assert!(!dumped.contains("run_id"));
        assert!(!dumped.contains("run-1"));
        assert!(!dumped.contains("cicd."));
        assert!(!dumped.contains("vcs."));
        assert!(!dumped.contains("macos"));
        let keys = all_attr_keys(&body);
        for forbidden in [
            "kache.bench.run_id",
            "kache.bench.platform",
            "cicd.pipeline.name",
            "vcs.repository.url.full",
        ] {
            assert!(!keys.contains(forbidden), "{forbidden} must not be emitted");
        }
    }

    #[test]
    fn attribute_set_is_the_allowlist() {
        let body = serialize_metrics(&kache_run());
        let keys = all_attr_keys(&body);
        let expected: std::collections::BTreeSet<_> = [
            "kache.telemetry.schema_version",
            "kache.bench.git_ref",
            "kache.bench.cache_tool_version",
            "kache.bench.project",
            "kache.bench.cache_tool",
            "kache.bench.phase",
            "kache.bench.result",
            "kache.bench.reason",
        ]
        .into_iter()
        .map(str::to_string)
        .collect();
        assert_eq!(keys, expected);
    }

    #[test]
    fn resource_carries_the_cache_tool_version() {
        let body = serialize_metrics(&kache_run());
        let resource = &body["resourceMetrics"][0]["resource"];
        assert_eq!(
            attr_map(resource)["kache.bench.cache_tool_version"],
            "kache 0.19.0"
        );
    }

    #[test]
    fn tool_version_is_the_summary_value_when_known() {
        assert_eq!(
            OtlpRun::tool_version_or_unknown("mbx", Some("mbx 1.10.1")),
            "mbx 1.10.1"
        );
    }

    #[test]
    fn unknown_tool_version_names_the_tool() {
        assert_eq!(
            OtlpRun::tool_version_or_unknown("sccache", None),
            "sccache unknown"
        );
    }

    #[test]
    fn compile_units_carry_result_and_phase() {
        let body = serialize_metrics(&kache_run());
        let points = metric(&body, "kache.bench.compile.units")["gauge"]["dataPoints"]
            .as_array()
            .unwrap();
        let results: Vec<_> = points
            .iter()
            .map(|p| {
                let attrs = attr_map(p);
                (
                    attrs["kache.bench.phase"].clone(),
                    attrs["kache.bench.result"].clone(),
                    p["asInt"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        assert!(results.contains(&("warm".into(), "hit".into(), "480".into())));
        assert!(results.contains(&("warm".into(), "dup".into(), "10".into())));
        assert!(results.contains(&("cold".into(), "error".into(), "3".into())));
        assert!(results.contains(&("warm".into(), "total".into(), "500".into())));
    }

    #[test]
    fn pull_phase_is_a_dimension_not_a_new_metric() {
        let mut run = kache_run();
        run.speedup = None;
        run.key_stability_pct = None;
        run.phases = vec![OtlpPhase {
            name: "pull",
            wall_ms: 120_000,
            time_saved_s: Some(40),
            hits: 100,
            dups: Some(0),
            misses: 20,
            errors: Some(0),
            total: Some(120),
            hit_rate_pct: 83.3,
            weighted_hit_rate_pct: Some(80.0),
            leak_warnings: Some(0),
            objdir_bytes: 1,
            top_misses: Vec::new(),
            unconsulted: None,
            passthrough: Vec::new(),
            passthrough_reasons: Vec::new(),
            load: None,
            wrapper: None,
        }];
        let body = serialize_metrics(&run);
        let duration = &metric(&body, "kache.bench.build.duration")["gauge"]["dataPoints"][0];
        assert_eq!(attr_map(duration)["kache.bench.phase"], "pull");
        assert!(!names(&body).contains(&"kache.bench.speedup"));
        assert!(!names(&body).contains(&"kache.bench.key_stability"));
    }

    #[test]
    fn sccache_omits_kache_only_gauges() {
        let run = OtlpRun {
            project: "bench-firefox-sccache".into(),
            git_ref: "FIREFOX_140_0_RELEASE".into(),
            cache_tool: "sccache",
            cache_tool_version: "sccache 0.10.0".into(),
            time_unix_nano: "1".into(),
            verdict_ok: true,
            speedup: Some(1.1),
            cache_size_bytes: 100,
            key_stability_pct: None,
            disk_measured_bytes: None,
            disk_footprint_bytes: 300,
            phases: vec![OtlpPhase {
                name: "warm",
                wall_ms: 10_000,
                time_saved_s: None,
                hits: 4,
                dups: None,
                misses: 1,
                errors: None,
                total: Some(5),
                hit_rate_pct: 80.0,
                weighted_hit_rate_pct: None,
                leak_warnings: None,
                objdir_bytes: 9,
                top_misses: Vec::new(),
                unconsulted: None,
                passthrough: Vec::new(),
                passthrough_reasons: Vec::new(),
                load: None,
                wrapper: None,
            }],
        };
        let body = serialize_metrics(&run);
        let listed = names(&body);
        assert!(!listed.contains(&"kache.bench.compile.time_saved"));
        assert!(!listed.contains(&"kache.bench.cache.weighted_hit_rate"));
        assert!(!listed.contains(&"kache.bench.leak_warnings"));
        assert!(!listed.contains(&"kache.bench.key_stability"));
        assert!(!listed.contains(&"kache.bench.disk.consumed"));
        assert!(!listed.contains(&"kache.bench.passthrough.compiles"));
        assert!(!listed.contains(&"kache.bench.passthrough.time"));
        let units = metric(&body, "kache.bench.compile.units")["gauge"]["dataPoints"]
            .as_array()
            .unwrap();
        let results: Vec<_> = units
            .iter()
            .map(|p| attr_map(p)["kache.bench.result"].clone())
            .collect();
        assert_eq!(results, vec!["hit", "miss", "total"]);
    }

    #[test]
    fn seconds_keeps_the_milliseconds() {
        assert_eq!(seconds(95_400), 95.4);
        assert_eq!(seconds(999), 0.999);
        assert_eq!(seconds(0), 0.0);
    }

    /// The build duration carries the milliseconds the engine timed. Truncated
    /// to whole seconds, a 13 s warm build moves by up to 7%.
    #[test]
    fn build_duration_is_fractional_seconds() {
        let body = serialize_metrics(&kache_run());
        let points = metric(&body, "kache.bench.build.duration")["gauge"]["dataPoints"]
            .as_array()
            .unwrap();
        let warm = points
            .iter()
            .find(|p| attr_map(p)["kache.bench.phase"] == "warm")
            .unwrap();
        assert_eq!(warm["asDouble"], 95.4);
        assert_eq!(metric(&body, "kache.bench.build.duration")["unit"], "s");
    }

    /// An unknown weighted rate opens no point for its phase. Emitting zero
    /// would read as "every compile missed" rather than "nothing to weigh".
    #[test]
    fn an_unknown_weighted_rate_is_skipped_per_phase() {
        let mut run = kache_run();
        run.phases[0].weighted_hit_rate_pct = None;
        let body = serialize_metrics(&run);
        let points = metric(&body, "kache.bench.cache.weighted_hit_rate")["gauge"]["dataPoints"]
            .as_array()
            .unwrap();
        assert_eq!(points.len(), 1);
        assert_eq!(attr_map(&points[0])["kache.bench.phase"], "warm");
    }

    #[test]
    fn degraded_run_still_emits_with_verdict_zero() {
        let mut run = kache_run();
        run.verdict_ok = false;
        let body = serialize_metrics(&run);
        let point = &metric(&body, "kache.bench.verdict.ok")["gauge"]["dataPoints"][0];
        assert_eq!(point["asInt"], "0");
        assert!(names(&body).contains(&"kache.bench.cache.hit_rate"));
    }

    #[test]
    fn write_otlp_replaces_seeded_failure_artifact() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(METRICS_FILE), "seeded failure\n").unwrap();
        std::fs::write(dir.path().join(SCHEMA_VERSION_FILE), "1\n").unwrap();
        write_otlp(dir.path(), &kache_run()).unwrap();
        let body: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.path().join(METRICS_FILE)).unwrap())
                .unwrap();
        assert_eq!(
            body["resourceMetrics"][0]["resource"]["attributes"][0]["value"]["stringValue"],
            "1"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join(SCHEMA_VERSION_FILE)).unwrap(),
            "1\n"
        );
    }
}

#[cfg(test)]
mod costliest_misses {
    use serde_json::Value;

    fn points<'a>(body: &'a Value, name: &str) -> &'a Vec<Value> {
        body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap_or_else(|| panic!("{name} is not in the payload"))["gauge"]["dataPoints"]
            .as_array()
            .unwrap()
    }

    fn attr<'a>(point: &'a Value, key: &str) -> Option<&'a str> {
        point["attributes"]
            .as_array()?
            .iter()
            .find(|a| a["key"] == key)?["value"]["stringValue"]
            .as_str()
    }

    fn pick<'a>(body: &'a Value, name: &str, phase: &str, result: &str) -> &'a Value {
        points(body, name)
            .iter()
            .find(|p| {
                attr(p, "kache.bench.phase") == Some(phase)
                    && attr(p, "kache.bench.result") == Some(result)
            })
            .unwrap_or_else(|| panic!("no {name} point for {phase}/{result}"))
    }

    /// What the metric is for: one number saying how much of a build its worst
    /// misses carry. A project whose costliest ten are most of the wall clock
    /// and one where they are noise have the same hit rate and want opposite
    /// fixes, and nothing emitted before this could tell them apart.
    #[test]
    fn the_costliest_miss_and_the_top_group_are_separate_series() {
        let body = super::tests::payload_for_kache_run();
        assert_eq!(
            pick(&body, "kache.bench.miss.cost", "warm", "costliest")["asDouble"],
            97.25
        );
        // The half-second miss counts: in whole seconds it would be zero.
        assert_eq!(
            pick(&body, "kache.bench.miss.cost", "warm", "top")["asDouble"],
            139.75
        );
    }

    /// No crate name reaches the payload. Every attribute here is a bounded
    /// vocabulary; a crate name comes from the dependency tree of whatever is
    /// being benchmarked, and one series per crate is the cost this avoids.
    #[test]
    fn no_crate_name_is_emitted() {
        let body = super::tests::payload_for_kache_run();
        let dumped = body.to_string();
        assert!(
            !dumped.contains("gecko"),
            "a crate name reached the payload"
        );
        assert!(!dumped.contains("kache.bench.crate"));
    }

    /// A phase with no costly misses opens no series at all.
    #[test]
    fn a_phase_without_costly_misses_contributes_nothing() {
        let body = super::tests::payload_for_kache_run();
        assert!(
            points(&body, "kache.bench.miss.cost")
                .iter()
                .all(|p| attr(p, "kache.bench.phase") == Some("warm")),
            "the cold phase declared no top misses and must not appear"
        );
    }

    /// What was never asked of the cache sits outside the hit rate, so it has
    /// to be its own series or the denominator cannot be rebuilt.
    #[test]
    fn what_was_never_consulted_is_its_own_series() {
        let body = super::tests::payload_for_kache_run();
        let pts = points(&body, "kache.bench.cache.unconsulted");
        assert_eq!(pts.len(), 2, "one per phase");
        let warm = pts
            .iter()
            .find(|p| attr(p, "kache.bench.phase") == Some("warm"))
            .unwrap();
        // A count, like every other count in the payload.
        assert_eq!(warm["asInt"], "11");
        assert!(warm.get("asDouble").is_none());
    }
}

#[cfg(test)]
mod passthrough_split {
    use serde_json::Value;

    fn points<'a>(body: &'a Value, name: &str) -> &'a Vec<Value> {
        body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap_or_else(|| panic!("{name} is not in the payload"))["gauge"]["dataPoints"]
            .as_array()
            .unwrap()
    }

    fn attr<'a>(point: &'a Value, key: &str) -> Option<&'a str> {
        point["attributes"]
            .as_array()?
            .iter()
            .find(|a| a["key"] == key)?["value"]["stringValue"]
            .as_str()
    }

    /// The split is the point. `unsupported` is a real compile the tool could
    /// cache and does not model yet -- a backlog item with a number on it --
    /// and `not-a-compile` is a probe that never could be. A single
    /// "passthroughs: 15" cannot tell the two apart, and they want opposite
    /// responses.
    #[test]
    fn the_two_categories_are_separate_series() {
        let body = super::tests::payload_for_kache_run();
        let pts = points(&body, "kache.bench.cache.passthrough");
        let by = |result: &str| {
            pts.iter()
                .find(|p| {
                    attr(p, "kache.bench.result") == Some(result)
                        && attr(p, "kache.bench.phase") == Some("warm")
                })
                .unwrap_or_else(|| panic!("no {result} point"))["asInt"]
                .as_str()
                .unwrap()
                .to_string()
        };
        assert_eq!(by("not-a-compile"), "12");
        assert_eq!(by("unsupported"), "3");
    }

    /// The categories stay a bounded vocabulary. They come from kache's own
    /// `RefuseReason::category`, which has two variants, plus the single
    /// figure an external backend reports; anything else here would be a
    /// series per refusal detail.
    #[test]
    fn the_vocabulary_stays_small() {
        let body = super::tests::payload_for_kache_run();
        let mut seen: Vec<&str> = points(&body, "kache.bench.cache.passthrough")
            .iter()
            .filter_map(|p| attr(p, "kache.bench.result"))
            .collect();
        seen.sort_unstable();
        seen.dedup();
        assert!(
            seen.iter()
                .all(|r| matches!(*r, "not-a-compile" | "unsupported" | "declined")),
            "an unbounded refusal reason reached the payload: {seen:?}"
        );
    }

    /// A phase that declined nothing opens no series.
    #[test]
    fn a_phase_that_declined_nothing_contributes_nothing() {
        let body = super::tests::payload_for_kache_run();
        assert!(
            points(&body, "kache.bench.cache.passthrough")
                .iter()
                .all(|p| attr(p, "kache.bench.phase") == Some("warm")),
            "the cold phase declared no passthrough and must not appear"
        );
    }
}
