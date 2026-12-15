//! Unified scenario runner CLI.

use anyhow::{Result, bail};
use clap::Parser;
use std::path::PathBuf;

use crate::bench_runner::{self, BenchRunConfig, CacheBackend};
use crate::fixture_runner::{self, FixtureRunConfig};
use crate::scenario::{ScenarioMetadata, Selectors, SourceKind, discover_metadata};

const SCENARIOS_DIR: &str = "./scenarios";

#[derive(Debug, Parser)]
#[command(about = "Run kache scenarios selected by tags/name/source kind.")]
struct Args {
    /// Path to the kache binary under test.
    #[arg(long, default_value = "./target/release/kache")]
    kache: PathBuf,

    /// Path to the sccache binary when running `--cache-backend sccache`.
    #[arg(long, default_value = "sccache")]
    sccache: PathBuf,
    /// Path to the mbx binary when running `--cache-backend mbx`.
    #[arg(long, default_value = "mbx")]
    mbx: PathBuf,

    /// Compiler-cache backend for clone benchmark scenarios.
    #[arg(long, value_enum, default_value_t = CacheBackend::Kache)]
    cache_backend: CacheBackend,

    /// Directory containing scenario subdirectories with `scenario.toml`.
    #[arg(long = "scenarios", default_value = SCENARIOS_DIR)]
    scenarios: PathBuf,

    /// Select scenarios by tag, source kind, or `name:<substring>`.
    /// Multiple selectors are ANDed.
    #[arg(long = "select")]
    select: Vec<String>,

    /// Scenario name filter. Shorthand for `--select name:<profile>`.
    #[arg(long)]
    profile: Option<String>,

    /// List selected scenarios instead of running them.
    #[arg(long)]
    list: bool,

    /// E2E result JSON path for selected fixture scenarios.
    #[arg(long, default_value = "./tmp/e2e/results.json")]
    out: PathBuf,

    /// Legacy fixture-only name substring filter.
    #[arg(long)]
    only: Option<String>,

    /// Fixture falsifiability mode. Valid only when selected scenarios are
    /// fixtures.
    #[arg(long)]
    negative_control: bool,

    /// Fail after writing results if a supported fixture is missing a required tool.
    #[arg(long)]
    deny_missing_tools: bool,

    /// Override a selected clone scenario's pinned `source.ref`.
    #[arg(long = "ref")]
    git_ref: Option<String>,

    /// Benchmark work dir for a selected clone scenario.
    #[arg(long)]
    work_dir: Option<PathBuf>,

    /// Reuse clone worktrees already present under the benchmark work dir.
    #[arg(long)]
    skip_clone: bool,

    /// Re-run clone scenario setup even if its setup marker exists.
    #[arg(long)]
    force_setup: bool,

    /// Re-measure only the warm benchmark phase from a prior cold snapshot.
    #[arg(long)]
    retry: bool,

    /// Enable cache-key trace logging for clone benchmark scenarios.
    #[arg(long)]
    trace_keys: bool,

    /// Add a same-worktree warm rebuild between the cold and cross-clone
    /// phases (clone-a again, objdir wiped, store left warm). Off by default:
    /// hk and eza enable it in both PR and nightly comparisons.
    #[arg(long)]
    warm_same_tree: bool,

    /// Add a fresh-runner phase after the cross-clone warm: clone-a checked
    /// out again at the same path with a new home and Cargo home, and only
    /// the cold store carried over. Kache only; off by default.
    #[arg(long)]
    fresh_runner: bool,
}

impl Args {
    /// Was any clone-benchmark-only option supplied?
    ///
    /// These options mean nothing to a fixture scenario, so passing one without
    /// selecting a clone scenario is a mistake worth reporting rather than
    /// silently ignoring — the caller would otherwise believe a flag took
    /// effect when it did not. Every benchmark option belongs on this list;
    /// forgetting to add a new one is how a flag becomes silently inert.
    fn has_bench_options(&self) -> bool {
        self.git_ref.is_some()
            || self.work_dir.is_some()
            || self.skip_clone
            || self.force_setup
            || self.retry
            || self.trace_keys
            || self.warm_same_tree
            || self.fresh_runner
            || self.cache_backend != CacheBackend::Kache
    }
}

/// Scenarios run on CI hosts that can carry a real `/etc/kache/config.toml`
/// (the self-hosted Macs set keys there for every build), and an arm must
/// measure what its scenario configures, not what the host does. Every kache
/// this process spawns inherits its environment, so turning the host layer
/// off once here covers all of them. A caller who wants the host layer
/// exports `KACHE_HOST_CONFIG` explicitly, which is left alone.
fn turn_off_host_config() {
    if std::env::var_os("KACHE_HOST_CONFIG").is_none() {
        // SAFETY: called first thing in `main`, before this process starts
        // any thread that could read the environment concurrently.
        unsafe { std::env::set_var("KACHE_HOST_CONFIG", "") };
    }
}

pub fn main() -> Result<()> {
    turn_off_host_config();
    let args = Args::parse();
    let mut select = args.select.clone();
    if let Some(profile) = &args.profile {
        select.push(format!("name:{profile}"));
    }
    if select.is_empty() && !args.list {
        bail!(
            "no scenario selectors provided; pass --select suite:e2e, --select suite:bench, or --profile <name>"
        );
    }

    let selectors = Selectors::parse_many(&select)?;
    let metadata = discover_metadata(&args.scenarios)?;
    let selected = metadata
        .iter()
        .filter(|scenario| selectors.matches_metadata(scenario))
        .collect::<Vec<_>>();
    if selected.is_empty() {
        bail!(
            "no scenarios selected under {} (after --select {})",
            args.scenarios.display(),
            selectors.describe()
        );
    }
    if args.list {
        print_scenario_list(&selected, args.cache_backend);
        return Ok(());
    }

    let fixture_selected = selected
        .iter()
        .any(|scenario| scenario.source_kind == SourceKind::Fixture);
    let clone_selected = selected
        .iter()
        .any(|scenario| scenario.source_kind == SourceKind::Clone);

    if args.negative_control && clone_selected {
        bail!("--negative-control is only valid for fixture scenarios");
    }
    if args.deny_missing_tools && clone_selected {
        bail!("--deny-missing-tools is only valid for fixture scenarios");
    }
    let bench_flags = args.has_bench_options();
    if bench_flags && !clone_selected {
        bail!("benchmark options were provided, but no clone scenario was selected");
    }

    if fixture_selected {
        fixture_runner::run(FixtureRunConfig {
            kache: args.kache.clone(),
            scenarios: args.scenarios.clone(),
            out: args.out.clone(),
            only: args.only.clone(),
            select: select.clone(),
            negative_control: args.negative_control,
            deny_missing_tools: args.deny_missing_tools,
        })?;
    }

    if clone_selected {
        bench_runner::run_bench(BenchRunConfig {
            kache: args.kache,
            sccache: args.sccache,
            mbx: args.mbx,
            cache_backend: args.cache_backend,
            scenarios: args.scenarios,
            select,
            git_ref: args.git_ref,
            work_dir: args.work_dir,
            skip_clone: args.skip_clone,
            force_setup: args.force_setup,
            retry: args.retry,
            trace_keys: args.trace_keys,
            warm_same_tree: args.warm_same_tree,
            fresh_runner: args.fresh_runner,
        })?;
    }

    Ok(())
}

fn print_scenario_list(selected: &[&ScenarioMetadata], cache_backend: CacheBackend) {
    let benchmark_only = selected
        .iter()
        .all(|scenario| scenario.tags.iter().any(|tag| tag == "suite:bench"));
    if benchmark_only {
        println!("{} benchmark profiles:", cache_backend_label(cache_backend));
    } else {
        println!("matching profiles:");
    }
    for scenario in selected {
        println!("  {}", profile_hint(&scenario.name, cache_backend));
    }
    if benchmark_only {
        println!("use: {}", benchmark_recipe_hint(cache_backend));
    }
}

fn cache_backend_label(cache_backend: CacheBackend) -> &'static str {
    match cache_backend {
        CacheBackend::Kache => "kache",
        CacheBackend::Sccache => "sccache",
        CacheBackend::Mbx => "mbx",
    }
}

fn benchmark_recipe_hint(cache_backend: CacheBackend) -> &'static str {
    match cache_backend {
        CacheBackend::Kache => "just bench <profile>",
        CacheBackend::Sccache => "just bench-sccache <profile>",
        CacheBackend::Mbx => "just bench-mbx <profile>",
    }
}

/// The `-<backend>` suffix a comparison scenario carries in its name; the
/// recipe argument is the bare subject.
fn backend_suffix(cache_backend: CacheBackend) -> Option<&'static str> {
    match cache_backend {
        CacheBackend::Kache => None,
        CacheBackend::Sccache => Some("-sccache"),
        CacheBackend::Mbx => Some("-mbx"),
    }
}

fn profile_hint(name: &str, cache_backend: CacheBackend) -> String {
    let mut profile = name.strip_prefix("bench-").unwrap_or(name).to_string();
    if let Some(suffix) = backend_suffix(cache_backend)
        && let Some(stripped) = profile.strip_suffix(suffix)
    {
        profile = stripped.to_string();
    }
    profile
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every kache the runner spawns inherits its environment, so the runner
    /// turns the host layer off, and leaves a value the caller set alone.
    #[test]
    fn the_runner_turns_the_host_layer_off_unless_the_caller_set_it() {
        let previous = std::env::var_os("KACHE_HOST_CONFIG");
        // SAFETY: no other test in this crate reads or writes this variable,
        // and it is restored before any assertion can panic.
        unsafe { std::env::remove_var("KACHE_HOST_CONFIG") };
        turn_off_host_config();
        let unset = std::env::var_os("KACHE_HOST_CONFIG");
        unsafe { std::env::set_var("KACHE_HOST_CONFIG", "/srv/kache.toml") };
        turn_off_host_config();
        let set = std::env::var_os("KACHE_HOST_CONFIG");
        unsafe {
            match previous {
                Some(value) => std::env::set_var("KACHE_HOST_CONFIG", value),
                None => std::env::remove_var("KACHE_HOST_CONFIG"),
            }
        }

        assert_eq!(unset.as_deref(), Some(std::ffi::OsStr::new("")));
        assert_eq!(
            set.as_deref(),
            Some(std::ffi::OsStr::new("/srv/kache.toml"))
        );
    }

    /// Every clone-benchmark option, on its own, must be recognised as one.
    /// The check is a long disjunction, and a term that stops contributing
    /// makes its flag silently inert against a fixture selection instead of
    /// producing the "no clone scenario was selected" error.
    #[test]
    fn every_benchmark_option_is_recognised_on_its_own() {
        let plain = Args::parse_from(["kache-scenario", "--select", "suite:e2e"]);
        assert!(
            !plain.has_bench_options(),
            "a selection with no benchmark option must not look like one"
        );

        for option in [
            vec!["--ref", "797e8a9"],
            vec!["--work-dir", "tmp/bench/x"],
            vec!["--skip-clone"],
            vec!["--force-setup"],
            vec!["--retry"],
            vec!["--trace-keys"],
            vec!["--warm-same-tree"],
            vec!["--fresh-runner"],
            vec!["--cache-backend", "sccache"],
        ] {
            let mut argv = vec!["kache-scenario", "--select", "suite:e2e"];
            argv.extend(option.iter().copied());
            let args = Args::parse_from(&argv);
            assert!(
                args.has_bench_options(),
                "{option:?} must count as a benchmark option"
            );
        }
    }

    #[test]
    fn profile_hint_matches_bench_recipe_arguments() {
        assert_eq!(
            profile_hint("bench-firefox", CacheBackend::Kache),
            "firefox"
        );
        assert_eq!(profile_hint("bench-eza", CacheBackend::Kache), "eza");
        assert_eq!(
            profile_hint("bench-firefox-sccache", CacheBackend::Sccache),
            "firefox"
        );
        assert_eq!(profile_hint("bench-hk-mbx", CacheBackend::Mbx), "hk");
        // The label and the recipe are what a `--list` reader types next;
        // both name the backend they were asked about.
        for (backend, label, recipe, suffix) in [
            (CacheBackend::Kache, "kache", "just bench <profile>", None),
            (
                CacheBackend::Sccache,
                "sccache",
                "just bench-sccache <profile>",
                Some("-sccache"),
            ),
            (
                CacheBackend::Mbx,
                "mbx",
                "just bench-mbx <profile>",
                Some("-mbx"),
            ),
        ] {
            assert_eq!(cache_backend_label(backend), label);
            assert_eq!(benchmark_recipe_hint(backend), recipe);
            assert_eq!(backend_suffix(backend), suffix);
        }
        assert_eq!(
            profile_hint("bench-hk-mbx", CacheBackend::Kache),
            "hk-mbx",
            "only the selected backend's suffix is stripped"
        );
    }
}
