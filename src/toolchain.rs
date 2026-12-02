//! The engine half of the toolchain registry and the kit that toolchains
//! share. Architecture: `src/toolchain/README.md`.

use std::ffi::{OsStr, OsString};
use std::path::Path;

use crate::LogMode;
use crate::invocation::InvocationEnv;

pub(crate) mod driver;
mod go;
#[cfg(any(test, unix))]
pub(crate) mod offer;
mod registry;
pub(crate) mod rust;
pub(crate) mod step;
pub(crate) mod test_lease;

/// What one language's build tools bring, beside its cached compilers.
pub(crate) struct Toolchain {
    /// The same toolchain's row in the lexical half.
    pub(crate) names: &'static kache_shims::toolchain::Toolchain,
    /// The toolchain's name in a sentence.
    pub(crate) display: &'static str,
    pub(crate) drivers: &'static [DriverShim],
    /// The engine side of `names.step_hooks`.
    pub(crate) steps: &'static [PacedStep],
    pub(crate) commands: &'static [HookCommand],
    /// The checks `kache doctor` and `kache init` run on the tools behind
    /// installed shims.
    pub(crate) probes: &'static [Probe],
    /// Variables the toolchain's test harness sets in every test it runs. A
    /// test waits less for a lease under a harness that times it.
    pub(crate) harness_env: &'static [&'static str],
}

/// The code behind a driver's name on `PATH`.
pub(crate) struct DriverShim {
    pub(crate) names: &'static kache_shims::toolchain::Driver,
    pub(crate) words: LoopWords,
    /// The toolchain's own pick of the real tool, after the variable
    /// `names.real_env` and before `PATH`.
    pub(crate) select: Option<fn(&InvocationEnv) -> Option<OsString>>,
    /// Called with the real tool resolved and the loop guard passed.
    pub(crate) run: fn(driver::DriverCall) -> anyhow::Result<()>,
    /// The words `kache init` offers the shim with. Set for an optional
    /// driver, which init links on request only.
    #[cfg_attr(
        not(any(test, unix)),
        expect(dead_code, reason = "read by kache init's offer, which is Unix-only")
    )]
    pub(crate) offer: Option<Offer>,
}

/// The words `kache init` offers an optional driver shim with.
#[cfg_attr(
    not(any(test, unix)),
    expect(dead_code, reason = "read by kache init's offer, which is Unix-only")
)]
pub(crate) struct Offer {
    /// The shim in a sentence, with its maturity.
    pub(crate) title: &'static str,
    /// What the shim does for a build.
    pub(crate) pitch: &'static str,
    /// What to know before linking it.
    pub(crate) note: &'static str,
}

/// The words a driver's loop message is written with.
pub(crate) struct LoopWords {
    /// The tool, as a sentence names it.
    pub(crate) tool: &'static str,
    /// What another tool's shim manages when it provides the driver.
    pub(crate) manages: &'static str,
    /// A usual path of the real tool, where one exists.
    pub(crate) example: Option<&'static str>,
}

/// The code behind a step hook: a hidden `kache <command>` that a build tool
/// runs every step of a build through. Dispatched like a [`HookCommand`].
pub(crate) struct PacedStep {
    pub(crate) hook: &'static kache_shims::toolchain::StepHook,
    /// The first line of the command's help.
    pub(crate) help: &'static str,
    /// The unit a step belongs to, for its weight key and its event name.
    pub(crate) unit: fn(&InvocationEnv) -> Option<String>,
}

/// A hidden `kache <command>` that a build tool calls. Dispatched before the
/// configuration loads and before the probe guard: the tool behind it must
/// always run.
pub(crate) struct HookCommand {
    pub(crate) command: &'static str,
    /// The logging the command starts, or none.
    pub(crate) log: Option<LogMode>,
    /// Called with the arguments after the command. Returns the exit code.
    pub(crate) run: fn(&[OsString]) -> i32,
}

/// A bounded check of the tool behind one shim.
pub(crate) struct Probe {
    /// The shim's name, and the tool the probe runs.
    pub(crate) tool: &'static str,
    /// The check's row label.
    pub(crate) label: &'static str,
    /// The arguments that make the tool print its name and version.
    pub(crate) args: &'static [&'static str],
    /// Variables set for the probe's run of the tool.
    pub(crate) env: &'static [(&'static str, &'static str)],
    /// What to do when the check fails. `{real_env}` and `{tool}` are filled in.
    pub(crate) fix: &'static str,
    /// What to report for a linked shim with no real tool behind it.
    pub(crate) missing_real: MissingReal,
    /// Whether `kache doctor` shows a passing "not installed" row while the
    /// shim is not linked.
    pub(crate) absent_row: bool,
}

/// What a probe reports for a linked shim with no real tool behind it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum MissingReal {
    /// No row. A farm links every default name, and the tool behind one need
    /// not be installed.
    Skip,
    /// A failing row. The shim was linked on request, for a tool that was
    /// there.
    Fail,
}

/// The routes a toolchain can own, decided before clap and before the
/// configuration.
pub(crate) enum Entry<'a> {
    Driver(&'static DriverShim),
    /// The step hook, its toolchain and the arguments after the command.
    Step(&'static Toolchain, &'static PacedStep, &'a [OsString]),
    /// The command and the arguments after it.
    Command(&'static HookCommand, &'a [OsString]),
}

/// Every registered toolchain.
pub(crate) fn toolchains() -> &'static [&'static Toolchain] {
    registry::TOOLCHAINS
}

/// The shim for a driver's exact, case-sensitive name.
pub(crate) fn driver_shim(name: &str) -> Option<&'static DriverShim> {
    driver_shim_in(toolchains(), name)
}

/// [`driver_shim`] over the given list.
pub(crate) fn driver_shim_in(
    list: &'static [&'static Toolchain],
    name: &str,
) -> Option<&'static DriverShim> {
    list.iter()
        .flat_map(|toolchain| toolchain.drivers)
        .find(|shim| shim.names.name == name)
}

/// The drivers `kache init` links on request only, toolchain by toolchain.
#[cfg(any(test, unix))]
pub(crate) fn offers() -> impl Iterator<Item = &'static DriverShim> {
    offers_in(toolchains())
}

/// [`offers`] over the given list.
#[cfg(any(test, unix))]
pub(crate) fn offers_in(
    list: &'static [&'static Toolchain],
) -> impl Iterator<Item = &'static DriverShim> {
    list.iter()
        .flat_map(|toolchain| toolchain.drivers)
        .filter(|shim| shim.offer.is_some())
}

/// Every registered probe with its toolchain, toolchain by toolchain.
pub(crate) fn probes() -> impl Iterator<Item = (&'static Toolchain, &'static Probe)> {
    probes_in(toolchains())
}

/// [`probes`] over the given list.
pub(crate) fn probes_in(
    list: &'static [&'static Toolchain],
) -> impl Iterator<Item = (&'static Toolchain, &'static Probe)> {
    list.iter().flat_map(|toolchain| {
        toolchain
            .probes
            .iter()
            .map(move |probe| (*toolchain, probe))
    })
}

/// Whether a test harness runs this process: `var` finds any registered
/// toolchain's harness variable set, to any value.
pub(crate) fn under_test_harness(var: impl Fn(&str) -> Option<OsString>) -> bool {
    under_test_harness_in(toolchains(), var)
}

/// [`under_test_harness`] over the given list.
pub(crate) fn under_test_harness_in(
    list: &'static [&'static Toolchain],
    var: impl Fn(&str) -> Option<OsString>,
) -> bool {
    list.iter()
        .flat_map(|toolchain| toolchain.harness_env)
        .any(|name| var(name).is_some())
}

/// The route `argv` takes through the registry, if a toolchain owns it.
pub(crate) fn entry(argv: &[OsString], self_spawn: bool) -> Option<Entry<'_>> {
    entry_in(
        toolchains(),
        argv,
        self_spawn,
        crate::compiler::shim::invoked_as_compiler,
    )
}

/// [`entry`] over the given list. A driver is found by the file name of
/// `argv[0]`, unless kache started this process for a subcommand of its own.
/// A step hook or a hidden command is found by `argv[1]`, never behind a
/// compiler-name shim, where `argv[1]` is a compiler argument. `compiler_name`
/// is asked only once `argv[1]` is a registered command, because the answer can
/// cost a probe.
pub(crate) fn entry_in<'a>(
    list: &'static [&'static Toolchain],
    argv: &'a [OsString],
    self_spawn: bool,
    compiler_name: impl Fn(&str) -> bool,
) -> Option<Entry<'a>> {
    let arg0 = argv.first()?;
    if !self_spawn
        && let Some(shim) = Path::new(arg0)
            .file_name()
            .and_then(OsStr::to_str)
            .and_then(|name| driver_shim_in(list, name))
    {
        return Some(Entry::Driver(shim));
    }
    let name = argv.get(1)?;
    let rest = &argv[2..];
    let entry = paced_step_in(list, name)
        .map(|(toolchain, step)| Entry::Step(toolchain, step, rest))
        .or_else(|| {
            list.iter()
                .flat_map(|toolchain| toolchain.commands)
                .find(|command| name == command.command)
                .map(|command| Entry::Command(command, rest))
        })?;
    if compiler_name(&arg0.to_string_lossy()) {
        return None;
    }
    Some(entry)
}

/// The step hook registered under `command`, with its toolchain.
fn paced_step_in(
    list: &'static [&'static Toolchain],
    command: &OsStr,
) -> Option<(&'static Toolchain, &'static PacedStep)> {
    list.iter().find_map(|toolchain| {
        toolchain
            .steps
            .iter()
            .find(|step| command == step.hook.command)
            .map(|step| (*toolchain, step))
    })
}

/// Run the route [`entry`] found for `argv`.
pub(crate) fn run(entry: Entry<'_>, argv: &[OsString]) -> anyhow::Result<()> {
    match entry {
        Entry::Driver(shim) => {
            crate::init_logging(LogMode::Cli);
            (shim.run)(driver::prepare(shim, &argv[0], argv[1..].to_vec())?)
        }
        Entry::Step(toolchain, paced, args) => {
            std::process::exit(step::run(toolchain, paced, args))
        }
        Entry::Command(command, args) => {
            if let Some(mode) = command.log {
                crate::init_logging(mode);
            }
            std::process::exit((command.run)(args))
        }
    }
}

/// Rows that are never registered, for the tests of generic code. A row type
/// that gains a field gets it here once.
#[cfg(test)]
pub(crate) mod fake {
    use super::*;

    pub(crate) const FAKEC: kache_shims::toolchain::Driver = kache_shims::toolchain::Driver {
        name: "fakec",
        real_env: "KACHE_REAL_FAKE",
        depth_env: "KACHE_FAKE_SHIM_DEPTH",
        optional: false,
    };
    const OTHERC: kache_shims::toolchain::Driver = kache_shims::toolchain::Driver {
        name: "otherc",
        real_env: "KACHE_REAL_OTHER",
        depth_env: "KACHE_OTHER_SHIM_DEPTH",
        optional: true,
    };
    const SPAREC: kache_shims::toolchain::Driver = kache_shims::toolchain::Driver {
        name: "sparec",
        real_env: "KACHE_REAL_SPARE",
        depth_env: "KACHE_SPARE_SHIM_DEPTH",
        optional: true,
    };
    /// A step hook that paces a tool whose file name is `pace`.
    pub(crate) const FAKE_STEP: kache_shims::toolchain::StepHook =
        kache_shims::toolchain::StepHook {
            command: "fake-step",
            classify: paces_pace,
        };
    pub(crate) const FAKE_PACED: PacedStep = PacedStep {
        hook: &FAKE_STEP,
        help: "Run one fake step under kache's scheduler",
        unit: fake_unit,
    };
    const WORDS: LoopWords = LoopWords {
        tool: "fake",
        manages: "Fake",
        example: None,
    };

    /// A driver row for `names` that runs nothing and has no offer.
    pub(crate) const fn shim(
        names: &'static kache_shims::toolchain::Driver,
        select: Option<fn(&InvocationEnv) -> Option<OsString>>,
    ) -> DriverShim {
        offered(names, select, None)
    }

    /// A driver row for `names` that runs nothing.
    const fn offered(
        names: &'static kache_shims::toolchain::Driver,
        select: Option<fn(&InvocationEnv) -> Option<OsString>>,
        offer: Option<Offer>,
    ) -> DriverShim {
        DriverShim {
            names,
            words: WORDS,
            select,
            run: no_driver,
            offer,
        }
    }

    /// Two toolchains that are not registered. The first has a driver that
    /// is linked by default, and a probe whose shim is linked on request. The
    /// second has two optional drivers.
    pub(crate) static TOOLCHAINS: &[&Toolchain] = &[
        &Toolchain {
            names: &kache_shims::toolchain::Toolchain {
                id: "fake",
                drivers: &[FAKEC],
                step_hooks: &[FAKE_STEP],
            },
            display: "Fake",
            drivers: &[shim(&FAKEC, None)],
            steps: &[FAKE_PACED],
            commands: &[HookCommand {
                command: "fake-hook",
                log: None,
                run: no_command,
            }],
            probes: &[
                Probe {
                    tool: "fakec",
                    label: "fakec shim chain",
                    args: &["--version"],
                    env: &[("FAKE_MODE", "local")],
                    fix: "set {real_env} to the real {tool}.",
                    missing_real: MissingReal::Fail,
                    absent_row: true,
                },
                Probe {
                    tool: "fakedoc",
                    label: "fakedoc shim chain",
                    args: &["--version"],
                    env: &[],
                    fix: "set {real_env} to the real {tool}.",
                    missing_real: MissingReal::Skip,
                    absent_row: false,
                },
            ],
            harness_env: &["FAKE_HARNESS"],
        },
        &Toolchain {
            names: &kache_shims::toolchain::Toolchain {
                id: "other",
                drivers: &[OTHERC, SPAREC],
                step_hooks: &[],
            },
            display: "Other",
            drivers: &[
                offered(
                    &OTHERC,
                    None,
                    Some(Offer {
                        title: "otherc shim (EXPERIMENTAL)",
                        pitch: "otherc builds wait for a slot",
                        note: "Other support may change.",
                    }),
                ),
                offered(
                    &SPAREC,
                    None,
                    Some(Offer {
                        title: "sparec shim",
                        pitch: "sparec builds wait too",
                        note: "Spare support is new.",
                    }),
                ),
            ],
            steps: &[],
            commands: &[HookCommand {
                command: "other-hook",
                log: Some(LogMode::Wrapper),
                run: no_command,
            }],
            probes: &[Probe {
                tool: "otherc",
                label: "otherc shim chain",
                args: &["version"],
                env: &[],
                fix: "set {real_env} to the real {tool}.",
                missing_real: MissingReal::Skip,
                absent_row: false,
            }],
            harness_env: &["OTHER_HARNESS"],
        },
    ];

    fn no_driver(_: driver::DriverCall) -> anyhow::Result<()> {
        Ok(())
    }

    fn no_command(_: &[OsString]) -> i32 {
        0
    }

    fn paces_pace(tool: &OsStr, _args: &[OsString]) -> kache_shims::toolchain::Step {
        if Path::new(tool).file_name() == Some(OsStr::new("pace")) {
            kache_shims::toolchain::Step::Pace {
                kind: "compile",
                is_link: false,
            }
        } else {
            kache_shims::toolchain::Step::Direct
        }
    }

    fn fake_unit(env: &InvocationEnv) -> Option<String> {
        env.var("FAKE_UNIT").ok()
    }
}

#[cfg(test)]
mod tests {
    use super::fake::TOOLCHAINS as FAKE;
    use super::*;
    use std::cell::Cell;
    use std::collections::BTreeSet;

    /// Where the registry and its rules are described. Every guard names it.
    const ARCHITECTURE_DOC: &str = "src/toolchain/README.md";

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    /// The route of argv over the fake list, in words a table can hold.
    fn route(argv: &[&str], self_spawn: bool) -> String {
        let argv = os(argv);
        match entry_in(FAKE, &argv, self_spawn, |arg0| arg0 == "cc") {
            Some(Entry::Driver(shim)) => format!("driver {}", shim.names.name),
            Some(Entry::Step(toolchain, step, args)) => {
                format!("step {} {} {args:?}", toolchain.names.id, step.hook.command)
            }
            Some(Entry::Command(command, args)) => {
                format!("command {} {args:?}", command.command)
            }
            None => "none".to_owned(),
        }
    }

    #[test]
    fn entry_routes_by_kind_and_never_behind_a_compiler_name() {
        let cases: [(&[&str], bool, &str); 20] = [
            (&["fakec", "build"], false, "driver fakec"),
            (&["/x/shims/fakec"], false, "driver fakec"),
            (&["otherc", "build"], false, "driver otherc"),
            (&["fakec", "build"], true, "none"),
            (&["fakec.exe", "build"], false, "none"),
            (&["Fakec", "build"], false, "none"),
            (
                &["kache", "fake-hook", "/t/bin", "-q"],
                false,
                r#"command fake-hook ["/t/bin", "-q"]"#,
            ),
            (&["kache", "fake-hook"], false, "command fake-hook []"),
            (
                &["kache", "other-hook", "x"],
                false,
                r#"command other-hook ["x"]"#,
            ),
            // Only the driver arm looks at the self-spawn marker.
            (
                &["kache", "fake-hook", "x"],
                true,
                r#"command fake-hook ["x"]"#,
            ),
            (
                &["fakec", "fake-hook", "x"],
                true,
                r#"command fake-hook ["x"]"#,
            ),
            (
                &["kache", "fake-step", "/t/x"],
                false,
                r#"step fake fake-step ["/t/x"]"#,
            ),
            (
                &[
                    "/opt/kache/kache",
                    "fake-step",
                    "--root=/w",
                    "/t/pace",
                    "-o",
                ],
                true,
                r#"step fake fake-step ["--root=/w", "/t/pace", "-o"]"#,
            ),
            (&["kache", "fake-step"], false, "step fake fake-step []"),
            (&["kache", "Fake-step", "/t/x"], false, "none"),
            // Behind a compiler-name shim argv[1] is a compiler argument.
            (&["cc", "fake-step", "/t/x"], false, "none"),
            (&["cc", "fake-hook", "x"], false, "none"),
            (&["kache", "build"], false, "none"),
            (&["kache"], false, "none"),
            (&[], false, "none"),
        ];
        for (argv, self_spawn, expected) in cases {
            assert_eq!(
                route(argv, self_spawn),
                expected,
                "{argv:?} self_spawn={self_spawn}"
            );
        }
    }

    #[test]
    fn the_compiler_name_is_asked_only_about_a_registered_command() {
        let asked = Cell::new(0);
        let compiler_name = |_: &str| {
            asked.set(asked.get() + 1);
            false
        };
        for argv in [
            os(&["fakec", "build"]),
            os(&["mystery", "build"]),
            os(&["mystery"]),
        ] {
            entry_in(FAKE, &argv, false, compiler_name);
        }
        assert_eq!(asked.get(), 0, "asking can probe the program");
        let argv = os(&["mystery", "fake-hook"]);
        assert!(entry_in(FAKE, &argv, false, compiler_name).is_some());
        assert_eq!(asked.get(), 1);
        let argv = os(&["mystery", "fake-step", "/t/x"]);
        assert!(entry_in(FAKE, &argv, false, compiler_name).is_some());
        assert_eq!(asked.get(), 2);
    }

    #[test]
    fn lookups_walk_the_list_they_are_given() {
        for (name, found) in [
            ("fakec", Some("KACHE_REAL_FAKE")),
            ("otherc", Some("KACHE_REAL_OTHER")),
            ("fake", None),
            ("fake-hook", None),
            ("", None),
        ] {
            assert_eq!(
                driver_shim_in(FAKE, name).map(|shim| shim.names.real_env),
                found,
                "{name:?}"
            );
        }
        assert!(driver_shim_in(toolchains(), "fakec").is_none());
        assert!(driver_shim("fakec").is_none());
    }

    #[test]
    fn offers_are_the_drivers_with_an_offer() {
        let found: Vec<&str> = offers_in(FAKE).map(|shim| shim.names.name).collect();
        assert_eq!(found, ["otherc", "sparec"]);
        // The real registry: every optional driver, and no other.
        let optional: Vec<&str> = kache_shims::toolchain::drivers()
            .filter(|driver| driver.optional)
            .map(|driver| driver.name)
            .collect();
        assert!(!optional.is_empty());
        let offered: Vec<&str> = offers().map(|shim| shim.names.name).collect();
        assert_eq!(offered, optional);
    }

    #[test]
    fn probes_walk_the_list_they_are_given() {
        let found: Vec<(&str, &str)> = probes_in(FAKE)
            .map(|(toolchain, probe)| (toolchain.display, probe.tool))
            .collect();
        assert_eq!(
            found,
            [("Fake", "fakec"), ("Fake", "fakedoc"), ("Other", "otherc")]
        );
        // The real registry: every row's probes, each with its own toolchain.
        let listed: usize = toolchains()
            .iter()
            .map(|toolchain| toolchain.probes.len())
            .sum();
        assert!(listed >= 1);
        assert_eq!(probes().count(), listed);
        assert!(probes().all(|(toolchain, probe)| {
            toolchain.probes.iter().any(|own| own.label == probe.label)
        }));
    }

    #[test]
    fn a_harness_variable_of_any_toolchain_counts() {
        let set = |set: &'static str| {
            move |name: &str| (name == set).then(|| OsString::from("process-per-test"))
        };
        assert!(under_test_harness_in(FAKE, set("FAKE_HARNESS")));
        assert!(under_test_harness_in(FAKE, set("OTHER_HARNESS")));
        assert!(!under_test_harness_in(FAKE, set("UNRELATED")));
        assert!(!under_test_harness_in(FAKE, |_| None));
        assert!(
            under_test_harness_in(FAKE, |name| (name == "FAKE_HARNESS").then(OsString::new)),
            "set to the empty string is set"
        );
        // The real registry: no variable set is no harness, every one set is.
        assert!(!under_test_harness(|_| None));
        assert!(under_test_harness(|_| Some(OsString::new())));
    }

    /// Every hidden command of a toolchain: its step hooks, then the others.
    fn hidden_commands(toolchain: &Toolchain) -> impl Iterator<Item = &'static str> {
        let steps = toolchain.steps.iter().map(|step| step.hook.command);
        steps.chain(toolchain.commands.iter().map(|command| command.command))
    }

    #[test]
    fn hidden_commands_are_the_step_hooks_and_the_hook_commands() {
        let of = |toolchain: &Toolchain| hidden_commands(toolchain).collect::<Vec<_>>();
        assert_eq!(of(FAKE[0]), ["fake-step", "fake-hook"]);
        assert_eq!(of(FAKE[1]), ["other-hook"]);
    }

    fn twice<'a>(names: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
        let mut names: Vec<&str> = names.collect();
        names.sort_unstable();
        names
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
            .collect()
    }

    #[test]
    fn the_two_halves_pair_up() {
        let lexical = kache_shims::toolchain::toolchains();
        let engine = toolchains();
        let lexical_ids: BTreeSet<&str> = lexical.iter().map(|toolchain| toolchain.id).collect();
        let engine_ids: BTreeSet<&str> =
            engine.iter().map(|toolchain| toolchain.names.id).collect();
        assert_eq!(
            lexical_ids, engine_ids,
            "the toolchain ids of kache-shims (left) and of the engine (right) differ; \
             see {ARCHITECTURE_DOC}"
        );
        for toolchain in engine {
            let id = toolchain.names.id;
            let row = lexical.iter().find(|row| row.id == id).unwrap_or_else(|| {
                panic!("{id} has no row in kache-shims; see {ARCHITECTURE_DOC}")
            });
            assert_eq!(
                toolchain.names.drivers, row.drivers,
                "{id}: the engine row holds other names than the kache-shims row; \
                 see {ARCHITECTURE_DOC}"
            );
            let named: BTreeSet<&str> = row.drivers.iter().map(|driver| driver.name).collect();
            let run: BTreeSet<&str> = toolchain
                .drivers
                .iter()
                .map(|shim| shim.names.name)
                .collect();
            assert_eq!(
                named, run,
                "{id}: the drivers kache-shims names (left) and the drivers the engine runs \
                 (right) differ; see {ARCHITECTURE_DOC}"
            );
            for shim in toolchain.drivers {
                assert!(
                    row.drivers.contains(shim.names),
                    "{id}: driver {} runs under other names than kache-shims holds; \
                     see {ARCHITECTURE_DOC}",
                    shim.names.name
                );
                assert_eq!(
                    shim.offer.is_some(),
                    shim.names.optional,
                    "{id}: driver {} needs an offer exactly when kache-shims marks it \
                     optional; see {ARCHITECTURE_DOC}",
                    shim.names.name
                );
            }
            let hooks = |hooks: &[kache_shims::toolchain::StepHook]| -> Vec<&'static str> {
                hooks.iter().map(|hook| hook.command).collect()
            };
            assert_eq!(
                hooks(toolchain.names.step_hooks),
                hooks(row.step_hooks),
                "{id}: the engine row holds other step hooks than the kache-shims row; \
                 see {ARCHITECTURE_DOC}"
            );
            let paced: Vec<&str> = toolchain
                .steps
                .iter()
                .map(|step| step.hook.command)
                .collect();
            assert_eq!(
                hooks(row.step_hooks),
                paced,
                "{id}: the step hooks kache-shims names (left) and the step hooks the engine \
                 runs (right) differ; see {ARCHITECTURE_DOC}"
            );
        }
        for (what, repeated) in [
            (
                "toolchain id in kache-shims",
                twice(lexical.iter().map(|toolchain| toolchain.id)),
            ),
            (
                "toolchain id in the engine",
                twice(engine.iter().map(|toolchain| toolchain.names.id)),
            ),
            (
                "driver name",
                twice(
                    engine
                        .iter()
                        .flat_map(|toolchain| toolchain.drivers)
                        .map(|shim| shim.names.name),
                ),
            ),
            (
                "hidden command",
                twice(
                    engine
                        .iter()
                        .flat_map(|toolchain| hidden_commands(toolchain)),
                ),
            ),
        ] {
            assert!(
                repeated.is_empty(),
                "{what} registered twice: {repeated:?}; see {ARCHITECTURE_DOC}"
            );
        }
    }

    #[test]
    fn a_name_registered_twice_is_found() {
        assert_eq!(twice(["b", "a", "b", "c", "a"].into_iter()), ["a", "b"]);
        assert!(twice(["a", "b"].into_iter()).is_empty());
    }

    #[test]
    fn every_hidden_command_is_in_the_command_reference() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/commands/reference.mdx");
        let reference = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        for command in toolchains()
            .iter()
            .flat_map(|toolchain| hidden_commands(toolchain))
        {
            let heading = format!("## `kache {command}`");
            assert!(
                reference.lines().any(|line| line == heading),
                "docs/commands/reference.mdx has no heading {heading}"
            );
        }
    }

    /// Files that may name two toolchains.
    const ALLOWED_TWO: [&str; 4] = [
        "src/toolchain/registry.rs",
        "crates/kache-shims/src/toolchain/registry.rs",
        "tests/toolchain_interop_test.rs",
        "tests/common/mod.rs",
    ];
    /// Generic files outside the kit directories. They name no toolchain.
    const GENERIC: [&str; 8] = [
        "src/toolchain.rs",
        "crates/kache-shims/src/toolchain.rs",
        "src/process.rs",
        "src/scheduler/step.rs",
        "crates/kache-client/src/replace.rs",
        "crates/kache-client/src/frontend.rs",
        "tests/paced_step_test.rs",
        "tests/optional_shim_init_test.rs",
    ];
    /// Every file below these is a kit file, except the list file and a
    /// registered toolchain's own file or directory.
    const KIT_DIRECTORIES: [&str; 2] = ["src/toolchain/", "crates/kache-shims/src/toolchain/"];
    const WALKED: [&str; 4] = [
        "src",
        "crates/kache-shims/src",
        "crates/kache-client/src",
        "tests",
    ];

    /// The ids of the toolchains whose tokens occur in `text`: the module path,
    /// each driver's two variables and each hidden command, a step hook's
    /// too, in quotes. A driver name is no token, it is an ordinary word in
    /// tests and fixtures.
    fn toolchains_named(text: &str, list: &[&Toolchain]) -> Vec<&'static str> {
        list.iter()
            .filter(|toolchain| {
                let names = toolchain.names;
                text.contains(&format!("toolchain::{}", names.id))
                    || names.drivers.iter().any(|driver| {
                        text.contains(driver.real_env) || text.contains(driver.depth_env)
                    })
                    || hidden_commands(toolchain)
                        .any(|command| text.contains(&format!("\"{command}\"")))
            })
            .map(|toolchain| toolchain.names.id)
            .collect()
    }

    fn in_a_kit_directory(path: &str, ids: &[&str]) -> bool {
        KIT_DIRECTORIES
            .iter()
            .find_map(|directory| path.strip_prefix(directory))
            .is_some_and(|rest| {
                rest != "registry.rs"
                    && !ids.iter().any(|id| {
                        rest.strip_prefix(id)
                            .is_some_and(|rest| rest == ".rs" || rest.starts_with('/'))
                    })
            })
    }

    /// Every `.rs` file below `directory`, named by its path from `root` with `/`
    /// between the components on every platform.
    fn rust_files(root: &Path, directory: &Path, found: &mut Vec<(String, String)>) {
        let entries = std::fs::read_dir(directory)
            .unwrap_or_else(|error| panic!("{}: {error}", directory.display()));
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                rust_files(root, &path, found);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                let name = path
                    .strip_prefix(root)
                    .unwrap()
                    .components()
                    .map(|component| component.as_os_str().to_string_lossy())
                    .collect::<Vec<_>>()
                    .join("/");
                let text = String::from_utf8_lossy(&std::fs::read(&path).unwrap()).into_owned();
                found.push((name, text));
            }
        }
    }

    #[test]
    fn only_listed_files_name_two_toolchains() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        assert!(root.join(ARCHITECTURE_DOC).is_file());
        let list = toolchains();
        let ids: Vec<&str> = list.iter().map(|toolchain| toolchain.names.id).collect();
        for file in GENERIC {
            let text = std::fs::read_to_string(root.join(file)).unwrap_or_else(|error| {
                panic!("the generic file {file} cannot be read: {error}; see {ARCHITECTURE_DOC}")
            });
            let named = toolchains_named(&text, list);
            assert!(
                named.is_empty(),
                "{file} is generic and names {named:?}; see {ARCHITECTURE_DOC}"
            );
        }
        let mut files = Vec::new();
        for directory in WALKED {
            rust_files(root, &root.join(directory), &mut files);
        }
        assert!(
            files
                .iter()
                .any(|(file, _)| file == "src/toolchain/registry.rs"),
            "the walk names files otherwise than the lists do"
        );
        for (file, text) in &files {
            let named = toolchains_named(text, list);
            assert!(
                named.len() < 2 || ALLOWED_TWO.contains(&file.as_str()),
                "{file} names {named:?} and only {ALLOWED_TWO:?} may name two toolchains; \
                 see {ARCHITECTURE_DOC}"
            );
            assert!(
                named.is_empty() || !in_a_kit_directory(file, &ids),
                "{file} is a kit file and names {named:?}; see {ARCHITECTURE_DOC}"
            );
        }
    }

    #[test]
    fn the_guard_sees_tokens_of_each_fake_toolchain() {
        assert!(toolchains_named("fn main() {}", FAKE).is_empty());
        assert_eq!(
            toolchains_named("use crate::toolchain::fake;", FAKE),
            ["fake"]
        );
        assert_eq!(
            toolchains_named(r#"env.var("KACHE_REAL_FAKE"); arg == "other-hook""#, FAKE),
            ["fake", "other"]
        );
        assert_eq!(toolchains_named(r#"arg == "fake-step""#, FAKE), ["fake"]);
        for token in [
            "toolchain::other",
            "KACHE_REAL_OTHER",
            "KACHE_OTHER_SHIM_DEPTH",
            r#""other-hook""#,
        ] {
            assert_eq!(toolchains_named(token, FAKE), ["other"], "{token}");
        }
        // A driver name, a bare id and a command outside quotes are ordinary words.
        assert!(toolchains_named(r#""fakec" other other-hook fake-step"#, FAKE).is_empty());

        for (path, kit) in [
            ("src/toolchain/driver.rs", true),
            ("src/toolchain/test_lease/usage.rs", true),
            ("crates/kache-shims/src/toolchain/step.rs", true),
            ("src/toolchain/faker.rs", true),
            ("src/toolchain/registry.rs", false),
            ("crates/kache-shims/src/toolchain/registry.rs", false),
            ("src/toolchain/fake.rs", false),
            ("src/toolchain/fake/flags.rs", false),
            ("crates/kache-shims/src/toolchain/other.rs", false),
            ("src/toolchain.rs", false),
            ("src/toolchain_dylib.rs", false),
            ("src/cargo_proxy.rs", false),
        ] {
            assert_eq!(in_a_kit_directory(path, &["fake", "other"]), kit, "{path}");
        }
    }
}
