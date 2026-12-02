//! The lexical half of the toolchain registry: const rows and pure functions,
//! all the frontend may link. Architecture: `src/toolchain/README.md`.

pub mod go;
mod registry;
pub mod rust;

use std::ffi::{OsStr, OsString};

/// A build driver kache stands in for on `PATH`. `argv[0]` is the driver's
/// name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Driver {
    /// The link name in the shim farm.
    pub name: &'static str,
    /// The variable that names the real binary.
    pub real_env: &'static str,
    /// The variable that counts the kache shims of this driver above a process.
    pub depth_env: &'static str,
    /// Linked on request, and pruned once the real tool is gone.
    pub optional: bool,
}

/// The names one language's build tools bring. The engine pairs each row with
/// the code that runs behind those names.
#[derive(Debug, Clone, Copy)]
pub struct Toolchain {
    /// An open string, the same in both halves of the registry.
    pub id: &'static str,
    pub drivers: &'static [Driver],
    pub step_hooks: &'static [StepHook],
}

/// A hidden `kache <command>` that a build tool runs every step of a build
/// through, as `kache <command> [--root=DIR] <TOOL> [ARGS]...`.
#[derive(Debug, Clone, Copy)]
pub struct StepHook {
    pub command: &'static str,
    /// What to do with a step, from its tool and arguments alone.
    pub classify: fn(tool: &OsStr, args: &[OsString]) -> Step,
}

/// What to do with one step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Run the tool as it is.
    Direct,
    /// Wait for a slot, then run the tool. `kind` names the step in weight
    /// keys and events.
    Pace { kind: &'static str, is_link: bool },
}

/// The parts of a step hook's command line after the command.
#[derive(Debug, Clone, Copy)]
pub struct StepCall<'a> {
    pub root: Option<&'a OsStr>,
    pub tool: &'a OsStr,
    pub args: &'a [OsString],
}

impl StepHook {
    /// What to do with `call`. A step below another kache wrapper
    /// (`kache_active` set and not empty) runs as it is, because the wrapper
    /// above it already holds a slot.
    pub fn decide(&self, call: &StepCall<'_>, kache_active: Option<&OsStr>) -> Step {
        if kache_active.is_some_and(|value| !value.is_empty()) {
            return Step::Direct;
        }
        (self.classify)(call.tool, call.args)
    }
}

/// Every registered toolchain.
pub fn toolchains() -> &'static [&'static Toolchain] {
    registry::TOOLCHAINS
}

/// Every registered driver, toolchain by toolchain.
pub fn drivers() -> impl Iterator<Item = &'static Driver> {
    toolchains().iter().flat_map(|toolchain| toolchain.drivers)
}

/// The row for a driver's exact, case-sensitive name. Each caller extracts the
/// name from its own program path.
pub fn driver(name: &str) -> Option<&'static Driver> {
    driver_in(toolchains(), name)
}

/// [`driver`] over the given list.
pub fn driver_in(list: &'static [&'static Toolchain], name: &str) -> Option<&'static Driver> {
    list.iter()
        .flat_map(|toolchain| toolchain.drivers)
        .find(|driver| driver.name == name)
}

/// The step hook for a hidden command's exact, case-sensitive name.
pub fn step_hook(command: &OsStr) -> Option<&'static StepHook> {
    step_hook_in(toolchains(), command)
}

/// [`step_hook`] over the given list.
pub fn step_hook_in(
    list: &'static [&'static Toolchain],
    command: &OsStr,
) -> Option<&'static StepHook> {
    list.iter()
        .flat_map(|toolchain| toolchain.step_hooks)
        .find(|hook| command == hook.command)
}

/// Whether `arg0` is kache's own frontend or engine by name: kache run as
/// itself, never a compiler and never a renamed copy. The name is the last
/// path component, after either separator, without a `.exe` suffix in any
/// case.
pub fn names_kache(arg0: &OsStr) -> bool {
    let bytes = arg0.as_encoded_bytes();
    let name = bytes
        .rsplit(|byte| matches!(byte, b'/' | b'\\'))
        .next()
        .unwrap_or(bytes);
    let name = match name.len().checked_sub(4) {
        Some(stem) if name[stem..].eq_ignore_ascii_case(b".exe") => &name[..stem],
        _ => name,
    };
    name.eq_ignore_ascii_case(b"kache") || name.eq_ignore_ascii_case(b"kache-engine")
}

/// Whether the arguments after a step hook's command ask for its help.
pub fn wants_help(args: &[OsString]) -> bool {
    args.first()
        .is_some_and(|first| first == "--help" || first == "-h")
}

/// Split `[--root=DIR] <TOOL> [ARGS]...`. `--root` counts only as the first
/// argument; everything after the tool belongs to the tool.
pub fn parse_step(args: &[OsString]) -> Option<StepCall<'_>> {
    let (root, rest) = match args.split_first() {
        Some((first, rest)) => match first.to_str().and_then(|arg| arg.strip_prefix("--root=")) {
            Some(root) => (Some(OsStr::new(root)), rest),
            None => (None, args),
        },
        None => return None,
    };
    let (tool, args) = rest.split_first()?;
    Some(StepCall { root, tool, args })
}

/// The step in `argv` that needs no slot, so the frontend runs its tool
/// without starting the engine. Runs before `current_exe()` and reads the
/// environment only for a hook call: `kache_active` is called once `argv` is
/// kache's own name, a registered step-hook command and a tool.
pub fn direct_step<'a>(
    argv: &'a [OsString],
    kache_active: impl FnOnce() -> Option<OsString>,
) -> Option<StepCall<'a>> {
    direct_step_in(toolchains(), argv, kache_active)
}

/// [`direct_step`] over the given list.
pub fn direct_step_in<'a>(
    list: &'static [&'static Toolchain],
    argv: &'a [OsString],
    kache_active: impl FnOnce() -> Option<OsString>,
) -> Option<StepCall<'a>> {
    let [arg0, command, rest @ ..] = argv else {
        return None;
    };
    let hook = step_hook_in(list, command)?;
    if !names_kache(arg0) || wants_help(rest) {
        return None;
    }
    let call = parse_step(rest)?;
    let kache_active = kache_active();
    (hook.decide(&call, kache_active.as_deref()) == Step::Direct).then_some(call)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    const FAKEC: Driver = Driver {
        name: "fakec",
        real_env: "KACHE_REAL_FAKE",
        depth_env: "KACHE_FAKE_SHIM_DEPTH",
        optional: false,
    };
    const OTHERC: Driver = Driver {
        name: "otherc",
        real_env: "KACHE_REAL_OTHER",
        depth_env: "KACHE_OTHER_SHIM_DEPTH",
        optional: false,
    };
    /// Paces a tool whose file name is `pace`.
    fn paces_pace(tool: &OsStr, _args: &[OsString]) -> Step {
        if Path::new(tool).file_name() == Some(OsStr::new("pace")) {
            PACED
        } else {
            Step::Direct
        }
    }
    const PACED: Step = Step::Pace {
        kind: "pace",
        is_link: false,
    };
    const FAKE_STEP: StepHook = StepHook {
        command: "fake-step",
        classify: paces_pace,
    };
    const OTHER_STEP: StepHook = StepHook {
        command: "other-step",
        classify: paces_pace,
    };
    static FAKE: &[&Toolchain] = &[
        &Toolchain {
            id: "fake",
            drivers: &[FAKEC],
            step_hooks: &[FAKE_STEP],
        },
        &Toolchain {
            id: "other",
            drivers: &[OTHERC],
            step_hooks: &[OTHER_STEP],
        },
    ];

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    /// The tool of the direct step in `argv` over the fake list.
    fn direct_tool(argv: &[&str], kache_active: Option<&str>) -> Option<OsString> {
        let argv = os(argv);
        direct_step_in(FAKE, &argv, || kache_active.map(OsString::from))
            .map(|call| call.tool.to_owned())
    }

    #[test]
    fn lookups_walk_the_list_they_are_given() {
        assert_eq!(driver_in(FAKE, "fakec"), Some(&FAKEC));
        assert_eq!(driver_in(FAKE, "otherc"), Some(&OTHERC));
        for name in ["fake", "other", "Fakec", "fakec.exe", ""] {
            assert_eq!(driver_in(FAKE, name), None, "{name:?}");
        }
        assert_eq!(driver_in(toolchains(), "fakec"), None);
        assert_eq!(driver("fakec"), None);

        let command = |name: &str| step_hook_in(FAKE, OsStr::new(name)).map(|hook| hook.command);
        assert_eq!(command("fake-step"), Some("fake-step"));
        assert_eq!(command("other-step"), Some("other-step"));
        for name in ["fake", "Fake-step", "fake-step.exe", "fakec", ""] {
            assert_eq!(command(name), None, "{name:?}");
        }
        assert!(step_hook_in(toolchains(), OsStr::new("fake-step")).is_none());
        assert!(step_hook(OsStr::new("fake-step")).is_none());
    }

    #[test]
    fn help_is_asked_only_by_the_first_argument() {
        assert!(wants_help(&os(&["--help"])) && wants_help(&os(&["-h", "x"])));
        assert!(!wants_help(&[]) && !wants_help(&os(&["/t/pace", "--help"])));
    }

    #[test]
    fn parse_reads_root_only_first() {
        let args = os(&["--root=/w", "/t/pace", "--root=/x"]);
        let parsed = parse_step(&args).unwrap();
        assert_eq!(
            (parsed.root, parsed.tool),
            (Some(OsStr::new("/w")), OsStr::new("/t/pace"))
        );
        assert_eq!(parsed.args, &os(&["--root=/x"])[..]);
        assert!(parse_step(&os(&["--root=/w"])).is_none());
        assert!(parse_step(&[]).is_none());
        let args = os(&["/t/other", "-x"]);
        let parsed = parse_step(&args).unwrap();
        assert_eq!((parsed.root, parsed.tool), (None, OsStr::new("/t/other")));
        assert_eq!(parsed.args, &os(&["-x"])[..]);
    }

    #[test]
    fn a_step_below_another_wrapper_is_direct() {
        let args = os(&["/t/pace"]);
        let call = parse_step(&args).unwrap();
        assert_eq!(FAKE_STEP.decide(&call, Some(OsStr::new("1"))), Step::Direct);
        assert_eq!(FAKE_STEP.decide(&call, Some(OsStr::new(""))), PACED);
        assert_eq!(FAKE_STEP.decide(&call, None), PACED);
        let args = os(&["/t/other"]);
        let call = parse_step(&args).unwrap();
        assert_eq!(FAKE_STEP.decide(&call, None), Step::Direct);
    }

    #[test]
    fn direct_step_reads_the_environment_only_for_a_hook_call() {
        let cases: [&[&str]; 8] = [
            &["kache", "rustc", "--crate-name", "x"],
            &["cc", "fake-step", "/t/pace"],
            &["renamed-client", "fake-step", "/t/other"],
            &["kache", "fake-step", "--help"],
            &["kache", "fake-step"],
            &["kache", "fake-step", "--root=/w"],
            &["kache"],
            &[],
        ];
        for argv in cases {
            let args = os(argv);
            let step = direct_step_in(FAKE, &args, || -> Option<OsString> {
                panic!("{argv:?} read the environment")
            });
            assert!(step.is_none(), "{argv:?}");
        }
    }

    #[test]
    fn direct_step_returns_only_steps_that_need_no_slot() {
        let args = os(&["kache", "fake-step", "/t/other", "-x"]);
        let call = direct_step_in(FAKE, &args, || None).unwrap();
        assert_eq!((call.root, call.tool), (None, OsStr::new("/t/other")));
        assert_eq!(call.args, &os(&["-x"])[..]);

        let args = os(&["/opt/kache/kache", "fake-step", "--root=/w", "/t/other"]);
        let call = direct_step_in(FAKE, &args, || None).unwrap();
        assert_eq!(
            (call.root, call.tool),
            (Some(OsStr::new("/w")), OsStr::new("/t/other"))
        );

        let paced = ["kache", "fake-step", "/t/pace"];
        assert_eq!(direct_tool(&paced, None), None);
        assert_eq!(direct_tool(&paced, Some("")), None);
        assert_eq!(direct_tool(&paced, Some("1")), Some("/t/pace".into()));
        assert_eq!(
            direct_tool(&["kache", "other-step", "/t/other"], None),
            Some("/t/other".into())
        );
        // The real registry holds no fake hook.
        assert!(direct_step(&os(&["kache", "fake-step", "/t/other"]), || None).is_none());
    }

    #[test]
    fn names_kache_is_the_one_rule_for_client_and_engine() {
        for arg0 in [
            "kache",
            "/opt/kache/kache",
            "KACHE.EXE",
            "kache.exe",
            "kache-engine",
            "KACHE-ENGINE.exe",
            r"C:\tools\Kache.exe",
        ] {
            assert!(names_kache(OsStr::new(arg0)), "{arg0}");
        }
        for arg0 in [
            "kache.sh",
            "kache-cl",
            "renamed-client",
            "cc",
            "kachex",
            "/opt/kache/",
            "/opt/kache/cc",
            ".exe",
            "",
        ] {
            assert!(!names_kache(OsStr::new(arg0)), "{arg0:?}");
        }
    }

    #[test]
    fn driver_names_are_unique_across_toolchains() {
        let mut names: Vec<&str> = drivers().map(|driver| driver.name).collect();
        names.sort_unstable();
        let twice: Vec<&str> = names
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
            .collect();
        assert!(twice.is_empty(), "driver names registered twice: {twice:?}");
    }

    #[test]
    fn the_real_registry_has_rows_and_drivers_walks_them_all() {
        assert!(!toolchains().is_empty());
        let listed: usize = toolchains()
            .iter()
            .map(|toolchain| toolchain.drivers.len())
            .sum();
        assert!(drivers().count() >= 1);
        assert_eq!(drivers().count(), listed);
    }

    #[test]
    fn the_farm_links_every_registered_driver() {
        for driver in drivers().filter(|driver| !driver.optional) {
            assert!(
                crate::farm::SHIM_NAMES.contains(&driver.name),
                "{} is a registered driver and farm::SHIM_NAMES does not link it",
                driver.name
            );
        }
    }
}
