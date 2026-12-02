//! Go's rows in the engine half of the toolchain registry.
//!
//! Go runs every toolchain step through the program its `-toolexec` flag
//! names, as `<program> <tool> <args>`. A compile, assemble, vet or link step
//! waits for a slot in the machine-wide pool and then runs the tool unchanged;
//! other tools and version queries run at once. Kache never caches Go outputs,
//! so Go's own cache keys and results stay Go's.
//!
//! The optional `go` shim runs the real go with that program injected as
//! `-toolexec`, and `go test` under a test lease. Nothing installs the shim by
//! default.

mod flags;
mod test;

use std::ffi::OsString;
use std::path::Path;

use anyhow::Context as _;

use super::driver::{self, DriverCall};
use super::{DriverShim, LoopWords, MissingReal, Offer, PacedStep, Probe, Toolchain, test_lease};
use flags::{GoEnv, Skip, Subcommand, UserFlags, injected, subcommand, toolexec_value, user_flags};

/// The prefix of the shim's own messages.
const GO_LABEL: &str = "kache go: ";

/// The `go` shim.
const SHIM: DriverShim = DriverShim {
    names: &kache_shims::toolchain::go::DRIVER,
    words: LoopWords {
        tool: "go",
        manages: "Go",
        example: None,
    },
    select: None,
    run: run_driver,
    offer: Some(Offer {
        title: "go shim (EXPERIMENTAL)",
        pitch: "go build and go test wait for the slots other builds use",
        note: "Go support is scheduling only and may change.",
    }),
};

pub(super) const TOOLCHAIN: Toolchain = Toolchain {
    names: &kache_shims::toolchain::go::TOOLCHAIN,
    display: "Go",
    drivers: &[SHIM],
    steps: &[PacedStep {
        hook: &kache_shims::toolchain::go::TOOLEXEC,
        help: "Run one Go toolchain step under kache's scheduler (experimental; go's -toolexec hook)",
        // cmd/go sets it to the import path of the package a step builds.
        unit: |env| env.var("TOOLEXEC_IMPORTPATH").ok(),
    }],
    commands: &[],
    probes: &[Probe {
        tool: "go",
        label: "Go shim (experimental)",
        args: &["version"],
        // The probe runs in the user's directory. With a local toolchain,
        // `go version` answers under a go.mod that asks for a newer go, and
        // never fetches one.
        env: &[("GOTOOLCHAIN", "local")],
        fix: "Install Go or set {real_env} to the real {tool} executable. Then rerun kache doctor.",
        // The shim is linked only with a real go behind it.
        missing_real: MissingReal::Fail,
        absent_row: true,
    }],
    harness_env: &[],
};

/// The user's flags for a subcommand that compiles, scanned once for the
/// injection and the test lease. Another subcommand has none, and no file is
/// read for it.
fn compile_flags(
    sub: Subcommand,
    args: &[OsString],
    env: &GoEnv,
    read: impl Fn(&Path) -> Option<String>,
) -> Option<UserFlags> {
    (sub != Subcommand::Other).then(|| user_flags(sub, args, env, read))
}

/// The arguments to run go with: `-toolexec` injected for the subcommands that
/// compile, unless the user set one or there is no hook program to name.
/// `flags` is what [`compile_flags`] found. A `Skip` says why the arguments
/// stay as they are.
fn launch_args(
    args: &[OsString],
    flags: Option<&UserFlags>,
    hook: Option<&Path>,
    root: &Path,
) -> (Vec<OsString>, Option<Skip>) {
    let (Some(flags), Some(hook)) = (flags, hook) else {
        return (args.to_vec(), None);
    };
    if flags.toolexec {
        return (args.to_vec(), None);
    }
    match toolexec_value(hook, root) {
        Ok(value) => (injected(args, &[format!("-toolexec={value}").into()]), None),
        Err(skip) => (args.to_vec(), Some(skip)),
    }
}

fn skip_reason(skip: &Skip) -> &'static str {
    match skip {
        Skip::Quotes => "the kache path or the working directory contains both quote characters",
        Skip::NotUtf8 => "the kache path or the working directory is not UTF-8",
    }
}

/// Go reached through the `go` link in a kache shim directory.
fn run_driver(call: DriverCall) -> anyhow::Result<()> {
    let root = call
        .env
        .cwd()
        .context("resolving the go working directory")?;
    let hook = driver::hook_program();
    let env = GoEnv::from_env(&call.env);
    let read = |file: &Path| std::fs::read_to_string(file).ok();
    let sub = subcommand(&call.args);
    let flags = compile_flags(sub, &call.args, &env, read);
    let (args, skip) = launch_args(&call.args, flags.as_ref(), hook.as_deref(), root);
    if let Some(skip) = skip {
        eprintln!(
            "{GO_LABEL}{}; running go without -toolexec, so its build steps are not scheduled",
            skip_reason(&skip)
        );
    }
    if let (Subcommand::Test, Some(flags)) = (sub, &flags) {
        std::process::exit(test_lease::run_driver_test(
            &call,
            GO_LABEL,
            test::eligible(flags),
            &test::key(root, &flags.packages),
            |floor, pool| (test::want(flags.p, floor), test::spare_cap(flags.p, pool)),
            |held| test::args_with_p(args, flags.p, held),
        ));
    }
    let mut command = call.command().context("preparing the go command")?;
    command.args(args);
    std::process::exit(crate::process::exec_unchanged(
        command,
        GO_LABEL,
        driver::FAILED_EXIT,
    ))
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use super::super::driver::loop_message;
    use super::super::{Entry, MissingReal, driver_shim, entry_in, toolchains};
    use super::flags::{GoEnv, Skip, Subcommand, UserFlags, subcommand};
    use super::{GO_LABEL, SHIM, TOOLCHAIN, compile_flags, launch_args, skip_reason};
    use crate::invocation::InvocationEnv;
    use crate::shim_diagnostics::fix_text;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn the_go_row_routes_the_toolexec_hook() {
        let argv = os(&["kache", "go-toolexec", "--root=/w", "/t/compile"]);
        match entry_in(toolchains(), &argv, false, |_| false) {
            Some(Entry::Step(toolchain, step, args)) => {
                assert_eq!(toolchain.names.id, "go");
                assert_eq!(toolchain.display, "Go");
                assert_eq!(step.hook.command, "go-toolexec");
                assert_eq!(args, &argv[2..]);
            }
            _ => panic!("kache go-toolexec is a step hook"),
        }
        // A compile through a shim whose first input has the hook's name.
        let argv = os(&["/x/shims/cc", "go-toolexec", "-o", "app"]);
        assert!(entry_in(toolchains(), &argv, false, |arg0| arg0.ends_with("cc")).is_none());
    }

    #[test]
    fn the_unit_of_a_step_is_the_import_path() {
        let [step] = TOOLCHAIN.steps else {
            panic!("Go has one step hook");
        };
        assert_eq!(
            step.help,
            "Run one Go toolchain step under kache's scheduler (experimental; go's -toolexec hook)"
        );
        let env = |vars: &[(&str, &str)]| {
            InvocationEnv::from_parts(
                vars.iter().copied(),
                Some(PathBuf::from("/w")),
                None,
                PathBuf::from("/tmp"),
            )
        };
        assert_eq!(
            (step.unit)(&env(&[("TOOLEXEC_IMPORTPATH", "example.com/kacheprobe")])).as_deref(),
            Some("example.com/kacheprobe")
        );
        assert_eq!((step.unit)(&env(&[("PATH", "/bin")])), None);
    }

    #[test]
    fn the_go_row_routes_the_go_driver() {
        assert_eq!(
            driver_shim("go").map(|shim| shim.names.real_env),
            Some("KACHE_REAL_GO")
        );
        let argv = os(&["/x/shims/go", "build", "./..."]);
        assert!(matches!(
            entry_in(toolchains(), &argv, false, |_| false),
            Some(Entry::Driver(shim)) if shim.names.name == "go"
        ));
    }

    #[test]
    fn the_go_row_renders_its_loop_message() {
        assert_eq!(
            loop_message(&SHIM, Path::new("/opt/other-tool/shims/go"), 8),
            "the go program kache found, `/opt/other-tool/shims/go`, started kache's go shim \
             again, and the chain is now 8 levels deep. That program is probably another \
             tool's shim, mise for example, that runs the first `go` on PATH when the tool \
             does not manage Go. Set KACHE_REAL_GO to the real go."
        );
    }

    #[test]
    fn the_go_shim_is_offered_as_experimental() {
        let offer = SHIM.offer.as_ref().expect("the go shim is optional");
        assert_eq!(offer.title, "go shim (EXPERIMENTAL)");
        assert_eq!(
            offer.pitch,
            "go build and go test wait for the slots other builds use"
        );
        assert_eq!(offer.note, "Go support is scheduling only and may change.");
    }

    #[test]
    fn the_go_probe_runs_go_version_with_a_local_toolchain() {
        let [probe] = TOOLCHAIN.probes else {
            panic!("Go has one probe");
        };
        assert_eq!(probe.tool, "go");
        assert_eq!(probe.label, "Go shim (experimental)");
        assert_eq!(probe.args, ["version"]);
        assert_eq!(probe.env, [("GOTOOLCHAIN", "local")]);
        assert!(matches!(probe.missing_real, MissingReal::Fail));
        assert!(probe.absent_row);
        assert_eq!(
            fix_text(probe, "KACHE_REAL_GO"),
            "Install Go or set KACHE_REAL_GO to the real go executable. Then rerun kache doctor."
        );
    }

    fn env() -> GoEnv {
        GoEnv {
            goflags: None,
            goenv: Some("off".into()),
            config_dir: None,
        }
    }

    fn launch(argv: &[&str], env: &GoEnv, root: &str) -> (Vec<OsString>, Option<Skip>) {
        let args = os(argv);
        let flags = compile_flags(subcommand(&args), &args, env, |_| None);
        let hook = Some(Path::new("/k/kache"));
        launch_args(&args, flags.as_ref(), hook, Path::new(root))
    }

    #[test]
    fn flags_are_scanned_only_for_a_subcommand_that_compiles() {
        let env = GoEnv {
            goflags: None,
            goenv: Some("/x/go.env".into()),
            config_dir: None,
        };
        let flags = compile_flags(Subcommand::Test, &os(&["test", "-p=3"]), &env, |file| {
            assert_eq!(file, Path::new("/x/go.env"));
            Some("GOFLAGS=-toolexec=mine\n".into())
        });
        let flags = flags.expect("go test compiles");
        assert_eq!((flags.toolexec, flags.p), (true, Some(Some(3))));
        let other = compile_flags(Subcommand::Other, &os(&["version"]), &env, |file| {
            panic!("go version read {}", file.display())
        });
        assert_eq!(other, None);
    }

    #[test]
    fn build_gets_toolexec_unless_the_user_set_one() {
        let env = env();
        assert_eq!(
            launch(&["build", "./..."], &env, "/w"),
            (
                os(&["build", "-toolexec=/k/kache go-toolexec --root=/w", "./..."]),
                None
            )
        );
        let mine = GoEnv {
            goflags: Some("-toolexec=mine".into()),
            ..env.clone()
        };
        assert_eq!(launch(&["build"], &mine, "/w").0, os(&["build"]));
        let flags = UserFlags::default();
        let without_hook = launch_args(&os(&["build"]), Some(&flags), None, Path::new("/w"));
        assert_eq!(without_hook, (os(&["build"]), None));
    }

    #[test]
    fn list_and_other_subcommands_pass_through_untouched() {
        for argv in [
            vec!["list", "-export", "./..."],
            vec!["version"],
            vec!["env", "GOFLAGS"],
            vec![],
        ] {
            assert_eq!(launch(&argv, &env(), "/w"), (os(&argv), None), "{argv:?}");
        }
    }

    #[test]
    fn a_both_quotes_root_skips_injection_with_a_reason() {
        assert_eq!(
            launch(&["build"], &env(), "/a'b\"c"),
            (os(&["build"]), Some(Skip::Quotes))
        );
    }

    #[test]
    fn skip_reasons_are_worded_for_the_user() {
        assert_eq!(
            skip_reason(&Skip::Quotes),
            "the kache path or the working directory contains both quote characters"
        );
        assert_eq!(
            skip_reason(&Skip::NotUtf8),
            "the kache path or the working directory is not UTF-8"
        );
        assert_eq!(GO_LABEL, "kache go: ");
    }
}
