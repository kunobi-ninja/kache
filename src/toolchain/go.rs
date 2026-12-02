//! Go's rows in the engine half of the toolchain registry.
//!
//! Go runs every toolchain step through the program its `-toolexec` flag
//! names, as `<program> <tool> <args>`. A compile, assemble, vet or link step
//! waits for a slot in the machine-wide pool and then runs the tool unchanged;
//! other tools and version queries run at once. Kache never caches Go outputs,
//! so Go's own cache keys and results stay Go's.

use super::{PacedStep, Toolchain};

pub(super) const TOOLCHAIN: Toolchain = Toolchain {
    names: &kache_shims::toolchain::go::TOOLCHAIN,
    display: "Go",
    drivers: &[],
    steps: &[PacedStep {
        hook: &kache_shims::toolchain::go::TOOLEXEC,
        help: "Run one Go toolchain step under kache's scheduler (experimental; go's -toolexec hook)",
        // cmd/go sets it to the import path of the package a step builds.
        unit: |env| env.var("TOOLEXEC_IMPORTPATH").ok(),
    }],
    commands: &[],
    probes: &[],
    harness_env: &[],
};

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::PathBuf;

    use super::super::{Entry, entry_in, toolchains};
    use super::TOOLCHAIN;
    use crate::invocation::InvocationEnv;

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
}
