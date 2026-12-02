//! The prelude every driver shim shares: the real tool behind the shim and the
//! guard against a chain of shims. Architecture: `src/toolchain/README.md`.

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context as _, bail};

use super::{DriverShim, Toolchain, driver_shim_in, toolchains};
use crate::invocation::InvocationEnv;

/// How many kache shims of one driver may run one inside the other before
/// the chain is taken to be a loop. Real nesting stays small: a task runner or
/// a build script that runs the driver adds one level.
pub(crate) const MAX_SHIMS_ABOVE: u32 = 8;

/// Exit code when the real tool cannot run.
pub(crate) const FAILED_EXIT: i32 = 1;

/// The words every driver's loop message holds. `kache doctor` finds a loop by
/// them in the output of a probe.
pub(crate) const LOOP_MARKER: &str = "shim again, and the chain is now";

/// A driver's call with the real tool resolved and the loop guard passed.
pub(crate) struct DriverCall {
    shim: &'static DriverShim,
    pub(crate) argv0: OsString,
    /// The arguments after `argv[0]`.
    pub(crate) args: Vec<OsString>,
    pub(crate) env: InvocationEnv,
    /// The program behind the shim.
    pub(crate) real: PathBuf,
    /// The value of the driver's depth variable for the program it runs.
    pub(crate) child_depth: String,
}

impl DriverCall {
    /// The real tool in the caller's environment, one shim deeper. The caller
    /// adds the arguments.
    pub(crate) fn command(&self) -> std::io::Result<Command> {
        let mut command = self.env.command(&self.real)?;
        command.env(self.shim.names.depth_env, &self.child_depth);
        #[cfg(target_os = "macos")]
        kache_client::restore_dyld_env(&mut command);
        Ok(command)
    }
}

/// Find the real tool behind `shim` and check the chain of shims above this
/// process. The tool is the one the driver's variable names, then the
/// toolchain's own pick, then the first on `PATH` that is not kache.
pub(crate) fn prepare(
    shim: &'static DriverShim,
    argv0: &OsStr,
    args: Vec<OsString>,
) -> anyhow::Result<DriverCall> {
    prepare_in(
        shim,
        argv0,
        args,
        InvocationEnv::capture(),
        crate::platform::frontend_executable().ok().as_deref(),
    )
}

/// [`prepare`] over the given environment. `executable` is the kache frontend,
/// which is never the real tool.
fn prepare_in(
    shim: &'static DriverShim,
    argv0: &OsStr,
    args: Vec<OsString>,
    env: InvocationEnv,
    executable: Option<&Path>,
) -> anyhow::Result<DriverCall> {
    let real = crate::compiler::shim::real_tool_with(
        shim.names.name,
        &env,
        executable,
        Some(shim.names.real_env),
        shim.select,
    )
    .map_err(anyhow::Error::msg)?
    .with_context(|| format!("finding {} behind the kache shim", shim.words.tool))?;
    let child_depth = child_depth(shim, &env, &real)?;
    Ok(DriverCall {
        shim,
        argv0: argv0.to_owned(),
        args,
        env,
        real,
        child_depth,
    })
}

/// The kache a driver names to its tool as the program of a step hook.
pub(crate) fn hook_program() -> Option<PathBuf> {
    let selection = crate::platform::frontend_selection().ok()?;
    Some(through_shim_link(selection.path))
}

/// The kache behind `selected`. Where the OS reports the link a process was
/// started through (macOS), the selection is the shim link itself. Running that
/// link with a hook's command would start the driver, so it is followed once, to
/// the path `kache init` wrote, which survives an upgrade.
fn through_shim_link(selected: PathBuf) -> PathBuf {
    through_shim_link_in(toolchains(), selected)
}

/// [`through_shim_link`] over the given list.
fn through_shim_link_in(list: &'static [&'static Toolchain], selected: PathBuf) -> PathBuf {
    let is_driver_name = selected
        .file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|name| driver_shim_in(list, name).is_some());
    if !is_driver_name {
        return selected;
    }
    match std::fs::read_link(&selected) {
        // Joining an absolute target yields the target.
        Ok(target) => match selected.parent() {
            Some(directory) => directory.join(target),
            None => target,
        },
        Err(_) => selected,
    }
}

/// How many kache shims of one driver sit above this process, from the value
/// of the driver's depth variable. Absent means none. A value that is not a
/// number counts as one, like [`crate::wrappers_above`].
fn shims_above(depth: Option<&OsStr>) -> u32 {
    depth.map_or(0, |depth| {
        depth.to_str().and_then(|v| v.parse().ok()).unwrap_or(1)
    })
}

/// The depth value a shim hands to the program it runs.
fn next_depth(above: u32) -> String {
    above.saturating_add(1).to_string()
}

/// The depth value for a child of this process, or the loop message once the
/// chain of shims is one that only a loop could produce.
///
/// `real` is the program found behind the shim. It is not kache, yet it started
/// the driver's kache shim again. Another tool's shim does that when it falls
/// back to the first program of that name on PATH. Nothing left on PATH is
/// known to be the real tool, so kache stops and names the cause, where the
/// loop would otherwise start processes without end. An entry that resolves
/// its tool another way calls this itself, so every child is counted.
pub(crate) fn child_depth(
    shim: &DriverShim,
    env: &InvocationEnv,
    real: &Path,
) -> anyhow::Result<String> {
    let above = shims_above(env.var_os(shim.names.depth_env).as_deref());
    if above < MAX_SHIMS_ABOVE {
        return Ok(next_depth(above));
    }
    bail!(loop_message(shim, real, above))
}

/// What a driver's shim says when it stops a chain of `above` shims.
pub(crate) fn loop_message(shim: &DriverShim, real: &Path, above: u32) -> String {
    let words = &shim.words;
    let tool = words.tool;
    let example = words
        .example
        .map(|example| format!(", for example {example}"))
        .unwrap_or_default();
    format!(
        "the {tool} program kache found, `{real}`, started kache's {tool} shim again, and the \
         chain is now {above} levels deep. That program is probably another tool's shim, \
         mise for example, that runs the first `{name}` on PATH when the tool does not \
         manage {manages}. Set {real_env} to the real {tool}{example}.",
        real = real.display(),
        name = shim.names.name,
        manages = words.manages,
        real_env = shim.names.real_env,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toolchain::fake;

    static FAKE_SHIM: DriverShim = fake::shim(&fake::FAKEC, None);
    #[cfg(unix)]
    static SELECTING_SHIM: DriverShim = fake::shim(&fake::FAKEC, Some(selected));

    /// The fake toolchain's own pick: a variable of the snapshot.
    #[cfg(unix)]
    fn selected(env: &InvocationEnv) -> Option<OsString> {
        env.var_os("FAKE_SELECTED")
    }

    fn snapshot(vars: &[(&str, &OsStr)], cwd: Option<&Path>) -> InvocationEnv {
        InvocationEnv::from_parts(
            vars.iter().map(|(name, value)| (*name, *value)),
            cwd.map(Path::to_owned),
            None,
            PathBuf::new(),
        )
    }

    fn at_depth(depth: &str) -> InvocationEnv {
        snapshot(&[("KACHE_FAKE_SHIM_DEPTH", OsStr::new(depth))], None)
    }

    #[test]
    fn a_row_without_an_example_ends_at_the_real_tool() {
        let message = loop_message(&FAKE_SHIM, Path::new("/opt/other-tool/shims/fakec"), 8);
        assert_eq!(
            message,
            "the fake program kache found, `/opt/other-tool/shims/fakec`, started kache's fake \
             shim again, and the chain is now 8 levels deep. That program is probably another \
             tool's shim, mise for example, that runs the first `fakec` on PATH when the tool \
             does not manage Fake. Set KACHE_REAL_FAKE to the real fake."
        );
        assert!(message.contains(LOOP_MARKER), "{message}");
    }

    #[test]
    fn depth_counts_shims_above() {
        assert_eq!(shims_above(None), 0);
        assert_eq!(shims_above(Some(OsStr::new("3"))), 3);
        assert_eq!(shims_above(Some(OsStr::new("x"))), 1);
    }

    #[test]
    fn the_next_depth_is_one_more_and_saturates() {
        let next = |depth: Option<&str>| next_depth(shims_above(depth.map(OsStr::new)));
        assert_eq!(next(Some("3")), "4");
        assert_eq!(next(None), "1");
        assert_eq!(next_depth(u32::MAX), "4294967295");
    }

    #[test]
    fn the_chain_stops_at_eight() {
        let real = Path::new("/opt/other-tool/shims/fakec");
        assert_eq!(child_depth(&FAKE_SHIM, &at_depth("7"), real).unwrap(), "8");
        let error = child_depth(&FAKE_SHIM, &at_depth("8"), real)
            .unwrap_err()
            .to_string();
        assert!(error.contains("8 levels deep"), "{error}");
        assert!(error.contains("`/opt/other-tool/shims/fakec`"), "{error}");
        // Another driver's counter is not this driver's chain.
        let other = snapshot(&[("KACHE_OTHER_SHIM_DEPTH", OsStr::new("8"))], None);
        assert_eq!(child_depth(&FAKE_SHIM, &other, real).unwrap(), "1");
    }

    /// An executable stub named `fakec` in a new directory below `root`.
    #[cfg(unix)]
    fn stub(root: &Path, directory: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = root.join(directory).join("fakec");
        std::fs::create_dir(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "driver fixture, never run").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    #[cfg(unix)]
    #[test]
    fn the_shim_resolves_real_env_then_select_then_path() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let named = stub(&root, "named");
        let picked = stub(&root, "picked");
        let on_path = stub(&root, "on-path");
        let real = |shim: &'static DriverShim, real_env: bool| {
            let mut vars = vec![
                ("PATH", on_path.parent().unwrap().as_os_str()),
                ("FAKE_SELECTED", picked.as_os_str()),
            ];
            if real_env {
                vars.push(("KACHE_REAL_FAKE", named.as_os_str()));
            }
            let env = snapshot(&vars, Some(&root));
            prepare_in(shim, OsStr::new("fakec"), Vec::new(), env, None)
                .map(|call| call.real)
                .map_err(|error| error.to_string())
        };
        assert_eq!(real(&SELECTING_SHIM, true), Ok(named.clone()));
        assert_eq!(real(&SELECTING_SHIM, false), Ok(picked.clone()));
        assert_eq!(real(&FAKE_SHIM, true), Ok(named.clone()));
        assert_eq!(real(&FAKE_SHIM, false), Ok(on_path.clone()));
    }

    #[cfg(unix)]
    #[test]
    fn a_prepared_call_carries_the_argv_and_the_next_depth() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let on_path = stub(&root, "on-path");
        let vars = |depth: &'static str| {
            [
                ("PATH", on_path.parent().unwrap().as_os_str().to_owned()),
                ("KACHE_FAKE_SHIM_DEPTH", OsString::from(depth)),
            ]
        };
        let prepare_at = |depth| {
            let env =
                InvocationEnv::from_parts(vars(depth), Some(root.clone()), None, root.clone());
            prepare_in(
                &FAKE_SHIM,
                OsStr::new("/x/shims/fakec"),
                vec!["build".into(), "./...".into()],
                env,
                None,
            )
        };
        let call = prepare_at("2").unwrap();
        assert_eq!(call.argv0, "/x/shims/fakec");
        assert_eq!(call.args, ["build", "./..."]);
        assert_eq!(call.real, on_path);
        assert_eq!(call.child_depth, "3");
        assert_eq!(
            call.env.var_os("KACHE_FAKE_SHIM_DEPTH"),
            Some(OsString::from("2")),
            "the snapshot is the caller's, the next depth goes to the child"
        );
        let error = prepare_at("8").err().unwrap().to_string();
        assert!(error.contains("8 levels deep"), "{error}");
        assert!(
            error.contains(&format!("`{}`", on_path.display())),
            "{error}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_command_runs_the_real_tool_one_level_deeper() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let on_path = stub(&root, "on-path");
        let env = snapshot(
            &[
                ("PATH", on_path.parent().unwrap().as_os_str()),
                ("KACHE_FAKE_SHIM_DEPTH", OsStr::new("2")),
            ],
            Some(&root),
        );
        let call = prepare_in(
            &FAKE_SHIM,
            OsStr::new("fakec"),
            vec!["build".into()],
            env,
            None,
        )
        .unwrap();
        let command = call.command().unwrap();
        assert_eq!(command.get_program(), on_path);
        assert_eq!(command.get_current_dir(), Some(root.as_path()));
        assert_eq!(command.get_args().count(), 0, "the caller adds them");
        let value = |name: &str| {
            command
                .get_envs()
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| value)
        };
        assert_eq!(value("KACHE_FAKE_SHIM_DEPTH"), Some(OsStr::new("3")));
        assert_eq!(value("PATH"), on_path.parent().map(Path::as_os_str));
    }

    #[cfg(unix)]
    #[test]
    fn a_shim_link_is_followed_once_to_the_kache_it_names() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let follow = |path: PathBuf| through_shim_link_in(fake::TOOLCHAINS, path);

        let link = root.join("fakec");
        symlink("/opt/kache/bin/kache", &link).unwrap();
        assert_eq!(follow(link), Path::new("/opt/kache/bin/kache"));

        // A relative target starts at the link's directory, and a target that
        // is a link itself stays as it is written.
        let kache = root.join("kache");
        symlink("/opt/kache/bin/kache", &kache).unwrap();
        let link = root.join("otherc");
        symlink("kache", &link).unwrap();
        assert_eq!(follow(link), kache);

        // Not a driver's name, and a driver's name that is no link.
        assert_eq!(follow(kache.clone()), kache);
        let plain = root.join("bin").join("fakec");
        assert_eq!(follow(plain.clone()), plain);

        for driver in kache_shims::toolchain::drivers() {
            let link = root.join(driver.name);
            symlink("/opt/kache/bin/kache", &link).unwrap();
            assert_eq!(through_shim_link(link), Path::new("/opt/kache/bin/kache"));
        }
    }

    #[test]
    fn a_missing_real_tool_is_named_from_the_row() {
        let env = snapshot(&[("PATH", OsStr::new(""))], None);
        let error = prepare_in(&FAKE_SHIM, OsStr::new("fakec"), Vec::new(), env, None)
            .err()
            .unwrap();
        assert_eq!(error.to_string(), "finding fake behind the kache shim");
    }

    #[test]
    fn a_selected_tool_that_cannot_be_resolved_keeps_the_resolver_text() {
        let env = snapshot(
            &[
                ("PATH", OsStr::new("")),
                ("KACHE_REAL_FAKE", OsStr::new("no-such-fakec")),
            ],
            None,
        );
        let error = prepare_in(&FAKE_SHIM, OsStr::new("fakec"), Vec::new(), env, None)
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            r#"cannot resolve the selected fakec program "no-such-fakec""#
        );
    }
}
