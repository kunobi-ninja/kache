//! The opt-in `go` shim: runs the real `go` with kache's `-toolexec` launcher
//! injected so Go's compile, asm, vet and link steps are paced by the
//! machine-wide pool, and runs `go test` under a test lease.
//!
//! Only the user's own `go` link reaches this code; nothing installs it by
//! default. cmd/go also reads `$GOROOT/go.env` after the user env file and
//! this reader does not, so a GOFLAGS set there is not seen.

mod flags;
mod test_lease;

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use flags::{GoEnv, Skip, Subcommand, injected, subcommand, toolexec_value, user_flags};

use crate::cargo_proxy::{MAX_CARGO_SHIMS_ABOVE, cargo_shims_above, next_cargo_shim_depth};

/// The prefix of the shim's own messages.
pub(crate) const GO_LABEL: &str = "kache go: ";

/// Stop a chain of go shims that only a loop could produce.
///
/// `go` is the program kache found. It is not kache, yet it started kache's go
/// shim again; another tool's shim does that when it falls back to the first
/// `go` on PATH.
fn check_go_shim_depth(above: u32, go: &Path) -> Result<()> {
    if above < MAX_CARGO_SHIMS_ABOVE {
        return Ok(());
    }
    bail!(
        "the go program kache found, `{}`, started kache's go shim again, and the chain \
         is now {above} levels deep. That program is probably another tool's shim, mise \
         for example, that runs the first `go` on PATH when the tool does not manage Go. \
         Set KACHE_REAL_GO to the real go.",
        go.display()
    )
}

/// The arguments to run go with: `-toolexec` injected for the subcommands that
/// compile, unless the user set one or there is no launcher to name. A
/// `Skip` says why the arguments stay as they are.
fn launch_args(
    args: &[OsString],
    env: &GoEnv,
    frontend: Option<&Path>,
    root: &Path,
    read: impl Fn(&Path) -> Option<String>,
) -> (Vec<OsString>, Option<Skip>) {
    let sub = subcommand(args);
    let Some(frontend) = frontend else {
        return (args.to_vec(), None);
    };
    if sub == Subcommand::Other || user_flags(sub, args, env, read).toolexec {
        return (args.to_vec(), None);
    }
    match toolexec_value(frontend, root) {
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

/// The path of the launcher to name in `-toolexec`. Where the OS reports the
/// link a process was started through (macOS), the selection is the shim link
/// itself, `go`; running that with `toolexec` would start go, so follow that
/// one link to the path `kache init` wrote, which survives an upgrade.
fn launcher_path(selected: PathBuf) -> PathBuf {
    let is_shim_link = selected
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| kache_shims::tool_shim(name).is_some());
    if !is_shim_link {
        return selected;
    }
    match std::fs::read_link(&selected) {
        // Joining an absolute target yields the target.
        Ok(target) => selected
            .parent()
            .map_or(target.clone(), |dir| dir.join(target)),
        Err(_) => selected,
    }
}

/// Go reached through the `go` link in a kache shim directory.
pub(crate) fn run_shim(args: Vec<OsString>) -> Result<()> {
    let env = crate::invocation::InvocationEnv::capture();
    let frontend = crate::platform::frontend_selection()
        .ok()
        .map(|selection| launcher_path(selection.path));
    let go = crate::compiler::shim::real_tool_for(
        "go",
        &env,
        crate::platform::frontend_executable().ok().as_deref(),
    )
    .map_err(anyhow::Error::msg)?
    .context("no real go found behind kache's go shim; set KACHE_REAL_GO to the real go")?;
    let above = cargo_shims_above(env.var_os(kache_shims::GO_SHIM.depth_env).as_deref());
    check_go_shim_depth(above, &go)?;
    let root = env
        .cwd()
        .context("resolving the go working directory")?
        .to_path_buf();
    let goenv = GoEnv::from_env(&env);
    let (args, skip) = launch_args(&args, &goenv, frontend.as_deref(), &root, |file| {
        std::fs::read_to_string(file).ok()
    });
    if let Some(skip) = skip {
        eprintln!(
            "{GO_LABEL}{}; running go without scheduling",
            skip_reason(&skip)
        );
    }
    let depth = next_cargo_shim_depth(above);
    if subcommand(&args) == Subcommand::Test {
        let flags = user_flags(Subcommand::Test, &args, &goenv, |file| {
            std::fs::read_to_string(file).ok()
        });
        std::process::exit(test_lease::run_go_test(
            &env, &go, args, &flags, &goenv, &depth,
        ));
    }
    let mut command = env.command(&go).context("preparing the go command")?;
    command
        .args(&args)
        .env(kache_shims::GO_SHIM.depth_env, depth);
    std::process::exit(crate::go_toolexec::exec_unchanged(
        command,
        go.as_os_str(),
        GO_LABEL,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    fn env() -> GoEnv {
        GoEnv {
            goflags: None,
            goenv: Some("off".into()),
            config_dir: None,
            lease: None,
            nextest_mode: None,
        }
    }

    const FRONTEND: &str = "/k/kache";

    fn launch(argv: &[&str], env: &GoEnv, root: &str) -> (Vec<OsString>, Option<Skip>) {
        launch_args(
            &os(argv),
            env,
            Some(Path::new(FRONTEND)),
            Path::new(root),
            |_| None,
        )
    }

    #[test]
    fn build_gets_toolexec_unless_the_user_set_one() {
        let env = env();
        assert_eq!(
            launch(&["build", "./..."], &env, "/w"),
            (
                os(&["build", "-toolexec=/k/kache toolexec --root=/w", "./..."]),
                None
            )
        );
        let mine = GoEnv {
            goflags: Some("-toolexec=mine".into()),
            ..env.clone()
        };
        assert_eq!(launch(&["build"], &mine, "/w").0, os(&["build"]));
        let without_launcher = launch_args(&os(&["build"]), &env, None, Path::new("/w"), |_| None);
        assert_eq!(without_launcher.0, os(&["build"]));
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

    #[cfg(unix)]
    #[test]
    fn a_selection_that_is_the_go_link_is_followed_to_kache() {
        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let kache = root.join("kache");
        std::fs::write(&kache, "").unwrap();
        let link = root.join("go");
        std::os::unix::fs::symlink(&kache, &link).unwrap();
        assert_eq!(launcher_path(link.clone()), kache);
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("kache", &link).unwrap();
        assert_eq!(launcher_path(link), kache);
        assert_eq!(launcher_path(kache.clone()), kache);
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

    #[test]
    fn the_go_depth_guard_stops_at_eight() {
        assert!(check_go_shim_depth(7, Path::new("/x/go")).is_ok());
        let error = check_go_shim_depth(8, Path::new("/x/go"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("KACHE_REAL_GO")
                && error.contains("8 levels")
                && error.contains("started kache's go shim again")
        );
    }
}
