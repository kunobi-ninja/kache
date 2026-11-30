use anyhow::{Context, Result};
use kache_shims::toolexec::{self, Invocation, Step};
use std::ffi::{OsStr, OsString};
use std::process::Command;

#[cfg(windows)]
#[path = "frontend_windows.rs"]
mod windows;

/// Run the thin compiler client, or replace it with the companion CLI engine.
pub fn run(version: &str) -> Result<i32> {
    run_with_binary_name(version, "")
}

/// Retain a native compiler launcher's compiled role when callers rename it.
/// Other frontend binaries continue to select their role from argv[0].
pub fn run_with_binary_name(version: &str, binary_name: &str) -> Result<i32> {
    let started_at = std::time::Instant::now();
    let mut args = std::env::args_os().collect::<Vec<_>>();
    native_launcher_role(&mut args, binary_name);
    anyhow::ensure!(
        args.get(1)
            .is_none_or(|arg| arg != crate::FORWARDED_ARGV_FLAG),
        "kache-engine points to the client; reinstall both Kache binaries together"
    );
    if let Some(step) = go_step_to_run_as_is(&args, std::env::var_os("KACHE_ACTIVE").as_deref())
        && let Some(exit) = run_as_is(&step)
    {
        return Ok(exit);
    }
    let executable = std::env::current_exe().context("locating the Kache client")?;
    let executable = if executable.is_absolute() {
        executable
    } else {
        std::env::current_dir()?.join(executable)
    };
    if engine_only(&args)
        || std::env::var_os("KACHE_FAMILY_PROBE_ACTIVE").is_some()
        || std::env::var_os("KACHE_BUILD_SCRIPT_PATH").is_some()
    {
        return forward_engine(&executable, version, &args, started_at);
    }
    #[cfg(any(unix, windows))]
    {
        let env = kache_config::InvocationEnv::capture();
        if env
            .var_os("KACHE_ACTIVE")
            .is_none_or(|value| value.is_empty())
        {
            let prepared = (|| -> Result<_> {
                let config = kache_config::Config::load_for(&env)?;
                #[cfg(unix)]
                let (files, terminal) = crate::Stdio::capture()?.into_files();
                #[cfg(windows)]
                let (files, terminal) = (Vec::new(), false);
                Ok((config, files, terminal))
            })();
            if let Ok((config, files, terminal)) = prepared {
                let execution = crate::Execution {
                    entry: kache_protocol::execution::ExecutionEntry::Original,
                    args: &args,
                    env: &env,
                    started_at,
                    executable: &executable,
                    files: &files,
                    terminal,
                    client_version: version,
                };
                let socket = config.socket_path();
                let attempt =
                    execution.try_execute_with_recovery(&socket, config.trust_daemon_execution)?;
                if let Some(exit) = attempt.exit_code() {
                    return Ok(exit);
                }
                #[cfg(windows)]
                if let Some(exit) = attempt.recover_with(|| {
                    windows::try_bootstrap(
                        &execution,
                        &socket,
                        config.disabled,
                        config.trust_daemon_execution,
                    )
                })? {
                    return Ok(exit);
                }
            }
        }
    }
    forward_engine(&executable, version, &args, started_at)
}

/// A Go `-toolexec` step kache runs as it is (a version query, a tool it does
/// not pace, a step below another kache wrapper), decided from argv the way
/// `kache toolexec` decides it in the engine. Only for kache's own name: behind
/// a compiler-name shim, `toolexec` is a compiler argument.
fn go_step_to_run_as_is<'a>(
    args: &'a [OsString],
    kache_active: Option<&OsStr>,
) -> Option<Invocation<'a>> {
    let [arg0, command, rest @ ..] = args else {
        return None;
    };
    let names_kache = std::path::Path::new(arg0)
        .file_stem()
        .is_some_and(|stem| stem.eq_ignore_ascii_case("kache"));
    if !names_kache || command != "toolexec" || toolexec::wants_help(rest) {
        return None;
    }
    let step = toolexec::parse(rest)?;
    (toolexec::classify(step.tool, step.args, kache_active) == Step::Exec).then_some(step)
}

/// Run `step` in place of this process, without starting the engine. Returns
/// `None` when the tool could not be started, so the engine reports it in
/// `kache toolexec`'s words; on Windows it waits for the tool and returns its
/// exit code.
fn run_as_is(step: &Invocation<'_>) -> Option<i32> {
    let mut command = Command::new(step.tool);
    command.args(step.args);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let _ = command.exec();
        None
    }
    #[cfg(not(unix))]
    {
        command
            .status()
            .ok()
            .map(|status| status.code().unwrap_or(1))
    }
}

fn native_launcher_role(args: &mut [OsString], binary_name: &str) {
    if let ("kache-clang-cl" | "kache-cl", Some(arg0)) = (binary_name, args.first_mut()) {
        *arg0 = binary_name.into();
    }
}

fn forward_engine(
    executable: &std::path::Path,
    version: &str,
    args: &[OsString],
    started_at: std::time::Instant,
) -> Result<i32> {
    let (mut command, _argv_file) =
        forwarded_command(executable, version, args, started_at, cfg!(windows))?;
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        Err(command.exec()).context("starting the Kache engine")
    }
    #[cfg(not(unix))]
    {
        let status = command.status().context("starting the Kache engine")?;
        Ok(status.code().unwrap_or(1))
    }
}

fn forwarded_command(
    executable: &std::path::Path,
    version: &str,
    args: &[OsString],
    started_at: std::time::Instant,
    _windows: bool,
) -> Result<(Command, Option<crate::argv_file::ArgvFile>)> {
    let mut command = engine_command(executable, version, &[], started_at)?;
    #[cfg(any(windows, test))]
    if _windows && crate::argv_file::command_too_long(&command, args) {
        let file = crate::argv_file::ArgvFile::new(args)?;
        let mut prefix: Vec<_> = command.get_args().map(OsString::from).collect();
        prefix[2] = startup_micros(started_at).into();
        let mut compact = Command::new(command.get_program());
        compact
            .args(prefix)
            .arg(crate::argv_file::FLAG)
            .arg(file.path());
        return Ok((compact, Some(file)));
    }
    command.args(args);
    Ok((command, None))
}

fn startup_micros(started_at: std::time::Instant) -> String {
    started_at
        .elapsed()
        .as_micros()
        .min(u128::from(u64::MAX))
        .to_string()
}

fn engine_command(
    executable: &std::path::Path,
    version: &str,
    args: &[OsString],
    started_at: std::time::Instant,
) -> Result<Command> {
    let engine = kache_shims::engine_for(executable)
        .context("locating kache-engine; reinstall both Kache binaries together")?;
    let mut command = Command::new(engine);
    command
        .arg(crate::FORWARDED_ARGV_FLAG)
        .arg(version)
        .arg(startup_micros(started_at))
        .arg(executable)
        .arg(
            kache_shims::running_identity()
                .map(|identity| format!("{}:{}", identity.dev, identity.ino))
                .unwrap_or_else(|| "-".to_owned()),
        )
        .args(args);
    #[cfg(target_os = "macos")]
    crate::restore_dyld_env(&mut command);
    Ok(command)
}

fn engine_only(args: &[OsString]) -> bool {
    let arg0 = args
        .first()
        .map(|arg| arg.to_string_lossy())
        .unwrap_or_default();
    if kache_shims::is_compiler_shim_name(&arg0) {
        return false;
    }
    let name = std::path::Path::new(arg0.as_ref())
        .file_stem()
        .and_then(|name| name.to_str());
    if name.is_some_and(|name| kache_shims::tool_shim(name).is_some()) {
        return true;
    }
    let Some(first) = args.get(1) else {
        return true;
    };
    let Some(first) = first.to_str() else {
        return false;
    };
    crate::engine_command_names().contains(&first)
        || (first.starts_with('-') && !(first == "-E" && args.len() >= 3))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_native_launchers_restore_their_compiled_role_before_routing() {
        for binary in ["kache-clang-cl", "kache-cl"] {
            for arg0 in [
                "renamed-client",
                r"C:\Program Files\Kache\KACHE-~1.EXE",
                "gcc",
            ] {
                let mut args = [arg0, "/nologo", "--help"].map(OsString::from);
                native_launcher_role(&mut args, binary);
                assert_eq!(args, [binary, "/nologo", "--help"].map(OsString::from));
                assert!(!engine_only(&args));
            }
            native_launcher_role(&mut [], binary);
        }
        for binary in [
            "",
            "kache",
            "kache-engine",
            "kache-cl.exe",
            "KACHE-CL",
            "kache-gcc",
        ] {
            for arg0 in ["kache", "gcc", "clang-cl", "renamed-client"] {
                let original = [arg0, "--version"].map(OsString::from);
                let mut args = original.clone();
                native_launcher_role(&mut args, binary);
                assert_eq!(args, original);
            }
        }
    }

    #[test]
    fn long_windows_handoff_uses_a_file_and_preserves_the_versioned_envelope() {
        let root = tempfile::tempdir().unwrap();
        let frontend = root
            .path()
            .join(if cfg!(windows) { "kache.exe" } else { "kache" });
        let engine = root.path().join(if cfg!(windows) {
            "kache-engine.exe"
        } else {
            "kache-engine"
        });
        for path in [&frontend, &engine] {
            std::fs::write(path, "image").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
        let frontend = frontend.canonicalize().unwrap();
        let args = vec!["kache".into(), "rustc".into(), "x".repeat(32_750).into()];
        let started = std::time::Instant::now();
        for windows in [false, true] {
            let (mut command, file) =
                forwarded_command(&frontend, "fixture", &args, started, windows).unwrap();
            let argv: Vec<_> = std::iter::once(command.get_program().to_owned())
                .chain(command.get_args().map(OsString::from))
                .collect();
            assert_eq!(argv[1], crate::FORWARDED_ARGV_FLAG);
            assert_eq!(argv[2], "fixture");
            assert_eq!(
                crate::engine_entry(argv.clone(), "fixture").unwrap().args,
                args
            );
            assert_eq!(
                crate::engine_entry(argv.clone(), "fixture").unwrap().args,
                args,
                "CLI command_args must be able to read the same envelope again"
            );
            assert!(
                crate::engine_entry(argv, "old-version")
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("releases differ")
            );
            assert_eq!(file.is_some(), windows);
            assert_eq!(crate::argv_file::command_too_long(&command, &[]), !windows);
            if let Some(file) = file {
                let path = file.path().to_owned();
                std::fs::remove_file(&engine).unwrap();
                assert!(command.status().is_err());
                drop(file);
                assert!(
                    !path.exists(),
                    "failed engine spawn must clean its argv file"
                );
            }
        }
        std::fs::write(&engine, "image").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let (_, file) = forwarded_command(
            &frontend,
            "fixture",
            &["kache".into(), "--help".into()],
            started,
            true,
        )
        .unwrap();
        assert!(file.is_none(), "short invocations stay inline");
    }

    #[test]
    fn only_go_steps_kache_runs_as_they_are_skip_the_engine() {
        let compile = "/go/pkg/tool/linux_amd64/compile";
        let run_as_is = |args: &[&str], active: Option<&str>| {
            let args: Vec<OsString> = args.iter().map(OsString::from).collect();
            go_step_to_run_as_is(&args, active.map(OsStr::new)).map(|step| step.tool.to_owned())
        };
        for args in [
            vec!["kache", "toolexec", compile, "-V=full"],
            vec![
                "/opt/kache/kache",
                "toolexec",
                "--root=/w",
                compile,
                "-V=full",
            ],
            vec![
                "KACHE.EXE",
                "toolexec",
                "/go/pkg/tool/linux_amd64/cgo",
                "-objdir",
                "x",
            ],
        ] {
            assert!(run_as_is(&args, None).is_some(), "{args:?}");
        }
        let paced = ["kache", "toolexec", compile, "-o", "x"];
        assert_eq!(run_as_is(&paced, Some("1")), Some(compile.into()));
        for args in [
            &paced[..],
            &["kache", "toolexec", "--help"],
            &["kache", "toolexec", "-h", compile],
            &["kache", "toolexec", "--root=/w"],
            &["kache", "toolexec"],
            &["cc", "toolexec", compile, "-V=full"],
            &["renamed-client", "toolexec", compile, "-V=full"],
            &["kache", "status", compile, "-V=full"],
        ] {
            assert_eq!(run_as_is(args, None), None, "{args:?}");
        }
    }

    #[test]
    fn commands_flags_and_cargo_go_to_the_engine_before_configuration() {
        for args in [
            vec!["kache", "init"],
            vec!["kache", "help"],
            vec!["kache", "-E"],
            vec!["kache", "status"],
            vec!["renamed-kache", "--help"],
            vec!["cargo", "build"],
            vec!["go", "build"],
            vec!["kache", "toolexec", "/t/compile", "-V=full"],
            vec!["kache"],
        ] {
            assert!(engine_only(
                &args.into_iter().map(OsString::from).collect::<Vec<_>>()
            ));
        }
        for args in [
            vec!["cc", "init"],
            vec!["kache-clang-cl", "--version"],
            vec![r"C:\Program Files\Kache\KACHE-CL.EXE", "/?"],
            vec!["kache-cl"],
            vec!["x86_64-linux-gnu-gcc-13", "--help"],
            vec!["kache", "-E", "probe.c"],
            vec!["kache", "rustc", "lib.rs"],
        ] {
            assert!(!engine_only(
                &args.into_iter().map(OsString::from).collect::<Vec<_>>()
            ));
        }
    }
}

#[cfg(all(test, unix))]
#[path = "frontend/tests.rs"]
mod boundary_tests;
