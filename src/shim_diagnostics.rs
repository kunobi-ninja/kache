//! Bounded checks of the tools behind installed shims, outside builds.

use crate::compiler::shim;
use crate::invocation::{InvocationEnv, process::CommandExt};
use crate::toolchain::{self, MissingReal, Probe, Toolchain, driver};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_OUTPUT: u64 = 65_536;

fn output_exceeds_limit(length: u64) -> bool {
    length > MAX_OUTPUT
}

pub(crate) struct Diagnostic {
    /// The display name of the probe's toolchain.
    #[cfg_attr(
        not(any(test, unix)),
        expect(dead_code, reason = "read by kache init's report, which is Unix-only")
    )]
    pub(crate) toolchain: &'static str,
    pub(crate) label: &'static str,
    pub(crate) pass: bool,
    pub(crate) detail: String,
    pub(crate) fix: Option<String>,
}

/// Test the PATH init will install without modifying this process's environment.
#[cfg(any(test, unix))]
pub(crate) fn projected_env(env: &InvocationEnv, shims: &Path) -> anyhow::Result<InvocationEnv> {
    let path = env.var_os("PATH").unwrap_or_default();
    let path = std::env::join_paths(
        std::iter::once(shims.to_path_buf()).chain(std::env::split_paths(&path)),
    )?;
    let mut projected = env.clone();
    projected.set("PATH", path);
    Ok(projected)
}

fn shim_on_path(name: &str, env: &InvocationEnv, executable: Option<&Path>) -> bool {
    let path = env.var_os("PATH").unwrap_or_default();
    let real = executable.and_then(|path| path.canonicalize().ok());
    std::env::split_paths(&path)
        .filter_map(|dir| env.resolve(&dir))
        .any(|dir| {
            let program = dir.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            program.is_file()
                && (kache_shims::farm::has_marker(&dir)
                    || kache_shims::farm::resolves_to_kache(&program, real.as_deref(), &|p| {
                        p.canonicalize().ok()
                    }))
        })
}

/// Probe the tools behind the shims on `PATH`, and the tools in `forced`,
/// which a setting names outside `PATH`. A row that asks for it also reports
/// a shim that is not linked, as a passing row.
pub(crate) fn inspect(env: &InvocationEnv, forced: &[&str]) -> Vec<Diagnostic> {
    let executable = crate::platform::frontend_executable().ok();
    inspect_for(env, forced, executable.as_deref(), toolchain::probes())
}

fn inspect_for(
    env: &InvocationEnv,
    forced: &[&str],
    executable: Option<&Path>,
    rows: impl Iterator<Item = (&'static Toolchain, &'static Probe)>,
) -> Vec<Diagnostic> {
    let mut diagnostics = Vec::new();
    for (toolchain, probe) in rows {
        if !forced.contains(&probe.tool) && !shim_on_path(probe.tool, env, executable) {
            if probe.absent_row {
                diagnostics.push(Diagnostic {
                    toolchain: toolchain.display,
                    label: probe.label,
                    pass: true,
                    detail: "not installed".to_owned(),
                    fix: None,
                });
            }
            continue;
        }
        let result = match shim::real_tool_for(probe.tool, env, executable) {
            Ok(None) => match probe.missing_real {
                MissingReal::Skip => continue,
                MissingReal::Fail => Err(format!("no real {} found behind the shim", probe.tool)),
            },
            Ok(Some(program)) => env
                .command(&program)
                .map_err(|error| error.to_string())
                .and_then(|mut command| {
                    command.args(probe.args).envs(probe.env.iter().copied());
                    run_probe(&mut command, probe.tool, env.temp_dir(), PROBE_TIMEOUT)
                })
                .map(|()| program.clone())
                .map_err(|reason| format!("{}: {reason}", program.display())),
            Err(error) => Err(error),
        };
        let (pass, detail) = match result {
            Ok(program) => (
                true,
                format!("{} {} succeeded", program.display(), probe.args.join(" ")),
            ),
            Err(error) => (false, error),
        };
        diagnostics.push(Diagnostic {
            toolchain: toolchain.display,
            label: probe.label,
            pass,
            detail,
            fix: (!pass).then(|| fix_text(probe, real_env_of(toolchain, probe))),
        });
    }
    diagnostics
}

/// The probe's fix with its variable and tool filled in.
pub(crate) fn fix_text(probe: &Probe, real_env: &str) -> String {
    probe
        .fix
        .replace("{real_env}", real_env)
        .replace("{tool}", probe.tool)
}

/// The variable that names the probed tool: that of the toolchain's driver of
/// the same name, else the one kache knows for the tool.
fn real_env_of(toolchain: &Toolchain, probe: &Probe) -> &'static str {
    toolchain
        .drivers
        .iter()
        .find(|shim| shim.names.name == probe.tool)
        .map(|shim| shim.names.real_env)
        .or_else(|| shim::real_tool_override(probe.tool))
        .unwrap_or("the tool path")
}

/// The error `kache init` reports: a header that names the toolchain when
/// every failure is its own, then one line per failure.
#[cfg(any(test, unix))]
fn init_failure(failed: &[Diagnostic]) -> String {
    let header = match failed.first() {
        Some(first)
            if failed
                .iter()
                .all(|check| check.toolchain == first.toolchain) =>
        {
            format!("{} shim setup", first.toolchain)
        }
        _ => "Shim setup".to_owned(),
    };
    let rows = failed
        .iter()
        .map(|check| {
            format!(
                "{}: {}. {}",
                check.label,
                check.detail,
                check.fix.as_deref().unwrap_or_default()
            )
        })
        .collect::<Vec<_>>();
    format!("{header} needs attention:\n{}", rows.join("\n"))
}

#[cfg(unix)]
pub(crate) fn validate_init(shims: &Path) -> anyhow::Result<()> {
    let env = projected_env(&InvocationEnv::capture(), shims)?;
    let failed = inspect(&env, &[])
        .into_iter()
        .filter(|check| !check.pass)
        .collect::<Vec<_>>();
    if !failed.is_empty() {
        anyhow::bail!("{}", init_failure(&failed));
    }
    Ok(())
}

fn run_probe(
    command: &mut Command,
    name: &str,
    temp: &Path,
    timeout: Duration,
) -> Result<(), String> {
    run_probe_with_deadline(command, name, temp, || Instant::now() + timeout)
}

fn run_probe_with_deadline(
    command: &mut Command,
    name: &str,
    temp: &Path,
    start_deadline: impl FnOnce() -> Instant,
) -> Result<(), String> {
    let mut output = tempfile::tempfile_in(temp).map_err(|error| error.to_string())?;
    command
        // A fallback into Kache stops at its first re-entry, before config or leases.
        .env(
            crate::KACHE_ACTIVE_ENV,
            crate::MAX_WRAPPERS_ABOVE.to_string(),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::from(
            output.try_clone().map_err(|error| error.to_string())?,
        ))
        .stderr(Stdio::from(
            output.try_clone().map_err(|error| error.to_string())?,
        ));
    // A fallback into a driver's shim stops at that shim's loop guard.
    for names in kache_shims::toolchain::drivers() {
        command.env(names.depth_env, driver::MAX_SHIMS_ABOVE.to_string());
    }
    let mut child = command
        .invocation_spawn_in_group()
        .map_err(|error| error.to_string())?;
    let deadline = start_deadline();
    let status = loop {
        if output_exceeds_limit(output.metadata().map_err(|error| error.to_string())?.len()) {
            return Err("version probe exceeded 64 KiB of output".into());
        }
        if let Some(status) = child.try_wait_probe().map_err(|error| error.to_string())? {
            break status;
        }
        if Instant::now() >= deadline {
            return Err("version probe timed out".into());
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    read_probe_output(&mut output, name, status.success())
}

fn read_probe_output(output: &mut std::fs::File, name: &str, success: bool) -> Result<(), String> {
    output
        .seek(SeekFrom::Start(0))
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::new();
    output
        .take(MAX_OUTPUT + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    classify(name, success, &bytes)
}

fn classify(name: &str, success: bool, bytes: &[u8]) -> Result<(), String> {
    if output_exceeds_limit(bytes.len() as u64) {
        return Err("version probe exceeded 64 KiB of output".into());
    }
    let text = String::from_utf8_lossy(bytes);
    if text.contains(driver::LOOP_MARKER)
        || (text.contains("kache wrappers") && text.contains("loop"))
    {
        return Err("the selected program forwards back to a Kache shim".into());
    }
    if !success {
        return Err("version probe exited unsuccessfully".into());
    }
    if !text.lines().any(|line| {
        line.strip_prefix(name)
            .is_some_and(|rest| rest.starts_with(' ') && !rest.trim().is_empty())
    }) {
        return Err(format!("version probe did not identify {name}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toolchain::{driver_shim, driver_shim_in, fake::TOOLCHAINS as FAKE};
    use std::fs::{File, OpenOptions};

    #[test]
    fn the_fix_names_the_rows_variable_and_tool() {
        let (_, probe) = toolchain::probes_in(FAKE).next().unwrap();
        assert_eq!(
            fix_text(probe, "KACHE_REAL_FAKE"),
            "set KACHE_REAL_FAKE to the real fakec."
        );
        let (_, probe) = toolchain::probes_in(FAKE).nth(1).unwrap();
        assert_eq!(
            fix_text(probe, "the tool path"),
            "set the tool path to the real fakedoc."
        );
    }

    #[test]
    fn the_variable_comes_from_the_rows_driver_or_the_override() {
        let rows: Vec<_> = toolchain::probes_in(FAKE).collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(real_env_of(rows[0].0, rows[0].1), "KACHE_REAL_FAKE");
        // The second probe's tool has no driver row and no override.
        assert_eq!(real_env_of(rows[1].0, rows[1].1), "the tool path");
        assert_eq!(real_env_of(rows[2].0, rows[2].1), "KACHE_REAL_OTHER");
        // rustdoc has no driver row; the override supplies its variable.
        for (tool, variable) in [
            ("cargo", "KACHE_REAL_CARGO"),
            ("rustdoc", "KACHE_REAL_RUSTDOC"),
        ] {
            let (toolchain, probe) = toolchain::probes()
                .find(|(_, probe)| probe.tool == tool)
                .unwrap_or_else(|| panic!("no {tool} probe"));
            assert_eq!(real_env_of(toolchain, probe), variable, "{tool}");
        }
    }

    /// The registered probes of Rust. Another toolchain's row can report a
    /// shim that is not linked.
    fn rust_probes() -> impl Iterator<Item = (&'static Toolchain, &'static Probe)> {
        toolchain::probes().filter(|(toolchain, _)| toolchain.display == "Rust")
    }

    fn failed(toolchain: &'static str, label: &'static str) -> Diagnostic {
        Diagnostic {
            toolchain,
            label,
            pass: false,
            detail: format!("{label} broke"),
            fix: Some(format!("Repair {label}.")),
        }
    }

    #[test]
    fn the_header_names_the_toolchain_when_all_failures_are_its_own() {
        assert_eq!(
            init_failure(&[failed("Rust", "one"), failed("Rust", "two")]),
            "Rust shim setup needs attention:\n\
             one: one broke. Repair one.\n\
             two: two broke. Repair two."
        );
        assert_eq!(
            init_failure(&[failed("Fake", "one")]),
            "Fake shim setup needs attention:\none: one broke. Repair one."
        );
        for mixed in [
            [failed("Rust", "one"), failed("Fake", "two")],
            [failed("Fake", "one"), failed("Rust", "two")],
        ] {
            assert_eq!(
                init_failure(&mixed),
                "Shim setup needs attention:\n\
                 one: one broke. Repair one.\n\
                 two: two broke. Repair two."
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_success_detail_repeats_the_probe_arguments() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let program = root.join("fakec");
        kache_fs::testutil::write_executable(&program, "#!/bin/sh\nprintf 'fakec 1.0\\n'\n");
        let env = InvocationEnv::from_parts(
            [("PATH", std::env::join_paths([&root]).unwrap())],
            Some(root.clone()),
            None,
            root.clone(),
        );
        // Forced, so no shim is needed; the other rows are neither forced nor linked.
        let checks = inspect_for(&env, &["fakec"], None, toolchain::probes_in(FAKE));
        assert_eq!(checks.len(), 1);
        assert!(checks[0].pass, "{}", checks[0].detail);
        assert_eq!(checks[0].toolchain, "Fake");
        assert_eq!(checks[0].label, "fakec shim chain");
        assert_eq!(
            checks[0].detail,
            format!("{} --version succeeded", program.display())
        );
        assert!(checks[0].fix.is_none());
    }

    #[cfg(unix)]
    #[test]
    fn probe_environment_reaches_the_probe() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        // The first row sets a variable for its probe. The other sets none.
        kache_fs::testutil::write_executable(
            &root.join("fakec"),
            "#!/bin/sh\n[ \"${FAKE_MODE-}\" = local ] || exit 1\nprintf 'fakec 1.0\\n'\n",
        );
        kache_fs::testutil::write_executable(
            &root.join("otherc"),
            "#!/bin/sh\n[ -z \"${FAKE_MODE-}\" ] || exit 1\nprintf 'otherc 1.0\\n'\n",
        );
        let env = InvocationEnv::from_parts(
            [("PATH", std::env::join_paths([&root]).unwrap())],
            Some(root.clone()),
            None,
            root.clone(),
        );
        let checks = inspect_for(&env, &["fakec", "otherc"], None, toolchain::probes_in(FAKE));
        let rows: Vec<_> = checks
            .iter()
            .map(|check| (check.label, check.pass, check.detail.clone()))
            .collect();
        assert_eq!(
            rows,
            [
                (
                    "fakec shim chain",
                    true,
                    format!("{} --version succeeded", root.join("fakec").display())
                ),
                (
                    "otherc shim chain",
                    true,
                    format!("{} version succeeded", root.join("otherc").display())
                ),
            ]
        );
    }

    /// A marked farm in `root` that links `names`, alone on `PATH`.
    fn farm_of(root: &Path, names: &[&str]) -> InvocationEnv {
        let shims = root.join("shims");
        std::fs::create_dir(&shims).unwrap();
        kache_shims::farm::write_marker(&shims).unwrap();
        for name in names {
            let link = shims.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            std::fs::write(link, "shim").unwrap();
        }
        InvocationEnv::from_parts(
            [("PATH", std::env::join_paths([&shims]).unwrap())],
            Some(root.to_path_buf()),
            None,
            root.to_path_buf(),
        )
    }

    #[test]
    fn a_linked_shim_without_its_tool_fails_or_skips_by_row() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        // Both shims are linked and neither has a tool behind it.
        let env = farm_of(&root, &["fakec", "otherc"]);
        let checks = inspect_for(&env, &[], None, toolchain::probes_in(FAKE));
        assert_eq!(checks.len(), 1, "the second row skips a missing tool");
        assert_eq!(checks[0].toolchain, "Fake");
        assert_eq!(checks[0].label, "fakec shim chain");
        assert!(!checks[0].pass);
        assert_eq!(checks[0].detail, "no real fakec found behind the shim");
        assert_eq!(
            checks[0].fix.as_deref(),
            Some("set KACHE_REAL_FAKE to the real fakec.")
        );
    }

    #[test]
    fn an_unlinked_optional_shim_reports_not_installed() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        // No shim is linked. Only the first row asks for a row then.
        let env = farm_of(&root, &[]);
        let checks = inspect_for(&env, &[], None, toolchain::probes_in(FAKE));
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].toolchain, "Fake");
        assert_eq!(checks[0].label, "fakec shim chain");
        assert!(checks[0].pass);
        assert_eq!(checks[0].detail, "not installed");
        assert!(checks[0].fix.is_none());
    }

    fn fixture(mode: &str) -> Command {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .args([
                "--exact",
                "shim_diagnostics::tests::tool_fixture",
                "--ignored",
                "--nocapture",
            ])
            .env("KACHE_SHIM_TEST_MODE", mode);
        command
    }

    fn wait_for_child_lock(ready: &Path, mode: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !ready.exists() {
            assert!(
                Instant::now() < deadline,
                "{mode}: descendant never acquired the lock"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // First-party subprocess fixture. It never reads or changes the parent's
    // environment; the probe supplies the counters to this child only.
    #[test]
    #[ignore = "subprocess fixture for bounded shim diagnostics"]
    fn tool_fixture() {
        assert_eq!(std::env::var("KACHE_ACTIVE").unwrap(), "8");
        assert_eq!(std::env::var("KACHE_CARGO_SHIM_DEPTH").unwrap(), "8");
        let mode = std::env::var("KACHE_SHIM_TEST_MODE").unwrap();
        match mode.as_str() {
            "ok" => println!("cargo 1.99.0\nrustdoc 1.99.0"),
            "proxy" => {
                assert!(fixture("ok").status().unwrap().success());
            }
            "loop" => {
                let error =
                    crate::check_wrapper_depth(8, Some("version-manager/rustdoc")).unwrap_err();
                eprintln!("{error}");
                std::process::exit(2);
            }
            "oversized" => {
                use std::io::Write;
                std::io::stdout().write_all(&[b'x'; 65_537]).unwrap();
                std::thread::sleep(Duration::from_secs(30));
            }
            "hang" => std::thread::sleep(Duration::from_secs(30)),
            "lock-child" => {
                let lock = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(std::env::var_os("KACHE_SHIM_TEST_LOCK").unwrap())
                    .unwrap();
                lock.lock().unwrap();
                std::fs::write(std::env::var_os("KACHE_SHIM_TEST_READY").unwrap(), "ready")
                    .unwrap();
                std::thread::sleep(Duration::from_secs(30));
            }
            "leave-child" | "hang-with-child" => {
                #[expect(
                    clippy::zombie_processes,
                    reason = "The fixture leaves its child for the probe's process-tree cleanup after the leader exits."
                )]
                let mut child = fixture("lock-child").spawn().unwrap();
                if mode == "hang-with-child" {
                    let _ = child.wait();
                } else {
                    // The probe must stop this child even after its leader exits.
                    let ready = std::env::var_os("KACHE_SHIM_TEST_READY").unwrap();
                    wait_for_child_lock(Path::new(&ready), &mode);
                    println!("cargo 1.99.0");
                    std::process::exit(0);
                }
            }
            _ => panic!("unexpected fixture mode"),
        }
    }

    #[test]
    fn classification_requires_the_requested_tool_and_success() {
        assert!(classify("cargo", true, b"cargo 1.99.0\n").is_ok());
        assert!(classify("rustdoc", true, b"proxy notice\nrustdoc 1.99.0\n").is_ok());
        for bytes in [
            b"cargo\n".as_slice(),
            b"cargo \n",
            b"cargo-wrapper 1\n",
            b"rustdoc 1\n",
            b"\xff",
        ] {
            assert_eq!(
                classify("cargo", true, bytes).unwrap_err(),
                "version probe did not identify cargo"
            );
        }
        assert_eq!(
            classify("cargo", false, b"cargo 1\n").unwrap_err(),
            "version probe exited unsuccessfully"
        );
        // Every driver's shim stops a chain with the same sentence: Cargo's, and
        // one whose row has no example path.
        let cargo_shim = driver_shim("cargo").unwrap();
        let fake_shim = driver_shim_in(FAKE, "fakec").unwrap();
        for loop_message in [
            driver::loop_message(cargo_shim, Path::new("/opt/other-tool/shims-1834/cargo"), 8),
            driver::loop_message(fake_shim, Path::new("/opt/other-tool/shims/fakec"), 8),
        ] {
            assert_eq!(
                classify("cargo", false, loop_message.as_bytes()).unwrap_err(),
                "the selected program forwards back to a Kache shim",
                "{loop_message}"
            );
        }
        assert!(
            classify("rustdoc", false, b"kache wrappers form a loop")
                .unwrap_err()
                .contains("forwards back")
        );
        assert!(
            !classify("cargo", false, b"kache wrappers")
                .unwrap_err()
                .contains("forwards back")
        );
        assert!(
            !classify("cargo", false, b"loop")
                .unwrap_err()
                .contains("forwards back")
        );
        let mut boundary = vec![b'x'; 65_536];
        boundary[..8].copy_from_slice(b"cargo 1\n");
        assert!(classify("cargo", true, &boundary).is_ok());
        boundary.push(b'x');
        assert!(
            classify("cargo", true, &boundary)
                .unwrap_err()
                .contains("64 KiB")
        );
    }

    #[test]
    fn bounded_capture_keeps_a_version_at_the_last_allowed_byte() {
        use std::io::Write;
        let mut output = tempfile::tempfile().unwrap();
        output.write_all(&[b'x'; 65_528]).unwrap();
        output.write_all(b"\ncargo 1").unwrap();
        assert!(read_probe_output(&mut output, "cargo", true).is_ok());
        output.seek(SeekFrom::End(0)).unwrap();
        output.write_all(b"x").unwrap();
        assert!(
            read_probe_output(&mut output, "cargo", true)
                .unwrap_err()
                .contains("64 KiB")
        );
    }

    #[test]
    fn probes_accept_real_or_forwarding_tools_and_stop_bad_chains() {
        let root = tempfile::tempdir().unwrap();
        for (mode, name) in [("ok", "cargo"), ("ok", "rustdoc"), ("proxy", "cargo")] {
            run_probe(
                &mut fixture(mode),
                name,
                root.path(),
                Duration::from_secs(10),
            )
            .unwrap();
        }
        assert!(
            run_probe(
                &mut fixture("loop"),
                "rustdoc",
                root.path(),
                Duration::from_secs(10)
            )
            .unwrap_err()
            .contains("forwards back")
        );
        assert!(
            run_probe(
                &mut fixture("hang"),
                "cargo",
                root.path(),
                Duration::from_millis(100)
            )
            .unwrap_err()
            .contains("timed out")
        );
        assert!(
            run_probe(
                &mut fixture("oversized"),
                "cargo",
                root.path(),
                Duration::from_secs(10)
            )
            .unwrap_err()
            .contains("64 KiB")
        );
    }

    #[test]
    fn probe_wait_requires_process_tree_ownership() {
        let mut command = fixture("ok");
        command
            .env(crate::KACHE_ACTIVE_ENV, "8")
            .env(crate::cargo_proxy::CARGO_SHIM_DEPTH_ENV, "8")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let mut child = command.invocation_spawn().unwrap();
        assert!(
            child
                .try_wait_probe()
                .unwrap_err()
                .to_string()
                .contains("owned process group or job")
        );
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn probes_release_descendants_on_success_and_timeout() {
        for mode in ["leave-child", "hang-with-child"] {
            let root = tempfile::tempdir().unwrap();
            let lock_path = root.path().join("child.lock");
            let ready = root.path().join("child.ready");
            File::create(&lock_path).unwrap();
            let mut command = fixture(mode);
            command
                .env("KACHE_SHIM_TEST_LOCK", &lock_path)
                .env("KACHE_SHIM_TEST_READY", &ready);
            let result = run_probe_with_deadline(&mut command, "cargo", root.path(), || {
                // Both fixture processes must start before this test can observe cleanup.
                wait_for_child_lock(&ready, mode);
                Instant::now() + Duration::from_secs(3)
            });
            if mode == "leave-child" {
                result.unwrap();
            } else {
                assert!(result.unwrap_err().contains("timed out"));
            }
            // An independent file description can acquire only once the child
            // has stopped. Bound scheduling slack after the kill request.
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&lock_path)
                .unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            while lock.try_lock().is_err() {
                assert!(
                    Instant::now() < deadline,
                    "{mode}: probe left its descendant alive"
                );
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    #[test]
    fn ordinary_rust_tools_only_get_checks_when_their_kache_shim_is_used() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        for name in ["cargo", "rustdoc"] {
            let program = root.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
            std::fs::write(&program, "").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(program, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
        // Ordinary tools exist on PATH, but there is no Kache Rust shim.
        // Missing explicit choices keep this metadata-only: no tool is run,
        // even while the negative control changes the discovery condition.
        let env = InvocationEnv::from_parts(
            [
                ("PATH", std::env::join_paths([&root]).unwrap()),
                (
                    "KACHE_REAL_CARGO",
                    root.join("absent-cargo").into_os_string(),
                ),
                (
                    "KACHE_REAL_RUSTDOC",
                    root.join("absent-rustdoc").into_os_string(),
                ),
            ],
            Some(root.clone()),
            None,
            root.clone(),
        );
        assert!(
            inspect_for(&env, &[], None, rust_probes()).is_empty(),
            "unmanaged tools must not produce Rust shim checks"
        );
        // An absolute build.rustdoc shim can be configured outside PATH.
        // That makes rustdoc relevant without making the ordinary Cargo relevant.
        let checks = inspect_for(&env, &["rustdoc"], None, rust_probes());
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].label, "rustdoc shim chain");
        assert!(!checks[0].pass);
        assert!(checks[0].detail.contains("absent-rustdoc"));
    }

    #[test]
    fn projected_path_preserves_snapshot_and_finds_a_farm_behind_a_manager() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path().canonicalize().unwrap();
        let shims = root.join("shims");
        std::fs::create_dir(&shims).unwrap();
        kache_shims::farm::write_marker(&shims).unwrap();
        std::fs::write(
            shims.join(format!("cargo{}", std::env::consts::EXE_SUFFIX)),
            "shim",
        )
        .unwrap();
        let manager = root.join("manager");
        let path = std::env::join_paths([manager.clone(), shims.clone()]).unwrap();
        let mut env = InvocationEnv::from_parts(
            [("PATH", path.clone()), ("KEEP", "yes".into())],
            Some(root.clone()),
            Some(root.clone()),
            root.clone(),
        );
        if cfg!(not(windows)) {
            env.set("path", "case-sensitive-value");
        }
        assert!(shim_on_path("cargo", &env, None));
        assert!(!shim_on_path("rustdoc", &env, None));
        // With no Rust tool behind the farm, C/C++ setup remains valid.
        assert!(inspect_for(&env, &[], None, rust_probes()).is_empty());
        let broken = InvocationEnv::from_parts(
            [
                ("PATH", path.clone()),
                (
                    "KACHE_REAL_CARGO",
                    root.join("absent-cargo").into_os_string(),
                ),
                (
                    "KACHE_REAL_RUSTDOC",
                    root.join("absent-rustdoc").into_os_string(),
                ),
            ],
            Some(root.clone()),
            None,
            root.clone(),
        );
        let checks = inspect_for(&broken, &["rustdoc"], None, rust_probes());
        assert_eq!(checks.len(), 2);
        assert!(
            checks
                .iter()
                .all(|check| !check.pass && check.detail.contains("cannot resolve"))
        );
        assert!(checks[0].fix.as_ref().unwrap().contains("KACHE_REAL_CARGO"));
        assert!(
            checks[1]
                .fix
                .as_ref()
                .unwrap()
                .contains("KACHE_REAL_RUSTDOC")
        );
        let projected = projected_env(&env, &root.join("custom shims")).unwrap();
        assert_eq!(env.var_os("PATH").unwrap(), path);
        assert_eq!(projected.var("KEEP").unwrap(), "yes");
        #[cfg(not(windows))]
        assert_eq!(projected.var("path").unwrap(), "case-sensitive-value");
        #[cfg(windows)]
        assert_eq!(projected.var_os("path"), projected.var_os("PATH"));
        assert_eq!(
            std::env::split_paths(&projected.var_os("PATH").unwrap()).collect::<Vec<_>>(),
            [root.join("custom shims"), manager, shims]
        );
        assert_eq!(projected.cwd(), env.cwd());
        assert_eq!(projected.home_dir(), env.home_dir());
        assert_eq!(projected.temp_dir(), env.temp_dir());
    }
}
