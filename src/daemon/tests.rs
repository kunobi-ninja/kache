mod post_upload_gc;
mod request_lifecycle;
use super::*;
use std::fs;
use std::sync::mpsc;

#[cfg(any(unix, windows))]
#[test]
fn compiler_request_capacity_handles_bursts_and_recovers_after_drop() {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config(root.path());
    config.daemon_execution_concurrency = Some(32);
    let daemon = Daemon::new(config);
    let workers = daemon.execution_workers.clone();
    let mut requests = Vec::new();

    // A cache-hit burst must fit even on a host with fewer than 32 CPUs.
    for _ in 0..32 {
        requests.push(
            workers
                .clone()
                .try_acquire_owned()
                .expect("pipeline request rejected before the burst limit"),
        );
    }
    assert!(workers.clone().try_acquire_owned().is_err());

    drop(requests.pop());
    let replacement = workers
        .clone()
        .try_acquire_owned()
        .expect("a finished request must release its slot");
    assert!(workers.clone().try_acquire_owned().is_err());

    drop(replacement);
    drop(requests);
    let next_burst = workers
        .clone()
        .try_acquire_many_owned(32)
        .expect("all slots must be reusable after the burst finishes");
    assert!(workers.try_acquire_owned().is_err());
    drop(next_burst);
}

#[test]
fn identity_publish_context_requires_both_nonempty_values() {
    assert_eq!(identity_publish_context(None, "session", true, false), None);
    assert_eq!(
        identity_publish_context(Some(""), "session", true, false),
        None
    );
    assert_eq!(
        identity_publish_context(Some("   "), "session", true, false),
        None
    );
    assert_eq!(
        identity_publish_context(Some("identity"), "", true, false),
        None
    );
    assert_eq!(
        identity_publish_context(Some("identity"), "   ", true, false),
        None
    );
    assert_eq!(
        identity_publish_context(Some("identity"), "session", false, false),
        None
    );
    assert_eq!(
        identity_publish_context(Some("identity"), "session", true, true),
        None
    );
    assert_eq!(
        identity_publish_context(Some("  identity  "), "  session  ", true, false),
        Some(("identity".to_string(), "session".to_string()))
    );
}

#[test]
fn identity_prefetch_only_short_circuits_after_queuing_work() {
    assert!(!identity_prefetch_satisfied(0));
    assert!(identity_prefetch_satisfied(1));
}

#[test]
fn automatic_identity_publish_reports_when_work_was_attempted() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let daemon = Daemon::new(config);

    assert!(!daemon.maybe_publish_identity_manifest(None, "session"));
    assert!(daemon.maybe_publish_identity_manifest(Some("id/test"), "session"));
}

/// kunobi-ninja/kache#706: an auto-spawned daemon must not inherit the
/// remote of whichever build started it, or its remote becomes a lottery
/// decided by the startup race — the reported case logged 2,330
/// `no remote configured` failures in six hours, then silently started
/// working after an unrelated restart.
#[test]
fn auto_spawned_daemon_does_not_inherit_ambient_remote_env() {
    let mut command = std::process::Command::new("kache");
    strip_ambient_remote_env(&mut command);

    let removed: Vec<&str> = command
        .get_envs()
        .filter(|(_, value)| value.is_none())
        .filter_map(|(name, _)| name.to_str())
        .collect();
    for name in AMBIENT_REMOTE_ENV_VARS {
        assert!(
            removed.contains(name),
            "{name} must be cleared from the daemon spawn"
        );
    }

    // Nothing else is touched: this fix is about the remote being ambient,
    // not about sanitising the daemon's environment in general. Stripping
    // more (PATH, RUSTUP_*, credentials providers) would change unrelated
    // behaviour and break credential discovery for a file-configured S3
    // remote, which still needs the ambient AWS_* / HOME to authenticate.
    assert_eq!(
        removed.len(),
        AMBIENT_REMOTE_ENV_VARS.len(),
        "unexpected extra removals: {removed:?}"
    );
    assert!(
        command.get_envs().all(|(_, value)| value.is_none()),
        "the spawn should only remove variables, never set them"
    );
}

/// A wrapper behind a compiler shim can start the daemon with the shim as
/// its executable. The child must still parse `daemon run` as the CLI.
#[test]
fn daemon_spawn_is_marked_as_a_self_spawn() {
    let exe = Path::new("/x/shims/cc");
    let command = daemon_run_command(exe);
    assert_eq!(command.get_program(), exe.as_os_str());
    let args: Vec<&std::ffi::OsStr> = command.get_args().collect();
    assert_eq!(args, ["daemon", "run"]);
    let argv: Vec<String> = std::iter::once("/x/shims/cc")
        .chain(args.iter().filter_map(|arg| arg.to_str()))
        .map(str::to_string)
        .collect();
    let marker = command
        .get_envs()
        .find(|(name, _)| *name == crate::platform::SELF_SPAWN_ENV)
        .and_then(|(_, value)| value);
    assert!(crate::platform::is_self_spawn(&argv, marker));
}

/// Env var naming the fixture directory for
/// `detached_daemon_caller_fixture`; unset, the fixture does nothing.
#[cfg(unix)]
const DETACH_FIXTURE_DIR: &str = "KACHE_TEST_DETACH_FIXTURE_DIR";

/// Plays the build that auto-starts the daemon: it spawns a stand-in
/// daemon through `spawn_detached_daemon`, records its PID, then waits to
/// be interrupted. Run only by
/// `detached_daemon_survives_sigint_to_the_callers_group`.
#[cfg(unix)]
#[test]
#[ignore = "fixture for detached_daemon_survives_sigint_to_the_callers_group"]
fn detached_daemon_caller_fixture() {
    let Some(dir) = std::env::var_os(DETACH_FIXTURE_DIR).map(PathBuf::from) else {
        return;
    };
    // This process runs this one test, so nothing else reads the env.
    for name in AMBIENT_REMOTE_ENV_VARS {
        unsafe { std::env::set_var(name, "ambient") };
    }
    let log = std::fs::File::create(dir.join("daemon.log")).unwrap();
    let child = spawn_detached_daemon(
        &dir.join("kache"),
        kunobi_daemon::launch::DaemonOutput::File(log),
    )
    .unwrap();
    std::fs::write(dir.join("pid.tmp"), child.id().to_string()).unwrap();
    std::fs::rename(dir.join("pid.tmp"), dir.join("pid")).unwrap();
    std::thread::sleep(Duration::from_secs(60));
}

/// kunobi-ninja/kache#1205: Ctrl-C in the terminal signals the whole
/// foreground process group, and an auto-started daemon used to be part of
/// it. A caller in its own group starts a stand-in daemon through the real
/// spawn path; interrupting that group must leave the daemon running, with
/// the arguments, environment and stderr the daemon is meant to get.
#[cfg(unix)]
#[test]
fn detached_daemon_survives_sigint_to_the_callers_group() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::CommandExt;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let script = root.join("kache");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{0}/args'\nenv > '{0}/env'\n\
                 echo daemon-stderr >&2\ntouch '{0}/ready'\nexec sleep 30\n",
            root.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut caller = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "daemon::tests::detached_daemon_caller_fixture",
            "--ignored",
            "--nocapture",
        ])
        .env(DETACH_FIXTURE_DIR, root)
        .process_group(0)
        .spawn()
        .unwrap();
    // The caller is a second copy of this debug test binary; on a loaded
    // machine its start alone can take seconds.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !(root.join("pid").exists() && root.join("ready").exists()) {
        assert!(
            caller.try_wait().unwrap().is_none(),
            "the caller exited before starting the daemon"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "the daemon never started"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let daemon: i32 = std::fs::read_to_string(root.join("pid"))
        .unwrap()
        .parse()
        .unwrap();
    let caller_group = caller.id() as i32;

    assert_eq!(unsafe { libc::kill(-caller_group, libc::SIGINT) }, 0);
    let status = caller.wait().unwrap();
    // Give a daemon that shared the group time to die, then look.
    std::thread::sleep(Duration::from_millis(300));
    let survived = unsafe { libc::kill(daemon, 0) } == 0;
    let session = unsafe { libc::getsid(daemon) };
    unsafe { libc::kill(daemon, libc::SIGKILL) };

    assert!(!status.success(), "SIGINT never reached the caller's group");
    assert!(survived, "the daemon died with its caller's process group");
    assert_eq!(session, daemon, "the daemon must lead its own session");

    let args = std::fs::read_to_string(root.join("args")).unwrap();
    assert_eq!(args, "daemon\nrun\n");
    let env = std::fs::read_to_string(root.join("env")).unwrap();
    let marker = format!("{}=", crate::platform::SELF_SPAWN_ENV);
    assert!(
        env.lines().any(|line| line.starts_with(&marker)),
        "the daemon must be marked as a self-spawn: {env}"
    );
    for name in AMBIENT_REMOTE_ENV_VARS {
        let prefix = format!("{name}=");
        assert!(
            !env.lines().any(|line| line.starts_with(&prefix)),
            "{name} leaked into the daemon's environment"
        );
    }
    let log = std::fs::read_to_string(root.join("daemon.log")).unwrap();
    assert_eq!(log, "daemon-stderr\n", "stderr must go to the daemon log");
}

/// Only an OS that proves the process gone makes it dead; PIDs that can
/// never name a daemon are dead without asking.
#[test]
fn process_liveness_maps_states_conservatively() {
    use kunobi_daemon::local::ProcessState;
    assert!(alive_from_state(2, || ProcessState::Alive));
    assert!(alive_from_state(2, || ProcessState::Unknown));
    assert!(!alive_from_state(2, || ProcessState::Exited));
    assert!(alive_from_state(i32::MAX as u32, || ProcessState::Alive));
    for pid in [0, 1, i32::MAX as u32 + 1, u32::MAX] {
        assert!(
            !alive_from_state(pid, || ProcessState::Alive),
            "PID {pid} must never read as a live daemon"
        );
    }
}

#[test]
fn current_process_is_alive() {
    assert!(process_is_alive(std::process::id()));
}

#[cfg(unix)]
#[test]
fn reaped_child_is_not_alive() {
    let mut child = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let pid = child.id();
    assert!(process_is_alive(pid));
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!process_is_alive(pid), "a reaped child must read as exited");
}

/// Set/remove an env var for one test and restore it on drop. Local to
/// these tests; the process-global env is serialized by the shared
/// `config_path_lock`.
struct EnvVarForTest {
    name: String,
    previous: Option<std::ffi::OsString>,
}

impl EnvVarForTest {
    fn set(name: &str, value: &std::ffi::OsStr) -> Self {
        let previous = std::env::var_os(name);
        unsafe { std::env::set_var(name, value) };
        Self {
            name: name.to_string(),
            previous,
        }
    }

    fn remove(name: &str) -> Self {
        let previous = std::env::var_os(name);
        unsafe { std::env::remove_var(name) };
        Self {
            name: name.to_string(),
            previous,
        }
    }
}

impl Drop for EnvVarForTest {
    fn drop(&mut self) {
        match self.previous.take() {
            Some(value) => unsafe { std::env::set_var(&self.name, value) },
            None => unsafe { std::env::remove_var(&self.name) },
        }
    }
}

/// The env-only warning says what the daemon falls back to: the host
/// config's remote only when the host file declares one.
#[test]
fn env_only_warning_names_the_host_remote_only_when_the_host_declares_one() {
    use crate::config::{HostConfigKey, HostConfigStatus, HostKeySource};
    let path = std::path::PathBuf::from("/etc/kache/config.toml");
    let key = |key: &str| HostConfigKey {
        key: key.to_string(),
        source: HostKeySource::Host,
    };

    let with_remote = HostConfigStatus::Present {
        path: path.clone(),
        keys: vec![key("cache.input_predictions"), key("cache.remote")],
    };
    assert_eq!(
        daemon_remote_after_env_strip(&with_remote),
        "the daemon will use the remote in the host config /etc/kache/config.toml instead"
    );
    let without_remote = HostConfigStatus::Present {
        path: path.clone(),
        keys: vec![key("cache.input_predictions")],
    };
    assert_eq!(
        daemon_remote_after_env_strip(&without_remote),
        "the daemon will run local-only"
    );
    assert_eq!(
        daemon_remote_after_env_strip(&HostConfigStatus::Absent { path }),
        "the daemon will run local-only"
    );
}

/// The warning is the entire discoverability half of #706: making the
/// daemon deterministic turns "sometimes works" into "never works" for an
/// env-only setup, which is only an improvement if the user is told. A
/// silently-removed warning would restore exactly the silent
/// misconfiguration the issue is about, so drive the real entry point.
#[test]
fn env_only_remote_warns_but_a_file_configured_remote_does_not() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();

    // Keep the marker out of a shared cache dir so the once-per-session
    // dedup cannot be satisfied by an unrelated run.
    let config = test_config(&dir.path().join("cache"));

    let config_path = dir.path().join("config.toml");
    let restore_config = EnvVarForTest::set("KACHE_CONFIG", config_path.as_os_str());

    // No remote anywhere: nothing to warn about.
    std::fs::write(&config_path, "[cache]\n").unwrap();
    let clear: Vec<_> = AMBIENT_REMOTE_ENV_VARS
        .iter()
        .map(|name| EnvVarForTest::remove(name))
        .collect();
    assert!(!warn_if_remote_is_env_only(&config));

    // Remote ONLY in the environment: the daemon will not use it, so say so.
    let _bucket = EnvVarForTest::set("KACHE_S3_BUCKET", std::ffi::OsStr::new("some-bucket"));
    assert!(
        warn_if_remote_is_env_only(&config),
        "an env-only remote must warn"
    );

    // Same environment, but the file declares a remote: the daemon has one,
    // so the env value is redundant or a deliberate per-build override and
    // the warning would be noise.
    std::fs::write(
        &config_path,
        "[cache.remote]\ntype = \"s3\"\nbucket = \"from-file\"\n",
    )
    .unwrap();
    assert!(
        !warn_if_remote_is_env_only(&config),
        "a file-configured remote must stay quiet"
    );

    // The chosen file has no remote, but the host config does. The build
    // uses the environment's remote over the host's, while the daemon,
    // which drops these variables, would use the host's: still env-only.
    std::fs::write(&config_path, "[cache]\n").unwrap();
    let host_path = dir.path().join("host.toml");
    std::fs::write(
        &host_path,
        "[cache.remote]\ntype = \"s3\"\nbucket = \"from-host\"\n",
    )
    .unwrap();
    let restore_host = crate::config::set_host_config_for_test(&host_path);
    assert!(
        warn_if_remote_is_env_only(&config),
        "an env remote over a host remote must warn"
    );

    drop(restore_host);
    drop(clear);
    drop(restore_config);
}

/// The stripped list covers remote selection. Write restrictions remain
/// inherited so daemon publication cannot bypass a read-only caller.
/// A new `KACHE_S3_*` selector must also be stripped.
#[test]
fn ambient_remote_env_list_covers_every_remote_deciding_var() {
    let documented = [
        "KACHE_S3_BUCKET",
        "KACHE_S3_ENDPOINT",
        "KACHE_S3_REGION",
        "KACHE_S3_PREFIX",
        "KACHE_S3_PROFILE",
        "KACHE_S3_USER_AGENT",
        "KACHE_LOCAL_ONLY",
    ];
    assert_eq!(
        AMBIENT_REMOTE_ENV_VARS, &documented,
        "remote-deciding env vars changed: update the strip list too (#706)"
    );
}

#[test]
fn remote_check_demand_budget_preserves_legacy_peers_and_honors_explicit_limits() {
    for (case, operation_secs, demand_secs, wire_ms, expected_ms) in [
        ("legacy client / default daemon", 300, 3, None, 3_000),
        (
            "legacy client / disabled operation limit",
            0,
            3,
            None,
            3_000,
        ),
        ("overflowing operation config", u64::MAX, 3, None, 3_000),
        ("operation tightens", 2, 3, None, 2_000),
        ("operation tighter than client", 1, 3, Some(3_000), 1_000),
        ("client tightens", 300, 3, Some(1_500), 1_500),
        ("zero legacy wire value", 300, 3, Some(0), 3_000),
        ("oversized wire value", 300, 3, Some(u64::MAX), 3_000),
        ("explicit longer demand", 300, 60, Some(60_000), 60_000),
        ("legacy peer still waits 3s", 300, 60, None, 3_000),
        ("zero wire stays legacy", 300, 60, Some(0), 3_000),
        ("local demand is stricter", 300, 60, Some(120_000), 60_000),
        ("client demand is stricter", 300, 60, Some(10_000), 10_000),
        (
            "operation limits raised demand",
            30,
            60,
            Some(60_000),
            30_000,
        ),
        ("operation limit disabled", 0, 60, Some(60_000), 60_000),
        ("zero direct demand config", 300, 0, Some(60_000), 3_000),
        (
            "overflowing direct demand config",
            300,
            u64::MAX,
            Some(60_000),
            3_000,
        ),
        (
            "largest valid demand",
            0,
            4_294_967_295,
            Some(u64::MAX),
            4_294_967_295_000,
        ),
    ] {
        let budget = remote_check_budget_ms(operation_secs, demand_secs, wire_ms);
        assert_eq!(budget.get(), expected_ms, "{case}");
        let started_at = Instant::now();
        let at = RemoteDeadline::from_millis_at(started_at, budget.get())
            .at()
            .expect("a finite demand budget must produce a deadline");
        assert_eq!(
            at.duration_since(started_at),
            Duration::from_millis(expected_ms),
            "{case}"
        );
    }

    let legacy_json = format!(
        r#"{{"remote_check":{{"key":"{}","entry_dir":"/tmp/entry","crate_name":"serde"}}}}"#,
        "a".repeat(64)
    );
    let Request::RemoteCheck(legacy_request) =
        serde_json::from_str::<Request>(&legacy_json).unwrap()
    else {
        panic!("expected remote-check request");
    };
    assert_eq!(legacy_request.deadline_ms, None);
    assert_eq!(
        remote_check_budget_ms(300, 60, legacy_request.deadline_ms).get(),
        3_000
    );

    let accepted_at = Instant::now();
    let deadline =
        RemoteDeadline::from_millis_at(accepted_at, remote_check_budget_ms(300, 60, None).get());
    assert_eq!(deadline.at(), Some(accepted_at + Duration::from_secs(3)));
}

/// #581: the old counters incremented checks and hits in the same branch,
/// so the ratio was 100% by construction and cancellation never fired.
/// The rework counts EVERY distinct demanded key; these pin the decision
/// function's semantics.
#[test]
fn should_cancel_prefetch_fires_on_low_candidate_share() {
    // 12 distinct demands, only 1 was a plan candidate, nothing else
    // downloaded — a plainly bad plan.
    assert!(should_cancel_prefetch(12, 1, 0));
}

#[test]
fn should_cancel_prefetch_holds_below_min_demands() {
    // Never cancel on thin evidence, however bad the ratio looks.
    assert!(!should_cancel_prefetch(9, 0, 0));
}

#[test]
fn should_cancel_prefetch_holds_when_plan_is_good() {
    assert!(!should_cancel_prefetch(20, 15, 0));
}

#[test]
fn should_cancel_prefetch_counts_undmanded_downloads_as_potential_hits() {
    // The local-consumption blind spot: completed prefetches consumed via
    // the wrapper's local store never reach the daemon as demands. They
    // count toward the upper bound, so a plan whose downloads are being
    // silently consumed is NOT cancelled.
    assert!(should_cancel_prefetch(20, 2, 0));
    assert!(!should_cancel_prefetch(20, 2, 8));
}

/// Per-plan lifecycle: demand/download bookkeeping and the single-fire
/// cancel latch.
#[test]
fn active_plan_tracks_demand_download_and_use() {
    let mut plan = ActivePlan::new(
        "sess-1".into(),
        "plan-1".into(),
        "fallback",
        ["a", "b"].into_iter().map(String::from).collect(),
        0,
        0,
    );
    // Candidate demanded before download: counted, not yet used.
    assert!(!plan.record_demand("a"));
    assert_eq!(plan.demanded.len(), 1);
    assert_eq!(plan.demanded_candidates.len(), 1);
    assert!(plan.used.is_empty());
    // Download lands after demand → used.
    plan.record_download("a", 100);
    assert!(plan.used.contains("a"));
    // Download-then-demand also counts as used.
    plan.record_download("b", 50);
    assert!(!plan.record_demand("b"));
    assert!(plan.used.contains("b"));
    assert_eq!(plan.used_bytes(), 150);
    // Duplicate demand of the same key doesn't inflate the sets.
    assert!(!plan.record_demand("a"));
    assert_eq!(plan.demanded.len(), 2);
}

#[test]
fn active_plan_cancel_latch_fires_once() {
    let mut plan = ActivePlan::new(
        "sess-2".into(),
        String::new(),
        "advisory",
        ["only-candidate".to_string()].into_iter().collect(),
        0,
        0,
    );
    // Demand 9 non-candidate keys: below the floor, no fire.
    for i in 0..9 {
        assert!(!plan.record_demand(&format!("k{i}")));
    }
    // The 10th distinct non-candidate demand crosses the floor with a
    // 0/10 candidate share → fires exactly once...
    assert!(plan.record_demand("k9"));
    assert!(plan.cancelled);
    // ...and never again for the same plan.
    assert!(!plan.record_demand("k10"));
}

#[test]
fn prefetch_waits_for_candidates_before_judging_pending_demands() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    daemon.ensure_active_session(&BuildStartedRequest {
        intent: Default::default(),
        client_epoch: 0,
        client_version: None,
        session_id: "session".into(),
    });

    let mut plan = daemon.active_plan.lock().unwrap();
    let plan = plan.as_mut().unwrap();
    for i in 0..12 {
        assert!(!plan.record_demand(&format!("key-{i}")));
    }
    assert!(!plan.cancelled);
    assert_eq!(plan.demanded.len(), 12);
    assert!(plan.demanded_candidates.is_empty());
}

#[test]
fn prefetch_reclassifies_earlier_demands_when_candidates_change() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    daemon.ensure_active_session(&BuildStartedRequest {
        intent: Default::default(),
        client_epoch: 0,
        client_version: None,
        session_id: "session".into(),
    });
    {
        let mut plan = daemon.active_plan.lock().unwrap();
        let plan = plan.as_mut().unwrap();
        for i in 0..9 {
            assert!(!plan.record_demand(&format!("key-{i}")));
        }
    }

    daemon.install_plan(
        "session",
        "matching",
        "fallback",
        (0..10).map(|i| format!("key-{i}")),
        None,
    );
    {
        let mut plan = daemon.active_plan.lock().unwrap();
        let plan = plan.as_mut().unwrap();
        assert_eq!(plan.demanded_candidates.len(), 9);
        assert!(!plan.record_demand("key-9"));
        assert!(!plan.cancelled);
    }

    // Replacing a matching plan must also discard its candidate-hit credit.
    daemon.install_plan(
        "session",
        "unrelated",
        "advisory",
        ["unrelated-key".to_string()].into_iter(),
        None,
    );
    let mut plan = daemon.active_plan.lock().unwrap();
    let plan = plan.as_mut().unwrap();
    assert!(plan.demanded_candidates.is_empty());
    assert!(plan.record_demand("key-10"));
}

#[test]
fn planned_candidates_upgrade_the_tracked_session_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let summary_path = config.summary_log_path();
    let daemon = Daemon::new(config);
    let req = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/session".into()),
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "session".into(),
    };
    daemon.ensure_active_session(&req);
    daemon.install_plan(
        "session",
        "plan",
        "fallback",
        ["key".to_string()].into_iter(),
        req.intent.identity_key.clone(),
    );

    let plan = daemon.active_plan.lock().unwrap();
    let plan = plan.as_ref().unwrap();
    assert_eq!(plan.plan_id, "plan");
    assert_eq!(plan.plan_source, "fallback");
    assert_eq!(plan.identity_key.as_deref(), Some("id/session"));
    assert_eq!(plan.candidates, HashSet::from(["key".to_string()]));
    assert!(!summary_path.exists());
}

#[test]
fn active_session_updates_in_place_and_summarizes_on_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let summary_path = config.summary_log_path();
    let daemon = Daemon::new(config);
    let request = |session: &str, identity: &str| BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some(identity.to_string()),
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: session.to_string(),
    };

    daemon.ensure_active_session(&request("session-a", "id/a"));
    daemon.ensure_active_session(&request("session-a", "id/a-updated"));
    {
        let plan = daemon.active_plan.lock().unwrap();
        let plan = plan.as_ref().unwrap();
        assert_eq!(plan.session_id, "session-a");
        assert_eq!(plan.identity_key.as_deref(), Some("id/a-updated"));
    }
    assert!(!summary_path.exists());

    daemon.ensure_active_session(&request("session-b", "id/b"));
    {
        let plan = daemon.active_plan.lock().unwrap();
        let plan = plan.as_ref().unwrap();
        assert_eq!(plan.session_id, "session-b");
        assert_eq!(plan.identity_key.as_deref(), Some("id/b"));
    }
    let summaries = crate::events::read_summaries(&summary_path).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].session_id, "session-a");
    assert_eq!(summaries[0].closure_reason, "superseded");
    assert_eq!(summaries[0].plan_source, "none");
}

// Tests use the same cross-platform transport as production. On Unix
// this resolves to UDS; on Windows (when tests are eventually enabled
// there) it resolves to named pipes.
#[cfg(test)]
use crate::transport::ListenerOptions;
use crate::transport::{TokioListener, TokioStream, socket_name};

/// A sibling of `socket_path` that no earlier bind in this process has
/// used.
///
/// On Unix the endpoint is a filesystem path and rebinding the same name
/// after the listener is gone is harmless. On Windows `socket_name` hashes
/// the path into the machine-wide `\\.\pipe\` namespace, and
/// `CreateNamedPipe` refuses a name any instance of the previous listener
/// still holds — with `ERROR_ACCESS_DENIED`, not `ERROR_ALREADY_EXISTS`.
/// Those instances go away when the OS closes the old handles, which is
/// not ordered against the next bind, so two binds on one name race
/// (kunobi-ninja/kache#1107). The process-wide counter keeps every bind on
/// its own name; the caller's temp dir keeps it off the names concurrent
/// nextest processes use.
fn fresh_endpoint(socket_path: &Path) -> std::path::PathBuf {
    static BINDS: AtomicU64 = AtomicU64::new(0);
    let n = BINDS.fetch_add(1, Ordering::Relaxed);
    socket_path.with_file_name(format!("daemon-{n}.sock"))
}

/// #1107: two binds derived from one socket path must be live at the same
/// time. Binding both proves it on every platform — a repeated name is
/// `EADDRINUSE` on Unix and `ERROR_ACCESS_DENIED` on Windows, and either
/// way `bind_listener` panics here instead of intermittently in whichever
/// test happened to ask for a second roundtrip.
#[tokio::test]
async fn each_bind_gets_an_endpoint_name_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("daemon.sock");
    let first = fresh_endpoint(&socket_path);
    let second = fresh_endpoint(&socket_path);
    assert_ne!(first, second, "a reused name is the collision itself");
    assert_eq!(
        (first.parent(), second.parent()),
        (socket_path.parent(), socket_path.parent()),
        "endpoints stay beside the socket path the caller gave"
    );
    let _first = bind_listener(&first);
    let _second = bind_listener(&second);
}

/// Bind a daemon-style listener at `path`, taking the cross-platform
/// transport. Used by every roundtrip test to remove boilerplate.
fn bind_listener(path: &Path) -> TokioListener {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let name = socket_name(path).expect("socket name");
    ListenerOptions::new()
        .name(name)
        .create_tokio()
        .expect("create_tokio listener")
}

/// Client-side connect mirror of bind_listener.
async fn connect_stream(path: &Path) -> TokioStream {
    let name = socket_name(path).expect("socket name");
    TokioStream::connect(name).await.expect("connect")
}

/// Bind a *synchronous* listener at `path` so `transport::is_reachable`
/// reports the endpoint as live. Cross-platform (UDS file on Unix, named
/// pipe on Windows) and, unlike the tokio listener, needs no async runtime
/// — so it can be created inside a plain `std::thread`.
fn bind_sync_listener(path: &Path) -> interprocess::local_socket::Listener {
    let name = socket_name(path).expect("socket name");
    ListenerOptions::new()
        .name(name)
        .create_sync()
        .expect("create_sync listener")
}

/// Send one request, read one response, and deliberately keep the socket
/// open so shutdown tests can prove the server does not require client EOF.
async fn client_request_keep_open(socket_path: &Path, req: &Request) -> (Response, TokioStream) {
    let mut stream = connect_stream(socket_path).await;

    let mut line = serde_json::to_string(req).expect("serialize request");
    line.push('\n');
    stream
        .write_all(line.as_bytes())
        .await
        .expect("write request");

    let mut resp_line = String::new();
    {
        let mut reader = BufReader::new(&stream);
        reader
            .read_line(&mut resp_line)
            .await
            .expect("read response");
    }

    (
        serde_json::from_str(&resp_line).expect("parse response"),
        stream,
    )
}

/// Run one client request→response roundtrip against a daemon socket and
/// return the parsed response.
///
/// This mirrors the production client (`send_request_with_timeout`):
/// connect, write the request line, read exactly one response line, then
/// **drop the stream** so the server's read loop sees EOF and
/// `handle_connection` returns.
///
/// Tests must NOT instead half-close with `AsyncWriteExt::shutdown`: the
/// `interprocess` tokio stream's `poll_shutdown` does not perform a
/// `shutdown(SHUT_WR)` on macOS, so the server never sees EOF on its read
/// half and the test hangs forever waiting on `server.await`. Dropping the
/// whole stream closes both halves and behaves identically on every
/// platform — which is also exactly what the real client does.
async fn client_roundtrip(socket_path: &Path, req: &Request) -> Response {
    let (response, stream) = client_request_keep_open(socket_path, req).await;
    drop(stream);
    response
}

/// Bind a fresh daemon socket, serve exactly one connection with
/// `handle_connection`, run a single client roundtrip against it, and
/// join the server task. Returns the parsed response.
///
/// Every socket integration test funnels through this so the
/// connect/serve/teardown ordering lives in one place and the macOS EOF
/// hang (see `client_roundtrip`) cannot be reintroduced piecemeal.
async fn one_shot_request(daemon: &Arc<Daemon>, socket_path: &Path, req: &Request) -> Response {
    // One endpoint per call: a test that asks for two roundtrips would
    // otherwise bind the same name twice (#1107). Both the listener and
    // the client below use the derived path, so callers keep passing the
    // socket path their config reports.
    let socket_path = &fresh_endpoint(socket_path);
    let listener = bind_listener(socket_path);

    let server_daemon = daemon.clone();
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        handle_connection(stream, &server_daemon, &Arc::new(Lifecycle::default()))
            .await
            .expect("handle_connection");
    });

    let resp = client_roundtrip(socket_path, req).await;
    server.await.expect("join server task");
    resp
}

/// #131: the in-flight registry upserts by pid, deregisters on finish,
/// prunes dead/ancient entries, and snapshots with derived elapsed/ETA.
#[test]
fn in_flight_registry_upserts_prunes_and_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let now = unix_time_ms();
    // Use our own (certainly alive) pid so liveness pruning keeps it.
    let pid = std::process::id();

    daemon.handle_compile_started(CompileStartedRequest {
        crate_name: "gkrust".into(),
        root: "/w".into(),
        pid,
        started_at_ms: now.saturating_sub(10_000),
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    });
    // Upsert: the first-tick refresh with typical_ms replaces, not duplicates.
    daemon.handle_compile_started(CompileStartedRequest {
        crate_name: "gkrust".into(),
        root: "/w".into(),
        pid,
        started_at_ms: now.saturating_sub(10_000),
        typical_ms: Some(471_000),
        client_epoch: 0,
        client_version: None,
    });
    // An entry older than the max age is pruned even with a live pid
    // (PID reuse must not resurrect ghosts).
    daemon.handle_compile_started(CompileStartedRequest {
        crate_name: "ghost".into(),
        root: "/w".into(),
        pid: pid.wrapping_add(1),
        started_at_ms: now.saturating_sub(IN_FLIGHT_MAX_AGE_MS + 60_000),
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    });

    let snapshot = daemon.in_flight_snapshot();
    assert_eq!(
        snapshot.len(),
        1,
        "ghost pruned, upsert deduped: {snapshot:?}"
    );
    let entry = &snapshot[0];
    assert_eq!(entry.crate_name, "gkrust");
    assert_eq!(entry.pid, pid);
    assert!(entry.elapsed_s >= 10);
    assert_eq!(entry.typical_s, Some(471));
    assert_eq!(entry.eta_s, Some(471u64.saturating_sub(entry.elapsed_s)));

    // A stale Finished with a mismatched start token must NOT remove it.
    daemon.handle_compile_finished(&CompileFinishedRequest {
        pid,
        started_at_ms: 12345,
    });
    assert_eq!(daemon.in_flight_snapshot().len(), 1);
    daemon.handle_compile_finished(&CompileFinishedRequest {
        pid,
        started_at_ms: now.saturating_sub(10_000),
    });
    assert!(daemon.in_flight_snapshot().is_empty());
}

/// A compile whose number now names a thread or a later process is gone:
/// Linux answers `kill(id, 0)` for a thread's ID as for a process.
#[cfg(target_os = "linux")]
#[test]
fn in_flight_compile_under_a_reused_number_is_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let (sent, received) = std::sync::mpsc::channel();
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        // SAFETY: gettid has no arguments and returns this thread's ID.
        sent.send(unsafe { libc::gettid() } as u32).unwrap();
        let _ = stopped.recv();
    });
    let tid = received.recv().unwrap();
    daemon.handle_compile_started(CompileStartedRequest {
        crate_name: "ghost".into(),
        root: "/w".into(),
        pid: tid,
        started_at_ms: unix_time_ms(),
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    });
    assert!(daemon.in_flight_snapshot().is_empty());
    drop(stop);
    thread.join().unwrap();
}

#[test]
fn in_flight_age_limit_includes_its_boundary_and_legacy_finish_still_removes() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let pid = std::process::id();
    let started_at = 100_000_000;
    daemon.handle_compile_started(CompileStartedRequest {
        crate_name: "age-boundary".into(),
        root: "/w".into(),
        pid,
        started_at_ms: started_at,
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    });
    {
        let mut map = daemon.in_flight_compiles.lock().unwrap();
        prune_in_flight_at(&mut map, started_at + 21_600_000);
        assert_eq!(map.len(), 1, "the inclusive six-hour boundary was pruned");
        prune_in_flight_at(&mut map, started_at + 21_600_001);
        assert!(map.is_empty(), "an entry beyond six hours was retained");
    }
    daemon.handle_compile_started(CompileStartedRequest {
        crate_name: "legacy-finish".into(),
        root: "/w".into(),
        pid,
        started_at_ms: unix_time_ms(),
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    });
    assert_eq!(daemon.in_flight_snapshot().len(), 1);
    daemon.handle_compile_finished(&CompileFinishedRequest {
        pid,
        started_at_ms: 0,
    });
    assert!(daemon.in_flight_snapshot().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn in_flight_refresh_preserves_identity_and_new_compiles_capture_their_own() {
    use crate::process_identity::ProcessIdentity;
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let pid = std::process::id();
    let now = unix_time_ms();
    let request = |started_at_ms| CompileStartedRequest {
        crate_name: "refresh".into(),
        root: "/w".into(),
        pid,
        started_at_ms,
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    };
    daemon.handle_compile_started(request(now));
    // An inconclusive initial probe must not be replaced on the same
    // compile's heartbeat. A fresh compile gets a fresh identity.
    daemon
        .in_flight_compiles
        .lock()
        .unwrap()
        .get_mut(&pid)
        .unwrap()
        .process = ProcessIdentity::unrecorded(pid);
    daemon.handle_compile_started(request(now));
    assert_eq!(
        daemon.in_flight_compiles.lock().unwrap()[&pid].process,
        ProcessIdentity::unrecorded(pid)
    );
    daemon.handle_compile_started(request(now + 1));
    let current = ProcessIdentity::current();
    assert!(current.start().is_some());
    assert_eq!(
        daemon.in_flight_compiles.lock().unwrap()[&pid].process,
        current
    );

    daemon
        .in_flight_compiles
        .lock()
        .unwrap()
        .get_mut(&pid)
        .unwrap()
        .process = ProcessIdentity::started_at(pid, current.start().unwrap() ^ 1);
    assert!(
        daemon.in_flight_snapshot().is_empty(),
        "a reused PID kept the old compile"
    );
}

/// #131 wire shape: the new variants serialize under snake_case tags an
/// old daemon will reject as a parse error (fire-and-forget client
/// ignores), and StatsResponse's `in_flight` defaults for old daemons.
#[test]
fn compile_started_wire_tags_and_stats_default() {
    let req = Request::CompileStarted(CompileStartedRequest {
        crate_name: "c".into(),
        root: String::new(),
        pid: 1,
        started_at_ms: 2,
        typical_ms: None,
        client_epoch: 0,
        client_version: None,
    });
    let wire = serde_json::to_string(&req).unwrap();
    assert!(wire.contains("\"compile_started\""), "{wire}");
    let round: Request = serde_json::from_str(&wire).unwrap();
    assert_eq!(round, req);

    // A StatsResponse serialized by an OLD daemon (no in_flight field)
    // must deserialize with an empty registry view.
    let mut old = serde_json::to_value(StatsResponse {
        stores: Vec::new(),
        total_size: 0,
        max_size: 0,
        entry_count: 0,
        entries: None,
        events: EventStatsResponse {
            local_hits: 0,
            readonly_hits: 0,
            prefetch_hits: 0,
            remote_hits: 0,
            dups: 0,
            misses: 0,
            errors: 0,
            total_elapsed_ms: 0,
            total_flight_wait_ms: 0,
            total_permit_wait_ms: 0,
            longest_scheduler_wait: None,
            hit_elapsed_ms: 0,
            miss_elapsed_ms: 0,
            hit_compile_time_ms: 0,
            miss_compile_time_ms: 0,
            store_output_blobs: 0,
            store_duplicate_blobs: 0,
            store_new_blobs: 0,
        },
        blob_stats: None,
        recent_summaries: Vec::new(),
        version: String::new(),
        build_epoch: 0,
        gc_policy_version: GC_POLICY_PROTOCOL_VERSION,
        pending_uploads: 0,
        active_downloads: 0,
        s3_concurrency_total: 0,
        s3_concurrency_used: 0,
        upload_queue_capacity: 0,
        uploads_completed: 0,
        uploads_failed: 0,
        uploads_skipped: 0,
        uploads_suppressed: 0,
        downloads_completed: 0,
        downloads_failed: 0,
        downloads_suppressed: 0,
        remote_check_roundtrips: 0,
        negative_hits: 0,
        negative_entries: 0,
        remote_degraded: false,
        bytes_uploaded: 0,
        bytes_downloaded: 0,
        recent_transfers: Vec::new(),
        prefetch: PrefetchStatsSnapshot::default(),
        in_flight: vec![InFlightEntry {
            crate_name: "x".into(),
            root: String::new(),
            pid: 1,
            elapsed_s: 1,
            typical_s: None,
            eta_s: None,
        }],
        effective_config: Some(EffectiveConfig {
            process: None,
            max_size: 1,
            cache_dir: "/c".into(),
            runtime_dir: "/c".into(),
            config_path: "/c/config.toml".into(),
            config_fingerprint: Some("fingerprint".into()),
            prefetch_enabled: true,
            remote_key_listing: false,
            remote_description: None,
            local_only: false,
            remote_readonly: Some(true),
            remote_error: None,
            remote_key_cache_refresh_secs: 60,
            socket_path: "/c/daemon.sock".into(),
            started_at_ms: 1,
            auto_recover_min_free_bytes: None,
            restore_max_size: None,
            auto_recover_targets: None,
        }),
    })
    .unwrap();
    {
        let old_obj = old.as_object_mut().unwrap();
        old_obj.remove("in_flight");
        old_obj.remove("blob_stats");
        old_obj.remove("recent_summaries");
        old_obj.remove("gc_policy_version");
    }
    let mut old_effective = old.get("effective_config").unwrap().clone();
    let old_effective_obj = old_effective.as_object_mut().unwrap();
    old_effective_obj.remove("remote_key_cache_refresh_secs");
    old_effective_obj.remove("remote_key_listing");
    old_effective_obj.remove("runtime_dir");
    old_effective_obj.remove("remote_readonly");
    let parsed_effective: EffectiveConfig = serde_json::from_value(old_effective).unwrap();
    assert_eq!(
        parsed_effective.remote_readonly, None,
        "an older daemon's write mode is unknown, not writable"
    );
    assert!(
        parsed_effective.remote_key_listing,
        "an older daemon listed whenever prefetch was on"
    );
    assert_eq!(
        parsed_effective.remote_key_cache_refresh_secs,
        crate::config::DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
        "an older daemon report must deserialize with the historical cadence"
    );
    assert!(parsed_effective.runtime_dir.is_empty());
    // A pre-#689 daemon reports no effective config either; the CLI must
    // see `None` (and fall back to labeled client-config values), not a
    // parse error or a zeroed report.
    old.as_object_mut().unwrap().remove("effective_config");
    let parsed: StatsResponse = serde_json::from_value(old).unwrap();
    assert!(parsed.in_flight.is_empty());
    assert!(parsed.blob_stats.is_none());
    assert!(parsed.recent_summaries.is_empty());
    assert!(parsed.effective_config.is_none());
    assert_eq!(parsed.gc_policy_version, 0);
}

#[tokio::test]
async fn test_shutdown_request_sets_flag_and_stores_notify_permit() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config));
    let lifecycle = Arc::new(Lifecycle::default());

    let server_daemon = daemon.clone();
    let server_flag = lifecycle.clone();

    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        handle_connection(stream, &server_daemon, &server_flag)
            .await
            .expect("handle_connection");
    });

    let resp = client_roundtrip(&socket_path, &Request::Shutdown).await;
    server.await.expect("join server task");

    assert!(resp.ok, "stop request should return ok");
    assert!(
        !lifecycle.accepting_calls(),
        "stop request must close admission"
    );
    // A later observer must also see the shared drain transition.
    tokio::time::timeout(Duration::from_secs(1), lifecycle.draining())
        .await
        .expect("stop request must wake a later drain observer");
}

const CONFIG_WATCH_TICK: Duration = Duration::from_millis(10);
const CONFIG_WATCH_BOUND: Duration = Duration::from_secs(5);

/// A config check that counts its calls and always answers `changed`.
fn counted_config_check(calls: &Arc<AtomicUsize>, changed: bool) -> impl FnMut() -> bool + use<> {
    let calls = Arc::clone(calls);
    move || {
        calls.fetch_add(1, Ordering::SeqCst);
        changed
    }
}

async fn wait_for_config_checks(calls: &AtomicUsize, at_least: usize) {
    tokio::time::timeout(CONFIG_WATCH_BOUND, async {
        while calls.load(Ordering::SeqCst) < at_least {
            tokio::time::sleep(CONFIG_WATCH_TICK).await;
        }
    })
    .await
    .expect("the config watcher must keep checking the config file");
}

#[tokio::test]
async fn config_change_restarts_only_after_running_requests_finish() {
    let lifecycle = Arc::new(Lifecycle::default());
    let compile = lifecycle.begin().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let watcher = tokio::spawn(reload_when_config_changes(
        Arc::clone(&lifecycle),
        CONFIG_WATCH_TICK,
        counted_config_check(&calls, true),
    ));

    wait_for_config_checks(&calls, 1).await;
    tokio::time::sleep(CONFIG_WATCH_TICK * 20).await;
    assert!(
        lifecycle.accepting_calls(),
        "a config change must not drain the daemon while a request is running"
    );
    assert!(!watcher.is_finished());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a change already seen must not be checked again"
    );

    drop(compile);
    tokio::time::timeout(CONFIG_WATCH_BOUND, watcher)
        .await
        .expect("the daemon must restart once no request is running")
        .unwrap();
    assert!(!lifecycle.accepting_calls());
}

#[tokio::test]
async fn config_change_restarts_an_idle_daemon() {
    let lifecycle = Arc::new(Lifecycle::default());
    let watcher = tokio::spawn(reload_when_config_changes(
        Arc::clone(&lifecycle),
        CONFIG_WATCH_TICK,
        || true,
    ));
    tokio::time::timeout(CONFIG_WATCH_BOUND, watcher)
        .await
        .expect("an idle daemon must restart on a config change")
        .unwrap();
    assert!(!lifecycle.accepting_calls());
}

#[tokio::test]
async fn unchanged_config_keeps_the_daemon_running() {
    let lifecycle = Arc::new(Lifecycle::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let watcher = tokio::spawn(reload_when_config_changes(
        Arc::clone(&lifecycle),
        CONFIG_WATCH_TICK,
        counted_config_check(&calls, false),
    ));

    wait_for_config_checks(&calls, 20).await;
    assert!(
        lifecycle.accepting_calls(),
        "an unchanged config must not drain the daemon"
    );
    assert!(!watcher.is_finished());
    watcher.abort();
}

#[tokio::test]
async fn config_watcher_stops_when_the_daemon_drains_for_another_reason() {
    for change in [false, true] {
        let lifecycle = Arc::new(Lifecycle::default());
        let _compile = lifecycle.begin().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let watcher = tokio::spawn(reload_when_config_changes(
            Arc::clone(&lifecycle),
            CONFIG_WATCH_TICK,
            counted_config_check(&calls, change),
        ));

        wait_for_config_checks(&calls, 1).await;
        assert!(
            lifecycle.start_drain(),
            "the watcher must not drain while a request is running (change: {change})"
        );
        tokio::time::timeout(CONFIG_WATCH_BOUND, watcher)
            .await
            .unwrap_or_else(|_| panic!("another drain must stop the watcher (change: {change})"))
            .unwrap();
    }
}

#[tokio::test]
async fn config_watcher_skips_its_first_tick() {
    let lifecycle = Arc::new(Lifecycle::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let watcher = tokio::spawn(reload_when_config_changes(
        Arc::clone(&lifecycle),
        Duration::from_secs(3600),
        counted_config_check(&calls, true),
    ));

    // Lets the watcher run until it waits for its next tick, an hour away.
    tokio::time::sleep(CONFIG_WATCH_TICK * 5).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the config is first checked one interval after the daemon starts"
    );
    assert!(lifecycle.accepting_calls());
    watcher.abort();
}

#[cfg(unix)]
#[test]
fn endpoint_files_report_a_deleted_or_replaced_file() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("d.sock");
    let lock = dir.path().join("d.run.lock");
    fs::write(&socket, b"").unwrap();
    fs::write(&lock, b"").unwrap();
    let files = EndpointFiles::capture([socket.clone(), dir.path().join("d.ctl"), lock.clone()]);
    assert_eq!(files.0.len(), 2, "a path missing at startup is not watched");
    assert_eq!(files.lost(), None);

    // Keep the old file so the new one cannot reuse its inode.
    fs::rename(&lock, dir.path().join("old.lock")).unwrap();
    fs::write(&lock, b"").unwrap();
    assert_eq!(files.lost(), Some(lock.as_path()));

    let files = EndpointFiles::capture([socket.clone(), lock.clone()]);
    assert_eq!(files.lost(), None);
    fs::remove_file(&socket).unwrap();
    assert_eq!(files.lost(), Some(socket.as_path()));

    let parent = dir.path().join("runtime");
    fs::create_dir(&parent).unwrap();
    let endpoint = parent.join("daemon.sock");
    fs::write(&endpoint, b"").unwrap();
    let files = EndpointFiles::capture([endpoint.clone()]);
    fs::rename(&parent, dir.path().join("removed")).unwrap();
    fs::write(&parent, b"").unwrap();
    assert_eq!(files.lost(), Some(endpoint.as_path()));
}

#[tokio::test]
async fn endpoint_loss_restarts_only_after_running_requests_finish() {
    let lifecycle = Arc::new(Lifecycle::default());
    let compile = lifecycle.begin().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let watcher = tokio::spawn(drain_when_endpoint_lost(
        Arc::clone(&lifecycle),
        CONFIG_WATCH_TICK,
        counted_config_check(&calls, true),
    ));

    wait_for_config_checks(&calls, 1).await;
    tokio::time::sleep(CONFIG_WATCH_TICK * 20).await;
    assert!(
        lifecycle.accepting_calls(),
        "a lost endpoint must not drain the daemon while a request is running"
    );
    assert!(!watcher.is_finished());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a loss already seen must not be checked again"
    );

    drop(compile);
    let drained = tokio::time::timeout(CONFIG_WATCH_BOUND, watcher)
        .await
        .expect("the daemon must restart once no request is running")
        .unwrap();
    assert!(drained, "the watcher must report that it closed admission");
    assert!(!lifecycle.accepting_calls());
}

#[tokio::test]
async fn present_endpoint_keeps_the_daemon_running() {
    let lifecycle = Arc::new(Lifecycle::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let watcher = tokio::spawn(drain_when_endpoint_lost(
        Arc::clone(&lifecycle),
        CONFIG_WATCH_TICK,
        counted_config_check(&calls, false),
    ));

    wait_for_config_checks(&calls, 20).await;
    assert!(lifecycle.accepting_calls());
    assert!(!watcher.is_finished());
    watcher.abort();
}

#[tokio::test]
async fn endpoint_watcher_reports_no_loss_when_the_daemon_drains_for_another_reason() {
    for lost in [false, true] {
        let lifecycle = Arc::new(Lifecycle::default());
        let _compile = lifecycle.begin().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let watcher = tokio::spawn(drain_when_endpoint_lost(
            Arc::clone(&lifecycle),
            CONFIG_WATCH_TICK,
            counted_config_check(&calls, lost),
        ));

        wait_for_config_checks(&calls, 1).await;
        assert!(lifecycle.start_drain(), "lost: {lost}");
        let drained = tokio::time::timeout(CONFIG_WATCH_BOUND, watcher)
            .await
            .unwrap_or_else(|_| panic!("another drain must stop the watcher (lost: {lost})"))
            .unwrap();
        assert!(!drained, "lost: {lost}");
    }
}

struct GatedMissBackend {
    get_started: Arc<Notify>,
    release_get: Arc<tokio::sync::Semaphore>,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for GatedMissBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        panic!("exact-key restore must not issue HEAD");
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        self.get_started.notify_one();
        let _release = self
            .release_get
            .acquire()
            .await
            .expect("test gate stays open");
        Ok(None)
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        panic!("remote check must not issue PUT");
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("gated-miss://test/{key}")
    }
}

/// Once shutdown starts, the accept loop must keep ownership of accepted
/// requests until their current responses are written. Before the handler
/// JoinSet, the loop returned as soon as the stop handler notified it,
/// leaving both responses detached and vulnerable to runtime teardown.
#[tokio::test]
async fn accept_loop_drains_in_flight_response_and_shutdown_ack() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let get_started = Arc::new(Notify::new());
    let release_get = Arc::new(tokio::sync::Semaphore::new(0));
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(GatedMissBackend {
        get_started: get_started.clone(),
        release_get: release_get.clone(),
    });
    let daemon = Arc::new(Daemon::new(config.clone()));
    daemon.signal_warming_complete();
    assert!(
        daemon.remote_backend.set(backend).is_ok(),
        "inject gated backend"
    );

    let listener = bind_listener(&socket_path);
    let lifecycle = Arc::new(Lifecycle::default());

    let loop_daemon = daemon.clone();
    let loop_flag = lifecycle.clone();

    let mut accept_task = tokio::spawn(async move {
        accept_loop(
            &listener,
            &loop_daemon,
            &loop_flag,
            None,
            Duration::from_secs(2),
            std::future::pending::<()>(),
        )
        .await;
    });

    let key = test_cache_key("shutdown-drain-gated-request");
    let remote_socket = socket_path.clone();
    let remote_client = tokio::spawn(async move {
        client_roundtrip(
            &remote_socket,
            &Request::RemoteCheck(RemoteCheckRequest {
                entry_dir: config.store_dir().join(&key).to_string_lossy().into_owned(),
                key,
                crate_name: "serde".into(),
                deadline_ms: Some(2_000),
                shard_dir: None,
            }),
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(1), get_started.notified())
        .await
        .expect("remote request reached gated GET");

    let shutdown_socket = socket_path.clone();
    let shutdown_client = tokio::spawn(async move {
        client_request_keep_open(&shutdown_socket, &Request::Shutdown).await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while lifecycle.accepting_calls() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown handler set flag");

    let (shutdown_response, shutdown_stream) =
        tokio::time::timeout(Duration::from_secs(1), shutdown_client)
            .await
            .expect("shutdown acknowledgement was written")
            .expect("join shutdown client");
    assert!(shutdown_response.ok, "shutdown request should return ok");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut accept_task)
            .await
            .is_err(),
        "accept loop returned while an accepted response was still blocked"
    );

    assert!(
        daemon.prefetch_stopping.load(Ordering::Acquire),
        "prefetch admission must close before waiting for an accepted response"
    );
    assert!(
        daemon
            .spawn_prefetch_task(PrefetchOrigin::default(), async {
                panic!("draining daemon admitted speculative work");
            })
            .is_none(),
        "draining daemon must reject new speculative tasks"
    );

    release_get.add_permits(1);
    let remote_response = tokio::time::timeout(Duration::from_secs(1), remote_client)
        .await
        .expect("in-flight response was written after gate release")
        .expect("join remote client");
    assert!(remote_response.ok, "remote request should complete");
    assert_eq!(remote_response.found, Some(false));
    tokio::time::timeout(Duration::from_secs(1), &mut accept_task)
        .await
        .expect("accept loop completed after draining handlers")
        .expect("join accept loop");
    drop(shutdown_stream);
}

#[tokio::test]
async fn connection_handler_drain_aborts_silent_handler_at_deadline() {
    let mut handlers = tokio::task::JoinSet::new();
    handlers.spawn(std::future::pending::<()>());

    assert!(
        drain_connection_handlers(&mut handlers, Duration::from_millis(20)).await,
        "a silent handler must be aborted at the drain deadline"
    );
    assert!(handlers.is_empty(), "aborted handlers must still be joined");
}

#[tokio::test]
async fn connection_handler_observation_distinguishes_panics_from_cancellation() {
    assert!(
        !observe_connection_handler(tokio::spawn(async {}).await),
        "a successful handler is not anomalous"
    );

    let panicked = tokio::spawn(async { panic!("expected handler panic") }).await;
    assert!(
        observe_connection_handler(panicked),
        "a handler panic must remain operationally visible"
    );

    let cancelled = tokio::spawn(std::future::pending::<()>());
    cancelled.abort();
    assert!(
        !observe_connection_handler(cancelled.await),
        "deadline cancellation is expected and must stay quiet"
    );
}

/// Regression for #288 (loop side): a quiet `stop` must wake the accept loop
/// immediately rather than leaving it parked until the periodic idle tick.
/// We drive the real `accept_loop` with the idle timeout disabled and an
/// OS shutdown signal that never fires, so the *only* thing that can break
/// the loop within the assertion window is the stop-request wakeup. Before
/// the fix the loop would stay parked for `ACCEPT_LOOP_IDLE_TICK` (~60s) and
/// this 5s timeout would elapse.
#[tokio::test]
async fn test_accept_loop_breaks_promptly_on_stop_request() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config));
    let lifecycle = Arc::new(Lifecycle::default());

    // Client sends a one-shot `stop` once the loop is up.
    let client_socket = socket_path.clone();
    let client =
        tokio::spawn(async move { client_roundtrip(&client_socket, &Request::Shutdown).await });

    // `accept_loop` borrows the listener, so run it in this task (not a
    // spawned 'static one) under a timeout. `future::pending` stands in for
    // an OS shutdown signal that never arrives.
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        accept_loop(
            &listener,
            &daemon,
            &lifecycle,
            None,
            Duration::from_secs(1),
            std::future::pending::<()>(),
        ),
    )
    .await;

    assert!(
        outcome.is_ok(),
        "accept_loop did not break within 5s of a stop request (issue #288 regression)"
    );
    assert!(
        !lifecycle.accepting_calls(),
        "shutdown flag should be set after the stop request"
    );
    let resp = tokio::time::timeout(Duration::from_secs(5), client)
        .await
        .expect("accept loop never acknowledged shutdown")
        .expect("join client task");
    assert!(resp.ok, "stop request should return ok");
}

#[tokio::test]
async fn test_send_request_with_timeout_bounds_unresponsive_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("daemon.sock");
    let listener = bind_listener(&socket_path);

    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        let mut request_line = String::new();
        {
            let mut reader = BufReader::new(&stream);
            reader
                .read_line(&mut request_line)
                .await
                .expect("read request");
        }
        assert!(request_line.contains("\"stats\""));
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(stream);
    });

    let req = Request::Stats(StatsRequest {
        include_entries: false,
        include_summaries: false,
        sort_by: None,
        event_hours: None,
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    });
    let client_socket_path = socket_path.clone();
    let started = Instant::now();
    let result = tokio::task::spawn_blocking(move || {
        send_request_with_timeout(&client_socket_path, &req, Duration::from_millis(75))
    })
    .await
    .expect("join client task");

    assert!(result.is_err());
    assert!(started.elapsed() < Duration::from_millis(750));
    server.abort();
}

#[cfg(unix)]
#[test]
fn prepare_socket_dir_preserves_the_store_and_secures_dedicated_runtimes() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = tempfile::tempdir().unwrap();
    let store = temp.path().join("store");
    std::fs::create_dir(&store).unwrap();
    let chmod = |p: &Path, mode| {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o7777;
    let mut config = test_config(&store);
    // Linux Nix seccomp denies chmod(S_ISGID). Both kinds of shared store
    // must retain every permission bit that the filesystem actually granted.
    if let Err(err) = std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o2750)) {
        assert_eq!(err.raw_os_error(), Some(libc::EPERM));
        chmod(&store, 0o750);
    }
    let shared_mode = mode(&store);
    assert!(matches!(shared_mode, 0o750 | 0o2750));
    let socket = config.socket_path();
    prepare_daemon_socket_dir(&config, &socket).unwrap();
    assert_eq!(mode(&store), shared_mode);
    assert_eq!(mode(socket.parent().unwrap()) & 0o777, 0o700);
    config.socket_path_override = Some(store.join("custom.sock"));
    assert!(prepare_daemon_socket_dir(&config, &config.socket_path()).is_err());
    assert_eq!(mode(&store), shared_mode);

    let dedicated = temp.path().join("runtime");
    std::fs::create_dir(&dedicated).unwrap();
    chmod(&dedicated, 0o755);
    config.runtime_dir = dedicated.clone();
    config.socket_path_override = None;
    prepare_daemon_socket_dir(&config, &config.socket_path()).unwrap();
    assert_eq!(mode(&dedicated), 0o700);
    assert_eq!(mode(&store), shared_mode);

    chmod(&dedicated, 0o770);
    assert!(prepare_daemon_socket_dir(&config, &config.socket_path()).is_err());
    assert_eq!(mode(&dedicated), 0o770);
    let custom = temp.path().join("custom");
    std::fs::create_dir(&custom).unwrap();
    config.socket_path_override = Some(custom.join("kache.sock"));
    chmod(&custom, 0o755);
    prepare_daemon_socket_dir(&config, &config.socket_path()).unwrap();
    assert_eq!(mode(&custom), 0o700);
    chmod(&custom, 0o707);
    assert!(prepare_daemon_socket_dir(&config, &config.socket_path()).is_err());
    assert_eq!(mode(&custom), 0o707);
    config.socket_path_override = None;

    let alias = temp.path().join("alias");
    symlink(&store, &alias).unwrap();
    config.runtime_dir = alias;
    assert!(prepare_daemon_socket_dir(&config, &config.socket_path()).is_err());
    assert_eq!(mode(&store), shared_mode);
}

#[cfg(unix)]
#[test]
fn unavailable_automatic_endpoint_explains_how_to_start_the_daemon() {
    let fixture = tempfile::tempdir().unwrap();
    let mut config = test_config(fixture.path());
    config.shared_store_socket = Err("no usable account runtime".into());
    let error = super::lifecycle_client::ensure_outcome(&config, false).unwrap_err();
    assert!(error.to_string().contains("set KACHE_RUNTIME_DIR"));
    assert!(!config.cache_dir.join("ipc").exists());
}

#[cfg(unix)]
#[test]
fn shared_writers_cannot_replace_the_ipc_directory() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = tempfile::tempdir().unwrap();
    let container = temp.path().join("container");
    let root = container.join("store");
    std::fs::create_dir_all(&root).unwrap();
    let config = test_config(&root);
    for writable in [&root, &container] {
        std::fs::set_permissions(writable, std::fs::Permissions::from_mode(0o770)).unwrap();
        let error = prepare_daemon_socket_dir(&config, &config.socket_path()).unwrap_err();
        assert!(error.to_string().contains("KACHE_RUNTIME_DIR"));
        std::fs::set_permissions(writable, std::fs::Permissions::from_mode(0o750)).unwrap();
    }
    let bridge = temp.path().join("bridge");
    let hidden = container.join("nested");
    std::fs::create_dir_all(hidden.join("another")).unwrap();
    symlink(&hidden, &bridge).unwrap();
    std::fs::set_permissions(&container, std::fs::Permissions::from_mode(0o770)).unwrap();
    let bridged = test_config(&bridge.join("another"));
    assert!(prepare_daemon_socket_dir(&bridged, &bridged.socket_path()).is_err());
    std::fs::set_permissions(&container, std::fs::Permissions::from_mode(0o750)).unwrap();
    let alias = temp.path().join("aliased-store");
    symlink(&root, &alias).unwrap();
    let config = test_config(&alias);
    assert!(prepare_daemon_socket_dir(&config, &config.socket_path()).is_err());
    assert!(!root.join("ipc").exists());
}

pub(super) fn test_config(dir: &Path) -> Config {
    Config {
        blaze: false,
        separate_check_targets: true,
        readonly_store: None,
        fallback: None,
        key_salt: None,
        cc_extra_allowlist_flags: Vec::new(),
        local_only: false,
        remote_readonly: false,
        pull_request_prefix: None,
        modified_input_guard: false,
        input_predictions: false,
        record_sessions: false,
        volume_stores: Vec::new(),
        windows_hardlink: false,
        shared_hardlink_restores: false,
        deferred_discovery: true,
        out_dir_alias: true,
        out_dir_alias_root: None,
        deferred_durability: false,
        daemon_publish: false,
        trust_daemon_execution: false,
        daemon_execution_concurrency: None,
        project_rules: crate::config::ProjectRules::default(),
        auto_gc: true,
        index_auto_compact: true,
        index_mode: Default::default(),
        auto_clean_orphaned_targets: false,
        auto_share_target_files: false,
        auto_clean_idle_targets_days: 0,
        auto_recover_min_free_bytes: 0,
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        auto_recover_targets: false,
        scheduler_memory_pressure: true,
        scheduler_test_memory_pressure: false,
        auto_clean_unused_units_days: 0,
        auto_clean_superseded_executables: 0,
        auto_clean_outdated_units: false,
        max_share: None,
        seed_new_targets: false,
        build_script_hermetic: false,
        build_script_image: None,
        build_script_omit_cargo_source_dir_mtime: false,
        build_script_omit_checkout_mtime: false,
        build_script_out_dir_max_size: kache_config::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
        gc_evict_shared: false,
        held_bytes_budget: Default::default(),
        storage_layout_advice: true,
        heartbeat_secs: 30,
        explain_miss: false,
        scheduler: true,
        scheduler_wait_timeout_secs: 1800,
        scheduler_recovery: true,
        test_lease: None,
        path_only_env_vars: Vec::new(),
        incremental_crates: Vec::new(),
        key_env_vars: Vec::new(),
        base_dirs: Vec::new(),
        cache_dir: dir.to_path_buf(),
        runtime_dir: dir.to_path_buf(),
        socket_path_override: None,
        shared_store_socket: Ok(None),
        max_size: 50 * 1024 * 1024, // 50 MiB
        remote: None,
        remote_error: None,
        disabled: false,
        cache_executables: false,
        native_runtime_warmup: true,
        cache_cc_links: false,
        trust_codegen_backends: false,
        target_liveness: false,
        clean_incremental: false,
        preserve_incremental: false,
        adaptive_incremental: true,
        seed_incremental: true,
        incremental_seed_from: None,
        incremental_seed_max_size: kache_config::config::DEFAULT_INCREMENTAL_SEED_MAX_SIZE,
        unstable: Default::default(),
        event_log_max_size: 10 * 1024 * 1024,
        event_log_keep_lines: 1000,
        event_archive_days: 8,
        event_archive_max_size: 512 << 20,
        compression_level: 3,
        s3_concurrency: 16,
        prefetch_enabled: crate::config::DEFAULT_PREFETCH_ENABLED,
        remote_key_listing: false,
        prefetch_catalog_head: false,
        remote_key_cache_refresh_secs: crate::config::DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
        prefetch_max_keys: crate::config::DEFAULT_PREFETCH_MAX_KEYS,
        prefetch_max_bytes: crate::config::DEFAULT_PREFETCH_MAX_BYTES,
        prefetch_deadline_secs: crate::config::DEFAULT_PREFETCH_DEADLINE_SECS,
        min_store_compile_ms: crate::config::DEFAULT_MIN_STORE_COMPILE_MS,
        gc_max_age_hours: crate::config::DEFAULT_GC_MAX_AGE_HOURS,
        daemon_idle_timeout_secs: crate::config::DEFAULT_DAEMON_IDLE_TIMEOUT_SECS,
        s3_pool_idle_secs: crate::config::DEFAULT_S3_POOL_IDLE_SECS,
        remote_restore_timeout_secs: crate::config::DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS,
        remote_upload_max_attempts: 5,
        remote_upload_memory_bytes: 536_870_912,
        remote_upload_timeout_secs: 300,
        demand_timeout_secs: crate::config::DEFAULT_DEMAND_TIMEOUT_SECS,
        remote_negative_ttl_secs: crate::config::DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
    }
}

fn test_cache_key(label: &str) -> String {
    blake3::hash(label.as_bytes()).to_hex().to_string()
}

fn latest_transfer(daemon: &Daemon) -> TransferEvent {
    daemon
        .recent_transfers
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .back()
        .cloned()
        .expect("transfer event")
}

fn assert_v3_transfer_timestamps(transfer: &TransferEvent) {
    assert_eq!(transfer.schema, 5);
    assert!(
        transfer.started_at_unix_ms > 1_000_000_000_000,
        "transfer start must be Unix epoch milliseconds: {transfer:?}"
    );
    assert!(
        transfer.finished_at_unix_ms >= transfer.started_at_unix_ms,
        "transfer finish must not precede its start: {transfer:?}"
    );
    assert_eq!(
        transfer.timestamp,
        transfer.finished_at_unix_ms / 1_000,
        "legacy seconds timestamp must match the exact millisecond finish"
    );
}

#[test]
fn key_cache_authoritative_truth_table() {
    assert!(key_cache_miss_is_authoritative(1, Some(Duration::ZERO)));
    assert!(key_cache_miss_is_authoritative(
        1,
        Some(Duration::from_secs(5))
    ));
    assert!(!key_cache_miss_is_authoritative(
        1,
        Some(Duration::from_secs(6))
    ));
    assert!(key_cache_miss_is_authoritative(
        60,
        Some(Duration::from_secs(300))
    ));
    assert!(!key_cache_miss_is_authoritative(
        60,
        Some(Duration::from_secs(301))
    ));
    assert!(key_cache_miss_is_authoritative(
        900,
        Some(Duration::from_secs(300))
    ));
    assert!(!key_cache_miss_is_authoritative(
        900,
        Some(Duration::from_secs(301))
    ));
    assert!(!key_cache_miss_is_authoritative(0, Some(Duration::ZERO)));
    assert!(!key_cache_miss_is_authoritative(60, None));
}

#[test]
fn remote_keys_are_listed_only_when_asked() {
    assert!(should_list_remote_keys(true, true, true));
    assert!(!should_list_remote_keys(true, true, false));
    assert!(!should_list_remote_keys(true, false, true));
    assert!(!should_list_remote_keys(false, true, true));
}

/// Drives the refresher with scripted LIST outcomes ("ok", "flaky",
/// "refused"). Running out of script panics, so a refresher that should
/// have stopped fails the test instead of looping.
async fn drive_refresher(
    script: &[&str],
    refresh: Option<std::time::Duration>,
) -> (RefresherExit, usize, Vec<std::time::Duration>) {
    let script: std::collections::VecDeque<String> =
        script.iter().map(|step| step.to_string()).collect();
    let script = std::sync::Mutex::new(script);
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let mut backoffs = Vec::new();
    let exit = run_key_cache_refresher(
        || {
            calls.fetch_add(1, Ordering::Relaxed);
            let step = script
                .lock()
                .unwrap()
                .pop_front()
                .expect("refresher ran past the script");
            async move {
                match step.as_str() {
                    "ok" => Ok(1),
                    other => Err(anyhow::anyhow!("{other}")),
                }
            }
        },
        |error| error.to_string() == "refused",
        refresh,
        |delay| {
            backoffs.push(delay);
            async {}
        },
    )
    .await;
    (exit, calls.load(Ordering::Relaxed), backoffs)
}

#[tokio::test]
async fn the_refresher_stops_at_once_when_the_first_listing_is_refused() {
    let (exit, calls, backoffs) = drive_refresher(&["refused"], None).await;
    assert_eq!(exit, RefresherExit::ListingRefused);
    assert_eq!(calls, 1);
    assert!(backoffs.is_empty());
}

#[tokio::test]
async fn the_refresher_retries_flaky_listings_five_times_with_backoff() {
    let flaky = ["flaky"; 5];
    let (exit, calls, backoffs) = drive_refresher(&flaky, None).await;
    assert_eq!(exit, RefresherExit::PeriodicRefreshDisabled);
    assert_eq!(calls, 5);
    let secs: Vec<u64> = backoffs.iter().map(|delay| delay.as_secs()).collect();
    assert_eq!(secs, [1, 2, 4, 8]);
}

#[tokio::test]
async fn the_periodic_refresh_survives_flaky_listings_and_stops_when_refused() {
    let refresh = Some(std::time::Duration::from_millis(1));
    let (exit, calls, _) = drive_refresher(&["ok", "flaky", "ok", "refused"], refresh).await;
    assert_eq!(exit, RefresherExit::ListingRefused);
    assert_eq!(calls, 4);
}

#[test]
fn only_a_refused_listing_stops_the_refresher() {
    let s3 = Some(test_remote_config());
    let error = |kind, message: &str| -> anyhow::Error {
        anyhow::Error::from(opendal::Error::new(kind, message.to_string())).context("LIST")
    };
    let refused = error(
        opendal::ErrorKind::PermissionDenied,
        r#"S3Error { code: "AccessDenied" }"#,
    );
    assert!(listing_was_refused(&refused, s3.as_ref()));
    let expired = error(
        opendal::ErrorKind::PermissionDenied,
        r#"S3Error { code: "ExpiredToken" }"#,
    );
    assert!(!listing_was_refused(&expired, s3.as_ref()));
    let flaky = error(opendal::ErrorKind::Unexpected, "timeout");
    assert!(!listing_was_refused(&flaky, s3.as_ref()));
    let root = tempfile::tempdir().unwrap();
    let filesystem = crate::config::RemoteConfig {
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".to_string(),
        backend: crate::config::RemoteBackendConfig::Filesystem(
            crate::config::FilesystemRemoteConfig {
                root: root.path().to_path_buf(),
                atomic_write_dir: root.path().join(".staging"),
            },
        ),
    };
    assert!(!listing_was_refused(&refused, Some(&filesystem)));
    assert!(!listing_was_refused(&refused, None));
}

#[test]
fn speculative_prefetch_decision_truth_table() {
    assert!(speculative_prefetch_disabled(false));
    assert!(!speculative_prefetch_disabled(true));

    assert!(should_start_speculative_prefetch(true, true));
    assert!(!should_start_speculative_prefetch(false, true));
    assert!(!should_start_speculative_prefetch(true, false));
    assert!(!should_start_speculative_prefetch(false, false));
}

#[test]
fn key_cache_periodic_refresh_disabled_truth_table() {
    assert!(key_cache_periodic_refresh_disabled(0));
    assert!(!key_cache_periodic_refresh_disabled(1));
    assert!(!key_cache_periodic_refresh_disabled(60));
}

#[test]
fn requests_accept_legacy_epochs_and_report_optional_release_versions() {
    for line in [
        r#"{"upload":{"key":"k","entry_dir":"d","client_epoch":7}}"#,
        r#"{"stats":{"include_entries":false,"sort_by":null,"event_hours":null,"client_epoch":7}}"#,
        r#"{"build_started":{"client_epoch":7}}"#,
    ] {
        let request: Request = serde_json::from_str(line).unwrap();
        assert_eq!(request.client_version(), None, "{line}");
        let mut value: serde_json::Value = serde_json::from_str(line).unwrap();
        value.as_object_mut().unwrap().values_mut().next().unwrap()["client_version"] =
            "1.2.3".into();
        let request: Request = serde_json::from_value(value).unwrap();
        assert_eq!(request.client_version(), Some("1.2.3"));
    }
    let publish = Request::PublishCc(Box::new(crate::daemon_publish::PublishCcRequest {
        client_epoch: 7,
        client_version: None,
        cache_key: "k".to_string(),
        crate_name: "a.c".to_string(),
        target: "x86_64".to_string(),
        files: Vec::new(),
        stdout: String::new(),
        stderr: String::new(),
        compile_time_ms: 0,
        publishes_to_remote: false,
        event: crate::events::BuildEvent::new_for_test("a.c", crate::events::EventResult::Miss),
        memo: None,
    }));
    assert_eq!(publish.client_version(), None);
    assert_eq!(Request::Health.client_version(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_release_controls_drain_and_legacy_timestamps_do_not() {
    for (version, should_drain) in [
        (None, false),
        (Some(VERSION.to_owned()), false),
        (Some(format!("{VERSION}+rebuilt")), false),
        (Some("0.0.1".into()), false),
        (Some("legacy".into()), false),
        (Some("999.0.0".into()), true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let daemon = Arc::new(Daemon::new(config.clone()));
        let lifecycle = Arc::new(Lifecycle::default());
        let listener = bind_listener(&config.socket_path());
        let (serving, control) = (daemon.clone(), lifecycle.clone());
        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            handle_connection(stream, &serving, &control).await.unwrap();
        });
        let response = client_roundtrip(
            &config.socket_path(),
            &Request::CompileStarted(CompileStartedRequest {
                crate_name: "release-test".into(),
                root: String::new(),
                pid: 1234,
                started_at_ms: 1,
                typical_ms: None,
                client_epoch: u64::MAX,
                client_version: version.clone(),
            }),
        )
        .await;
        server.await.unwrap();
        assert!(response.ok, "{response:?}");
        assert_eq!(!lifecycle.accepting_calls(), should_drain, "{version:?}");
        assert_eq!(
            daemon.in_flight_compiles.lock().unwrap().len(),
            1,
            "accepted work must survive"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn diagnostic_stats_send_no_upgrade_metadata_to_legacy_daemons() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let listener = bind_listener(&config.socket_path());
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).await.unwrap();
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["stats"]["client_epoch"], 0);
        assert!(value["stats"].get("client_version").is_none());
        let response = Response {
            stats: Some(stats_at_version("0.0.1")),
            ..Response::ok()
        };
        let line = format!("{}\n", serde_json::to_string(&response).unwrap());
        (&stream).write_all(line.as_bytes()).await.unwrap();
    });
    let stats =
        tokio::task::spawn_blocking(move || send_stats_request_without_restart(&config, false))
            .await
            .unwrap()
            .unwrap();
    server.await.unwrap();
    assert_eq!(stats.version, "0.0.1");
}

/// 1.0.x orders daemons by this value, so it must be the running
/// executable's modification time, not just any non-zero number.
#[test]
fn the_build_epoch_is_the_executables_mtime() {
    let modified = std::fs::metadata(std::env::current_exe().unwrap())
        .unwrap()
        .modified()
        .unwrap()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert_eq!(build_epoch(), modified);
}

/// A 1.0.x daemon drains only when `client_epoch` is newer than its own
/// executable, so requests that may ask for an upgrade carry the real mtime
/// beside the release.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upgrade_requests_carry_the_executable_mtime_for_legacy_daemons() {
    assert_ne!(build_epoch(), 0, "the test binary has a readable mtime");
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("legacy-daemon-epoch");
    seed_store_entry(&config, &key, "serde", dir.path());
    let listener = bind_listener(&config.socket_path());
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        // The upload is fire-and-forget; the stats read waits for a reply.
        for reply in [None, Some(stats_at_version(VERSION))] {
            let stream = listener.accept().await.unwrap();
            let mut line = String::new();
            BufReader::new(&stream).read_line(&mut line).await.unwrap();
            requests.push(serde_json::from_str::<serde_json::Value>(&line).unwrap());
            if let Some(stats) = reply {
                let response = Response {
                    stats: Some(stats),
                    ..Response::ok()
                };
                let line = format!("{}\n", serde_json::to_string(&response).unwrap());
                (&stream).write_all(line.as_bytes()).await.unwrap();
            }
        }
        requests
    });
    let client = config.clone();
    tokio::task::spawn_blocking(move || {
        send_upload_job(&client, &key, Path::new("/tmp/test"), "serde").unwrap();
        send_stats_request(&client, false, None, None).unwrap();
    })
    .await
    .unwrap();
    let requests = server.await.unwrap();
    for (request, kind) in requests.iter().zip(["upload", "stats"]) {
        assert_eq!(request[kind]["client_epoch"], build_epoch(), "{request}");
        assert_eq!(request[kind]["client_version"], VERSION, "{request}");
    }
}

#[test]
fn only_build_requests_count_as_activity() {
    assert!(!Request::Shutdown.is_build_activity());
    let probe = Request::ExecutionStatus {
        client_pid: 1,
        client_version: "fixture".into(),
        trusted_pipeline: false,
    };
    assert!(!probe.is_build_activity());
    assert_eq!(probe.client_version(), None);
    let stats: Request = serde_json::from_str(
        r#"{"stats":{"include_entries":false,"sort_by":null,"event_hours":null}}"#,
    )
    .unwrap();
    assert!(matches!(stats, Request::Stats(_)));
    assert!(!stats.is_build_activity());
    assert!(!Request::Gc(GcRequest::automatic(0)).is_build_activity());
    assert!(!Request::GcV2(GcRequest::automatic(0)).is_build_activity());
    assert!(Request::HashFiles(HashFilesRequest { files: Vec::new() }).is_build_activity());
}

#[test]
fn upload_retry_and_idle_timeout_truth_tables() {
    assert!(upload_result_is_terminal(None));
    assert!(upload_result_is_terminal(Some("local: missing payload")));
    assert!(!upload_result_is_terminal(Some("retryable: remote outage")));

    assert_eq!(daemon_idle_timeout(0), None);
    assert_eq!(daemon_idle_timeout(1), Some(Duration::from_secs(1)));
    assert_eq!(daemon_idle_timeout(60), Some(Duration::from_secs(60)));
}

#[test]
fn foreground_startup_rejects_a_file_in_place_of_the_runtime_directory() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.runtime_dir = dir.path().join("runtime");
    fs::write(&config.runtime_dir, b"not a directory").unwrap();
    let provenance = crate::config::config_file_provenance_at(dir.path().join("config.toml"));
    assert!(
        run_server(
            &config,
            &provenance,
            &crate::invocation::InvocationEnv::capture(),
            None
        )
        .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_main_binds_socket_and_handles_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.daemon_idle_timeout_secs = 0;
    config.prefetch_enabled = false;
    config.remote = Some(crate::config::RemoteConfig {
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".into(),
        backend: crate::config::RemoteBackendConfig::Filesystem(
            crate::config::FilesystemRemoteConfig {
                root: dir.path().join("remote"),
                atomic_write_dir: dir.path().join("remote-staging"),
            },
        ),
    });
    let socket_path = config.socket_path();
    let coord = DaemonCoordFile::for_socket(&socket_path);
    let server_config = config.clone();
    let provenance = crate::config::config_file_provenance_at(dir.path().join("config.toml"));
    let server = tokio::spawn(async move {
        server_main(
            &server_config,
            &provenance,
            crate::config::config_file_watcher_for(
                &provenance,
                &crate::invocation::InvocationEnv::capture(),
            ),
            coord,
            None,
            PathBuf::from("Cargo.lock"),
            DaemonCapacity::discover(server_config.daemon_execution_concurrency),
        )
        .await
    });

    let ready_socket = socket_path.clone();
    let ready = tokio::task::spawn_blocking(move || {
        kunobi_daemon::readiness::wait_until(Instant::now() + Duration::from_secs(5), |deadline| {
            lifecycle_client::current_socket(&ready_socket, deadline)
        })
        .map(|proof| proof.is_some())
    })
    .await
    .unwrap()
    .unwrap();
    assert!(ready, "server_main must bind its configured socket");

    assert_eq!(
        read_daemon_state(&socket_path).unwrap().control_version,
        Some(kunobi_daemon::wire::VERSION),
        "stop must use the advertised binary DRAIN endpoint"
    );
    let response = client_roundtrip(
        &socket_path,
        &Request::BuildStarted(BuildStartedRequest {
            intent: kache_core::BuildIntent::default(),
            client_epoch: 0,
            client_version: None,
            session_id: "binary-drain-session".into(),
        }),
    )
    .await;
    assert!(response.ok, "build session must be accepted: {response:?}");
    assert!(!config.summary_log_path().exists());

    let shutdown_config = config.clone();
    tokio::task::spawn_blocking(move || send_shutdown_request(&shutdown_config))
        .await
        .unwrap()
        .unwrap();

    let result = tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("server_main should stop after a shutdown request")
        .expect("server_main task should not panic");
    assert!(
        result.is_ok(),
        "server_main should exit cleanly: {result:?}"
    );
    let summaries = events::read_summaries(&config.summary_log_path()).unwrap();
    assert_eq!(
        summaries.len(),
        1,
        "shutdown must finalize the session once"
    );
    assert_eq!(summaries[0].session_id, "binary-drain-session");
    assert_eq!(summaries[0].closure_reason, "shutdown");
    assert!(!summaries[0].incomplete);
    assert!(!summaries[0].cancelled);
    assert!(
        !socket_path.exists(),
        "server_main should remove its socket during shutdown"
    );
}

/// kunobi-ninja/kache#2188: a daemon whose socket is deleted exits with an
/// error, so its service manager starts one that clients can reach.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_main_exits_with_an_error_when_its_socket_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.daemon_idle_timeout_secs = 0;
    config.prefetch_enabled = false;
    let socket_path = config.socket_path();
    let coord = DaemonCoordFile::for_socket(&socket_path);
    let server_config = config.clone();
    let provenance = crate::config::config_file_provenance_at(dir.path().join("config.toml"));
    let server = tokio::spawn(async move {
        server_main(
            &server_config,
            &provenance,
            || false,
            coord,
            None,
            PathBuf::from("Cargo.lock"),
            DaemonCapacity::discover(server_config.daemon_execution_concurrency),
        )
        .await
    });

    let ready_socket = socket_path.clone();
    let ready = tokio::task::spawn_blocking(move || {
        kunobi_daemon::readiness::wait_until(Instant::now() + Duration::from_secs(5), |deadline| {
            lifecycle_client::current_socket(&ready_socket, deadline)
        })
        .map(|proof| proof.is_some())
    })
    .await
    .unwrap()
    .unwrap();
    assert!(ready, "server_main must bind its configured socket");

    fs::remove_file(&socket_path).unwrap();
    let result = tokio::time::timeout(DAEMON_ENDPOINT_WATCH_INTERVAL * 4, server)
        .await
        .expect("server_main must stop once its socket is deleted")
        .expect("server_main task should not panic");
    assert!(
        result.is_err(),
        "a daemon that lost its socket must exit with an error"
    );
}

// ── Protocol serde round-trips ───────────────────────────────

#[test]
fn test_request_upload_serde() {
    let req = Request::Upload(UploadJob {
        key: "abc123".into(),
        entry_dir: "/tmp/store/abc123".into(),
        crate_name: String::new(),
        client_epoch: 0,
        client_version: None,
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    // Verify wire format matches protocol spec
    assert!(json.contains("\"upload\""));
    assert!(json.contains("\"key\":\"abc123\""));
}

#[test]
fn readiness_rejects_an_accepting_socket_that_does_not_answer() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let _listener = bind_sync_listener(&socket);
    let start = Instant::now();
    assert!(
        lifecycle_client::current_socket(&socket, start + Duration::from_millis(100))
            .unwrap()
            .is_none()
    );
    assert!(start.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn readiness_requires_a_successful_compatible_health_response() {
    for (response, accepted) in [
        (
            Response {
                health: Some(DaemonHealth {
                    version: VERSION.into(),
                    build_epoch: build_epoch(),
                    remote_readonly: None,
                    remote_anonymous: None,
                }),
                ..Response::ok()
            },
            true,
        ),
        (
            Response {
                health: Some(DaemonHealth {
                    version: "0.0.1".into(),
                    build_epoch: 1,
                    remote_readonly: None,
                    remote_anonymous: None,
                }),
                ..Response::ok()
            },
            false,
        ),
        (
            Response {
                health: Some(DaemonHealth {
                    version: String::new(),
                    build_epoch: 1,
                    remote_readonly: None,
                    remote_anonymous: None,
                }),
                ..Response::ok()
            },
            true,
        ),
        (
            Response {
                health: Some(DaemonHealth {
                    version: "999.0.0".into(),
                    build_epoch: 1,
                    remote_readonly: None,
                    remote_anonymous: None,
                }),
                ..Response::ok()
            },
            true,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let listener = bind_listener(&socket);
        let server = tokio::spawn(async move {
            let peer = listener.accept().await.unwrap();
            let mut request = String::new();
            BufReader::new(&peer).read_line(&mut request).await.unwrap();
            assert!(matches!(
                serde_json::from_str::<Request>(&request).unwrap(),
                Request::Health
            ));
            let mut response = serde_json::to_vec(&response).unwrap();
            response.push(b'\n');
            (&peer).write_all(&response).await.unwrap();
        });
        let proof = tokio::task::spawn_blocking(move || {
            lifecycle_client::current_socket(&socket, Instant::now() + Duration::from_secs(5))
        })
        .await
        .unwrap()
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("readiness probe never completed the health exchange")
            .unwrap();
        assert_eq!(proof.is_some(), accepted);
    }
}

#[test]
fn decode_request_frame_strips_trailing_carriage_return() {
    assert_eq!(decode_request_frame(b"{\"x\":1}\r"), "{\"x\":1}");
    assert_eq!(decode_request_frame(b"{\"x\":1}"), "{\"x\":1}");
    assert_eq!(decode_request_frame(b""), "");
}

#[test]
fn is_client_disconnect_matches_disconnect_kinds() {
    use std::io::{Error, ErrorKind};
    assert!(is_client_disconnect(&Error::from(ErrorKind::BrokenPipe)));
    assert!(is_client_disconnect(&Error::from(
        ErrorKind::ConnectionReset
    )));
    assert!(is_client_disconnect(&Error::from_raw_os_error(32))); // EPIPE
    assert!(!is_client_disconnect(&Error::from(ErrorKind::NotFound)));
    assert!(!is_client_disconnect(&Error::from(ErrorKind::TimedOut)));
}

#[test]
fn request_failure_marks_only_withdrawn_handoffs_routine() {
    assert_eq!(request_failure(&Response::ok()), None);
    assert_eq!(
        request_failure(&Response::err("publish refused: queue full")),
        Some(("publish refused: queue full", false))
    );
    let withdrawn = "publish refused: the wrapper withdrew the hand-off first";
    assert_eq!(
        request_failure(&Response::err(withdrawn)),
        Some((withdrawn, true))
    );
}

/// Descriptor exhaustion pauses the accept loop; any other accept error
/// retries at once, as before.
#[cfg(unix)]
#[test]
fn accept_backoff_pauses_only_on_descriptor_exhaustion() {
    use std::io::{Error, ErrorKind};
    for errno in [libc::EMFILE, libc::ENFILE] {
        assert_eq!(
            accept_backoff(&Error::from_raw_os_error(errno)),
            Some(ACCEPT_EXHAUSTED_BACKOFF)
        );
    }
    assert_eq!(
        accept_backoff(&Error::from_raw_os_error(libc::ECONNABORTED)),
        None
    );
    assert_eq!(accept_backoff(&Error::from(ErrorKind::Other)), None);
}

#[test]
fn key_prefix_is_multibyte_safe() {
    // 64-char ASCII hex: first 16 chars.
    let hex = "0123456789abcdef".repeat(4);
    assert_eq!(key_prefix(&hex), "0123456789abcdef");
    // Short keys pass through.
    assert_eq!(key_prefix("short"), "short");
    assert_eq!(key_prefix(""), "");
    // A multibyte char straddling byte 16 must not panic; the prefix backs
    // off to the previous char boundary.
    let s = "アアアアアアアア"; // 8 × 3-byte chars = 24 bytes
    let p = key_prefix(s);
    assert!(s.starts_with(p));
    assert!(p.len() <= 16);
}

#[test]
fn release_precedence_ignores_build_metadata_and_unknown_versions() {
    for (client, daemon, newer) in [
        ("1.0.0", "0.9.0", true),
        ("1.0.1", "1.0.0", true),
        ("1.0.0", "1.0.0-rc.1", true),
        ("1.0.0-rc.2", "1.0.0-rc.1", true),
        ("1.0.0+new", "1.0.0+old", false),
        ("1.0.0-rc.1", "1.0.0", false),
        ("1.0.0", "2.0.0", false),
        ("1.0.0", "", false),
        ("legacy", "1.0.0", false),
        ("1.0.0", "legacy", false),
    ] {
        assert_eq!(
            client_version_is_newer(client, daemon),
            newer,
            "{client} vs {daemon}"
        );
    }
    assert_eq!(
        serde_json::from_str::<DaemonHealth>("{}").unwrap().version,
        ""
    );
}

#[test]
fn send_retry_delay_uses_linear_backoff_and_pid_jitter() {
    // Branch: retry backoff math. delay = 100*attempt + (pid*7)%50.
    // pid 7 -> (49)%50 = 49; pid 8 -> (56)%50 = 6.
    assert_eq!(send_retry_delay(1, 7), Duration::from_millis(100 + 49));
    assert_eq!(send_retry_delay(3, 8), Duration::from_millis(300 + 6));
}

#[test]
fn key_cache_refresh_warning_cadence_is_first_and_every_tenth() {
    // Branch: refresh-failure warning cadence.
    assert!(should_warn_key_cache_refresh_failure(1));
    assert!(!should_warn_key_cache_refresh_failure(2));
    assert!(!should_warn_key_cache_refresh_failure(9));
    assert!(should_warn_key_cache_refresh_failure(10));
    assert!(should_warn_key_cache_refresh_failure(20));
}

#[test]
fn rotate_daemon_log_if_large_truncates_only_oversized_logs() {
    // Branch: daemon startup log rotation size gate.
    let dir = tempfile::tempdir().unwrap();
    let small = dir.path().join("small.log");
    std::fs::write(&small, b"small log").unwrap();
    rotate_daemon_log_if_large(&small);
    assert_eq!(std::fs::read(&small).unwrap(), b"small log");

    let large = dir.path().join("large.log");
    std::fs::write(&large, vec![b'x'; 2 * 1024 * 1024 + 1]).unwrap();
    rotate_daemon_log_if_large(&large);
    assert_eq!(std::fs::read(&large).unwrap(), b"--- log rotated ---\n");
}

#[test]
fn daemon_state_path_uses_state_json_extension() {
    assert_eq!(
        daemon_state_path(Path::new("/tmp/kache/daemon.sock")),
        Path::new("/tmp/kache/daemon.state.json")
    );
}

#[test]
fn daemon_state_is_recent_distinguishes_fresh_from_stale() {
    let fresh = DaemonCoordState {
        pid: 1,
        build_epoch: build_epoch(),
        phase: DaemonPhase::Ready,
        updated_at_ms: unix_time_ms(),
        control_version: None,
    };
    assert!(daemon_state_is_recent(&fresh));

    let stale = DaemonCoordState {
        control_version: None,
        pid: 1,
        build_epoch: build_epoch(),
        phase: DaemonPhase::Ready,
        updated_at_ms: unix_time_ms()
            .saturating_sub(DAEMON_COORD_STALE_AFTER.as_millis() as u64 * 2),
    };
    assert!(!daemon_state_is_recent(&stale));

    // Clock moved backwards: a record stamped in the future is not fresh.
    let future = DaemonCoordState {
        pid: 1,
        build_epoch: build_epoch(),
        phase: DaemonPhase::Ready,
        updated_at_ms: unix_time_ms() + DAEMON_COORD_STALE_AFTER.as_millis() as u64 * 2,
        control_version: None,
    };
    assert!(!daemon_state_is_recent(&future));
}

#[test]
fn coordinator_cleanup_removes_only_this_process_and_build() {
    let root = tempfile::tempdir().unwrap();
    for (same_pid, same_build) in [(true, true), (false, true), (true, false), (false, false)] {
        let mut coord = DaemonCoordFile::for_socket(&root.path().join("daemon.sock"));
        if !same_pid {
            coord.pid = std::process::id() + 1;
        }
        if !same_build {
            coord.build_epoch = build_epoch().wrapping_add(1);
        }
        coord.write_phase(DaemonPhase::Ready).unwrap();
        let bytes = std::fs::read(&coord.path).unwrap();
        drop(DaemonCoordGuard::new(coord.path.clone()));
        if same_pid && same_build {
            assert!(!coord.path.exists(), "own record must be removed");
        } else {
            assert_eq!(
                std::fs::read(&coord.path).unwrap(),
                bytes,
                "replacement record must survive"
            );
        }
    }
}

#[test]
fn coordinator_heartbeat_refreshes_only_its_own_ready_record() {
    let root = tempfile::tempdir().unwrap();
    let socket = root.path().join("daemon.sock");
    let coord = DaemonCoordFile::for_socket(&socket);
    let mut ready = coord.state(DaemonPhase::Ready);
    ready.updated_at_ms = 1;
    write_json_atomically(&coord.path, &ready).unwrap();
    coord.refresh_ready().unwrap();
    assert!(read_daemon_state(&socket).unwrap().updated_at_ms > 1);

    let mut other_pid = ready.clone();
    other_pid.pid = ready.pid.wrapping_add(1);
    let mut other_build = ready.clone();
    other_build.build_epoch = ready.build_epoch.wrapping_add(1);
    let mut starting = ready;
    starting.phase = DaemonPhase::Starting;
    for record in [other_pid, other_build, starting] {
        write_json_atomically(&coord.path, &record).unwrap();
        coord.refresh_ready().unwrap();
        assert_eq!(read_daemon_state(&socket).unwrap(), record);
    }

    drop(DaemonCoordGuard::new(coord.path.clone()));
    coord.refresh_ready().unwrap();
    assert!(!coord.path.exists());
}

#[test]
fn test_daemon_coord_state_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("daemon.sock");
    let coord = DaemonCoordFile::for_socket(&socket_path);

    coord.write_phase(DaemonPhase::Starting).unwrap();
    let state = read_daemon_state(&socket_path).unwrap();
    assert_eq!(state.pid, std::process::id());
    assert_eq!(state.build_epoch, build_epoch());
    assert_eq!(state.phase, DaemonPhase::Starting);
    assert!(daemon_state_is_recent(&state));
}

#[test]
fn shutdown_wait_requires_ownership_release() {
    let root = tempfile::tempdir().unwrap();
    let socket = root.path().join("daemon.sock");
    let lock = kunobi_daemon::ProcessLock::try_acquire(daemon_run_lock_path(&socket))
        .unwrap()
        .unwrap();
    assert!(!wait_for_run_lock_release(&socket, Duration::from_millis(30)).unwrap());
    drop(lock);
    assert!(wait_for_run_lock_release(&socket, Duration::from_secs(1)).unwrap());
}

/// A missing run lock file means "nobody holds it", which is a different
/// answer from "the probe failed": callers treat an error as unknown and
/// stop, so collapsing the two would make a host that never ran a daemon
/// indistinguishable from one whose lock could not be read.
#[test]
fn existing_run_lock_probe_separates_missing_from_unreadable() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("daemon.sock");

    assert!(!existing_daemon_run_lock_is_held(&socket_path).unwrap());
    // Answering must not have created the file it was asked about.
    assert!(!daemon_run_lock_path(&socket_path).exists());

    let lock = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(daemon_run_lock_path(&socket_path))
        .unwrap();

    // Present but free.
    assert!(!existing_daemon_run_lock_is_held(&socket_path).unwrap());

    lock.try_lock().unwrap();
    assert!(existing_daemon_run_lock_is_held(&socket_path).unwrap());
}

/// A lock file that cannot be opened must surface as an error, not as
/// "nobody holds it".
///
/// The probe special-cases exactly one failure — `NotFound`, meaning the
/// file was never created — and propagates everything else. The test above
/// covers missing, present-and-free, and held, but never an unreadable
/// lock, so the `NotFound` guard could be widened to match every error and
/// nothing would notice: an unreadable lock would then read as free, and
/// doctor would report a host as clean precisely when it could not tell.
///
/// A directory where the file belongs is the portable way to fail an open
/// with something that is not `NotFound` (EISDIR on unix, access-denied on
/// Windows) without depending on running as an unprivileged user, which
/// chmod-based variants do.
#[test]
fn existing_run_lock_probe_propagates_an_unreadable_lock() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("daemon.sock");
    std::fs::create_dir_all(daemon_run_lock_path(&socket_path)).unwrap();

    assert!(
        existing_daemon_run_lock_is_held(&socket_path).is_err(),
        "an unopenable lock file must not be reported as unheld"
    );
}

/// A starting record is a waiting hint only while its owner holds the lock.
#[test]
fn starting_daemon_epoch_reports_only_a_live_starting_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    let state_path = daemon_state_path(&socket_path);

    // No coordinator file at all.
    assert_eq!(starting_daemon_epoch(&config), None);

    let mut state = DaemonCoordState {
        pid: std::process::id(),
        build_epoch: 4242,
        phase: DaemonPhase::Starting,
        updated_at_ms: unix_time_ms(),
        control_version: None,
    };
    write_json_atomically(&state_path, &state).unwrap();

    // A fresh record naming a live process is exactly what PID reuse looks
    // like. Without the run lock it must not read as a starting daemon — and
    // probing must not create the lock file, which `doctor` would then report
    // as leftover cruft.
    assert_eq!(starting_daemon_epoch(&config), None);
    assert!(!daemon_run_lock_path(&socket_path).exists());

    let run_lock = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(daemon_run_lock_path(&socket_path))
        .unwrap();
    run_lock.try_lock().unwrap();
    assert_eq!(starting_daemon_epoch(&config), Some(4242));

    // Already serving: the socket answers, so this is not the starting window.
    state.phase = DaemonPhase::Ready;
    write_json_atomically(&state_path, &state).unwrap();
    assert_eq!(starting_daemon_epoch(&config), None);

    // Starting, but the heartbeat went cold — a crashed starter, not a live one.
    state.phase = DaemonPhase::Starting;
    state.updated_at_ms =
        unix_time_ms().saturating_sub(DAEMON_COORD_STALE_AFTER.as_millis() as u64 * 2);
    write_json_atomically(&state_path, &state).unwrap();
    assert_eq!(starting_daemon_epoch(&config), None);

    // Fresh record, dead PID: the starter died between writing the file and
    // binding the socket. Use a reaped child rather than a made-up PID so
    // the process really is gone.
    let mut child = std::process::Command::new(if cfg!(windows) { "cmd" } else { "true" })
        .args(if cfg!(windows) {
            vec!["/C", "exit"]
        } else {
            vec![]
        })
        .spawn()
        .unwrap();
    let dead_pid = child.id();
    child.wait().unwrap();

    state.updated_at_ms = unix_time_ms();
    state.pid = dead_pid;
    write_json_atomically(&state_path, &state).unwrap();
    assert_eq!(starting_daemon_epoch(&config), None);
}

#[test]
fn test_request_gc_serde() {
    let req = Request::Gc(GcRequest::explicit_age(168));
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    assert!(json.contains("\"gc\""));
    assert!(json.contains("\"max_age_hours\":168"));
}

#[test]
fn test_request_gc_null_age_serde() {
    let req = Request::Gc(GcRequest::legacy(None));
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);
    assert!(json.contains("\"max_age_hours\":null"));

    let old_wire: Request = serde_json::from_str(r#"{"gc":{"max_age_hours":null}}"#).unwrap();
    assert_eq!(old_wire, Request::Gc(GcRequest::legacy(None)));
}

#[test]
fn test_request_gc_automatic_carries_effective_age() {
    let req = Request::Gc(GcRequest::automatic(72));
    let json = serde_json::to_string(&req).unwrap();
    assert!(json.contains("\"mode\":\"automatic\""));
    assert!(json.contains("\"effective_max_age_hours\":72"));
    assert_eq!(serde_json::from_str::<Request>(&json).unwrap(), req);
}

#[test]
fn gc_v2_is_atomic_compatibility_gate_for_old_daemons() {
    // Only the serde shape matters; the payloads are never read.
    #[allow(dead_code)]
    #[derive(Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum LegacyRequest {
        Gc(GcRequest),
        Stats(StatsRequest),
    }

    let req = Request::GcV2(GcRequest::automatic(72));
    let json = serde_json::to_string(&req).unwrap();
    assert!(json.contains("\"gc_v2\""));
    assert_eq!(serde_json::from_str::<Request>(&json).unwrap(), req);
    assert!(
        serde_json::from_str::<LegacyRequest>(&json).is_err(),
        "a pre-v2 daemon must reject the request before mutation"
    );
}

#[test]
fn gc_rejects_any_response_without_policy_reporting() {
    let error = match gc_outcome_from_response(Response::ok_evicted(1)) {
        Ok(_) => panic!("legacy aggregate response must be rejected"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("omitted GC policy reporting"));
}

#[test]
fn daemon_start_requirement_distinguishes_success_and_failure() {
    assert!(require_daemon_started(true).is_ok());
    let error = match require_daemon_started(false) {
        Ok(()) => panic!("a failed daemon start must stop the request"),
        Err(error) => error,
    };
    assert_eq!(error.to_string(), "could not reach or start daemon");
}

#[test]
fn test_request_remote_check_serde() {
    let req = Request::RemoteCheck(RemoteCheckRequest {
        key: "abc123".into(),
        entry_dir: "/tmp/store/abc123".into(),
        crate_name: String::new(),
        deadline_ms: None,
        shard_dir: None,
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    assert!(json.contains("\"remote_check\""));
    assert!(json.contains("\"key\":\"abc123\""));
    assert!(json.contains("\"entry_dir\":\"/tmp/store/abc123\""));
    assert!(
        !json.contains("shard_dir"),
        "absent shard_dir must stay off the wire so older daemons can ignore it"
    );
}

#[test]
fn remote_check_serde_defaults_missing_shard_dir() {
    let parsed: Request = serde_json::from_str(
        r#"{"remote_check":{"key":"abc123","entry_dir":"/tmp/store/abc123"}}"#,
    )
    .unwrap();
    match parsed {
        Request::RemoteCheck(req) => assert_eq!(req.shard_dir, None),
        other => panic!("expected remote_check, got {other:?}"),
    }
}

#[test]
fn remote_check_cache_dir_resolves_main_and_configured_shards() {
    let main = Path::new("/cache/main");
    let shard = PathBuf::from("/cache/shard");
    let volumes = [crate::config::VolumeStore {
        volume: "/mnt/vol/".into(),
        store: shard.clone(),
        max_size: None,
    }];
    assert_eq!(remote_check_cache_dir(main, &volumes, None).unwrap(), main);
    assert_eq!(
        remote_check_cache_dir(main, &volumes, Some("")).unwrap(),
        main
    );
    assert_eq!(
        remote_check_cache_dir(main, &volumes, Some("   ")).unwrap(),
        main
    );
    assert_eq!(
        remote_check_cache_dir(main, &volumes, Some("/cache/main")).unwrap(),
        main
    );
    assert_eq!(
        remote_check_cache_dir(main, &volumes, Some("/cache/shard")).unwrap(),
        shard.as_path()
    );
    assert_eq!(
        remote_check_cache_dir(main, &volumes, Some("/cache/other")).unwrap_err(),
        "remote-check shard_dir is not a configured volume store"
    );
    assert_eq!(remote_check_shard_dir_arg(main, main), None);
    assert_eq!(
        remote_check_shard_dir_arg(main, &shard),
        Some("/cache/shard".into())
    );
    assert!(remote_check_uses_main_store(main, main));
    assert!(!remote_check_uses_main_store(&shard, main));
    assert_eq!(
        remote_check_blobs_dir(main),
        main.join("store").join("blobs")
    );
    assert_eq!(
        remote_check_entry_dir(main, "abc"),
        main.join("store").join("abc")
    );
}

#[test]
fn test_response_ok_serde() {
    let resp = Response::ok();
    let json = serde_json::to_string(&resp).unwrap();
    assert_eq!(json, r#"{"ok":true}"#);
}

#[test]
fn test_response_ok_evicted_serde() {
    let resp = Response::ok_evicted(5);
    let json = serde_json::to_string(&resp).unwrap();
    assert_eq!(json, r#"{"ok":true,"evicted":5}"#);
}

#[test]
fn test_response_gc_skipped_serde() {
    let resp = Response::ok_gc_skipped(GcRunReport::skipped(GcRequestMode::Automatic).breakdown());
    let json = serde_json::to_string(&resp).unwrap();
    let parsed: Response = serde_json::from_str(&json).unwrap();
    assert!(parsed.skipped);
    assert_eq!(parsed.evicted, Some(0));
    assert_eq!(parsed.gc.unwrap().mode, GcRequestMode::Automatic);
}

#[test]
fn test_response_found_true_serde() {
    let resp = Response::found(true);
    let json = serde_json::to_string(&resp).unwrap();
    assert_eq!(json, r#"{"ok":true,"found":true}"#);
}

#[test]
fn test_response_found_false_serde() {
    let resp = Response::found(false);
    let json = serde_json::to_string(&resp).unwrap();
    assert_eq!(json, r#"{"ok":true,"found":false}"#);
}

#[test]
fn test_response_found_prefetched_serde() {
    // Branch: found+prefetched response constructor.
    let resp = Response::found_prefetched(true, true);
    let json = serde_json::to_string(&resp).unwrap();
    assert_eq!(json, r#"{"ok":true,"found":true,"prefetched":true}"#);
}

/// A StatsResponse serialized by an OLD daemon (no `prefetch` field) must
/// deserialize on a new client, and the new nested snapshot round-trips.
/// Pins the #[serde(default)] compatibility contract for #485 Phase 0.
#[test]
fn test_stats_response_prefetch_field_is_backward_compatible() {
    // Old-daemon shape: no `prefetch` key at all.
    let old_json = r#"{"total_size":0,"max_size":0,"entry_count":0,"entries":null,
            "events":{"local_hits":0,"prefetch_hits":0,"remote_hits":0,"dups":0,
            "misses":0,"errors":0,"total_elapsed_ms":0,"hit_elapsed_ms":0,
            "miss_elapsed_ms":0,"hit_compile_time_ms":0,"miss_compile_time_ms":0,
            "store_output_blobs":0,"store_duplicate_blobs":0,"store_new_blobs":0}}"#;
    let parsed: StatsResponse = serde_json::from_str(old_json).unwrap();
    assert_eq!(parsed.prefetch, PrefetchStatsSnapshot::default());

    // New shape round-trips.
    let snap = PrefetchStatsSnapshot {
        downloads_completed: 3,
        bytes_downloaded: 1024,
        keys_used: 2,
        keys_cancelled: 1,
        keys_over_budget: 5,
        cancelled: true,
        plans_advisory: 1,
        plans_fallback: 4,
        last_plan_candidates: 17,
        dedup_join_waits: 2,
        dedup_join_wait_ms: 250,
        last_list_duration_ms: 42,
        last_list_key_count: 9001,
        list_requests_total: 7,
        list_failures_total: 1,
        list_duration_ms_total: 900,
        list_keys_total: 63007,
        pack_requests_total: 5,
        pack_bytes_downloaded: 4096,
        v3_requests_total: 2,
        v3_bytes_downloaded: 1024,
        pack_validation_failures: 1,
        pack_fallback_entries: 2,
        last_plan_wall_ms: 123,
        plan_wall_ms_total: 456,
    };
    let json = serde_json::to_string(&snap).unwrap();
    let back: PrefetchStatsSnapshot = serde_json::from_str(&json).unwrap();
    assert_eq!(back, snap);
}

#[test]
fn test_response_err_serde() {
    let resp = Response::err("something broke");
    let json = serde_json::to_string(&resp).unwrap();
    let parsed: Response = serde_json::from_str(&json).unwrap();
    assert!(!parsed.ok);
    assert_eq!(parsed.error.as_deref(), Some("something broke"));
    assert_eq!(parsed.evicted, None);
    assert_eq!(parsed.found, None);
}

#[test]
fn test_invalid_request_json() {
    let result = serde_json::from_str::<Request>(r#"{"bogus": 42}"#);
    assert!(result.is_err());
}

// ── S3 Key Cache unit tests ──────────────────────────────────

#[tokio::test]
async fn test_key_cache_unpopulated_returns_none() {
    let cache = S3KeyCache::new();
    assert_eq!(cache.check("any_key").await, None);
}

#[tokio::test]
async fn test_key_cache_populate_and_check() {
    let cache = S3KeyCache::new();
    let mut keys = HashMap::new();
    keys.insert("key_a".to_string(), "crate_a".to_string());
    keys.insert("key_b".to_string(), "crate_b".to_string());

    cache.populate(keys).await;

    assert_eq!(cache.check("key_a").await, Some(true));
    assert_eq!(cache.check("key_b").await, Some(true));
    assert_eq!(cache.check("key_c").await, Some(false));

    // Reverse index works
    let crate_a_keys = cache.keys_for_crate("crate_a").await;
    assert_eq!(crate_a_keys, vec!["key_a"]);
    assert!(cache.keys_for_crate("unknown").await.is_empty());
}

#[tokio::test]
async fn test_key_cache_insert_after_populate() {
    let cache = S3KeyCache::new();
    cache.populate(HashMap::new()).await;

    assert_eq!(cache.check("new_key").await, Some(false));
    cache.insert("new_key".to_string(), Some("my_crate")).await;
    assert_eq!(cache.check("new_key").await, Some(true));

    // Reverse index updated
    let keys = cache.keys_for_crate("my_crate").await;
    assert_eq!(keys, vec!["new_key"]);
}

#[tokio::test]
async fn test_key_cache_insert_before_populate_is_noop() {
    let cache = S3KeyCache::new();
    // Insert before populate — the Option is None so insert is a no-op
    cache.insert("key".to_string(), Some("crate")).await;
    assert_eq!(cache.check("key").await, None);
    assert!(cache.keys_for_crate("crate").await.is_empty());
}

#[tokio::test]
async fn stale_list_snapshot_cannot_erase_newer_point_knowledge() {
    let cache = S3KeyCache::new();
    cache.populate(HashMap::new()).await;
    let before_list = cache.refresh_revision();
    let uploaded = test_cache_key("upload-during-list");
    cache.insert(uploaded.clone(), Some("serde")).await;
    assert_eq!(
        cache.refresh_revision(),
        before_list.wrapping_add(1),
        "a point update must advance the LIST-staleness revision"
    );

    assert!(
        !cache
            .populate_if_unchanged(HashMap::new(), before_list)
            .await,
        "a LIST started before the upload must be discarded"
    );
    assert_eq!(cache.check(&uploaded).await, Some(true));
}

/// kunobi-ninja/kache#213 (Part B): the forward set and reverse index are
/// swapped/mutated under one lock, so concurrent refreshes (`populate`) and
/// `insert`s can never leave a key in one view but not the other. With the
/// old two-separate-locks design an insert landing between the two swaps
/// could desync the views; here we hammer both paths and assert the
/// cross-view invariant always holds.
#[tokio::test]
async fn test_key_cache_views_stay_consistent_under_concurrency() {
    use std::sync::Arc;
    let cache = Arc::new(S3KeyCache::new());

    let seed: HashMap<String, String> = (0..50)
        .map(|i| (format!("seed_{i}"), format!("crate_{}", i % 5)))
        .collect();
    cache.populate(seed).await;

    let mut tasks = Vec::new();
    // Refreshers: full re-list (always carries the 50 seed keys + own key).
    for r in 0..8 {
        let c = cache.clone();
        tasks.push(tokio::spawn(async move {
            let mut m: HashMap<String, String> = (0..50)
                .map(|i| (format!("seed_{i}"), format!("crate_{}", i % 5)))
                .collect();
            m.insert(format!("refresh_{r}"), "crate_r".to_string());
            c.populate(m).await;
        }));
    }
    // Uploaders: single-key inserts racing with the refreshers.
    for k in 0..8 {
        let c = cache.clone();
        tasks.push(tokio::spawn(async move {
            c.insert(format!("up_{k}"), Some("crate_up")).await;
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    // Seed keys are in every refresh snapshot, so they always survive.
    assert_eq!(cache.check("seed_0").await, Some(true));

    // Cross-view invariant: forward set and reverse index hold exactly the
    // same keys. A two-step swap could break this; a single-lock swap can't.
    let guard = cache.index.read().await;
    let idx = guard.as_ref().expect("populated");
    let reverse_total: usize = idx.by_crate.values().map(Vec::len).sum();
    assert_eq!(
        idx.keys.len(),
        reverse_total,
        "forward set and reverse index must agree on key count"
    );
    for keys in idx.by_crate.values() {
        for key in keys {
            assert!(
                idx.keys.contains(key),
                "key {key} is in by_crate but missing from the forward set"
            );
        }
    }
}

// ── Daemon logic (no sockets) ────────────────────────────────

#[test]
fn test_handle_gc_empty_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let resp = daemon.handle_gc(&GcRequest::automatic(daemon.config.gc_max_age_hours));
    assert!(resp.ok);
    assert_eq!(resp.evicted, Some(0));
    assert_eq!(resp.gc.as_ref().unwrap().mode, GcRequestMode::Automatic);
}

#[test]
fn gc_does_not_hold_the_daemon_store_mutex() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.with_store(|_| Ok(())).unwrap();
    let main_store = daemon.store.get().unwrap().lock().unwrap();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker_daemon = Arc::clone(&daemon);
    let worker = std::thread::spawn(move || {
        done_tx
            .send(worker_daemon.run_gc(
                GcPolicy::Automatic { max_age_hours: 0 },
                GcDriver::Requested,
            ))
            .unwrap();
    });

    let finished = done_rx.recv_timeout(Duration::from_secs(2));
    drop(main_store);
    worker.join().unwrap();
    assert!(
        finished
            .expect("GC must finish while the daemon store is in use")
            .is_ok()
    );
}

/// The daemon's GC sweeps shared build-script runs too: a sandbox a
/// crashed hermetic attempt left is gone after a run.
#[test]
fn daemon_gc_sweeps_hermetic_build_script_runs() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let leftover = daemon
        .config
        .cache_dir
        .join("out-dirs/v2")
        .join("ab".repeat(16));
    std::fs::create_dir_all(leftover.join("out")).unwrap();
    daemon
        .run_gc(
            GcPolicy::Automatic { max_age_hours: 0 },
            GcDriver::Requested,
        )
        .unwrap();
    assert!(!leftover.exists());
}

/// The daemon's sweep is what flushes entries a miss stored without an
/// fsync: it marks them durable, does nothing once the queue is empty,
/// and stands aside while another flusher holds the lock.
#[test]
fn the_daemon_sweep_flushes_entries_pending_durability() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.deferred_durability = true;
    let store = Store::open(&config).unwrap();
    let output = dir.path().join("out.rlib");
    std::fs::write(&output, b"artifact-bytes").unwrap();
    store
        .put(
            "pending",
            "pending_crate",
            &["lib".to_string()],
            &[],
            "x86_64-unknown-linux-gnu",
            "dev",
            &[(output, "libout.rlib".to_string())],
            "",
            "",
        )
        .unwrap();
    assert_eq!(store.pending_durability().unwrap(), 1);

    // Another flusher holds the lock: the sweep leaves the entry alone.
    let held = store
        .try_durability_flush_lock()
        .unwrap()
        .expect("flush lock");
    let daemon = Daemon::new(config);
    daemon.flush_pending_durability();
    assert_eq!(
        store.pending_durability().unwrap(),
        1,
        "a held lock means another flusher is draining the queue"
    );
    drop(held);

    daemon.flush_pending_durability();
    assert_eq!(store.pending_durability().unwrap(), 0);
    // Nothing pending: the sweep is a no-op and takes no lock.
    daemon.flush_pending_durability();
    assert_eq!(store.pending_durability().unwrap(), 0);
    assert!(store.try_durability_flush_lock().unwrap().is_some());
}

/// A busy or missing shard must not prevent the main store and later shards
/// from flushing. Opening a missing volume would create its store directory.
#[test]
fn the_daemon_sweep_flushes_volume_shards_and_skips_busy_or_missing_stores() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    config.deferred_durability = true;
    config.volume_stores = ["busy", "missing", "ready"]
        .into_iter()
        .map(|name| crate::config::VolumeStore {
            volume: dir.path().join(name).to_string_lossy().into_owned(),
            store: dir.path().join(name),
            max_size: None,
        })
        .collect();
    let main = Store::open(&config).unwrap();
    let busy = Store::open(&config.for_volume_store(&config.volume_stores[0], |_| None)).unwrap();
    let ready = Store::open(&config.for_volume_store(&config.volume_stores[2], |_| None)).unwrap();
    for (name, store) in [("main", &main), ("busy", &busy), ("ready", &ready)] {
        let output = dir.path().join(format!("{name}.rlib"));
        std::fs::write(&output, name.as_bytes()).unwrap();
        store
            .put(
                "pending",
                "pending_crate",
                &["lib".to_string()],
                &[],
                "x86_64-unknown-linux-gnu",
                "dev",
                &[(output, "libout.rlib".to_string())],
                "",
                "",
            )
            .unwrap();
        assert_eq!(store.pending_durability().unwrap(), 1);
    }
    let held = busy.try_durability_flush_lock().unwrap().unwrap();
    let missing = config.volume_stores[1].store.clone();
    let daemon = Daemon::new(config);
    daemon.flush_pending_durability();
    assert_eq!(main.pending_durability().unwrap(), 0);
    assert_eq!(busy.pending_durability().unwrap(), 1);
    assert_eq!(ready.pending_durability().unwrap(), 0);
    assert!(!missing.exists(), "an unmounted shard must not be created");
    drop(held);
    daemon.flush_pending_durability();
    assert_eq!(busy.pending_durability().unwrap(), 0);
}

#[test]
fn test_handle_gc_reports_lock_skip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let store = Store::open(&config).unwrap();
    let _gc_lock = store.try_gc_lock().unwrap().expect("gc lock");
    let daemon = Daemon::new(config);

    let report = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Periodic,
        )
        .unwrap();
    assert!(report.total.skipped);
    assert_eq!(report.total.entries_evicted, 0);
}

// Leave a real store lock old enough for GC to remove it.
fn stale_gc_key_lock(config: &Config) -> PathBuf {
    let store = Store::open(config).unwrap();
    let key = blake3::hash(b"stale").to_hex();
    drop(
        store
            .try_lock(key.as_str())
            .unwrap()
            .expect("fresh key lock"),
    );
    let path = store.entry_dir(key.as_str()).with_extension("lock");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(7200))
        .unwrap();
    path
}

/// A periodic sweep that finds a store's `gc.lock` held (an automatic size
/// sweep ranking for minutes) asks again for that store alone after a pause,
/// instead of leaving its age pass and housekeeping to the next interval, six
/// hours on. A store still held after the retries is left to the timer.
#[tokio::test]
async fn a_periodic_sweep_asks_again_for_a_store_whose_gc_lock_was_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    let shard_dir = dir.path().join("shard");
    config.volume_stores = vec![crate::config::VolumeStore {
        volume: shard_dir.to_string_lossy().into_owned(),
        store: shard_dir,
        max_size: None,
    }];
    let shard = config.for_volume_store(&config.volume_stores[0], |_| None);
    let main = Store::open(&config).unwrap();
    Store::open(&shard).unwrap();
    let main_lock = stale_gc_key_lock(&config);
    let shard_lock = stale_gc_key_lock(&shard);
    let global_marker = config.runtime_dir.join(".build-sessions/old");
    std::fs::create_dir_all(global_marker.parent().unwrap()).unwrap();
    std::fs::File::create(&global_marker)
        .unwrap()
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(172_800))
        .unwrap();
    let daemon = Daemon::new(config);
    let sweep = |stores| std::future::ready(daemon.periodic_gc(stores));

    // The main store held through every try: the first sweep sweeps the
    // shard, the retries ask for the main store alone, then stop. Each pause
    // notes whether the shard's lock went and puts it back.
    let held = main.try_gc_lock().unwrap().expect("gc lock");
    let mut shard_swept = Vec::new();
    let started = run_periodic_gc(
        sweep,
        |pause| {
            assert_eq!(pause, Duration::from_secs(600));
            assert!(shard_swept.len() < 2, "at most two retries, so two pauses");
            shard_swept.push(!shard_lock.exists());
            stale_gc_key_lock(&shard);
            std::future::ready(())
        },
        PERIODIC_GC_RETRY,
        2,
    )
    .await;
    assert_eq!(started, 3, "one sweep and two retries");
    assert_eq!(
        shard_swept,
        [true, false],
        "only the first sweep swept the shard"
    );
    assert!(shard_lock.exists(), "the last retry left the shard alone");
    assert!(
        main_lock.exists(),
        "no sweep of the main store ran while it was held"
    );

    assert!(
        global_marker.exists(),
        "shard GC must leave main runtime files alone"
    );

    // Let go during the first pause: the retry sweeps the main store.
    let held = std::cell::Cell::new(Some(held));
    let mut pauses = 0;
    let started = run_periodic_gc(
        sweep,
        |_| {
            pauses += 1;
            held.take();
            std::future::ready(())
        },
        PERIODIC_GC_RETRY,
        PERIODIC_GC_RETRIES,
    )
    .await;
    assert_eq!((started, pauses), (2, 1));
    assert!(
        !main_lock.exists(),
        "the retry ran the main store's housekeeping"
    );

    assert!(
        !global_marker.exists(),
        "the main sweep must prune the runtime marker"
    );

    // A held shard is asked again too, and swept once let go.
    let shard_store = Store::open(&shard).unwrap();
    let shard_lock = stale_gc_key_lock(&shard);
    let held = std::cell::Cell::new(Some(shard_store.try_gc_lock().unwrap().expect("gc lock")));
    let started = run_periodic_gc(
        sweep,
        |_| {
            held.take();
            std::future::ready(())
        },
        PERIODIC_GC_RETRY,
        PERIODIC_GC_RETRIES,
    )
    .await;
    assert_eq!(started, 2);
    assert!(!shard_lock.exists(), "the retry swept the shard");

    // A held shard whose volume went away during the pause (its index gone)
    // is not opened again, which would create the store on the mount point.
    stale_gc_key_lock(&shard);
    let held = std::cell::Cell::new(Some(shard_store.try_gc_lock().unwrap().expect("gc lock")));
    drop(shard_store);
    let started = run_periodic_gc(
        sweep,
        |_| {
            held.take();
            std::fs::remove_dir_all(&shard.cache_dir).unwrap();
            std::future::ready(())
        },
        PERIODIC_GC_RETRY,
        PERIODIC_GC_RETRIES,
    )
    .await;
    assert_eq!(started, 2);
    assert!(
        !shard.cache_dir.exists(),
        "the retry left the gone shard alone"
    );
}

#[test]
fn periodic_gc_opens_the_main_store_but_leaves_an_empty_shard_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    let index = config.index_db_path();
    let missing = dir.path().join("missing");
    config.volume_stores.push(crate::config::VolumeStore {
        volume: "volume".into(),
        store: missing.clone(),
        max_size: None,
    });
    config.volume_stores.push(crate::config::VolumeStore {
        volume: "main-alias".into(),
        store: config.cache_dir.clone(),
        max_size: Some(1),
    });
    let daemon = Daemon::new(config);
    assert!(daemon.periodic_gc(None).is_empty());
    assert!(index.is_file());
    assert!(!missing.exists());

    let store = Store::open(&daemon.config).unwrap();
    let _lock = store.try_gc_lock().unwrap().unwrap();
    assert_eq!(
        daemon.periodic_gc(None).as_slice(),
        std::slice::from_ref(&daemon.config.cache_dir)
    );
}

#[test]
fn periodic_gc_keeps_sweeping_shards_when_the_main_store_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    std::fs::write(&config.cache_dir, b"cannot open this file as a store").unwrap();
    for name in ["healthy", "busy"] {
        config.volume_stores.push(crate::config::VolumeStore {
            volume: name.into(),
            store: dir.path().join(name),
            max_size: None,
        });
    }
    let healthy = config.for_volume_store(&config.volume_stores[0], |_| None);
    let busy = config.for_volume_store(&config.volume_stores[1], |_| None);
    // A second configured volume can use the same underlying shard directory.
    let mut also_busy = config.volume_stores[1].clone();
    also_busy.volume = "another-volume".into();
    config.volume_stores.push(also_busy);
    let healthy_lock = stale_gc_key_lock(&healthy);
    let busy_lock = stale_gc_key_lock(&busy);
    let store = Store::open(&busy).unwrap();
    let held = store.try_gc_lock().unwrap().unwrap();
    let daemon = Daemon::new(config);
    let pending = daemon.periodic_gc(None);
    assert_eq!(pending.as_slice(), std::slice::from_ref(&busy.cache_dir));
    assert!(!healthy_lock.exists());
    assert!(busy_lock.exists());

    let healthy_lock = stale_gc_key_lock(&healthy);
    drop(held);
    assert!(daemon.periodic_gc(Some(pending)).is_empty());
    assert!(
        healthy_lock.exists(),
        "the successful shard was swept twice"
    );
    assert!(
        !busy_lock.exists(),
        "the previously locked shard was skipped"
    );
}

#[test]
fn test_handle_gc_with_max_age() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let resp = daemon.handle_gc(&GcRequest::explicit_age(24));
    assert!(resp.ok);
    assert_eq!(resp.evicted, Some(0));
    let breakdown = resp.gc.unwrap();
    assert_eq!(breakdown.mode, GcRequestMode::ExplicitAge);
    assert_eq!(breakdown.duplicate.entries_evicted, 0);
    assert_eq!(breakdown.size.entries_evicted, 0);
}

#[test]
fn explicit_age_request_without_hours_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let resp = daemon.handle_gc(&GcRequest {
        max_age_hours: None,
        mode: GcRequestMode::ExplicitAge,
        effective_max_age_hours: None,
    });
    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("missing max_age_hours")
    );
}

#[test]
fn automatic_request_without_effective_age_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    let resp = daemon.handle_gc(&GcRequest {
        max_age_hours: None,
        mode: GcRequestMode::Automatic,
        effective_max_age_hours: None,
    });
    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("missing effective_max_age_hours")
    );
}

#[test]
fn test_handle_gc_evicts_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());

    // Create a source file outside the store (put() copies it in)
    let src_file = dir.path().join("big.rlib");
    std::fs::write(&src_file, vec![0u8; 200]).unwrap();

    let store = Store::open(&config).unwrap();
    store
        .put(
            "testkey",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file.clone(), "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&src_file);
    assert!(store.contains("testkey"));
    assert!(store.total_size().unwrap() >= 200);
    // Age past the active-pin grace so eviction can claim it (a just-put
    // entry is "recently accessed" and pinned — kunobi-ninja/kache#326).
    store.set_last_accessed_for_test("testkey", "-1 hour");
    drop(store);

    // Now set max_size below the entry size so eviction triggers
    config.max_size = 100;

    let daemon = Daemon::new(config);
    let stats = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Requested,
        )
        .unwrap();
    assert!(
        stats.total.entries_evicted > 0,
        "should have evicted at least 1 entry"
    );
}

/// kunobi-ninja/kache#1126: the daemon sweep removes stale key locks and
/// records the housekeeping counts.
#[test]
fn automatic_gc_runs_store_housekeeping_and_records_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());

    // Two stale key locks with no entry, one claimed just now.
    std::fs::create_dir_all(config.store_dir()).unwrap();
    let lock_path = |seed: u8| {
        config
            .store_dir()
            .join(format!("{}.lock", blake3::hash(&[seed]).to_hex()))
    };
    for seed in [1, 2, 3] {
        std::fs::write(lock_path(seed), b"1").unwrap();
    }
    for seed in [1, 2] {
        std::fs::OpenOptions::new()
            .write(true)
            .open(lock_path(seed))
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(7200))
            .unwrap();
    }

    // One scheduler flight nobody has held for two hours, one taken just now.
    let flights = config.cache_dir.join("scheduler/flights");
    std::fs::create_dir_all(&flights).unwrap();
    let flight = |seed: u8| flights.join(blake3::hash(&[seed]).to_hex().as_str());
    std::fs::write(flight(1), b"1").unwrap();
    std::fs::write(flight(2), b"1").unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(flight(1))
        .unwrap()
        .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(7200))
        .unwrap();

    let daemon = Daemon::new(config.clone());
    let report = daemon
        .run_gc(GcPolicy::Automatic { max_age_hours: 0 }, GcDriver::Periodic)
        .unwrap();
    assert_eq!(
        report.total.housekeeping,
        Some(crate::store::HousekeepingStats {
            key_locks_removed: 2,
            key_locks_remaining: 1,
            predictions_pruned: 0,
            file_hashes_pruned: 0,
            flights_removed: 1,
            flights_remaining: 1,
        })
    );
    assert!(!lock_path(1).exists());
    assert!(!lock_path(2).exists());
    assert!(lock_path(3).exists());
    assert!(!flight(1).exists());
    assert!(flight(2).exists());
    let recorded = crate::report::read_gc_stats(&config.cache_dir).expect("run recorded");
    assert_eq!(recorded.key_locks_removed, Some(2));
    assert_eq!(recorded.key_locks_remaining, Some(1));
    assert_eq!(recorded.predictions_pruned, Some(0));
    assert_eq!(recorded.file_hashes_pruned, Some(0));
}

/// kunobi-ninja/kache#711: automatic GC applies configured age retention
/// even while the store is below its size budget.
#[test]
fn automatic_gc_applies_configured_max_age_even_under_size_budget() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1024 * 1024 * 1024;
    config.gc_max_age_hours = 1;

    let src_file = dir.path().join("stale.rlib");
    std::fs::write(&src_file, vec![0u8; 32]).unwrap();
    let store = Store::open(&config).unwrap();
    store
        .put(
            "stale_key",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file.clone(), "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&src_file);
    store.set_last_accessed_for_test("stale_key", "-2 hours");
    drop(store);

    let daemon = Daemon::new(config);
    let stats = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Requested,
        )
        .unwrap();
    assert_eq!(stats.total.entries_evicted, 1);
    let store = Store::open(&daemon.config).unwrap();
    assert!(!store.contains("stale_key"));
}

#[test]
fn automatic_gc_skips_age_eviction_when_max_age_hours_is_zero() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1024 * 1024 * 1024;
    config.gc_max_age_hours = 0;

    let src_file = dir.path().join("stale.rlib");
    std::fs::write(&src_file, vec![0u8; 32]).unwrap();
    let store = Store::open(&config).unwrap();
    store
        .put(
            "stale_key",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file, "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.set_last_accessed_for_test("stale_key", "-2 hours");
    drop(store);

    let daemon = Daemon::new(config);
    let stats = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Requested,
        )
        .unwrap();
    assert_eq!(stats.total.entries_evicted, 0);
    let store = Store::open(&daemon.config).unwrap();
    assert!(store.contains("stale_key"));
}

#[test]
fn manual_automatic_gc_sends_effective_age_and_runs_age_before_size() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1_000; // physical 1,200; size target 900
    config.gc_max_age_hours = 0; // daemon startup policy differs from request

    let old_file = dir.path().join("old.rlib");
    let fresh_file = dir.path().join("fresh.rlib");
    std::fs::write(&old_file, vec![b'o'; 400]).unwrap();
    std::fs::write(&fresh_file, vec![b'f'; 800]).unwrap();
    let store = Store::open(&config).unwrap();
    store
        .put(
            "old_valuable",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(old_file.clone(), "old.rlib".into())],
            "",
            "",
        )
        .unwrap();
    for _ in 0..1_000 {
        assert!(store.get("old_valuable").unwrap().is_some());
    }
    store
        .put(
            "fresh_cheap",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(fresh_file.clone(), "fresh.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&old_file);
    store.remove_clone_for_test(&fresh_file);
    store.set_last_accessed_for_test("old_valuable", "-2 hours");
    store.set_last_accessed_for_test("fresh_cheap", "-2 minutes");
    drop(store);

    let daemon = Daemon::new(config);
    let resp = daemon.handle_gc(&GcRequest::automatic(1));
    assert!(resp.ok);
    assert_eq!(resp.evicted, Some(1));
    let breakdown = resp.gc.expect("new daemon returns policy breakdown");
    assert_eq!(breakdown.mode, GcRequestMode::Automatic);
    assert_eq!(breakdown.age.entries_evicted, 1);
    assert_eq!(breakdown.size.entries_evicted, 0);

    let store = Store::open(&daemon.config).unwrap();
    assert!(!store.contains("old_valuable"));
    assert!(store.contains("fresh_cheap"));
}

#[test]
fn test_upload_triggered_eviction_respects_gc_lock() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 100;

    let src_file = dir.path().join("big.rlib");
    std::fs::write(&src_file, vec![0u8; 200]).unwrap();

    let store = Store::open(&config).unwrap();
    store
        .put(
            "upload_evict_key",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file.clone(), "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&src_file);
    // Age past the active-pin grace so eviction can claim it
    // (kunobi-ninja/kache#326).
    store.set_last_accessed_for_test("upload_evict_key", "-1 hour");

    let gc_lock = store.try_gc_lock().unwrap().expect("gc lock");
    let daemon = Daemon::new(config);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(
        store.contains("upload_evict_key"),
        "upload-triggered eviction must skip while gc.lock is held"
    );

    drop(gc_lock);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(
        !store.contains("upload_evict_key"),
        "eviction should run once gc.lock is available"
    );
}

/// Upload-triggered eviction is a GC driver too: without a record, the
/// evictions it makes (and the ones it fails) never reach gc_stats.json.
#[test]
fn upload_triggered_eviction_records_its_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 100;

    let src_file = dir.path().join("big.rlib");
    std::fs::write(&src_file, vec![0u8; 200]).unwrap();
    let store = Store::open(&config).unwrap();
    store
        .put(
            "upload_evict_key",
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file.clone(), "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&src_file);
    store.set_last_accessed_for_test("upload_evict_key", "-1 hour");

    Daemon::new(config).sweep_under_size_pressure().unwrap();

    let recorded = crate::report::read_gc_stats(dir.path()).expect("gc_stats.json written");
    assert_eq!(recorded.source, "daemon");
    assert_eq!(recorded.entries_evicted, 1);
}

/// Store an idle `size`-byte entry for the upload-eviction tests; with
/// `retained`, a target directory still hardlinks its blob.
fn put_upload_evict_entry(
    store: &Store,
    dir: &std::path::Path,
    key: &str,
    size: usize,
    retained: bool,
) {
    let src_file = dir.join(format!("{key}.rlib"));
    std::fs::write(&src_file, &key.repeat(size)[..size]).unwrap();
    store
        .put(
            key,
            "testcrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file.clone(), "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    store.remove_clone_for_test(&src_file);
    // A retained entry is one a build is using: no sweep may evict it
    // yet, so it keeps the store over budget.
    let last_used = if retained { "+0 seconds" } else { "-1 hour" };
    store.set_last_accessed_for_test(key, last_used);
}

#[test]
#[cfg(unix)]
fn disk_pressure_reaches_main_and_shards_below_budget_and_respects_locks_and_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    config.max_size = u64::MAX;
    let main = Store::open(&config).unwrap();
    let _volume = kache_fs::testutil::VolumeUsageGuard::new(
        dir.path(),
        Some(kache_fs::VolumeUsage {
            total: 1000,
            free: 10,
        }),
    );
    config.auto_recover_min_free_bytes = 100;
    let (shard_config, shard) = add_budgeted_shard(&mut config, dir.path(), "shard", u64::MAX);
    put_upload_evict_entry(&main, dir.path(), "main_old", 200, false);
    put_upload_evict_entry(&main, dir.path(), "main_recent", 200, true);
    put_upload_evict_entry(&shard, dir.path(), "shard_old", 200, false);
    let held = shard.try_gc_lock().unwrap().unwrap();
    let daemon = Daemon::new(config.clone());
    daemon.sweep_under_size_pressure().unwrap();
    assert!(!main.contains("main_old"));
    assert!(main.contains("main_recent"));
    assert!(shard.contains("shard_old"));
    assert!(!crate::disk_recovery::wanted(&config));
    assert!(crate::disk_recovery::wanted(&shard_config));
    let report = crate::report::read_gc_stats(&config.cache_dir).unwrap();
    assert_eq!(report.entries_evicted, 1);
    assert_eq!(report.entries_pinned, 1);
    drop(held);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(!shard.contains("shard_old"));
    put_upload_evict_entry(&main, dir.path(), "later", 200, false);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(
        main.contains("later"),
        "the persistent recovery interval holds"
    );
}

/// Hardlink `key`'s blob into a stand-in target directory, which then
/// holds its blocks.
fn hold_in_target_dir(store: &Store, dir: &std::path::Path, key: &str) {
    let meta = store.get(key).unwrap().unwrap();
    std::fs::hard_link(
        store.blob_path(&meta.files[0].hash),
        dir.join(format!("{key}-target.rlib")),
    )
    .unwrap();
    store.set_last_accessed_for_test(key, "-1 hour");
}

/// Bytes target directories hold are not pressure: a hint sweeps, finds
/// them held, evicts nothing else, and leaves no backoff to wait out
/// (#1206). It used to evict every other entry and back off.
#[test]
fn a_gc_hint_leaves_bytes_held_by_target_directories_alone() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    for i in 0..6 {
        let key = format!("held_{i}");
        put_upload_evict_entry(&store, dir.path(), &key, 200, false);
        hold_in_target_dir(&store, dir.path(), &key);
    }
    put_upload_evict_entry(&store, dir.path(), "evictable", 50, false);

    let daemon = Daemon::new(config.clone());
    assert!(daemon.handle_request_sync(&Request::GcHint).ok);
    assert!(store.contains("evictable") && store.contains("held_0"));
    let stats = crate::report::read_gc_stats(dir.path()).unwrap();
    assert_eq!(stats.entries_evicted, 0);
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        Some(0),
        "the held bytes are on record, with nothing to back off from"
    );
    assert!(!crate::wrapper::auto_gc_sweep_due(
        &config,
        store.physical_size().unwrap()
    ));
}

/// An automatic sweep starts from the held figure the last sweep recorded,
/// or from none: the first sweep, and every one once that figure is six
/// hours old, is due on the store's full size. Its probe then measures the
/// held bytes again: a store whose own part fits under `max_size` gives
/// nothing back, however far the full size is over the trigger.
#[test]
fn a_sweep_due_without_a_recent_held_figure_evicts_nothing_from_a_store_that_fits() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    for i in 0..6 {
        let key = format!("held_{i}");
        put_upload_evict_entry(&store, dir.path(), &key, 100, false);
        hold_in_target_dir(&store, dir.path(), &key);
    }
    put_upload_evict_entry(&store, dir.path(), "a", 500, false);
    put_upload_evict_entry(&store, dir.path(), "b", 450, false);
    // 1,550 bytes, 600 of them held: 950 of the store's own.
    let size = store.physical_size().unwrap();
    assert_eq!(size, 1550);
    assert!(
        crate::wrapper::auto_gc_sweep_due(&config, size),
        "no held figure on record yet"
    );

    let daemon = Daemon::new(config.clone());
    daemon.sweep_under_size_pressure().unwrap();
    assert!(store.contains("a") && store.contains("b"), "first sweep");
    assert!(!crate::wrapper::auto_gc_sweep_due(&config, size));

    crate::wrapper::age_auto_gc_record_for_test(dir.path(), 6 * 3600 + 1);
    assert!(
        crate::wrapper::auto_gc_sweep_due(&config, size),
        "the held figure has expired"
    );
    daemon.sweep_under_size_pressure().unwrap();
    assert!(
        store.contains("a") && store.contains("b"),
        "after six hours"
    );
    assert!(!crate::wrapper::auto_gc_sweep_due(&config, size));
}

/// Every upload used to start another full sweep of a store the last
/// sweep had already failed to bring under budget.
#[test]
fn upload_triggered_eviction_waits_out_the_auto_gc_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    for i in 0..6 {
        put_upload_evict_entry(&store, dir.path(), &format!("retained_{i}"), 200, true);
    }
    put_upload_evict_entry(&store, dir.path(), "evictable", 50, false);

    let daemon = Daemon::new(config.clone());
    daemon.sweep_under_size_pressure().unwrap();
    assert!(!store.contains("evictable"));
    assert!(store.contains("retained_0"));
    assert!(
        dir.path().join("auto-gc-backoff.json").exists(),
        "a sweep that leaves the store over budget records a backoff"
    );

    // Growth inside the slack: nothing a sweep could not already free.
    put_upload_evict_entry(&store, dir.path(), "next", 50, false);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(
        store.contains("next"),
        "the next upload must not sweep again during the backoff"
    );
}

/// The post-upload check used to start at 100% of `max_size` while the
/// wrapper waited for 110%, so the two alternated on a store in between.
#[test]
fn upload_triggered_eviction_starts_one_byte_above_the_shared_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    put_upload_evict_entry(&store, dir.path(), "at_the_trigger", 1100, false);
    assert_eq!(store.physical_size().unwrap(), 1100);
    assert!(!crate::wrapper::auto_gc_sweep_due(&config, 1100));

    let daemon = Daemon::new(config.clone());
    daemon.sweep_under_size_pressure().unwrap();
    assert!(store.contains("at_the_trigger"));
    assert!(crate::report::read_gc_stats(dir.path()).is_none());

    put_upload_evict_entry(&store, dir.path(), "x", 1, false);
    assert_eq!(store.physical_size().unwrap(), 1101);
    assert!(crate::wrapper::auto_gc_sweep_due(&config, 1101));
    daemon.sweep_under_size_pressure().unwrap();
    assert!(!store.contains("at_the_trigger"));
    assert!(crate::report::read_gc_stats(dir.path()).is_some());
}

/// Add a `[cache.volumes]` shard with its own `budget` to `config`, and
/// open its store, which gives it the index GC looks for.
fn add_budgeted_shard(
    config: &mut Config,
    dir: &std::path::Path,
    name: &str,
    budget: u64,
) -> (Config, Store) {
    let shard = crate::config::VolumeStore {
        volume: format!("/mnt/{name}/"),
        store: dir.join(name),
        max_size: Some(budget),
    };
    let shard_config = config.for_volume_store(&shard, |_| None);
    config.volume_stores.push(shard);
    let store = Store::open(&shard_config).unwrap();
    (shard_config, store)
}

/// kunobi-ninja/kache#974: shards used to grow without a budget, since
/// GC only ever saw the main store.
#[test]
fn requested_and_periodic_gc_sweep_a_shard_over_its_own_budget() {
    for driver in [GcDriver::Periodic, GcDriver::Requested] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(&dir.path().join("main"));
        config.max_size = 1_000_000;
        let main = Store::open(&config).unwrap();
        put_upload_evict_entry(&main, dir.path(), "main_entry", 1200, false);
        let (over_config, over) = add_budgeted_shard(&mut config, dir.path(), "over", 1000);
        put_upload_evict_entry(&over, dir.path(), "over_a", 600, false);
        put_upload_evict_entry(&over, dir.path(), "over_b", 600, false);
        let (_, under) = add_budgeted_shard(&mut config, dir.path(), "under", 1_000_000);
        put_upload_evict_entry(&under, dir.path(), "under_entry", 1200, false);

        let report = Daemon::new(config)
            .run_gc(GcPolicy::Automatic { max_age_hours: 0 }, driver)
            .unwrap();
        assert_eq!(over.physical_size().unwrap(), 600, "{driver:?}");
        assert!(under.contains("under_entry"), "{driver:?}");
        assert!(main.contains("main_entry"), "{driver:?}");
        assert_eq!(
            report.total.entries_evicted, 0,
            "the report is the main store's"
        );
        let recorded = crate::report::read_gc_stats(&over_config.cache_dir)
            .expect("the shard's run is recorded in the shard");
        assert_eq!(recorded.entries_evicted, 1, "{driver:?}");
    }
}

#[test]
fn explicit_age_gc_reaches_shards_too() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    let (_, shard) = add_budgeted_shard(&mut config, dir.path(), "shard", 1_000_000);
    put_upload_evict_entry(&shard, dir.path(), "stale", 10, false);
    shard.set_last_accessed_for_test("stale", "-48 hours");
    put_upload_evict_entry(&shard, dir.path(), "fresh", 10, false);

    Daemon::new(config)
        .run_gc(GcPolicy::ExplicitAge { hours: 24 }, GcDriver::Requested)
        .unwrap();
    assert!(!shard.contains("stale"));
    assert!(shard.contains("fresh"));
}

/// Each store has its own gc.lock: a busy main store does not stop the
/// shards from being swept, and a busy shard is left to its holder.
#[test]
fn gc_takes_each_stores_lock_on_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    let (_, shard) = add_budgeted_shard(&mut config, dir.path(), "shard", 1000);
    put_upload_evict_entry(&shard, dir.path(), "shard_entry", 1200, false);
    let main = Store::open(&config).unwrap();
    let _main_lock = main.try_gc_lock().unwrap().expect("gc lock");
    let shard_lock = shard.try_gc_lock().unwrap().expect("gc lock");
    let daemon = Daemon::new(config);
    let policy = GcPolicy::Automatic { max_age_hours: 0 };

    let report = daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert!(report.total.skipped);
    assert!(shard.contains("shard_entry"), "the shard's lock is held");

    drop(shard_lock);
    let report = daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert!(report.total.skipped);
    assert!(!shard.contains("shard_entry"), "only the main lock is held");
}

#[test]
fn gc_skips_a_missing_shard_and_still_sweeps_the_main_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    config.max_size = 1000;
    let main = Store::open(&config).unwrap();
    let missing = dir.path().join("unmounted");
    config.volume_stores = vec![crate::config::VolumeStore {
        volume: "/mnt/unmounted/".into(),
        store: missing.clone(),
        max_size: None,
    }];
    let daemon = Daemon::new(config);

    put_upload_evict_entry(&main, dir.path(), "main_a", 600, false);
    put_upload_evict_entry(&main, dir.path(), "main_b", 600, false);
    let report = daemon
        .run_gc(
            GcPolicy::Automatic { max_age_hours: 0 },
            GcDriver::Requested,
        )
        .unwrap();
    assert_eq!(report.total.entries_evicted, 1);

    put_upload_evict_entry(&main, dir.path(), "main_c", 600, false);
    daemon.sweep_under_size_pressure().unwrap();
    assert_eq!(main.physical_size().unwrap(), 600);
    assert!(!missing.exists(), "GC must not create a shard it skips");
}

/// The post-upload check and wrapper hints size each shard against its
/// own budget, and a shard's held bytes and backoff stay in that shard.
#[test]
fn size_pressure_sweeps_each_shard_with_its_own_budget_and_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    config.max_size = 1_000_000;
    let main = Store::open(&config).unwrap();
    put_upload_evict_entry(&main, dir.path(), "main_entry", 1200, false);
    let (_, over) = add_budgeted_shard(&mut config, dir.path(), "over", 1000);
    put_upload_evict_entry(&over, dir.path(), "over_a", 600, false);
    put_upload_evict_entry(&over, dir.path(), "over_b", 600, false);
    let (held_config, held) = add_budgeted_shard(&mut config, dir.path(), "held", 1000);
    for i in 0..6 {
        let key = format!("held_{i}");
        put_upload_evict_entry(&held, dir.path(), &key, 200, false);
        hold_in_target_dir(&held, dir.path(), &key);
    }
    put_upload_evict_entry(&held, dir.path(), "evictable", 50, false);
    let daemon = Daemon::new(config.clone());

    daemon.sweep_under_size_pressure().unwrap();
    assert_eq!(over.physical_size().unwrap(), 600);
    assert!(main.contains("main_entry"));
    assert!(held.contains("evictable") && held.contains("held_0"));
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(&held_config.cache_dir),
        Some(0),
        "the shard's held bytes are on record in the shard"
    );
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(&config.cache_dir),
        None
    );
    assert!(!crate::wrapper::auto_gc_sweep_due(
        &held_config,
        held.physical_size().unwrap()
    ));
}

#[test]
fn size_pressure_leaves_a_shard_whose_gc_lock_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(&dir.path().join("main"));
    let (_, shard) = add_budgeted_shard(&mut config, dir.path(), "shard", 1000);
    put_upload_evict_entry(&shard, dir.path(), "shard_entry", 1200, false);
    let held = shard.try_gc_lock().unwrap().expect("gc lock");

    let daemon = Daemon::new(config);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(shard.contains("shard_entry"));
    drop(held);
    daemon.sweep_under_size_pressure().unwrap();
    assert!(!shard.contains("shard_entry"));
}

#[test]
fn upload_triggered_eviction_clears_the_backoff_once_the_store_fits() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    put_upload_evict_entry(&store, dir.path(), "evictable", 1200, false);
    crate::wrapper::record_auto_gc_outcome(&config, 1200, 0);
    crate::wrapper::expire_auto_gc_backoff_for_test(dir.path());

    Daemon::new(config).sweep_under_size_pressure().unwrap();
    assert!(!store.contains("evictable"));
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        None
    );
}

#[test]
fn gc_hints_coalesce_while_a_sweep_is_pending() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    assert!(daemon.claim_gc_hint());
    assert!(!daemon.claim_gc_hint(), "a pending sweep covers this hint");
    daemon.run_hinted_sweep();
    assert!(
        daemon.claim_gc_hint(),
        "a finished sweep releases the claim"
    );
}

#[test]
fn delegated_gc_uses_the_invocation_budget_without_changing_daemon_policy() {
    let dir = tempfile::tempdir().unwrap();
    let mut startup = test_config(dir.path());
    startup.auto_gc = false;
    startup.max_size = 10_000;
    let mut invocation = startup.clone();
    invocation.auto_gc = true;
    invocation.max_size = 1_000;
    let store = Store::open(&invocation).unwrap();
    put_upload_evict_entry(&store, dir.path(), "evictable", 1_200, false);

    let daemon = Daemon::new(startup);
    daemon
        .sweep_invocation_under_size_pressure(&invocation)
        .unwrap();
    assert!(!store.contains("evictable"));
    assert!(store.physical_size().unwrap() <= 1_000);
    assert!(!daemon.config.auto_gc);
    assert_eq!(daemon.config.max_size, 10_000);
}

#[test]
fn a_gc_hint_sweeps_under_size_pressure_and_honours_the_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    for i in 0..6 {
        put_upload_evict_entry(&store, dir.path(), &format!("retained_{i}"), 200, true);
    }
    put_upload_evict_entry(&store, dir.path(), "evictable", 50, false);

    let daemon = Daemon::new(config);
    assert!(daemon.handle_request_sync(&Request::GcHint).ok);
    assert!(!store.contains("evictable"));
    assert_eq!(
        crate::report::read_gc_stats(dir.path()).unwrap().source,
        "daemon"
    );
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        Some(600),
        "a hinted sweep that leaves the store over budget records the backoff"
    );

    put_upload_evict_entry(&store, dir.path(), "next", 50, false);
    assert!(daemon.handle_request_sync(&Request::GcHint).ok);
    assert!(
        store.contains("next"),
        "a hint during the backoff is a no-op"
    );

    crate::wrapper::expire_auto_gc_backoff_for_test(dir.path());
    assert!(daemon.handle_request_sync(&Request::GcHint).ok);
    assert!(!store.contains("next"));
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        Some(1200)
    );
}

#[test]
fn a_gc_hint_does_nothing_at_the_trigger_and_clears_the_backoff_once_the_store_fits() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    put_upload_evict_entry(&store, dir.path(), "at_the_trigger", 1100, false);
    let daemon = Daemon::new(config.clone());
    assert!(daemon.handle_request_sync(&Request::GcHint).ok);
    assert!(store.contains("at_the_trigger"));

    put_upload_evict_entry(&store, dir.path(), "x", 1, false);
    crate::wrapper::record_auto_gc_outcome(&config, 1101, 0);
    crate::wrapper::expire_auto_gc_backoff_for_test(dir.path());
    assert!(daemon.handle_request_sync(&Request::GcHint).ok);
    assert!(!store.contains("at_the_trigger"));
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        None
    );
}

#[test]
fn gc_hint_wire_name_and_ack_timeout_are_pinned() {
    assert_eq!(
        serde_json::to_string(&Request::GcHint).unwrap(),
        "\"gc_hint\""
    );
    assert!(Request::GcHint.is_build_activity());
    assert_eq!(GC_HINT_ACK_TIMEOUT, Duration::from_millis(500));
}

#[test]
fn a_gc_hint_counts_as_accepted_only_on_an_ok_reply() {
    assert!(gc_hint_accepted(Ok("{\"ok\":true}\n".into())));
    // A daemon from before the hint rejects the unknown request.
    assert!(!gc_hint_accepted(Ok(
        "{\"ok\":false,\"error\":\"invalid request\"}\n".into()
    )));
    assert!(!gc_hint_accepted(Ok("not json".into())));
    assert!(!gc_hint_accepted(Err(anyhow::anyhow!("timed out"))));
}

#[test]
fn send_gc_hint_reports_no_daemon_without_starting_one() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    assert!(!send_gc_hint(&config));
    assert!(!crate::transport::is_reachable(&config.socket_path()));
}

/// The daemon acknowledges the hint before it sweeps, then sweeps off the
/// connection.
#[tokio::test]
async fn send_gc_hint_is_acknowledged_and_the_daemon_sweeps() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    let store = Store::open(&config).unwrap();
    put_upload_evict_entry(&store, dir.path(), "evictable", 1200, false);

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
            .await
            .expect("handle_connection");
    });

    let cfg = config.clone();
    let accepted = tokio::task::spawn_blocking(move || send_gc_hint(&cfg))
        .await
        .unwrap();
    assert!(accepted);
    // Bounded: if no hint ever reached the socket, `accept` would wait
    // forever and the test would hang instead of failing.
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("the daemon never received the hint")
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while store.contains("evictable") {
        assert!(Instant::now() < deadline, "the hinted sweep never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Entries for the periodic-sweep tests: a store over budget on retained
/// bytes, one entry past the age policy and one idle entry a size pass
/// would evict.
fn seed_periodic_gc_store(config: &Config, dir: &Path) -> Store {
    let store = Store::open(config).unwrap();
    for i in 0..6 {
        put_upload_evict_entry(&store, dir, &format!("retained_{i}"), 200, true);
    }
    put_upload_evict_entry(&store, dir, "old", 50, false);
    store.set_last_accessed_for_test("old", "-48 hours");
    put_upload_evict_entry(&store, dir, "idle", 50, false);
    store
}

/// Age eviction is retention policy, not size pressure: it stays on the
/// timer while the size pass waits out the shared backoff.
#[test]
fn periodic_gc_skips_its_size_pass_under_the_backoff_and_still_expires_by_age() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = seed_periodic_gc_store(&config, dir.path());
    crate::wrapper::record_auto_gc_outcome(&config, store.physical_size().unwrap(), 0);

    let daemon = Daemon::new(config);
    let policy = GcPolicy::Automatic { max_age_hours: 24 };
    let report = daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert_eq!(report.age.entries_evicted, 1);
    assert_eq!(report.size.entries_evicted, 0);
    assert!(!store.contains("old"));
    assert!(
        store.contains("idle"),
        "the size pass waits out the backoff"
    );

    // `kache gc` ignores the backoff and leaves it as it found it.
    let report = daemon.run_gc(policy, GcDriver::Requested).unwrap();
    assert_eq!(report.size.entries_evicted, 1);
    assert!(!store.contains("idle"));
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        Some(600)
    );
}

#[test]
fn periodic_gc_records_where_its_size_pass_left_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = seed_periodic_gc_store(&config, dir.path());

    let daemon = Daemon::new(config.clone());
    let policy = GcPolicy::Automatic { max_age_hours: 0 };
    let report = daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert_eq!(report.size.entries_evicted, 2);
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        Some(600),
        "the retained entries keep the store over budget"
    );

    crate::wrapper::expire_auto_gc_backoff_for_test(dir.path());
    daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        Some(1200)
    );

    // The builds finish with the retained entries: the next due sweep
    // fits the store.
    for i in 0..6 {
        store.set_last_accessed_for_test(&format!("retained_{i}"), "-1 hour");
    }
    crate::wrapper::expire_auto_gc_backoff_for_test(dir.path());
    daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert!(store.physical_size().unwrap() <= 900);
    assert_eq!(
        crate::wrapper::auto_gc_backoff_interval_for_test(dir.path()),
        None
    );
}

#[test]
fn periodic_gc_size_pass_starts_one_byte_above_the_shared_trigger() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.max_size = 1000;
    let store = Store::open(&config).unwrap();
    put_upload_evict_entry(&store, dir.path(), "at_the_trigger", 1100, false);

    let daemon = Daemon::new(config);
    let policy = GcPolicy::Automatic { max_age_hours: 0 };
    let report = daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert_eq!(report.size.entries_evicted, 0);
    assert!(store.contains("at_the_trigger"));

    put_upload_evict_entry(&store, dir.path(), "x", 1, false);
    let report = daemon.run_gc(policy, GcDriver::Periodic).unwrap();
    assert!(report.size.entries_evicted >= 1);
    assert!(!store.contains("at_the_trigger"));
}

#[test]
fn test_handle_request_sync_dispatches_gc() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let req = Request::Gc(GcRequest::automatic(daemon.config.gc_max_age_hours));
    let resp = daemon.handle_request_sync(&req);
    assert!(resp.ok);
    assert_eq!(resp.evicted, Some(0));
}

/// #281: the blocking handlers are dispatched through `offload`, which must
/// return the handler's own response unchanged.
#[tokio::test]
async fn offload_returns_the_handler_response() {
    let resp = offload(Response::ok).await;
    assert!(resp.ok);
}

/// #281: a panic inside an offloaded handler must surface as an error
/// response, not unwind and tear down the connection task.
#[tokio::test]
async fn offload_maps_a_handler_panic_to_an_error_response() {
    let resp = offload(|| panic!("handler boom")).await;
    assert!(!resp.ok, "a panicking handler must yield an error response");
    assert!(
        resp.error
            .as_deref()
            .unwrap_or_default()
            .contains("task failed"),
        "error should explain the handler task failed, got {:?}",
        resp.error
    );
}

#[test]
fn test_handle_request_sync_rejects_upload() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let req = Request::Upload(UploadJob {
        key: "k".into(),
        entry_dir: "/tmp".into(),
        crate_name: String::new(),
        client_epoch: 0,
        client_version: None,
    });
    let resp = daemon.handle_request_sync(&req);
    assert!(!resp.ok);
    assert!(resp.error.as_deref().unwrap().contains("async"));
}

#[test]
fn test_handle_request_sync_rejects_remote_check() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let req = Request::RemoteCheck(RemoteCheckRequest {
        key: "k".into(),
        entry_dir: "/tmp".into(),
        crate_name: String::new(),
        deadline_ms: None,
        shard_dir: None,
    });
    let resp = daemon.handle_request_sync(&req);
    assert!(!resp.ok);
    assert!(resp.error.as_deref().unwrap().contains("async"));
}

#[tokio::test]
async fn test_handle_upload_no_remote() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let daemon = Arc::new(Daemon::new(config));

    let job = UploadJob {
        key: test_cache_key("no-remote-upload"),
        entry_dir: "/tmp".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    let resp = daemon.handle_upload(&job).await;
    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("no remote configured")
    );
}

#[tokio::test]
async fn test_handle_remote_check_rejects_invalid_crate_name() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);
    let invalid_crate = RemoteCheckRequest {
        entry_dir: "/unused".into(),
        key: test_cache_key("invalid-remote-crate"),
        crate_name: "../escape".into(),
        deadline_ms: None,
        shard_dir: None,
    };
    let resp = daemon.handle_remote_check(&invalid_crate).await;
    assert!(!resp.ok);
    assert_eq!(resp.error.as_deref(), Some("invalid crate name"));
}

#[tokio::test]
async fn test_handle_upload_remote_readonly() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote_readonly = true;
    let daemon = Arc::new(Daemon::new(config));

    let job = UploadJob {
        key: test_cache_key("readonly-upload"),
        entry_dir: "/tmp".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    let resp = daemon.handle_upload(&job).await;
    assert!(resp.ok);
    assert!(resp.error.is_none());

    let resp_do = daemon.do_upload(&job).await;
    assert!(resp_do.ok);
    assert!(resp_do.error.is_none());
}

#[test]
fn a_rate_limited_warning_reopens_after_its_window() {
    let start = Instant::now();
    let every = Duration::from_secs(300);
    let mut last = None;
    assert!(warn_window_open(&mut last, start, every));
    assert!(!warn_window_open(
        &mut last,
        start + every - Duration::from_secs(1),
        every
    ));
    assert!(warn_window_open(&mut last, start + every, every));
    assert!(!warn_window_open(&mut last, start + every, every));
}

/// A writable build's uploads that reach a read-only daemon are still
/// acknowledged and skipped. The first skip warns; later ones in the window
/// do not. (Capturing the log races other tests over tracing's callsite
/// cache, so this reads the window the warning claims.)
#[tokio::test]
async fn a_read_only_daemon_warns_once_about_skipped_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.remote_readonly = true;
    let jobs: Vec<UploadJob> = ["first-readonly-skip", "second-readonly-skip"]
        .into_iter()
        .map(|label| UploadJob {
            key: test_cache_key(label),
            entry_dir: "/tmp".into(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        })
        .collect();

    // A live request, then startup replay of queued intents.
    for replay in [false, true] {
        let daemon = Arc::new(Daemon::new(config.clone()));
        let mut first_warning = None;
        for job in &jobs {
            let response = if replay {
                daemon.do_upload(job).await
            } else {
                daemon.handle_upload(job).await
            };
            assert!(response.ok && response.error.is_none(), "{response:?}");
            let warned_at = *daemon.readonly_skip_warned.lock().unwrap();
            assert!(warned_at.is_some(), "replay={replay}: a skip must warn");
            assert!(
                first_warning.is_none() || first_warning == warned_at,
                "replay={replay}: a second skip in the window warned again"
            );
            first_warning = warned_at;
        }
    }
    let message = readonly_upload_skip_message();
    assert!(message.contains("kache daemon restart"), "{message}");
}

/// Stats carry whether the daemon skips uploads, so `kache stats` can warn
/// a writable process. A daemon from before the field reads as unknown.
#[test]
fn stats_carry_the_daemon_write_mode() {
    let dir = tempfile::tempdir().unwrap();
    let provenance = crate::config::ConfigFileProvenance {
        path: dir.path().join("config.toml"),
        fingerprint: "fingerprint".to_string(),
    };
    let mut config = test_config(dir.path());
    for readonly in [true, false] {
        config.remote_readonly = readonly;
        let captured = effective_config(&config, &provenance);
        assert_eq!(captured.remote_readonly, Some(readonly));
    }
    let mut older = serde_json::to_value(effective_config(&config, &provenance)).unwrap();
    older.as_object_mut().unwrap().remove("remote_readonly");
    let older: EffectiveConfig = serde_json::from_value(older).unwrap();
    assert_eq!(older.remote_readonly, None);
}

/// `kache save-manifest` learns the daemon's write mode from one health
/// round trip; no daemon reads as unknown.
#[tokio::test]
async fn a_health_probe_reports_whether_the_daemon_skips_uploads() {
    for readonly in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path());
        config.remote_readonly = readonly;
        let socket = config.socket_path();
        std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
        let listener = bind_listener(&socket);
        let daemon = Arc::new(Daemon::new(config.clone()));
        let server = tokio::spawn(async move {
            let stream = listener.accept().await.unwrap();
            handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
                .await
                .unwrap();
        });
        let probed = tokio::task::spawn_blocking(move || daemon_remote_readonly(&config))
            .await
            .unwrap();
        assert_eq!(probed, Some(readonly));
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }

    let dir = tempfile::tempdir().unwrap();
    assert_eq!(daemon_remote_readonly(&test_config(dir.path())), None);
}

#[tokio::test]
async fn test_handle_remote_check_no_remote() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let daemon = Daemon::new(config);

    let key = test_cache_key("no-remote-check");
    let req = RemoteCheckRequest {
        entry_dir: daemon.entry_dir_for(&key).to_string_lossy().into_owned(),
        key,
        crate_name: "serde".into(),
        deadline_ms: None,
        shard_dir: None,
    };
    let resp = daemon.handle_remote_check(&req).await;
    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("no remote configured")
    );
}

#[test]
fn test_run_gc_returns_count() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let stats = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Requested,
        )
        .unwrap();
    assert_eq!(stats.total.entries_evicted, 0);
}

#[test]
fn gc_pinned_lower_bound_is_policy_aware() {
    assert_eq!(
        gc_entries_pinned_lower_bound(GcPolicy::ExplicitAge { hours: 24 }, 9, 2, 8),
        2
    );

    for (duplicate, age, size) in [(7, 2, 3), (2, 7, 3), (2, 3, 7)] {
        assert_eq!(
            gc_entries_pinned_lower_bound(
                GcPolicy::Automatic { max_age_hours: 24 },
                duplicate,
                age,
                size,
            ),
            7
        );
    }
    assert_eq!(
        gc_entries_pinned_lower_bound(GcPolicy::Automatic { max_age_hours: 0 }, 0, 0, 0,),
        0
    );
}

#[test]
fn test_run_gc_cleans_registered_incremental_dirs_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.clean_incremental = true;
    let incremental_dir = dir.path().join("workspace/target/debug/incremental");
    std::fs::create_dir_all(&incremental_dir).unwrap();
    std::fs::write(incremental_dir.join("junk"), b"tmp").unwrap();

    let store = Store::open(&config).unwrap();
    store.remember_incremental_dir(&incremental_dir).unwrap();
    drop(store);

    let daemon = Daemon::new(config.clone());
    let stats = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Requested,
        )
        .unwrap();
    assert_eq!(stats.total.entries_evicted, 0);
    assert!(!incremental_dir.exists());

    std::fs::create_dir_all(&incremental_dir).unwrap();
    std::fs::write(incremental_dir.join("junk"), b"tmp2").unwrap();

    let stats = daemon
        .run_gc(
            GcPolicy::Automatic {
                max_age_hours: daemon.config.gc_max_age_hours,
            },
            GcDriver::Requested,
        )
        .unwrap();
    assert_eq!(stats.total.entries_evicted, 0);
    assert!(incremental_dir.exists());
}

#[test]
fn clean_tool_version_caches_removes_only_old_tool_version_txt() {
    // Branch: old rustc/linker version-cache file cleanup.
    let dir = tempfile::tempdir().unwrap();
    let old_rustc = dir.path().join("rustc-ver-old.txt");
    let old_linker = dir.path().join("linker-ver-old.txt");
    let fresh_rustc = dir.path().join("rustc-ver-fresh.txt");
    let old_other = dir.path().join("other-ver-old.txt");
    for path in [&old_rustc, &old_linker, &fresh_rustc, &old_other] {
        std::fs::write(path, b"version").unwrap();
    }

    let old = filetime::FileTime::from_system_time(
        std::time::SystemTime::now() - Duration::from_secs(8 * 24 * 3600),
    );
    for path in [&old_rustc, &old_linker, &old_other] {
        filetime::set_file_mtime(path, old).unwrap();
    }

    Daemon::clean_tool_version_caches(dir.path());

    assert!(!old_rustc.exists());
    assert!(!old_linker.exists());
    assert!(fresh_rustc.exists());
    assert!(old_other.exists());
}

// ── Socket integration tests ─────────────────────────────────

#[tokio::test]
async fn test_socket_gc_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::Gc(GcRequest::automatic(daemon.config.gc_max_age_hours)),
    )
    .await;

    assert!(resp.ok);
    assert_eq!(resp.evicted, Some(0));
}

#[tokio::test]
async fn test_socket_remote_check_no_remote_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let key = test_cache_key("socket-no-remote-check");
    let entry_dir = config.store_dir().join(&key).to_string_lossy().into_owned();
    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::RemoteCheck(RemoteCheckRequest {
            key,
            entry_dir,
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: None,
        }),
    )
    .await;

    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("no remote configured")
    );
}

#[test]
fn test_send_request_to_nonexistent_socket() {
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("nonexistent.sock");

    let req = Request::Gc(GcRequest::automatic(0));
    let result = send_request_with_timeout(&socket_path, &req, Duration::from_secs(30));
    assert!(result.is_err());
}

#[test]
fn test_send_remote_check_unreachable_returns_none() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());

    // No daemon running — should return None gracefully
    let result = send_remote_check(&config, "some_key", Path::new("/tmp/test"), "unknown", None);
    assert!(result.is_none());
}

#[test]
fn remote_check_response_parser_handles_prefetched_error_and_malformed() {
    // Branch: remote-check response parse success/error/malformed arms.
    let hit = serde_json::to_string(&Response::found_prefetched(true, true)).unwrap();
    let result = remote_check_result_from_response_line(&hit).unwrap();
    assert!(result.found);
    assert!(result.prefetched);

    let plain_hit = serde_json::to_string(&Response::found(true)).unwrap();
    let result = remote_check_result_from_response_line(&plain_hit).unwrap();
    assert!(result.found);
    assert!(!result.prefetched);

    let err = serde_json::to_string(&Response::err("remote down")).unwrap();
    assert!(remote_check_result_from_response_line(&err).is_none());
    assert!(remote_check_result_from_response_line("{not json").is_none());
}

#[test]
fn test_response_constructors() {
    let ok = Response::ok();
    assert!(ok.ok && ok.evicted.is_none() && ok.error.is_none() && ok.found.is_none());
    assert!(ok.batch_results.is_none());

    let evicted = Response::ok_evicted(3);
    assert!(evicted.ok && evicted.evicted == Some(3));

    let found_true = Response::found(true);
    assert!(found_true.ok && found_true.found == Some(true));

    let found_false = Response::found(false);
    assert!(found_false.ok && found_false.found == Some(false));

    let batch = Response::ok_batch(vec![Response::found(true), Response::found(false)]);
    assert!(batch.ok && batch.batch_results.as_ref().unwrap().len() == 2);

    let err = Response::err("oops");
    assert!(!err.ok && err.error.as_deref() == Some("oops"));
}

// ── Stats protocol tests ─────────────────────────────────────

#[test]
fn test_stats_request_serde() {
    let req = Request::Stats(StatsRequest {
        include_entries: true,
        include_summaries: true,
        sort_by: Some("size".into()),
        event_hours: Some(48),
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    assert!(json.contains("\"stats\""));
    assert!(json.contains("\"include_entries\":true"));
    assert!(json.contains("\"include_summaries\":true"));
    assert!(json.contains("\"sort_by\":\"size\""));
    assert!(json.contains("\"event_hours\":48"));

    let mut old = serde_json::to_value(&req).unwrap();
    old.get_mut("stats")
        .and_then(serde_json::Value::as_object_mut)
        .unwrap()
        .remove("include_summaries");
    let parsed: Request = serde_json::from_value(old).unwrap();
    assert!(matches!(
        parsed,
        Request::Stats(StatsRequest {
            include_summaries: false,
            ..
        })
    ));
}

#[test]
fn test_stats_response_serde() {
    let stats = StatsResponse {
        stores: Vec::new(),
        total_size: 1024,
        max_size: 4096,
        entry_count: 5,
        entries: None,
        events: EventStatsResponse {
            local_hits: 10,
            readonly_hits: 0,
            prefetch_hits: 0,
            remote_hits: 2,
            dups: 1,
            misses: 3,
            errors: 1,
            total_elapsed_ms: 5000,
            total_flight_wait_ms: 0,
            total_permit_wait_ms: 0,
            longest_scheduler_wait: None,
            hit_elapsed_ms: 120,
            miss_elapsed_ms: 4880,
            hit_compile_time_ms: 22000,
            miss_compile_time_ms: 9000,
            store_output_blobs: 4,
            store_duplicate_blobs: 1,
            store_new_blobs: 3,
        },
        blob_stats: None,
        recent_summaries: Vec::new(),
        version: String::new(),
        build_epoch: 0,
        gc_policy_version: GC_POLICY_PROTOCOL_VERSION,
        pending_uploads: 0,
        active_downloads: 0,
        s3_concurrency_total: 0,
        s3_concurrency_used: 0,
        upload_queue_capacity: 0,
        uploads_completed: 0,
        uploads_failed: 0,
        uploads_skipped: 0,
        uploads_suppressed: 0,
        downloads_completed: 0,
        downloads_failed: 0,
        downloads_suppressed: 0,
        remote_check_roundtrips: 0,
        negative_hits: 0,
        negative_entries: 0,
        remote_degraded: false,
        bytes_uploaded: 0,
        bytes_downloaded: 0,
        recent_transfers: Vec::new(),
        prefetch: PrefetchStatsSnapshot::default(),
        in_flight: Vec::new(),
        effective_config: None,
    };
    let resp = Response::ok_stats(stats.clone());
    let json = serde_json::to_string(&resp).unwrap();
    let parsed: Response = serde_json::from_str(&json).unwrap();
    assert!(parsed.ok);
    let parsed_stats = parsed.stats.unwrap();
    assert_eq!(parsed_stats, stats);
}

#[test]
fn test_stats_response_with_entries() {
    let stats = StatsResponse {
        stores: Vec::new(),
        total_size: 2048,
        max_size: 8192,
        entry_count: 2,
        entries: Some(vec![
            StatsEntry {
                store_dirs: Vec::new(),
                cache_key: "abc123def456".into(),
                crate_name: "serde".into(),
                crate_type: "lib".into(),
                profile: "release".into(),
                size: 1024,
                hit_count: 5,
                created_at: "2025-01-01 00:00:00".into(),
                last_accessed: "2025-06-01 12:00:00".into(),
                content_hash: None,
            },
            StatsEntry {
                store_dirs: Vec::new(),
                cache_key: "789abc012def".into(),
                crate_name: "tokio".into(),
                crate_type: "lib".into(),
                profile: "dev".into(),
                size: 1024,
                hit_count: 3,
                created_at: "2025-02-01 00:00:00".into(),
                last_accessed: "2025-05-15 08:00:00".into(),
                content_hash: None,
            },
        ]),
        events: EventStatsResponse {
            local_hits: 0,
            readonly_hits: 0,
            prefetch_hits: 0,
            remote_hits: 0,
            dups: 0,
            misses: 0,
            errors: 0,
            total_elapsed_ms: 0,
            total_flight_wait_ms: 0,
            total_permit_wait_ms: 0,
            longest_scheduler_wait: None,
            hit_elapsed_ms: 0,
            miss_elapsed_ms: 0,
            hit_compile_time_ms: 0,
            miss_compile_time_ms: 0,
            store_output_blobs: 0,
            store_duplicate_blobs: 0,
            store_new_blobs: 0,
        },
        blob_stats: None,
        recent_summaries: Vec::new(),
        version: String::new(),
        build_epoch: 0,
        gc_policy_version: GC_POLICY_PROTOCOL_VERSION,
        pending_uploads: 0,
        active_downloads: 0,
        s3_concurrency_total: 0,
        s3_concurrency_used: 0,
        upload_queue_capacity: 0,
        uploads_completed: 0,
        uploads_failed: 0,
        uploads_skipped: 0,
        uploads_suppressed: 0,
        downloads_completed: 0,
        downloads_failed: 0,
        downloads_suppressed: 0,
        remote_check_roundtrips: 0,
        negative_hits: 0,
        negative_entries: 0,
        remote_degraded: false,
        bytes_uploaded: 0,
        bytes_downloaded: 0,
        recent_transfers: Vec::new(),
        prefetch: PrefetchStatsSnapshot::default(),
        in_flight: Vec::new(),
        effective_config: None,
    };
    let resp = Response::ok_stats(stats);
    let json = serde_json::to_string(&resp).unwrap();
    let parsed: Response = serde_json::from_str(&json).unwrap();
    let entries = parsed.stats.unwrap().entries.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].crate_name, "serde");
    assert_eq!(entries[1].crate_name, "tokio");
}

#[test]
fn daemon_keeps_the_load_time_config_provenance_after_a_file_edit() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    std::fs::write(&config_path, "[cache]\nlocal_max_size = \"10MiB\"\n").unwrap();
    let provenance = crate::config::config_file_provenance_at(config_path.clone());

    let mut config = test_config(dir.path());
    config.max_size = 10 * 1024 * 1024;
    std::fs::write(&config_path, "[cache]\nlocal_max_size = \"20MiB\"\n").unwrap();

    let capacity = DaemonCapacity::discover(config.daemon_execution_concurrency);
    let daemon = Daemon::new_with_provenance(config, &provenance, capacity);
    assert_eq!(daemon.effective_config.max_size, 10 * 1024 * 1024);
    assert_eq!(
        daemon.effective_config.config_path,
        config_path.display().to_string()
    );
    assert_eq!(
        daemon.effective_config.config_fingerprint.as_deref(),
        Some(provenance.fingerprint.as_str())
    );
    assert!(
        crate::config::config_file_has_changed(&provenance),
        "the watcher must compare against the parsed snapshot, not a fresh startup baseline"
    );
}

/// #897: a current client sends the window in seconds beside the rounded
/// hours it sends for older daemons. The daemon must filter on the
/// seconds, otherwise `--since 15m` silently becomes a 1h window.
#[test]
fn handle_stats_filters_on_event_secs_over_event_hours() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let now = jiff::Timestamp::now();
    let mut recent = events::BuildEvent::new_for_test("serde", events::EventResult::LocalHit);
    recent.ts = now - jiff::SignedDuration::from_mins(10);
    let mut old = events::BuildEvent::new_for_test("tokio", events::EventResult::Miss);
    old.ts = now - jiff::SignedDuration::from_mins(40);
    events::log_event(&config.event_log_path(), &recent).unwrap();
    events::log_event(&config.event_log_path(), &old).unwrap();
    let daemon = Daemon::new(config);

    let request = |event_hours: Option<u64>, event_secs: Option<u64>| StatsRequest {
        include_entries: false,
        include_summaries: false,
        sort_by: None,
        event_hours,
        event_secs,
        client_epoch: 0,
        client_version: None,
    };

    let narrow = daemon
        .handle_stats(&request(Some(1), Some(900)))
        .stats
        .unwrap();
    assert_eq!(narrow.events.local_hits, 1);
    assert_eq!(narrow.events.misses, 0, "40 minutes ago is outside 15m");

    let legacy = daemon.handle_stats(&request(Some(1), None)).stats.unwrap();
    assert_eq!(legacy.events.local_hits, 1);
    assert_eq!(
        legacy.events.misses, 1,
        "an older client's hours still apply"
    );

    let default = daemon.handle_stats(&request(None, None)).stats.unwrap();
    assert_eq!(default.events.misses, 1, "no window at all means 24h");
}

#[test]
fn stats_request_window_prefers_secs_then_hours_then_default() {
    use crate::since::SinceWindow;
    let request = |event_hours: Option<u64>, event_secs: Option<u64>| StatsRequest {
        include_entries: false,
        include_summaries: false,
        sort_by: None,
        event_hours,
        event_secs,
        client_epoch: 0,
        client_version: None,
    };
    assert_eq!(stats_window(&request(Some(24), Some(900))).secs(), 900);
    assert_eq!(stats_window(&request(Some(2), None)).secs(), 7200);
    assert_eq!(stats_window(&request(None, None)), SinceWindow::DEFAULT);
    assert_eq!(
        stats_window(&request(Some(u64::MAX), None)),
        SinceWindow::DEFAULT,
        "an overflowing hour count falls back rather than wrapping"
    );
}

#[test]
fn test_handle_stats_empty_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let mut summaries = (0..7)
        .map(|index| {
            format!(
                "{{\"ts\":\"2026-08-09T00:00:0{index}Z\",\"schema\":1,\"session_id\":\"s{index}\"}}"
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    summaries.push('\n');
    std::fs::write(config.summary_log_path(), summaries).unwrap();
    let daemon = Daemon::new(config);

    let resp = daemon.handle_stats(&StatsRequest {
        include_entries: true,
        include_summaries: false,
        sort_by: None,
        event_hours: Some(24),
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    });
    assert!(resp.ok);
    let stats = resp.stats.unwrap();
    assert_eq!(stats.total_size, 0);
    assert_eq!(stats.entry_count, 0);
    assert_eq!(stats.max_size, 50 * 1024 * 1024);
    assert_eq!(stats.entries.unwrap().len(), 0);
    assert_eq!(stats.events.local_hits, 0);
    assert_eq!(stats.events.misses, 0);
    assert_eq!(stats.blob_stats.as_ref().unwrap().total_blobs, 0);
    assert!(
        stats.recent_summaries.is_empty(),
        "polling requests must not read summaries"
    );

    // #689: the daemon reports what IT loaded, so a CLI resolving a
    // different config can render daemon truth and name the divergence.
    let eff = stats.effective_config.expect("effective config reported");
    assert_eq!(eff.max_size, 50 * 1024 * 1024);
    assert_eq!(eff.cache_dir, dir.path().display().to_string());
    assert_eq!(
        eff.socket_path,
        daemon.config.socket_path().display().to_string()
    );
    assert!(eff.started_at_ms > 0, "startup capture stamps a time");
    assert!(eff.config_fingerprint.is_some());
    assert_eq!(eff.remote_readonly, Some(false));
    assert!(
        !eff.config_path.is_empty(),
        "resolved config path is always reportable, even when the file is absent"
    );

    let with_summaries = daemon.handle_stats(&StatsRequest {
        include_entries: false,
        include_summaries: true,
        sort_by: None,
        event_hours: Some(24),
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    });
    let ids = with_summaries
        .stats
        .unwrap()
        .recent_summaries
        .into_iter()
        .map(|summary| summary.session_id)
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        ["s2", "s3", "s4", "s5", "s6"],
        "one-shot stats requests receive the newest bounded summary tail"
    );
}

#[test]
fn test_daemon_reuses_store_handle() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let first = daemon.store_lock().unwrap() as *const _;
    let second = daemon.store_lock().unwrap() as *const _;

    assert_eq!(first, second);
}

/// A request for `file` as it is on disk, and the clock at which its stamp
/// settles: [`crate::cache_key::HASH_SETTLE_NS`] after its last change.
fn hash_files_request(file: &Path) -> (HashFilesRequest, i64) {
    let fingerprint = crate::cache_key::FileFingerprint::from_path(file).unwrap();
    let mtime_ns = fingerprint.mtime_ns;
    let ctime_ns = fingerprint.ctime_ns;
    let req = HashFilesRequest {
        files: vec![HashFileRequest {
            path: file.to_string_lossy().into_owned(),
            size: fingerprint.size,
            mtime_ns,
            ctime_ns,
            inode: fingerprint.inode,
            refs_id: fingerprint.refs_id,
        }],
    };
    let settles_at = mtime_ns.max(ctime_ns) + crate::cache_key::HASH_SETTLE_NS;
    (req, settles_at)
}

#[cfg(windows)]
#[test]
fn weak_windows_hash_requests_never_use_or_fill_daemon_memory() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);
    let path = dir.path().join("runtime.lib");
    let bytes = vec![b'r'; 70_000];
    std::fs::write(&path, &bytes).unwrap();
    kache_store::file_hash::with_weak_windows_fingerprints_for_tests(|| {
        let (request, settles_at) = hash_files_request(&path);
        let file = &request.files[0];
        assert_eq!(file.inode, 0);
        daemon.file_hash_cache.lock().unwrap().insert(
            FileHashCacheKey {
                path: file.path.clone(),
                size: file.size,
                mtime_ns: file.mtime_ns,
                ctime_ns: file.ctime_ns,
                inode: file.inode,
                refs_id: file.refs_id,
            },
            "legacy stale hash".into(),
        );
        let expected = blake3::hash(&bytes).to_hex().to_string();
        for pass in 0..2 {
            let response = daemon.handle_hash_files_at(&request, || settles_at);
            let results = response.hash_results.unwrap();
            assert_eq!(results[0].hash.as_deref(), Some(expected.as_str()));
            assert!(!results[0].cache_hit);
            assert_eq!(results[0].bytes_hashed, 70_000);
            assert_eq!(results[0].error, None);
            if pass == 0 {
                assert!(
                    daemon
                        .file_hash_cache
                        .lock()
                        .unwrap()
                        .values()
                        .all(|hash| hash == "legacy stale hash")
                );
            } else {
                assert!(daemon.file_hash_cache.lock().unwrap().is_empty());
            }
            daemon.file_hash_cache.lock().unwrap().clear();
        }
        assert!(daemon.file_hash_cache.lock().unwrap().is_empty());
    });
}

#[test]
fn test_handle_hash_files_uses_memory_cache() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let file = dir.path().join("large.rlib");
    std::fs::write(&file, vec![7u8; 70 * 1024]).unwrap();
    let (req, settles_at) = hash_files_request(&file);

    let first = daemon.handle_hash_files_at(&req, || settles_at);
    assert!(first.ok);
    let first_result = &first.hash_results.as_ref().unwrap()[0];
    assert!(first_result.hash.is_some());
    assert!(!first_result.cache_hit);
    assert!(first_result.bytes_hashed > 0);

    let second = daemon.handle_hash_files(&req);
    assert!(second.ok);
    let second_result = &second.hash_results.as_ref().unwrap()[0];
    assert_eq!(first_result.hash, second_result.hash);
    assert!(second_result.cache_hit);
    assert_eq!(second_result.bytes_hashed, 0);
}

/// A stamp still inside the settle window when the daemon observes it gets
/// its hash back, but neither cache keeps it: a second write in the same
/// timestamp tick would leave the stamp as it is. From the moment the
/// stamp settles, both keep it.
#[test]
fn handle_hash_files_remembers_a_hash_only_if_its_stamp_had_settled() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let file = dir.path().join("fresh.rlib");
    std::fs::write(&file, vec![5u8; 70 * 1024]).unwrap();
    let (req, settles_at) = hash_files_request(&file);
    let expected = crate::cache_key::hash_file(&file).unwrap();
    let memoised = || {
        crate::store::Store::open(&config)
            .unwrap()
            .file_hash_lookup(&file)
    };

    let daemon = Daemon::new(config.clone());
    for attempt in ["first", "again"] {
        let resp = daemon.handle_hash_files_at(&req, || settles_at - 1);
        let result = &resp.hash_results.as_ref().unwrap()[0];
        assert_eq!(result.hash.as_deref(), Some(expected.as_str()), "{attempt}");
        assert!(!result.cache_hit, "{attempt}: neither cache kept it");
        assert!(result.bytes_hashed > 0, "{attempt}");
    }
    assert!(matches!(
        memoised(),
        crate::cache_key::FileHashLookup::NeedsHash(_)
    ));

    daemon.handle_hash_files_at(&req, || settles_at);
    let resp = daemon.handle_hash_files_at(&req, || settles_at);
    assert!(resp.hash_results.as_ref().unwrap()[0].cache_hit);
    assert!(matches!(
        memoised(),
        crate::cache_key::FileHashLookup::Hit(hash) if hash == expected
    ));
}

/// #281: the lock-narrowed HashFiles path (cache lookup under the store
/// lock, blake3 outside it, record under the lock) must preserve the
/// PERSISTENT cache. A second daemon with a fresh in-memory cache but the
/// same `index.db` gets a hit without re-hashing, and every hash matches
/// the canonical `hash_file`.
#[test]
fn handle_hash_files_persistent_cache_hit_across_daemons() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());

    let file = dir.path().join("big.rlib");
    std::fs::write(&file, vec![3u8; 80 * 1024]).unwrap(); // ≥ 64 KiB → cacheable
    let (req, settles_at) = hash_files_request(&file);
    let expected = crate::cache_key::hash_file(&file).unwrap();

    // Daemon A: cold — persistent-cache miss, computes and records.
    let a = Daemon::new(config.clone());
    let ra = a.handle_hash_files_at(&req, || settles_at);
    let ra = &ra.hash_results.as_ref().unwrap()[0];
    assert_eq!(ra.hash.as_deref(), Some(expected.as_str()));
    assert!(!ra.cache_hit, "first hash is a persistent-cache miss");
    assert!(ra.bytes_hashed > 0);

    // Daemon B: fresh in-memory cache, same store — must hit the PERSISTENT
    // cache via the lock-narrowed lookup rather than re-hashing.
    let b = Daemon::new(config);
    let rb = b.handle_hash_files(&req);
    let rb = &rb.hash_results.as_ref().unwrap()[0];
    assert_eq!(rb.hash.as_deref(), Some(expected.as_str()));
    assert!(rb.cache_hit, "second daemon must hit the persistent cache");
    assert_eq!(rb.bytes_hashed, 0);
}

#[test]
fn handle_hash_files_rejects_changed_metadata_before_hashing() {
    // Branch: stale per-file metadata returns an error result.
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let file = dir.path().join("input.bin");
    std::fs::write(&file, b"stable bytes").unwrap();
    let mut request = hash_files_request(&file).0;
    request.files[0].size += 1;
    let resp = daemon.handle_hash_files(&request);

    assert!(resp.ok);
    let result = &resp.hash_results.as_ref().unwrap()[0];
    assert_eq!(result.hash, None);
    assert_eq!(
        result.error.as_deref(),
        Some("file metadata changed before hashing")
    );
}

#[test]
fn handle_hash_files_reports_hash_io_error() {
    // Branch: hash_file failure becomes a per-file error result.
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let input_dir = dir.path().join("not-a-file");
    std::fs::create_dir(&input_dir).unwrap();
    let resp = daemon.handle_hash_files(&hash_files_request(&input_dir).0);

    assert!(resp.ok);
    let result = &resp.hash_results.as_ref().unwrap()[0];
    assert_eq!(result.hash, None);
    assert_eq!(result.bytes_hashed, 0);
    assert!(
        result
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("hashing"),
        "got {:?}",
        result.error
    );
}

#[test]
fn test_handle_stats_with_store_entries() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());

    // Put an entry in the store
    let src_file = dir.path().join("lib.rlib");
    std::fs::write(&src_file, vec![0u8; 100]).unwrap();

    let store = Store::open(&config).unwrap();
    store
        .put(
            "key1",
            "mycrate",
            &["lib".into()],
            &[],
            "host",
            "dev",
            &[(src_file, "lib.rlib".into())],
            "",
            "",
        )
        .unwrap();
    drop(store);

    let daemon = Daemon::new(config);
    let resp = daemon.handle_stats(&StatsRequest {
        include_entries: true,
        include_summaries: false,
        sort_by: Some("size".into()),
        event_hours: Some(24),
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    });
    assert!(resp.ok);
    let stats = resp.stats.unwrap();
    assert_eq!(stats.entry_count, 1);
    assert!(stats.total_size >= 100);
    assert_eq!(stats.blob_stats.as_ref().unwrap().total_blobs, 1);
    let entries = stats.entries.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].crate_name, "mycrate");
}

#[test]
fn test_handle_request_sync_dispatches_stats() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let req = Request::Stats(StatsRequest {
        include_entries: false,
        include_summaries: false,
        sort_by: None,
        event_hours: None,
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    });
    let resp = daemon.handle_request_sync(&req);
    assert!(resp.ok);
    assert!(resp.stats.is_some());
}

#[test]
fn readiness_reply_requires_success_but_allows_missing_release_metadata() {
    for response in [
        "",
        r#"{"ok":false,"health":{"version":"v1","build_epoch":7}}"#,
        r#"{"ok":true}"#,
    ] {
        assert!(parse_daemon_health(response).is_err(), "{response}");
    }
    assert_eq!(
        parse_daemon_health(r#"{"ok":true,"health":{"version":"v1","build_epoch":7}}"#).unwrap(),
        DaemonHealth {
            version: "v1".into(),
            build_epoch: 7,
            remote_readonly: None,
            remote_anonymous: None,
        }
    );
    for response in [
        r#"{"ok":true,"health":{}}"#,
        r#"{"ok":true,"health":{"version":"v1"}}"#,
    ] {
        assert_eq!(parse_daemon_health(response).unwrap().build_epoch, 0);
    }
    assert_eq!(
        parse_daemon_health(
            r#"{"ok":true,"health":{"version":"v1","build_epoch":7,"remote_anonymous":true}}"#
        )
        .unwrap()
        .remote_anonymous,
        Some(true),
        "health from a newer daemon keeps its anonymity report"
    );
    assert_eq!(
        serde_json::to_string(&Request::Health).unwrap(),
        r#""health""#
    );
    assert!(!Request::Health.is_build_activity());
}

#[test]
fn health_reports_the_memoized_backend_anonymity() {
    // `handle_health` answers from the memoized backend without touching the
    // store: anonymous once an anonymous backend was built, signed for a
    // normal one, unknown before anything built one.
    let remote_anonymous = |daemon: &Daemon| {
        daemon
            .handle_request_sync(&Request::Health)
            .health
            .expect("health response carries health")
            .remote_anonymous
    };

    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    assert_eq!(remote_anonymous(&daemon), None);

    let dir = tempfile::tempdir().unwrap();
    let signed = Daemon::new(test_config(dir.path()));
    assert!(
        signed
            .remote_backend
            .set(Arc::new(crate::remote_backend::memory_backend()))
            .is_ok(),
        "inject mock backend"
    );
    assert_eq!(remote_anonymous(&signed), Some(false));

    let dir = tempfile::tempdir().unwrap();
    let anonymous = Daemon::new(test_config(dir.path()));
    assert!(
        anonymous
            .remote_backend
            .set(Arc::new(crate::remote_backend::memory_backend_anonymous()))
            .is_ok(),
        "inject mock backend"
    );
    assert_eq!(remote_anonymous(&anonymous), Some(true));
}

#[test]
fn upload_mode_from_health_maps_all_three_states() {
    // `daemon_upload_mode` reads one health round trip; the mapping itself
    // is pure, so pin it directly: set means what it says, missing means
    // "not skipping" (unreachable and predating daemons).
    let health = |readonly: Option<bool>, anonymous: Option<bool>| DaemonHealth {
        version: String::new(),
        build_epoch: 0,
        remote_readonly: readonly,
        remote_anonymous: anonymous,
    };
    assert_eq!(
        DaemonUploadMode::from_health(&health(None, None)),
        DaemonUploadMode::default()
    );
    assert_eq!(
        DaemonUploadMode::from_health(&health(Some(false), Some(false))),
        DaemonUploadMode::default()
    );
    assert_eq!(
        DaemonUploadMode::from_health(&health(Some(true), Some(false))),
        DaemonUploadMode {
            readonly: true,
            anonymous: false,
        }
    );
    assert_eq!(
        DaemonUploadMode::from_health(&health(Some(false), Some(true))),
        DaemonUploadMode {
            readonly: false,
            anonymous: true,
        }
    );
}

#[test]
fn upload_mode_defaults_when_no_daemon_answers() {
    // Nothing listens on a fresh tempdir socket: no round trip, both flags
    // false. Synchronous on purpose — the real call never starts a daemon.
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        daemon_upload_mode(&test_config(dir.path())),
        DaemonUploadMode::default()
    );
}

/// Hold every S3 credential source empty while a spawn guard decides, the
/// same shape as the backend-build probe: explicit keys, profiles and their
/// files, web identity, ECS, and the EC2 metadata endpoint (disabled
/// outright, never probed). Callers must hold `config_path_lock`; the guards
/// restore the process environment on drop. `HOME` points at the scratch dir
/// too, so a developer's `~/.aws` cannot leak default-profile credentials in.
fn hold_keyless_env(scratch: &Path) -> Vec<EnvVarForTest> {
    let missing = scratch.join("no-such-dir");
    let mut guards = Vec::new();
    for name in [
        "KACHE_S3_ACCESS_KEY",
        "KACHE_S3_SECRET_KEY",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_PROFILE",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_ROLE_ARN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    ] {
        guards.push(EnvVarForTest::remove(name));
    }
    guards.push(EnvVarForTest::set(
        "AWS_EC2_METADATA_DISABLED",
        std::ffi::OsStr::new("true"),
    ));
    guards.push(EnvVarForTest::set(
        "AWS_CONFIG_FILE",
        missing.join("config").as_os_str(),
    ));
    guards.push(EnvVarForTest::set(
        "AWS_SHARED_CREDENTIALS_FILE",
        missing.join("credentials").as_os_str(),
    ));
    guards.push(EnvVarForTest::set("HOME", scratch.as_os_str()));
    #[cfg(windows)]
    guards.push(EnvVarForTest::set("USERPROFILE", scratch.as_os_str()));
    guards
}

fn s3_test_config(dir: &Path) -> Config {
    let mut config = test_config(dir);
    config.remote = Some(test_remote_config());
    config
}

/// A client with an empty credential chain never spawns the shared daemon:
/// the build hint reaches a running daemon, but with nothing listening no
/// starter runs and no socket appears. The decision is also cached next to
/// the socket, so the second call reuses the verdict without probing again.
#[test]
fn empty_client_build_hint_never_spawns_a_daemon() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    let config = s3_test_config(dir.path());
    assert!(
        client_credential_chain_empty(&config),
        "a scrubbed chain must read empty"
    );
    let request = || BuildStartedRequest {
        intent: kache_core::BuildIntent::default(),
        session_id: "keyless-fixture".to_string(),
        client_epoch: 0,
        client_version: None,
    };
    send_build_started_with(&config, request(), || {
        panic!("an empty client must not spawn a daemon")
    });
    assert!(
        !config.socket_path().exists(),
        "no daemon socket may appear without a spawn"
    );
    assert!(
        chain_empty_marker_path(&config).exists(),
        "the verdict is cached so later compiles skip the probe"
    );
    // The cached verdict decides identically without probing again.
    assert!(client_credential_chain_empty(&config));
}

/// A credentialed client still spawns: the same hint calls the starter when
/// the chain is non-empty. (The starter declines here; the assertion is that
/// it was asked at all.)
#[test]
fn credentialed_client_build_hint_still_spawns() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    let _access = EnvVarForTest::set("KACHE_S3_ACCESS_KEY", std::ffi::OsStr::new("mock"));
    let _secret = EnvVarForTest::set("KACHE_S3_SECRET_KEY", std::ffi::OsStr::new("mock"));
    let config = s3_test_config(dir.path());
    assert!(
        !client_credential_chain_empty(&config),
        "explicit keys must read non-empty"
    );
    let started = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let calls = std::sync::Arc::clone(&started);
    send_build_started_with(
        &config,
        BuildStartedRequest {
            intent: kache_core::BuildIntent::default(),
            session_id: "keyed-fixture".to_string(),
            client_epoch: 0,
            client_version: None,
        },
        move || {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(false)
        },
    );
    assert_eq!(
        started.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a credentialed client with no daemon must ask the starter"
    );
}

/// The lifecycle itself declines to spawn on an empty chain, whichever entry
/// reached it: the compiler's start declines without preparing a socket
/// directory or taking the start lock, and reports that no daemon became
/// ready.
#[test]
fn an_empty_chain_makes_the_lifecycle_decline_to_spawn() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    let config = s3_test_config(dir.path());
    assert!(client_credential_chain_empty(&config));
    assert_eq!(
        start_for_compiler(&config).unwrap(),
        Ensured::TimedOut,
        "an empty client must not start a daemon for the compiler"
    );
    assert!(
        !config.socket_path().with_extension("lock").exists(),
        "declining must happen before the start lock is taken"
    );
    assert!(
        !lifecycle_client::ensure(&config, false).unwrap(),
        "no daemon is ready after the lifecycle declined"
    );
}

/// An empty client skips its own publishes in-process: no durable intent is
/// persisted (it would outlive the client), no daemon is contacted, and a
/// garbage key still returns `Ok` because the guard runs before validation.
#[test]
fn empty_client_upload_skips_without_intent_or_daemon() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    let config = s3_test_config(dir.path());
    send_upload_job(&config, "not-a-key", dir.path(), "serde")
        .expect("an empty client skips uploads in-process");
    let spool = config.upload_spool_dir();
    let queued = std::fs::read_dir(&spool)
        .map(|entries| entries.count())
        .unwrap_or(0);
    assert_eq!(queued, 0, "no durable intent may outlive an empty client");
    assert!(
        !config.socket_path().exists(),
        "skipping an upload must not spawn a daemon"
    );
}

/// Explicit `kache daemon start` / `restart` fail loud on an empty chain
/// instead of silently doing nothing; credentialed configs pass.
#[test]
fn explicit_start_refuses_an_empty_chain() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    let config = s3_test_config(dir.path());
    let error = explicit_start_allowed(&config).expect_err("empty chain must refuse");
    assert!(
        error.to_string().contains("no S3 credentials"),
        "the refusal must name the missing credentials: {error:#}"
    );
    let _access = EnvVarForTest::set("KACHE_S3_ACCESS_KEY", std::ffi::OsStr::new("mock"));
    let _secret = EnvVarForTest::set("KACHE_S3_SECRET_KEY", std::ffi::OsStr::new("mock"));
    explicit_start_allowed(&config).expect("explicit keys must allow a start");
}

/// Only a *service* daemon (or a stale auto-spawn) must exit on an empty
/// chain; a hand-started daemon warns and runs.
#[test]
fn anonymous_daemon_start_error_names_the_service() {
    let managed = anonymous_daemon_start_error("bucket", true, false)
        .expect("an installed service must refuse an empty chain");
    assert!(
        managed.contains("service") && managed.contains("bucket"),
        "the refusal must name the service and the bucket: {managed}"
    );
    assert!(
        anonymous_daemon_start_error("bucket", true, true).is_some(),
        "a managed auto-spawn refuses either way"
    );
    assert!(
        anonymous_daemon_start_error("bucket", false, true).is_some(),
        "a stale auto-spawn exits instead of serving anonymously"
    );
    assert!(
        anonymous_daemon_start_error("bucket", false, false).is_none(),
        "a hand-started daemon warns and runs"
    );
}

/// `daemon run` wires the decision through: a stale auto-spawned child exits,
/// a hand start runs. (No service is installed in tests, so the managed arm
/// is covered by the matrix above.)
#[test]
fn daemon_run_refuses_a_stale_auto_spawn_but_allows_a_hand_start() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    let config = s3_test_config(dir.path());
    assert!(
        refuse_anonymous_daemon_start(&config).is_ok(),
        "a hand start with an empty chain warns and runs"
    );
    let _self_spawn = EnvVarForTest::set(
        crate::platform::SELF_SPAWN_ENV,
        std::ffi::OsStr::new("daemon"),
    );
    assert!(
        refuse_anonymous_daemon_start(&config).is_err(),
        "a stale auto-spawned child must exit instead of serving anonymously"
    );
}

/// The fast local-evidence check mirrors the chain order: both KACHE halves
/// together, either AWS half alone, a selected profile, and the
/// web-identity / ECS selectors.
#[test]
fn local_credential_evidence_needs_both_kache_halves() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let _keyless = hold_keyless_env(dir.path());
    assert!(!local_credential_evidence(&None));
    let _access = EnvVarForTest::set("KACHE_S3_ACCESS_KEY", std::ffi::OsStr::new("mock"));
    assert!(
        !local_credential_evidence(&None),
        "one KACHE half alone is ignored downstream, so it proves nothing"
    );
    let _secret = EnvVarForTest::set("KACHE_S3_SECRET_KEY", std::ffi::OsStr::new("mock"));
    assert!(local_credential_evidence(&None));
    drop(_secret);
    drop(_access);
    let _aws = EnvVarForTest::set("AWS_ACCESS_KEY_ID", std::ffi::OsStr::new("mock"));
    assert!(
        local_credential_evidence(&None),
        "half an AWS pair stops the chain loud, so it is never empty"
    );
    drop(_aws);
    assert!(local_credential_evidence(&Some("team".to_string())));
    let _profile = EnvVarForTest::set("AWS_PROFILE", std::ffi::OsStr::new("dev"));
    assert!(local_credential_evidence(&None));
    drop(_profile);
    let _arn = EnvVarForTest::set(
        "AWS_ROLE_ARN",
        std::ffi::OsStr::new("arn:aws:iam::1:role/r"),
    );
    assert!(
        !local_credential_evidence(&None),
        "a role ARN without its token file selects nothing"
    );
    let _token = EnvVarForTest::set(
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        std::ffi::OsStr::new("/tmp/token"),
    );
    assert!(local_credential_evidence(&None));
}

/// The marker round-trips the verdict for its fingerprint only: a matching
/// fingerprint reads back, a foreign one probes again, and an ancient one
/// expires.
#[test]
fn chain_empty_marker_roundtrips_per_fingerprint() {
    let _lock = crate::config::tests::config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config = s3_test_config(dir.path());
    write_chain_empty_marker(&config, "fp-empty", true);
    assert_eq!(read_chain_empty_marker(&config, "fp-empty"), Some(true));
    write_chain_empty_marker(&config, "fp-full", false);
    assert_eq!(read_chain_empty_marker(&config, "fp-full"), Some(false));
    assert_eq!(
        read_chain_empty_marker(&config, "fp-other"),
        None,
        "a foreign fingerprint must probe again"
    );
    let stale = ChainEmptyMarker {
        fingerprint: "fp-stale".to_string(),
        empty: true,
        probed_at_ms: 0,
    };
    let path = chain_empty_marker_path(&config);
    std::fs::write(&path, serde_json::to_vec(&stale).unwrap()).unwrap();
    assert_eq!(
        read_chain_empty_marker(&config, "fp-stale"),
        None,
        "an ancient verdict must expire"
    );
    std::fs::write(&path, b"{not json").unwrap();
    assert_eq!(
        read_chain_empty_marker(&config, "fp-stale"),
        None,
        "a corrupt marker must probe again"
    );
}

#[tokio::test]
async fn readiness_roundtrip_does_not_wait_for_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Arc::new(Daemon::new(config.clone()));
    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let busy = daemon.clone();
    let maintenance = std::thread::spawn(move || {
        let _guard = busy.store_lock().unwrap().lock().unwrap();
        locked_tx.send(()).unwrap();
        let _ = release_rx.recv();
    });
    locked_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let listener = bind_listener(&config.socket_path());
    let serving = daemon.clone();
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        handle_connection(stream, &serving, &Arc::new(Lifecycle::default())).await
    });
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || send_health_request(&config)),
    )
    .await;
    drop(release_tx);
    maintenance.join().unwrap();
    server.abort();
    let _ = server.await;
    let health = result
        .expect("readiness waited for the store")
        .unwrap()
        .unwrap();
    assert_eq!(health.version, VERSION);
    // 1.0.x clients replace a daemon whose epoch is older than their binary.
    assert_ne!(build_epoch(), 0, "the test binary has a readable mtime");
    assert_eq!(health.build_epoch, build_epoch());
    assert_eq!(
        daemon.handle_request_sync(&Request::Health).health,
        Some(health)
    );
}

#[test]
fn daemon_runtime_exits_while_aborted_maintenance_is_blocked() {
    let (release_tx, release_rx) = mpsc::channel();
    let (started_tx, started_rx) = mpsc::channel();
    let (stopped_tx, stopped_rx) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let result = run_daemon_runtime(runtime, async move {
            let maintenance = tokio::task::spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            started_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            maintenance.abort();
            Err(anyhow::anyhow!("server result must survive shutdown"))
        });
        stopped_tx.send(result).unwrap();
    });
    // Keep the blocking job parked until shutdown reports completion.
    // Release it even on failure so this regression never hangs the suite.
    let result = stopped_rx.recv_timeout(Duration::from_secs(10));
    release_tx.send(()).unwrap();
    thread.join().unwrap();
    assert_eq!(
        result
            .expect("runtime waited for aborted maintenance")
            .unwrap_err()
            .to_string(),
        "server result must survive shutdown"
    );
    let runtime = tokio::runtime::Runtime::new().unwrap();
    run_daemon_runtime(runtime, async { Ok(()) }).unwrap();
}

fn stats_at_version(version: &str) -> StatsResponse {
    serde_json::from_value(serde_json::json!({
        "total_size": 0, "max_size": 0, "entry_count": 0,
        "entries": null, "version": version, "build_epoch": 999,
        "events": { "local_hits": 0, "remote_hits": 0, "misses": 0, "errors": 0,
                    "total_elapsed_ms": 0 }
    }))
    .unwrap()
}

#[test]
fn stats_refresh_preserves_current_or_unknown_release_without_restart() {
    for (client, daemon) in [
        ("2.0.0", "2.0.0+rebuild"),
        ("2.0.0", "2.1.0"),
        ("", "1.0.0"),
        ("2.0.0", ""),
        ("2.0.0", "legacy"),
    ] {
        let stats = stats_at_version(daemon);
        assert_eq!(
            refresh_stale_response(
                stats.clone(),
                client,
                |stats| &stats.version,
                || panic!("current daemon must not restart"),
                || panic!("current daemon must not refetch"),
            )
            .unwrap(),
            stats
        );
    }
}

#[test]
fn stats_refresh_returns_only_the_replacement_response() {
    let fresh = stats_at_version("2.0.0");
    let mut restarted = false;
    let result = refresh_stale_response(
        stats_at_version("1.0.0"),
        "2.0.0",
        |stats| &stats.version,
        || {
            restarted = true;
            Ok(true)
        },
        || Ok(fresh.clone()),
    )
    .unwrap();
    assert!(restarted);
    assert_eq!(result, fresh);
}

#[test]
fn stats_refresh_rejects_failed_restart_without_refetch() {
    for restart in [Ok(false), Err(anyhow::anyhow!("spawn failed"))] {
        let error = refresh_stale_response(
            stats_at_version("1.0.0"),
            "2.0.0",
            |stats| &stats.version,
            || restart,
            || panic!("failed restart must not refetch"),
        )
        .unwrap_err();
        assert!(matches!(
            error.to_string().as_str(),
            "replacement daemon did not become ready" | "spawn failed"
        ));
    }
}

#[test]
fn stats_refresh_rejects_missing_or_still_stale_replacement() {
    let error = refresh_stale_response(
        stats_at_version("1.0.0"),
        "2.0.0",
        |stats| &stats.version,
        || Ok(true),
        || Err(anyhow::anyhow!("socket closed")),
    )
    .unwrap_err();
    assert_eq!(
        format!("{error:#}"),
        "reading replacement daemon response: socket closed"
    );
    let error = refresh_stale_response(
        stats_at_version("1.0.0"),
        "2.0.0",
        |stats| &stats.version,
        || Ok(true),
        || Ok(stats_at_version("1.0.0")),
    )
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "replacement daemon did not report the required release version"
    );
}

#[test]
fn test_send_stats_request_unreachable() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());

    // No daemon running — should return Err
    let result = send_stats_request(&config, false, None, None);
    assert!(result.is_err());
}

#[tokio::test]
async fn test_socket_stats_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::Stats(StatsRequest {
            include_entries: true,
            include_summaries: false,
            sort_by: Some("size".into()),
            event_hours: Some(24),
            event_secs: None,
            client_epoch: 0,
            client_version: None,
        }),
    )
    .await;

    assert!(resp.ok);
    let stats = resp.stats.unwrap();
    assert_eq!(stats.total_size, 0);
    assert_eq!(stats.entry_count, 0);
    assert!(stats.entries.unwrap().is_empty());
}

#[tokio::test]
async fn test_socket_hash_files_roundtrip_hashes_a_real_file() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    // A real file whose request metadata matches the on-disk stat, so the
    // handler proceeds to actually hash it.
    let file_path = dir.path().join("input.bin");
    std::fs::write(&file_path, b"hash me please").unwrap();
    let req = hash_files_request(&file_path).0.files.remove(0);
    let expected = blake3::hash(b"hash me please").to_hex().to_string();

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::HashFiles(HashFilesRequest { files: vec![req] }),
    )
    .await;

    assert!(resp.ok, "hash-files request should succeed: {resp:?}");
    let results = resp.hash_results.expect("hash_results present");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].hash.as_deref(), Some(expected.as_str()));
    assert_eq!(results[0].error, None);
}

#[tokio::test]
async fn test_socket_hash_files_missing_file_reports_error_result() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let req = HashFileRequest {
        path: dir
            .path()
            .join("does-not-exist")
            .to_string_lossy()
            .into_owned(),
        size: 10,
        mtime_ns: 0,
        ctime_ns: 0,
        inode: 0,
        refs_id: None,
    };

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::HashFiles(HashFilesRequest { files: vec![req] }),
    )
    .await;

    // The batch request itself succeeds; the per-file result carries the error.
    assert!(resp.ok);
    let results = resp.hash_results.expect("hash_results present");
    assert_eq!(results.len(), 1);
    assert!(results[0].hash.is_none());
    assert!(results[0].error.is_some(), "missing file should error");
}

#[test]
fn send_hash_files_request_empty_is_ok_without_socket() {
    // No files -> early Ok(empty), never touching the socket.
    let result = send_hash_files_request(Path::new("/nonexistent/socket"), Vec::new()).unwrap();
    assert!(result.is_empty());
}

#[test]
fn send_hash_files_request_missing_socket_errors() {
    // A missing endpoint is reported by the transport, including named pipes.
    let dir = tempfile::tempdir().unwrap();
    let socket_path = dir.path().join("absent.sock");
    let req = HashFileRequest {
        path: "/some/file".into(),
        size: 1,
        mtime_ns: 0,
        ctime_ns: 0,
        inode: 0,
        refs_id: None,
    };
    let err =
        send_hash_files_request(&socket_path, vec![req]).expect_err("missing socket -> error");
    assert!(err.is::<DaemonConnectionFailure>(), "got: {err:#}");
}

#[test]
fn hash_files_response_parser_handles_results_error_and_malformed() {
    // Branch: hash-files response parse success/error/malformed arms.
    let ok = Response::ok_hash_results(vec![HashFileResult {
        path: "/tmp/a".into(),
        size: 1,
        mtime_ns: 2,
        ctime_ns: 3,
        inode: 4,
        refs_id: None,
        hash: Some("abc".into()),
        cache_hit: false,
        bytes_hashed: 1,
        error: None,
    }]);
    let ok_json = serde_json::to_string(&ok).unwrap();
    assert_eq!(
        hash_files_results_from_response_line(&ok_json)
            .unwrap()
            .len(),
        1
    );

    let err_json = serde_json::to_string(&Response::err("bad hash")).unwrap();
    let err = hash_files_results_from_response_line(&err_json).unwrap_err();
    assert!(err.to_string().contains("daemon hash_files error"));

    let err = hash_files_results_from_response_line("{not json").unwrap_err();
    assert!(err.to_string().contains("key must be a string"));
}

#[tokio::test]
async fn send_hash_files_request_client_roundtrip() {
    // CLIENT side: send_hash_files_request connects to a live in-process
    // server and parses the hash results (daemon.rs 3397-3406).
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let file_path = dir.path().join("input.bin");
    std::fs::write(&file_path, b"hash me please").unwrap();
    let req = hash_files_request(&file_path).0.files.remove(0);
    let expected = blake3::hash(b"hash me please").to_hex().to_string();

    let listener = bind_listener(&socket_path);
    #[cfg(windows)]
    assert!(
        !socket_path.exists(),
        "a live named pipe has no socket file at its logical daemon path"
    );
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            let stream = listener.accept().await.expect("accept");
            let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
        })
        .await
        .expect("hash-files client did not complete its request");
    });

    let sp = socket_path.clone();
    let results = tokio::task::spawn_blocking(move || send_hash_files_request(&sp, vec![req]))
        .await
        .unwrap()
        .expect("send_hash_files_request should succeed");
    server.await.unwrap();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].hash.as_deref(), Some(expected.as_str()));
    assert_eq!(results[0].error, None);
}

#[tokio::test]
async fn test_socket_build_started_roundtrip_without_remote() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::BuildStarted(BuildStartedRequest {
            intent: kache_core::BuildIntent {
                crate_names: vec!["serde".into()],
                namespace: Some("ns".into()),
                cargo_lock_deps: vec![],
                identity_key: None,
                lock_path: None,
            },
            client_epoch: 0,
            client_version: None,
            session_id: String::new(),
        }),
    )
    .await;

    // No remote configured: the handler declines (ok=false) but the socket
    // dispatch + serialization round-trips cleanly.
    assert!(!resp.ok);
    assert!(resp.error.is_some());
}

#[tokio::test]
async fn test_socket_batch_remote_check_roundtrip_without_remote() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let key = test_cache_key("socket-batch-no-remote");
    let entry_dir = config.store_dir().join(&key).to_string_lossy().into_owned();
    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::BatchRemoteCheck(BatchRemoteCheckRequest {
            checks: vec![RemoteCheckRequest {
                key,
                entry_dir,
                crate_name: "serde".into(),
                deadline_ms: None,
                shard_dir: None,
            }],
        }),
    )
    .await;

    // With no remote the batch still returns a structured response.
    assert!(resp.batch_results.is_some() || resp.error.is_some());
}

/// Put a single one-file cache entry into the store at `config`.
fn seed_store_entry(config: &Config, cache_key: &str, crate_name: &str, dir: &Path) {
    let store = Store::open(config).unwrap();
    let src = dir.join(format!("{cache_key}-src"));
    std::fs::create_dir_all(&src).unwrap();
    let artifact = src.join("libfoo.rlib");
    std::fs::write(&artifact, b"artifact bytes").unwrap();
    store
        .put(
            cache_key,
            crate_name,
            &["lib".to_string()],
            &[],
            "x86_64-unknown-linux-gnu",
            "debug",
            &[(artifact, "libfoo.rlib".to_string())],
            "",
            "",
        )
        .unwrap();
}

fn seed_cc_store_entry(config: &Config, cache_key: &str, crate_name: &str, dir: &Path) {
    let store = Store::open(config).unwrap();
    let src = dir.join(format!("{cache_key}-src"));
    std::fs::create_dir_all(&src).unwrap();
    let artifact = src.join("foo.o");
    std::fs::write(&artifact, b"cc object bytes").unwrap();
    store
        .put_with_compile_time_independent(
            cache_key,
            crate_name,
            &[],
            &[],
            "x86_64-unknown-linux-gnu",
            "",
            &[(artifact, "foo.o".to_string())],
            "",
            "",
            0,
        )
        .unwrap();
}

#[tokio::test]
async fn test_socket_stats_roundtrip_with_populated_store() {
    // A populated store exercises the daemon's stats aggregation + entry
    // listing path (vs the empty-store roundtrip above).
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    seed_store_entry(&config, "statskey1", "serde", dir.path());

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::Stats(StatsRequest {
            include_entries: true,
            include_summaries: false,
            sort_by: Some("size".into()),
            event_hours: Some(24),
            event_secs: None,
            client_epoch: 0,
            client_version: None,
        }),
    )
    .await;

    assert!(resp.ok);
    let stats = resp.stats.unwrap();
    assert_eq!(stats.entry_count, 1);
    assert!(stats.total_size > 0);
    let entries = stats.entries.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].crate_name, "serde");
}

#[tokio::test]
async fn test_send_stats_request_client_roundtrip() {
    // Exercises the CLIENT side: the sync send_stats_request connects to a
    // live in-process server (real handle_connection) and parses the
    // response. Covers send_stats_request + send_request_with_timeout.
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    seed_store_entry(&config, "ckey1", "serde", dir.path());

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
            .await
            .expect("handle_connection");
    });

    // send_stats_request is a blocking sync client; run it off the runtime.
    let cfg = config.clone();
    let stats = tokio::task::spawn_blocking(move || {
        send_stats_request(
            &cfg,
            true,
            Some("size"),
            Some(crate::since::SinceWindow::DEFAULT),
        )
    })
    .await
    .unwrap()
    .expect("send_stats_request should succeed");
    server.await.unwrap();

    assert_eq!(stats.entry_count, 1);
    assert_eq!(stats.build_epoch, build_epoch());
    assert_eq!(stats.version, VERSION);
    assert_eq!(stats.entries.unwrap()[0].crate_name, "serde");
}

#[tokio::test]
async fn test_send_gc_request_client_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    seed_store_entry(&config, "gcc1", "serde", dir.path());

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        // send_gc_request first performs a non-mutating stats capability
        // probe, then opens a fresh connection for the GC request.
        for _ in 0..2 {
            let stream = listener.accept().await.expect("accept");
            handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
                .await
                .expect("handle_connection");
        }
    });

    let cfg = config.clone();
    let outcome = tokio::task::spawn_blocking(move || send_gc_request(&cfg, Some(0)))
        .await
        .unwrap()
        .expect("send_gc_request should succeed");
    server.await.unwrap();
    assert!(!outcome.skipped);
    assert!(outcome.evicted.is_some());
}

#[tokio::test]
async fn test_send_gc_request_rejects_old_daemon_before_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    // Build a valid current stats response, then remove the capability to
    // model an old daemon without also making it look stale by epoch.
    let daemon = Daemon::new(config.clone());
    let response = daemon.handle_stats(&StatsRequest {
        include_entries: false,
        include_summaries: false,
        sort_by: None,
        event_hours: None,
        event_secs: None,
        client_epoch: build_epoch(),
        client_version: None,
    });
    let mut response_value = serde_json::to_value(response).unwrap();
    response_value
        .get_mut("stats")
        .and_then(serde_json::Value::as_object_mut)
        .unwrap()
        .remove("gc_policy_version");
    let mut response_line = serde_json::to_string(&response_value).unwrap();
    response_line.push('\n');

    let listener = bind_listener(&socket_path);
    let server = tokio::spawn(async move {
        let mut stream = listener.accept().await.expect("accept stats probe");
        let mut request_line = String::new();
        {
            let mut reader = BufReader::new(&stream);
            reader
                .read_line(&mut request_line)
                .await
                .expect("read stats probe");
        }
        assert!(matches!(
            serde_json::from_str::<Request>(&request_line).unwrap(),
            Request::Stats(_)
        ));
        stream
            .write_all(response_line.as_bytes())
            .await
            .expect("write old stats response");
        drop(stream);

        // A capability failure must return without opening a second
        // connection and therefore without sending Request::Gc.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), listener.accept())
                .await
                .is_err(),
            "client sent a request after the unsupported stats response"
        );
    });

    let cfg = config.clone();
    let error = match tokio::task::spawn_blocking(move || send_gc_request(&cfg, Some(0)))
        .await
        .unwrap()
    {
        Ok(_) => panic!("old daemon must be rejected before GC"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("predates GC policy version"));
    server.await.unwrap();
}

#[tokio::test]
async fn test_send_remote_check_client_roundtrip() {
    // CLIENT side: send_remote_check connects to a live in-process server,
    // sends a RemoteCheck, and parses the response. The daemon's key cache
    // is fresh + authoritative and lacks the key, so it answers a definitive
    // miss without touching the remote. Covers send_remote_check's
    // Ok(resp)+resp.ok success
    // arm (daemon.rs 3309-3314) through the real socket + handle_connection.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    daemon.signal_warming_complete();
    let mut keys = HashMap::new();
    keys.insert("c".repeat(64), "othercrate".to_string());
    daemon.key_cache.populate(keys).await;

    // send_remote_check probes is_reachable() (one connect) before sending
    // the real request (a second connect), so the server must accept more
    // than once. Loop and abort once the client is done.
    let server = tokio::spawn(async move {
        loop {
            let stream = listener.accept().await.expect("accept");
            let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
        }
    });

    let cfg = config.clone();
    let missing = "d".repeat(64);
    let entry_dir = cfg.store_dir().join(&missing);
    let result = tokio::task::spawn_blocking(move || {
        send_remote_check(&cfg, &missing, &entry_dir, "crate", None)
    })
    .await
    .unwrap();
    server.abort();

    let result = result.expect("authoritative miss yields a definitive result");
    assert!(
        !result.found,
        "the missing key should round-trip as not found"
    );
}

#[tokio::test]
async fn test_send_remote_check_error_response_yields_none() {
    // The daemon has no remote configured, so handle_remote_check returns an
    // error Response (ok=false). The client send_remote_check sees resp.ok ==
    // false and returns None (covers the error-response arm, daemon.rs
    // 3367-3372).
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    daemon.signal_warming_complete();
    // send_remote_check probes is_reachable() before the real request, so the
    // server must accept more than once.
    let server = tokio::spawn(async move {
        loop {
            let stream = listener.accept().await.expect("accept");
            let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
        }
    });

    let cfg = config.clone();
    let key = "e".repeat(64);
    let entry_dir = cfg.store_dir().join(&key);
    let result = tokio::task::spawn_blocking(move || {
        send_remote_check(&cfg, &key, &entry_dir, "crate", None)
    })
    .await
    .unwrap();
    server.abort();

    assert!(
        result.is_none(),
        "an error response (no remote) must yield None"
    );
}

/// `kache daemon stop` with nothing listening reports that and succeeds.
#[test]
fn shutdown_with_no_daemon_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    std::fs::create_dir_all(config.socket_path().parent().unwrap()).unwrap();
    send_shutdown_request(&config).unwrap();
}

#[test]
fn a_daemon_is_absent_only_when_unreachable_and_unlocked() {
    let unreachable = || anyhow::Error::new(kunobi_daemon::local::ConnectError::ConnectTimeout);
    assert!(daemon_is_absent(&unreachable(), false));
    assert!(!daemon_is_absent(&unreachable(), true));
    let rejected = anyhow::anyhow!("daemon rejected shutdown");
    assert!(!daemon_is_absent(&rejected, false));
}

/// A daemon that holds its run lock but does not answer is not reported as
/// stopped: the request fails.
#[test]
fn shutdown_fails_while_an_unresponsive_daemon_holds_the_run_lock() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket = config.socket_path();
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let _held = kunobi_daemon::ProcessLock::try_acquire(daemon_run_lock_path(&socket))
        .unwrap()
        .unwrap();
    assert!(is_running(&config).unwrap());
    assert!(send_shutdown_request(&config).is_err());
}

#[tokio::test]
async fn test_send_shutdown_request_client_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
            .await
            .expect("handle_connection");
    });

    let cfg = config.clone();
    let result = tokio::task::spawn_blocking(move || send_shutdown_request(&cfg))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("shutdown client never completed the exchange")
        .unwrap();
    assert!(result.is_ok(), "shutdown request should round-trip ok");
}

#[tokio::test]
async fn test_socket_gc_roundtrip_evicts_populated_store() {
    // GC with max_age 0h over a populated store exercises the daemon's
    // eviction path and reports the evicted count.
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    seed_store_entry(&config, "gckey1", "tokio", dir.path());

    let daemon = Arc::new(Daemon::new(config.clone()));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::Gc(GcRequest::explicit_age(0)),
    )
    .await;

    // The GC handler ran end-to-end over a populated store (backfill +
    // dedup + age eviction) and reported a structured eviction count.
    assert!(resp.ok, "gc should succeed: {resp:?}");
    assert!(resp.evicted.is_some(), "gc reports an evicted count");
}

// ── Daemon remote handlers driven against an injected backend ────────────

fn test_remote_config() -> crate::config::RemoteConfig {
    crate::config::RemoteConfig::test_s3("bucket", "prefix")
}

fn test_remote_backend() -> Arc<dyn crate::remote_backend::RemoteBackend> {
    Arc::new(crate::remote_backend::memory_backend())
}

const ROW_IDENTITY: &str = "shared-workspace-v1:0123";

fn test_prediction_row() -> crate::prediction_share::SharedPrediction {
    crate::prediction_share::SharedPrediction::Portable(crate::cache_key::PortablePrediction {
        schema: crate::cache_key::PORTABLE_PREDICTION_SCHEMA,
        sources: vec![crate::cache_key::Portable::Literal("kt/src/lib.rs".into())],
        env_deps: vec![],
        tree: "tree".to_string(),
    })
}

/// A daemon on `config` whose remote is the in-memory `backend`.
fn daemon_on(
    config: Config,
    backend: &Arc<dyn crate::remote_backend::RemoteBackend>,
) -> Arc<Daemon> {
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(Arc::clone(backend));
    daemon
}

fn fetch_request(identity: &str) -> PredictionFetchRequest {
    PredictionFetchRequest {
        identity: identity.to_string(),
    }
}

#[tokio::test]
async fn a_prediction_row_published_by_one_daemon_is_fetched_by_another() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    let writer = daemon_on(config.clone(), &backend);
    let reply = writer.handle_prediction_publish(PredictionPublishRequest {
        identity: ROW_IDENTITY.to_string(),
        row: test_prediction_row(),
    });
    assert!(reply.ok);

    let reader = daemon_on(config, &backend);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let fetched = reader
            .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
            .await;
        assert!(fetched.ok);
        if let Some(row) = fetched.prediction {
            assert_eq!(row, test_prediction_row());
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the row never reached the remote"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let other = reader
        .handle_prediction_fetch(&fetch_request("shared-workspace-v1:0124"))
        .await;
    assert!(other.ok);
    assert_eq!(other.prediction, None, "no row for another identity");
}

#[tokio::test]
async fn a_read_only_or_absent_remote_takes_no_prediction_row() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_remote_backend();
    let mut read_only = test_config(dir.path());
    read_only.remote = Some(test_remote_config());
    read_only.remote_readonly = true;
    let daemon = daemon_on(read_only.clone(), &backend);
    assert!(
        daemon
            .handle_prediction_publish(PredictionPublishRequest {
                identity: ROW_IDENTITY.to_string(),
                row: test_prediction_row(),
            })
            .ok
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        backend.list("").await.unwrap().is_empty(),
        "a read-only remote gets nothing"
    );
    // Only a writable build sends a row, so the skip warns.
    assert!(daemon.readonly_skip_warned_at().is_some());

    let mut absent = test_config(dir.path());
    absent.remote = None;
    let daemon = Arc::new(Daemon::new(absent));
    let reply = daemon
        .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
        .await;
    assert!(reply.ok);
    assert_eq!(reply.prediction, None);
    assert!(
        daemon
            .handle_prediction_publish(PredictionPublishRequest {
                identity: ROW_IDENTITY.to_string(),
                row: test_prediction_row(),
            })
            .ok
    );
    assert_eq!(
        daemon.readonly_skip_warned_at(),
        None,
        "no remote is not read-only"
    );
}

#[tokio::test]
async fn a_malformed_prediction_row_or_identity_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    let daemon = daemon_on(config, &backend);
    let refused = daemon.handle_prediction_fetch(&fetch_request("0123")).await;
    assert!(
        !refused.ok,
        "only identities a shared row answers are asked for"
    );
    assert!(
        !daemon
            .handle_prediction_publish(PredictionPublishRequest {
                identity: "0123".to_string(),
                row: test_prediction_row(),
            })
            .ok
    );

    let key = crate::config::join_remote_key(
        &test_remote_config().prefix,
        &format!(
            "v3/predictions/{}",
            crate::prediction_share::object_name(ROW_IDENTITY)
        ),
    );
    backend
        .put(
            &key,
            (b"{ not json".to_vec()).into(),
            Some("application/json"),
        )
        .await
        .unwrap();
    let reply = daemon
        .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
        .await;
    assert!(reply.ok);
    assert_eq!(reply.prediction, None);
}

#[tokio::test]
async fn prediction_fetch_skips_a_degraded_read_direction() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = resilience_test_daemon(dir.path(), Arc::new(PanicOnGetBackend));
    for _ in 0..3 {
        daemon
            .remote_breaker
            .note_failure("GET", "remote unavailable");
    }
    let response = daemon
        .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
        .await;
    assert!(response.ok);
    assert_eq!(response.prediction, None);
    assert!(daemon.remote_breaker.is_degraded());
}

#[tokio::test]
async fn prediction_fetch_preserves_the_half_open_demand_probe() {
    let dir = tempfile::tempdir().unwrap();
    let mut daemon = resilience_test_daemon(dir.path(), Arc::new(PanicOnGetBackend));
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::ZERO));
    daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .unwrap()
        .failure(RemoteErrorClass::Timeout, "open read direction");
    let response = daemon
        .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
        .await;
    assert!(response.ok);
    assert_eq!(response.prediction, None);
    let probe = daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .expect("optional prediction fetch must leave recovery to a demand restore");
    probe.success();
    assert!(!daemon.remote_breaker.is_degraded());
}

#[tokio::test]
async fn prediction_fetch_failures_open_the_read_breaker_and_stop_later_gets() {
    for timeout in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(FailingGetBackend {
            timeout,
            calls: AtomicU64::new(0),
        });
        let mut daemon = resilience_test_daemon(dir.path(), backend.clone());
        daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(2, Duration::from_secs(60)));
        for _ in 0..2 {
            let response = daemon
                .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
                .await;
            assert!(response.ok);
            assert_eq!(response.prediction, None);
        }
        assert!(daemon.remote_breaker.is_degraded(), "timeout={timeout}");
        let response = daemon
            .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
            .await;
        assert!(response.ok);
        assert_eq!(response.prediction, None);
        assert_eq!(backend.calls.load(Ordering::Relaxed), 2);
        assert!(
            daemon
                .remote_breaker
                .try_acquire(RemoteOperation::UploadPut)
                .is_some(),
            "failed prediction reads must not suppress uploads"
        );
    }
}

#[tokio::test]
async fn prediction_fetch_answers_clear_prior_read_failures() {
    for body in [
        None,
        Some(b"not a prediction row".to_vec()),
        crate::prediction_share::encode(ROW_IDENTITY, &test_prediction_row()),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let backend = test_remote_backend();
        let has_row = body
            .as_ref()
            .is_some_and(|body| crate::prediction_share::decode(body, ROW_IDENTITY).is_some());
        if let Some(body) = body {
            let key = crate::config::join_remote_key(
                &test_remote_config().prefix,
                &format!(
                    "v3/predictions/{}",
                    crate::prediction_share::object_name(ROW_IDENTITY)
                ),
            );
            backend
                .put(&key, (body).into(), Some("application/json"))
                .await
                .unwrap();
        }
        let mut daemon = resilience_test_daemon(dir.path(), backend);
        daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(2, Duration::from_secs(60)));
        daemon
            .remote_breaker
            .note_failure("GET", "first backend failure");
        let response = daemon
            .handle_prediction_fetch(&fetch_request(ROW_IDENTITY))
            .await;
        assert!(response.ok);
        assert_eq!(response.prediction, has_row.then(test_prediction_row));
        daemon
            .remote_breaker
            .note_failure("GET", "first failure after answered fetch");
        assert!(
            !daemon.remote_breaker.is_degraded(),
            "an answered GET resets prior failures"
        );
        daemon
            .remote_breaker
            .note_failure("GET", "second failure after answered fetch");
        assert!(daemon.remote_breaker.is_degraded());
    }
}

#[test]
fn prediction_fetch_deadline_uses_the_shorter_enabled_budget() {
    let started_at = Instant::now();
    for (configured, seconds) in [(0, 2), (1, 1), (2, 2), (3, 2), (300, 2), (u64::MAX, 2)] {
        assert_eq!(
            prediction_fetch_deadline(started_at, configured).at(),
            Some(started_at + Duration::from_secs(seconds)),
            "configured={configured}"
        );
    }
}

#[tokio::test]
async fn prediction_fetch_deadline_cancels_stalled_get_without_degrading_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut daemon = resilience_test_daemon(dir.path(), Arc::new(StallingGetBackend));
    daemon.config.remote_restore_timeout_secs = 1;
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::from_secs(60)));
    let request = fetch_request(ROW_IDENTITY);
    let fetch = daemon.handle_prediction_fetch(&request);
    tokio::pin!(fetch);
    // Establish the handler's deadline before starting the test's guard.
    assert!(futures::poll!(&mut fetch).is_pending());
    let response = tokio::time::timeout(Duration::from_millis(1_500), fetch)
        .await
        .expect("the configured one-second deadline must beat the two-second row cap");
    assert!(response.ok);
    assert_eq!(response.prediction, None);
    assert!(
        !daemon.remote_breaker.is_degraded(),
        "a local prediction deadline must not count as a remote failure"
    );
    let request = fetch_request(ROW_IDENTITY);
    let next = daemon.handle_prediction_fetch(&request);
    tokio::pin!(next);
    assert!(
        futures::poll!(&mut next).is_pending(),
        "later requests must still be admitted to the remote"
    );
}

#[test]
fn rows_are_published_only_to_a_writable_remote() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = None;
    assert!(!publishes_predictions(&config));
    config.remote = Some(test_remote_config());
    assert!(publishes_predictions(&config));
    config.remote_readonly = true;
    assert!(!publishes_predictions(&config));
}

#[test]
fn a_wrapper_waits_longer_for_a_row_than_the_daemon_spends_fetching_it() {
    assert_eq!(prediction_fetch_wait(), Duration::from_millis(2_500));
    assert_eq!(PREDICTION_FETCH_BUDGET, Duration::from_secs(2));
}

#[test]
fn a_prediction_identity_is_portable_and_bounded() {
    let at_cap = format!(
        "shared-workspace-v1:{}",
        "a".repeat(PREDICTION_IDENTITY_MAX_LEN - "shared-workspace-v1:".len())
    );
    assert!(prediction_identity_is_acceptable(&at_cap));
    assert!(!prediction_identity_is_acceptable(&format!("{at_cap}a")));
    assert!(prediction_identity_is_acceptable("shared-target-v2:0123"));
    assert!(prediction_identity_is_acceptable("shared-out-dir-v1:0123"));
    assert!(!prediction_identity_is_acceptable("0123"));
}

#[tokio::test]
async fn cache_remote_wraps_the_injected_backend() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    let daemon = Daemon::new(config);
    daemon.set_remote_backend_for_test(Arc::clone(&backend));
    let remote_cache = daemon.cache_remote().await.unwrap();
    backend
        .put(
            "prefix/v3/manifests/foo/k1.json",
            (b"{}".to_vec()).into(),
            Some("application/json"),
        )
        .await
        .unwrap();
    assert!(remote_cache.exists_entry("k1", "foo").await.unwrap());
    assert!(Arc::ptr_eq(
        daemon.v3_remote().await.unwrap(),
        daemon.v3_remote().await.unwrap()
    ));
    assert!(Arc::ptr_eq(
        daemon.v3_remote().await.unwrap().backend(),
        &backend
    ));
}

struct BlockingIdentityBackend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    identity_gets: AtomicU64,
    identity_cancellations: AtomicU64,
    artifact_gets: AtomicU64,
    artifact_started_before_identity_cancel: AtomicBool,
    identity_started: Notify,
    block_identity: AtomicBool,
}

struct PendingIdentityGuard<'a> {
    cancellations: &'a AtomicU64,
}

impl Drop for PendingIdentityGuard<'_> {
    fn drop(&mut self) {
        self.cancellations.fetch_add(1, Ordering::Relaxed);
    }
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for BlockingIdentityBackend {
    async fn head(&self, key: &str) -> Result<bool> {
        self.inner.head(key).await
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        if key.contains("/_manifests/") {
            self.identity_gets.fetch_add(1, Ordering::Relaxed);
            if self.block_identity.load(Ordering::Acquire) {
                self.identity_started.notify_one();
                let _pending = PendingIdentityGuard {
                    cancellations: &self.identity_cancellations,
                };
                std::future::pending::<()>().await;
            }
            // Signal once the read has an answer, so a test that waits for the
            // lookup to start cannot finish its planner while the lookup is
            // still in flight.
            let result = self.inner.get(key, max_bytes).await;
            self.identity_started.notify_one();
            return result;
        } else {
            if self.identity_cancellations.load(Ordering::Acquire) == 0 {
                self.artifact_started_before_identity_cancel
                    .store(true, Ordering::Release);
            }
            self.artifact_gets.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get(key, max_bytes).await
    }

    async fn put(&self, key: &str, body: bytes::Bytes, content_type: Option<&str>) -> Result<()> {
        self.inner.put(key, body, content_type).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }

    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

struct FailingIdentityBackend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    kind: Option<std::io::ErrorKind>,
    identity_keys: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for FailingIdentityBackend {
    async fn head(&self, key: &str) -> Result<bool> {
        self.inner.head(key).await
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        if key.contains("/_manifests/") {
            self.identity_keys.lock().unwrap().push(key.to_string());
            if let Some(kind) = self.kind {
                return Err(std::io::Error::new(kind, "classified manifest failure").into());
            }
            RemoteDeadline::from_instant(Some(Instant::now())).check("identity manifest")?;
        }
        self.inner.get(key, max_bytes).await
    }

    async fn put(&self, key: &str, body: bytes::Bytes, content_type: Option<&str>) -> Result<()> {
        self.inner.put(key, body, content_type).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }

    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

async fn wait_for_test_condition(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("test condition must become true");
}

fn test_manifest_object_key(cache_key: &str, crate_name: &str) -> String {
    format!("prefix/v3/manifests/{crate_name}/{cache_key}.json")
}

fn test_pack_object_key(cache_key: &str, crate_name: &str) -> String {
    format!("prefix/v3/packs/{crate_name}/{cache_key}.tar.zst")
}

fn test_build_manifest_object_key() -> String {
    format!(
        "prefix/_manifests/{}.json",
        crate::identity::host_target_triple()
    )
}

async fn put_test_object(
    backend: &Arc<dyn crate::remote_backend::RemoteBackend>,
    key: &str,
    body: &[u8],
) {
    backend
        .put(key, (body.to_vec()).into(), None)
        .await
        .expect("seed test remote object");
}

struct PutFailBackend;

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for PutFailBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        Ok(false)
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        Ok(None)
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        anyhow::bail!("injected PUT failure")
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("failure://test/{key}")
    }
}

struct DeadlineUploadBackend {
    fail_head: bool,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for DeadlineUploadBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        if self.fail_head {
            RemoteDeadline::from_instant(Some(Instant::now())).check("upload HEAD")?;
        }
        Ok(false)
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        panic!("upload must not GET");
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        RemoteDeadline::from_instant(Some(Instant::now())).check("upload PUT")
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        panic!("upload must not list");
    }

    fn describe(&self, key: &str) -> String {
        format!("deadline://test/{key}")
    }
}

#[tokio::test]
async fn upload_deadlines_remain_retryable_without_degrading_remote_health() {
    for fail_head in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let daemon = Arc::new(resilience_test_daemon(
            dir.path(),
            Arc::new(DeadlineUploadBackend { fail_head }),
        ));
        let key = test_cache_key("deadline-upload");
        seed_store_entry(&daemon.config, &key, "serde", dir.path());
        let job = persist_upload_job(
            &daemon.config,
            &UploadJob {
                key: key.clone(),
                entry_dir: String::new(),
                crate_name: "serde".into(),
                client_epoch: 0,
                client_version: None,
            },
        )
        .unwrap();
        for _ in 0..3 {
            let response = daemon.do_upload(&job).await;
            assert!(!response.ok);
            assert!(response.error.unwrap().starts_with("retryable:"));
        }
        assert!(!daemon.remote_breaker.is_degraded());
        assert!(upload_spool_path(&daemon.config, &key).is_file());
    }
}

struct BlockingPackBackend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    pack_started: Arc<Notify>,
    release_pack: Arc<tokio::sync::Semaphore>,
    v3_get_started: Option<Arc<Notify>>,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for BlockingPackBackend {
    async fn head(&self, key: &str) -> Result<bool> {
        self.inner.head(key).await
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        if key.contains("/v4/prefetch/packs/") {
            self.pack_started.notify_waiters();
            let _release = self
                .release_pack
                .acquire()
                .await
                .expect("test release semaphore stays open");
        } else if key.contains("/v3/packs/")
            && let Some(started) = &self.v3_get_started
        {
            started.notify_waiters();
        }
        self.inner.get(key, max_bytes).await
    }

    async fn put(&self, key: &str, body: bytes::Bytes, content_type: Option<&str>) -> Result<()> {
        self.inner.put(key, body, content_type).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }

    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

struct BlockingV3Backend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    v3_get_started: tokio::sync::mpsc::UnboundedSender<u64>,
    release_v3_get: Arc<tokio::sync::Semaphore>,
    v3_gets: AtomicU64,
}

struct ReorderedPackBackend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    first_key: String,
    later_downloaded: Notify,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for ReorderedPackBackend {
    async fn head(&self, key: &str) -> Result<bool> {
        self.inner.head(key).await
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        if key == self.first_key {
            self.later_downloaded.notified().await;
        }
        let object = self.inner.get(key, max_bytes).await?;
        if key != self.first_key && key.contains("/v4/prefetch/packs/") {
            self.later_downloaded.notify_one();
        }
        Ok(object)
    }

    async fn put(&self, key: &str, body: bytes::Bytes, content_type: Option<&str>) -> Result<()> {
        self.inner.put(key, body, content_type).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }

    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for BlockingV3Backend {
    async fn head(&self, key: &str) -> Result<bool> {
        self.inner.head(key).await
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        if key.contains("/v3/packs/") {
            let ordinal = self.v3_gets.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = self.v3_get_started.send(ordinal);
            let permit = self
                .release_v3_get
                .acquire()
                .await
                .map_err(|_| anyhow::anyhow!("v3 GET test gate closed"))?;
            permit.forget();
        }
        self.inner.get(key, max_bytes).await
    }

    async fn put(&self, key: &str, body: bytes::Bytes, content_type: Option<&str>) -> Result<()> {
        self.inner.put(key, body, content_type).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }

    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

async fn wait_for_download_waiter(daemon: &Daemon, key: &str) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let attached = {
                let downloading = daemon.downloading.read().await;
                downloading
                    .get(key)
                    .is_some_and(|notify| Arc::strong_count(notify) > 1)
            };
            if attached {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("same-key request must attach to the active download claim");
}

#[tokio::test]
async fn test_socket_remote_check_miss_with_injected_mock_client() {
    // Remote configured + an empty in-memory backend: handle_remote_check
    // runs its head-probe path and reports found=false.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let key = test_cache_key("socket-remote-miss");
    let entry_dir = config.store_dir().join(&key).to_string_lossy().into_owned();
    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::RemoteCheck(RemoteCheckRequest {
            key,
            entry_dir,
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: None,
        }),
    )
    .await;

    assert!(resp.ok, "remote check should return a response: {resp:?}");
    assert_eq!(resp.found, Some(false), "missing remote key -> found=false");
}

#[tokio::test]
async fn planner_shard_download_returns_the_remote_payload() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let shard = crate::remote::Shard {
        version: 3,
        entries: vec![crate::remote::ShardEntry {
            cache_key: test_cache_key("planner-shard-entry"),
            crate_name: "serde".into(),
            compile_time_ms: Some(1234),
            artifact_size: Some(5678),
        }],
    };
    let client = test_remote_backend();
    put_test_object(
        &client,
        &crate::remote::shard_object_key("prefix", "workspace", "abc"),
        &serde_json::to_vec(&shard).unwrap(),
    )
    .await;
    let daemon = Daemon::new(config);
    assert!(daemon.remote_backend.set(client).is_ok());

    let downloaded = daemon
        .download_planner_shard("workspace", "abc")
        .await
        .expect("planner shard download")
        .expect("seeded shard must be returned");
    assert_eq!(downloaded.version, 3);
    assert_eq!(downloaded.entries, shard.entries);
}

#[tokio::test]
async fn test_socket_prefetch_empty_keys_lists_remote_then_no_op() {
    // Empty prefetch keys + an empty backend: handle_prefetch lists the
    // remote, finds nothing missing, and returns ok ("nothing to fetch").
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::Prefetch(PrefetchRequest {
            keys: Vec::new(),
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        }),
    )
    .await;

    assert!(resp.ok, "prefetch over empty remote should be ok: {resp:?}");
}

#[tokio::test]
async fn test_do_upload_skips_when_entry_already_in_remote() {
    // A seeded manifest makes do_upload see that the entry already exists,
    // so it returns ok without uploading.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let key = test_cache_key("already-remote-upload");
    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .do_upload(&UploadJob {
            key,
            entry_dir: dir.path().join("entry").to_string_lossy().into_owned(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        })
        .await;

    assert!(
        resp.ok,
        "already-present upload should be a no-op ok: {resp:?}"
    );
}

#[tokio::test]
async fn test_do_upload_uploads_when_not_in_remote_records_v3_transfer_timestamps() {
    // Injected mock 404s the HEAD then 200s the pack + manifest PUTs, so
    // do_upload packs the local entry and uploads it end-to-end. Covers the
    // full upload path: exists_entry(miss) -> upload_entry(pack+manifest) ->
    // transfer-event + key-cache update -> ok.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = test_cache_key("new-upload");
    seed_store_entry(&config, &key, "serde", dir.path());
    let entry_dir = config.store_dir().join(&key);

    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client.clone()).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .do_upload(&UploadJob {
            key: key.clone(),
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        })
        .await;

    assert!(resp.ok, "upload of a new entry should succeed: {resp:?}");
    assert!(
        client
            .head(&test_pack_object_key(&key, "serde"))
            .await
            .unwrap()
    );
    assert!(
        client
            .head(&test_manifest_object_key(&key, "serde"))
            .await
            .unwrap()
    );
    assert_v3_transfer_timestamps(&latest_transfer(&daemon));
}

#[tokio::test]
async fn test_do_upload_failure_records_v3_transfer_timestamps() {
    // Mock 404s the HEAD (not present -> proceed) then 403s the pack PUT, so
    // upload_entry errors and do_upload takes its Err branch: uploads_failed++
    // and a failure TransferEvent, returning Response::err (daemon.rs 1459-1500).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let key = test_cache_key("failed-upload");
    seed_store_entry(&config, &key, "serde", dir.path());
    let entry_dir = config.store_dir().join(&key);

    let client: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(PutFailBackend);
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .do_upload(&UploadJob {
            key,
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        })
        .await;

    assert!(!resp.ok, "a denied upload PUT must fail: {resp:?}");
    assert_eq!(
        daemon
            .transfer_counters
            .uploads_failed
            .load(Ordering::Relaxed),
        1
    );
    assert_v3_transfer_timestamps(&latest_transfer(&daemon));
}

#[tokio::test]
async fn test_do_upload_counts_anonymous_skip_as_skipped() {
    // An anonymous backend skips every write without touching the network,
    // so do_upload must count the skip where skipped uploads are counted —
    // not as a completed upload. It records no bytes and no transfer event,
    // writes nothing remote, and retires the intent. The key cache stays
    // untouched by construction: the skip returns before `note_key_present`.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let key = test_cache_key("anonymous-upload");
    seed_store_entry(&config, &key, "serde", dir.path());
    let entry_dir = config.store_dir().join(&key);

    let client: Arc<dyn crate::remote_backend::RemoteBackend> =
        Arc::new(crate::remote_backend::memory_backend_anonymous());
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client.clone()).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .do_upload(&UploadJob {
            key: key.clone(),
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        })
        .await;

    assert!(
        resp.ok,
        "an anonymous skip is a terminal no-op ok: {resp:?}"
    );
    assert_eq!(
        daemon
            .transfer_counters
            .uploads_skipped
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .transfer_counters
            .uploads_completed
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon
            .transfer_counters
            .bytes_uploaded
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        daemon
            .recent_transfers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty(),
        "a skipped upload records no transfer event"
    );
    assert!(
        !client
            .head(&test_pack_object_key(&key, "serde"))
            .await
            .unwrap(),
        "an anonymous upload must write nothing remote"
    );
    assert!(
        !upload_spool_path(&daemon.config, &key).exists(),
        "a skipped upload retires its intent"
    );
}

#[tokio::test]
async fn test_handle_build_started_falls_back_to_local_planning() {
    // With a remote configured but no planner endpoint (resolve_prefetch_plan
    // -> Ok(None)) and no local/remote candidates, handle_build_started runs
    // the fallback planner, finds nothing to prefetch, and returns ok.
    // Covers the fallback-planning branch (daemon.rs 2120-2132). Namespace is
    // None so no remote shard query is issued.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let req = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            crate_names: vec!["serde".into(), "tokio".into()],
            namespace: None,
            cargo_lock_deps: vec![],
            identity_key: Some("id/cold-build".into()),
            lock_path: None,
        },
        client_epoch: 0,
        client_version: None,
        session_id: "cold-session".into(),
    };
    let resp = daemon.handle_build_started(&req).await;
    assert!(
        resp.ok,
        "fallback with nothing to prefetch should be ok: {resp:?}"
    );
    let plan = daemon.active_plan.lock().unwrap();
    let plan = plan.as_ref().expect("cold build session must be tracked");
    assert_eq!(plan.session_id, "cold-session");
    assert_eq!(plan.identity_key.as_deref(), Some("id/cold-build"));
    assert!(plan.candidates.is_empty());
}

#[tokio::test]
async fn test_batch_remote_check_remote_path_with_injected_mock() {
    // Two checks against an empty backend: the batch
    // handler fans out handle_remote_check and returns one found=false per
    // check. Covers handle_batch_remote_check's remote path + join_all.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let key_a = test_cache_key("batch-a");
    let key_b = test_cache_key("batch-b");
    let entry_a = config
        .store_dir()
        .join(&key_a)
        .to_string_lossy()
        .into_owned();
    let entry_b = config
        .store_dir()
        .join(&key_b)
        .to_string_lossy()
        .into_owned();
    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_batch_remote_check(&BatchRemoteCheckRequest {
            checks: vec![
                RemoteCheckRequest {
                    key: key_a,
                    entry_dir: entry_a,
                    crate_name: "serde".into(),
                    deadline_ms: None,
                    shard_dir: None,
                },
                RemoteCheckRequest {
                    key: key_b,
                    entry_dir: entry_b,
                    crate_name: "tokio".into(),
                    deadline_ms: None,
                    shard_dir: None,
                },
            ],
        })
        .await;

    assert!(resp.ok);
    let results = resp.batch_results.expect("batch results present");
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r.found == Some(false)));
}

#[tokio::test]
async fn test_remote_check_failure_records_v3_transfer_timestamps() {
    // Injected mock: a garbage pack GET, so download_entry fails. Covers handle_remote_check's HIT branch +
    // download claim/semaphore + download_entry attempt + the error path.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let key = test_cache_key("corrupt-download");
    let entry_dir = config.store_dir().join(&key).to_string_lossy().into_owned();
    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(&client, &test_pack_object_key(&key, "serde"), b"not a pack").await;
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key,
            entry_dir,
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: None,
        })
        .await;

    // The entry was present remotely but its download failed -> error.
    assert!(
        !resp.ok,
        "download failure should surface as an error: {resp:?}"
    );
    assert!(resp.error.is_some());
    assert_v3_transfer_timestamps(&latest_transfer(&daemon));
}

/// The prefetch cap must always leave head-room in the permit pool for
/// interactive traffic (#485 Phase 0), across pool sizes.
#[test]
fn test_prefetch_concurrency_cap_reserves_interactive_permits() {
    assert_eq!(prefetch_concurrency_cap(16), 12); // default: 4 reserved
    assert_eq!(prefetch_concurrency_cap(8), 6); // 2 reserved
    assert_eq!(prefetch_concurrency_cap(4), 3); // 1 reserved
    assert_eq!(prefetch_concurrency_cap(2), 1); // 1 reserved
    assert_eq!(prefetch_concurrency_cap(1), 1); // degenerate: no reserve
    assert_eq!(prefetch_concurrency_cap(0), 1); // clamped like the pool
    assert_eq!(prefetch_concurrency_cap(64), 60); // reserve capped at 4
    for n in 2..=64u32 {
        assert!(
            prefetch_concurrency_cap(n) < n as usize,
            "pool {n}: prefetch must never be able to hold every permit"
        );
    }
}

/// GET 404 = clean miss (#485 Phase 0): a stale key-cache positive sends
/// the check straight to GET (no HEAD); when the object is gone the
/// response must be a miss (found=false), NOT an error, and the stale key
/// must be evicted from the key cache so the next check doesn't repeat it.
#[tokio::test]
async fn test_remote_check_known_positive_get_404_is_clean_miss() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    // The empty backend answers a clean miss (no HEAD happens — key cache
    // says positive).
    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    // Fresh, authoritative-positive key cache entry for the key.
    let key = test_cache_key("gone-positive");
    let mut keys = HashMap::new();
    keys.insert(key.clone(), "serde".to_string());
    daemon.key_cache.populate(keys).await;

    let resp = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key: key.clone(),
            entry_dir: daemon.entry_dir_for(&key).to_string_lossy().into_owned(),
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: None,
        })
        .await;

    assert!(
        resp.ok,
        "GET 404 must be a clean miss, not an error: {resp:?}"
    );
    assert_eq!(resp.found, Some(false));
    // The stale positive was evicted.
    assert_eq!(daemon.key_cache.check(&key).await, Some(false));
    // Not counted as a failed transfer.
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        0
    );
}

/// Build a valid v3 entry pack for `key` from a throwaway store.
fn build_entry_pack_with_meta(key: &str, crate_name: &str) -> (Vec<u8>, String) {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = test_config(tmp.path());
    let store = Store::open(&cfg).unwrap();
    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    let artifact = src.join("libfoo.rlib");
    std::fs::write(&artifact, b"real artifact bytes").unwrap();
    store
        .put(
            key,
            crate_name,
            &["lib".to_string()],
            &[],
            "x86_64-unknown-linux-gnu",
            "debug",
            &[(artifact, "libfoo.rlib".to_string())],
            "",
            "",
        )
        .unwrap();
    let entry_dir = store.entry_dir(key);
    let meta_bytes = std::fs::read(entry_dir.join("meta.json")).unwrap();
    let meta: crate::store::EntryMeta = serde_json::from_slice(&meta_bytes).unwrap();
    let packed =
        crate::remote_layout::create_entry_pack_zstd(&entry_dir, &store.blobs_dir(), &meta, 3)
            .unwrap();
    (packed, blake3::hash(&meta_bytes).to_hex().to_string())
}

fn build_entry_pack(key: &str, crate_name: &str) -> Vec<u8> {
    build_entry_pack_with_meta(key, crate_name).0
}

#[test]
fn packed_prefetch_context_is_derived_from_a_complete_build_intent() {
    let intent = kache_core::BuildIntent {
        crate_names: vec!["serde".into()],
        namespace: Some("linux/toolchain/release".into()),
        cargo_lock_deps: vec![("serde".into(), "1.0.0".into())],
        identity_key: None,
        lock_path: None,
    };
    let context = PackPrefetchContext::from_intent(&intent)
        .expect("a namespaced lockfile intent must enable catalog discovery");
    assert_eq!(context.namespace, "linux/toolchain/release");
    assert_eq!(context.shard_hashes.len(), 1);
    assert!(crate::cache_key::is_valid_cache_key(&context.selector));
}

async fn seed_packed_catalog(
    backend: &Arc<dyn crate::remote_backend::RemoteBackend>,
    context: &PackPrefetchContext,
    entries: Vec<crate::remote_pack::PackInputEntry>,
    object_override: Option<Vec<u8>>,
) -> crate::remote_pack::BuiltPack {
    let built = crate::remote_pack::build_pack(
        "prefix",
        entries,
        crate::remote_pack::DEFAULT_MAX_PACK_BYTES,
    )
    .unwrap();
    put_test_object(
        backend,
        &built.object_key,
        object_override.as_deref().unwrap_or(&built.bytes),
    )
    .await;
    let created_at_ms = unix_time_ms();
    let catalog = crate::remote_pack::PackCatalog {
        version: crate::remote_pack::CATALOG_VERSION,
        key_schema: crate::cache_key::CACHE_KEY_VERSION,
        manifest_key: context.manifest_key.clone(),
        namespace: context.namespace.clone(),
        selector_hash: context.selector.clone(),
        shard_hashes: context.shard_hashes.clone(),
        created_at_ms,
        expires_at_ms: created_at_ms + 60_000,
        packs: vec![crate::remote_pack::CatalogPackRef {
            digest: built.digest.clone(),
            pack_bytes: built.bytes.len() as u64,
            entries: built
                .index
                .entries
                .iter()
                .map(|entry| crate::remote_pack::CatalogEntry {
                    cache_key: entry.cache_key.clone(),
                    crate_name: entry.crate_name.clone(),
                    meta_digest: entry.meta_digest.clone(),
                })
                .collect(),
        }],
        fallback_entries: Vec::new(),
    };
    let encoded = crate::remote_pack::encode_catalog("prefix", catalog).unwrap();
    put_test_object(backend, &encoded.object_key, &encoded.bytes).await;
    built
}

async fn wait_for_store_entry(daemon: &Arc<Daemon>, key: &str) {
    for _ in 0..200 {
        if daemon
            .with_store(|store| Ok(store.get(key)?.is_some()))
            .unwrap_or(false)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for imported entry {}", key_prefix(key));
}

fn traversal_entry_payload() -> Vec<u8> {
    let body = b"escape";
    let mut header = [0u8; 512];
    header[..13].copy_from_slice(b"../escape.txt");
    header[100..107].copy_from_slice(b"0000644");
    let size = format!("{:011o}", body.len());
    header[124..135].copy_from_slice(size.as_bytes());
    header[156] = b'0';
    header[148..156].fill(b' ');
    let checksum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
    header[148..156].copy_from_slice(format!("{checksum:06o}\0 ").as_bytes());
    let mut tar = Vec::new();
    tar.extend_from_slice(&header);
    tar.extend_from_slice(body);
    tar.extend(std::iter::repeat_n(0, 512 - body.len()));
    tar.extend(std::iter::repeat_n(0, 1024));
    zstd::stream::encode_all(std::io::Cursor::new(tar), 3).unwrap()
}

#[test]
fn packed_receipt_queue_bounds_allocated_bytes_and_entries_independently() {
    let mut queue = PrefetchReceiptQueue::default();
    queue.push(TransferEvent {
        object_key: String::with_capacity((2 << 20) - std::mem::size_of::<TransferEvent>()),
        ..Default::default()
    });
    assert_eq!(queue.events.len(), 1, "exact byte boundary is admitted");
    queue.push(TransferEvent::default());
    assert_eq!(queue.events.len(), 1, "additional data exceeds byte bound");
    assert!(queue.overflowed);
    drop(queue.drain());
    queue.push(TransferEvent::default());
    assert_eq!(queue.events.len(), 1, "draining releases retained capacity");
    assert!(
        queue.overflowed,
        "lost coverage remains visible after draining"
    );

    let mut queue = PrefetchReceiptQueue::default();
    queue.push(TransferEvent {
        accounting: Some(PrefetchAccounting {
            entries: vec![PackedEntryTransfer::default(); 4096],
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(queue.events.len(), 1, "exact entry boundary is admitted");
    queue.push(TransferEvent {
        accounting: Some(PrefetchAccounting {
            entries: vec![PackedEntryTransfer::default()],
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(queue.events.len(), 1, "entry bound is independent of bytes");
    assert!(queue.overflowed);
}

#[test]
fn packed_receipt_queue_drain_returns_queued_events_and_clears_the_queue() {
    let mut queue = PrefetchReceiptQueue::default();
    queue.push(TransferEvent {
        object_key: "keep-me".into(),
        ..TransferEvent::default()
    });
    assert!(queue.retained_bytes > 0);
    let drained = queue.drain();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].object_key, "keep-me");
    assert!(queue.events.is_empty());
    assert_eq!(queue.retained_bytes, 0);
    assert_eq!(queue.entries, 0);
    queue.push(TransferEvent {
        object_key: "after-drain".into(),
        ..TransferEvent::default()
    });
    assert_eq!(queue.events.len(), 1);
    assert_eq!(queue.events[0].object_key, "after-drain");
}

fn packed_receipt_origin(session: usize, plan: usize, source: usize) -> PrefetchOrigin {
    PrefetchOrigin {
        session_id: String::with_capacity(session),
        plan_id: String::with_capacity(plan),
        source: String::with_capacity(source),
        ..PrefetchOrigin::default()
    }
}

fn packed_receipt_retained_bytes(event: &TransferEvent) -> usize {
    fn origin_bytes(origin: &PrefetchOrigin) -> usize {
        origin.session_id.capacity() + origin.plan_id.capacity() + origin.source.capacity()
    }
    let mut bytes = std::mem::size_of::<TransferEvent>()
        + event.crate_name.capacity()
        + event.format.capacity()
        + event.cache_key.capacity()
        + event.object_key.capacity()
        + event.outcome.capacity()
        + event.prefetch.as_ref().map_or(0, origin_bytes);
    if let Some(accounting) = &event.accounting {
        bytes += accounting.entries.capacity() * std::mem::size_of::<PackedEntryTransfer>();
        for entry in &accounting.entries {
            bytes += entry.cache_key.capacity()
                + entry.crate_name.capacity()
                + entry.outcome.capacity()
                + origin_bytes(&entry.prefetch);
        }
    }
    bytes
}

#[test]
fn packed_receipt_queue_counts_origin_and_nested_entry_allocations() {
    let mut entries = Vec::with_capacity(8);
    entries.push(PackedEntryTransfer {
        cache_key: String::with_capacity(8),
        crate_name: String::with_capacity(16),
        outcome: String::with_capacity(32),
        prefetch: packed_receipt_origin(8, 16, 32),
        ..PackedEntryTransfer::default()
    });
    let event = TransferEvent {
        crate_name: String::with_capacity(8),
        format: String::with_capacity(16),
        cache_key: String::with_capacity(32),
        object_key: String::with_capacity(64),
        outcome: String::with_capacity(4),
        prefetch: Some(packed_receipt_origin(8, 16, 32)),
        accounting: Some(PrefetchAccounting {
            entries,
            ..PrefetchAccounting::default()
        }),
        ..TransferEvent::default()
    };
    let expected = packed_receipt_retained_bytes(&event);
    assert!(
        expected > std::mem::size_of::<TransferEvent>(),
        "origin and entry string allocations must contribute: {expected}"
    );
    let mut queue = PrefetchReceiptQueue::default();
    queue.push(event);
    assert_eq!(queue.events.len(), 1);
    assert!(!queue.overflowed);
    assert_eq!(queue.retained_bytes, expected);
    assert_eq!(queue.entries, 1);
}

#[test]
fn packed_receipt_drop_stamps_unfinished_and_keeps_finished_times() {
    let queue = Arc::new(Mutex::new(PrefetchReceiptQueue::default()));
    drop(PrefetchReceipt::new(
        queue.clone(),
        PrefetchOrigin::default(),
        "unfinished",
        "pack",
        PrefetchOperation::Get,
    ));
    let unfinished = queue.lock().unwrap().drain();
    assert_eq!(unfinished.len(), 1);
    assert_v3_transfer_timestamps(&unfinished[0]);
    assert_eq!(unfinished[0].outcome, "cancelled");

    let mut receipt = PrefetchReceipt::new(
        queue.clone(),
        PrefetchOrigin::default(),
        "finished",
        "pack",
        PrefetchOperation::Get,
    );
    receipt.finish("completed");
    receipt.event.finished_at_unix_ms = 1_700_000_000_123;
    drop(receipt);
    let finished = queue.lock().unwrap().drain();
    assert_eq!(finished.len(), 1);
    assert_eq!(finished[0].finished_at_unix_ms, 1_700_000_000_123);
    assert_eq!(finished[0].timestamp, 1_700_000_000);
    assert_ne!(finished[0].timestamp, 123);
    assert_eq!(finished[0].outcome, "completed");
}

#[test]
fn finish_open_prefetch_receipt_stamps_unfinished_and_keeps_finished() {
    let queue = Arc::new(Mutex::new(PrefetchReceiptQueue::default()));
    let mut open_ok = PrefetchReceipt::new(
        queue.clone(),
        PrefetchOrigin::default(),
        "open-ok",
        "v3",
        PrefetchOperation::List,
    );
    finish_open_prefetch_receipt(&mut open_ok, true);
    assert_eq!(open_ok.event.outcome, "completed");
    assert!(open_ok.event.ok);
    assert_ne!(open_ok.event.finished_at_unix_ms, 0);

    let mut open_err = PrefetchReceipt::new(
        queue.clone(),
        PrefetchOrigin::default(),
        "open-err",
        "v3",
        PrefetchOperation::List,
    );
    finish_open_prefetch_receipt(&mut open_err, false);
    assert_eq!(open_err.event.outcome, "error");
    assert!(!open_err.event.ok);
    assert_ne!(open_err.event.finished_at_unix_ms, 0);

    let mut already = PrefetchReceipt::new(
        queue,
        PrefetchOrigin::default(),
        "already",
        "v3",
        PrefetchOperation::List,
    );
    already.finish("completed");
    already.event.finished_at_unix_ms = 1_700_000_000_123;
    already.event.elapsed_ms = 41;
    finish_open_prefetch_receipt(&mut already, false);
    assert_eq!(already.event.outcome, "completed");
    assert!(already.event.ok);
    assert_eq!(already.event.finished_at_unix_ms, 1_700_000_000_123);
    assert_eq!(already.event.elapsed_ms, 41);
}

#[test]
fn prefetch_backend_observer_received_sums_request_and_body_ms() {
    let queue = Arc::new(Mutex::new(PrefetchReceiptQueue::default()));
    let mut receipt = PrefetchReceipt::new(
        queue,
        PrefetchOrigin::default(),
        "obj",
        "v3",
        PrefetchOperation::Get,
    );
    let stats = PrefetchStats::new();
    let transfers = TransferCounters::new();
    {
        let mut observer = PrefetchBackendObserver {
            receipt: &mut receipt,
            stats: &stats,
            transfers: &transfers,
            network_started: None,
        };
        crate::remote_layout::DownloadObserver::received(
            &mut observer,
            Some(&crate::remote_backend::GetTransfer {
                bytes: 16,
                request_ms: 7,
                body_ms: 5,
            }),
        );
    }
    assert_eq!(receipt.event.compressed_bytes, 16);
    assert_eq!(receipt.event.request_ms, 7);
    assert_eq!(receipt.event.body_ms, 5);
    assert_eq!(receipt.event.network_ms, 12);
    assert!(receipt.accounting().bytes_complete);
    assert_eq!(stats.v3_bytes_downloaded.load(Ordering::Relaxed), 16);
    assert_eq!(stats.bytes_downloaded.load(Ordering::Relaxed), 16);
    assert_eq!(transfers.bytes_downloaded.load(Ordering::Relaxed), 16);
}

#[test]
fn charge_packed_import_accumulates_each_entry() {
    let mut event = TransferEvent::default();
    charge_packed_import(&mut event, 11, 7);
    charge_packed_import(&mut event, 13, 5);
    assert_eq!(event.original_bytes, 24);
    assert_eq!(event.extract_ms, 12);
}

#[tokio::test]
async fn packed_receipts_require_every_writer_to_finish() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    {
        let mut writers = daemon.prefetch_receipt_writers.lock().unwrap();
        writers.push(tokio::task::spawn_blocking(|| {}));
        writers.push(tokio::task::spawn_blocking(|| {
            panic!("injected writer join failure");
        }));
    }
    assert!(!daemon.finish_prefetch_receipts().await);
}

#[tokio::test]
async fn packed_receipt_flush_retains_recent_history_below_the_cap() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    for index in 0..2 {
        drop(PrefetchReceipt::new(
            daemon.prefetch_receipts.clone(),
            PrefetchOrigin::default(),
            &format!("recent-{index}"),
            "pack",
            PrefetchOperation::Get,
        ));
    }
    assert!(daemon.finish_prefetch_receipts().await);
    assert_eq!(daemon.recent_transfers.lock().unwrap().len(), 2);

    for index in 0..51 {
        drop(PrefetchReceipt::new(
            daemon.prefetch_receipts.clone(),
            PrefetchOrigin::default(),
            &format!("capped-{index}"),
            "pack",
            PrefetchOperation::Get,
        ));
    }
    assert!(daemon.finish_prefetch_receipts().await);
    assert_eq!(daemon.recent_transfers.lock().unwrap().len(), 50);
}

#[tokio::test]
async fn packed_shutdown_timeout_marks_incomplete_when_receipts_are_complete() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.install_plan("session", "plan", "advisory", std::iter::empty(), None);
    daemon
        .spawn_prefetch_task(
            PrefetchOrigin {
                session_id: "other-session".into(),
                plan_id: "other-plan".into(),
                source: "fallback".into(),
                ..PrefetchOrigin::default()
            },
            std::future::pending(),
        )
        .unwrap();
    assert!(daemon.finish_prefetch_shutdown(Duration::ZERO).await);
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].closure_reason, "shutdown_timeout");
    assert!(summaries[0].incomplete);
    assert!(summaries[0].cancelled);
}

#[tokio::test]
async fn packed_shutdown_incomplete_receipts_mark_incomplete_without_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.install_plan("session", "plan", "advisory", std::iter::empty(), None);
    daemon
        .prefetch_receipts
        .lock()
        .unwrap()
        .push(TransferEvent {
            object_key: String::with_capacity((2 << 20) + 1),
            ..TransferEvent::default()
        });
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(1))
            .await
    );
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].closure_reason, "shutdown");
    assert!(summaries[0].incomplete);
    assert!(summaries[0].cancelled);
}

#[tokio::test]
async fn packed_receipts_use_one_writer_and_drain_while_disk_is_blocked() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    std::fs::create_dir_all(&daemon.config.runtime_dir).unwrap();
    let lock_path = daemon.config.runtime_dir.join("transfers.jsonl.lock");
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)
        .unwrap();
    lock.lock().unwrap();
    for index in 0..100 {
        drop(PrefetchReceipt::new(
            daemon.prefetch_receipts.clone(),
            PrefetchOrigin::default(),
            &format!("pack-{index}"),
            "pack",
            PrefetchOperation::Get,
        ));
        daemon.flush_prefetch_receipts();
        if index == 0 {
            daemon.install_plan(
                "writer-session",
                "writer-plan",
                "fallback",
                std::iter::empty(),
                None,
            );
            daemon.finalize_inactive_plan(0);
            let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
            assert_eq!(summaries[0].closure_reason, "inactivity");
            assert!(
                summaries[0].incomplete,
                "a blocked writer can still lose records"
            );
        }
    }
    assert_eq!(daemon.prefetch_receipt_writers.lock().unwrap().len(), 1);
    assert_eq!(daemon.prefetch_receipts.lock().unwrap().events.len(), 99);
    lock.unlock().unwrap();
    assert!(daemon.finish_prefetch_receipts().await);
    assert_eq!(
        events::read_transfers(&daemon.config.transfer_log_path())
            .unwrap()
            .len(),
        100
    );
    assert!(daemon.prefetch_receipts.lock().unwrap().events.is_empty());
    assert!(!daemon.prefetch_receipts.lock().unwrap().writing);
}

#[tokio::test]
async fn packed_normal_summary_exposes_overflow_log_failure_and_pending_tasks() {
    for loss in [
        "overflow",
        "log_failure",
        "receipt",
        "task",
        "cancelled_task",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let daemon = Arc::new(Daemon::new(test_config(dir.path())));
        daemon.install_plan(
            "normal-session",
            "normal-plan",
            "fallback",
            std::iter::empty(),
            None,
        );
        match loss {
            "overflow" => daemon
                .prefetch_receipts
                .lock()
                .unwrap()
                .push(TransferEvent {
                    object_key: String::with_capacity((2 << 20) + 1),
                    ..Default::default()
                }),
            "log_failure" => {
                std::fs::create_dir_all(daemon.config.transfer_log_path()).unwrap();
                drop(PrefetchReceipt::new(
                    daemon.prefetch_receipts.clone(),
                    PrefetchOrigin::default(),
                    "pack-key",
                    "pack",
                    PrefetchOperation::Get,
                ));
                assert!(!daemon.finish_prefetch_receipts().await);
            }
            "receipt" => {
                drop(PrefetchReceipt::new(
                    daemon.prefetch_receipts.clone(),
                    PrefetchOrigin::default(),
                    "queued-record",
                    "pack",
                    PrefetchOperation::Get,
                ));
            }
            "task" => {
                daemon
                    .spawn_prefetch_task(PrefetchOrigin::default(), std::future::pending())
                    .unwrap();
            }
            "cancelled_task" => {
                let receiver = daemon
                    .spawn_prefetch_task(PrefetchOrigin::default(), async {
                        panic!("cancelled before normal closure")
                    })
                    .unwrap();
                assert!(receiver.await.is_err());
            }
            _ => unreachable!(),
        }
        daemon.finalize_inactive_plan(0);
        let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].closure_reason, "inactivity");
        assert!(
            summaries[0].incomplete,
            "lost or unfinished coverage: {loss}"
        );
        daemon.finish_prefetch_shutdown(Duration::ZERO).await;
    }
}

#[tokio::test]
async fn packed_receipt_overflow_and_writer_panic_remain_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon
        .prefetch_receipts
        .lock()
        .unwrap()
        .push(TransferEvent {
            object_key: String::with_capacity((2 << 20) + 1),
            ..Default::default()
        });
    assert!(!daemon.finish_prefetch_receipts().await);
    assert!(daemon.prefetch_receipts.lock().unwrap().events.is_empty());
    daemon.prefetch_receipts.lock().unwrap().writing = true;
    let guard = PrefetchReceiptWriter {
        queue: daemon.prefetch_receipts.clone(),
        failed: daemon.prefetch_receipt_failed.clone(),
        armed: true,
    };
    assert!(
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            panic!("injected receipt writer failure");
        })
        .await
        .is_err()
    );
    assert!(!daemon.prefetch_receipts.lock().unwrap().writing);
    assert!(daemon.prefetch_receipt_failed.load(Ordering::Acquire));
    drop(PrefetchReceipt::new(
        daemon.prefetch_receipts.clone(),
        PrefetchOrigin::default(),
        "after-panic",
        "pack",
        PrefetchOperation::Get,
    ));
    assert!(!daemon.finish_prefetch_receipts().await);
    assert_eq!(
        events::read_transfers(&daemon.config.transfer_log_path())
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn packed_receipt_distinguishes_queued_and_inflight_cancellation() {
    for queued in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path());
        config.remote = Some(test_remote_config());
        let daemon = Arc::new(Daemon::new(config));
        let started = Arc::new(Notify::new());
        assert!(
            daemon
                .remote_backend
                .set(Arc::new(BlockingPackBackend {
                    inner: test_remote_backend(),
                    pack_started: started.clone(),
                    release_pack: Arc::new(tokio::sync::Semaphore::new(0)),
                    v3_get_started: None,
                }))
                .is_ok()
        );
        let v3 = daemon.v3_remote().await.unwrap().clone();
        let permit = if queued {
            Some(
                daemon
                    .prefetch_gate
                    .clone()
                    .acquire_many_owned(daemon.prefetch_gate.available_permits() as u32)
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let backend_started = started.notified();
        tokio::pin!(backend_started);
        backend_started.as_mut().enable();
        let (ready, entered) = tokio::sync::oneshot::channel();
        let worker = daemon.clone();
        let task = tokio::spawn(async move {
            let key = "prefix/v4/prefetch/packs/test";
            let mut receipt = PrefetchReceipt::new(
                worker.prefetch_receipts.clone(),
                PrefetchOrigin::default(),
                key,
                "pack",
                PrefetchOperation::Get,
            );
            ready.send(()).unwrap();
            let _ = worker
                .packed_prefetch_get(&v3, key, 1024, "test GET", &mut receipt)
                .await;
        });
        entered.await.unwrap();
        if !queued {
            tokio::time::timeout(Duration::from_secs(2), backend_started)
                .await
                .unwrap();
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(permit);
        assert!(daemon.finish_prefetch_receipts().await);
        let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
        assert_eq!(transfers.len(), 1);
        let event = &transfers[0];
        assert_eq!(event.request_count, u32::from(!queued));
        assert_eq!(event.compressed_bytes, 0);
        assert_eq!(event.outcome, "cancelled");
        assert_v3_transfer_timestamps(event);
        assert_eq!(event.accounting.as_ref().unwrap().bytes_complete, queued);
        assert!(event.accounting.as_ref().unwrap().requests_complete);
    }
}

#[tokio::test]
async fn packed_receipt_log_failure_marks_accounting_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    std::fs::create_dir_all(daemon.config.transfer_log_path()).unwrap();
    drop(PrefetchReceipt::new(
        daemon.prefetch_receipts.clone(),
        PrefetchOrigin::default(),
        "pack-key",
        "pack",
        PrefetchOperation::Get,
    ));
    assert!(!daemon.finish_prefetch_receipts().await);
    assert_eq!(daemon.recent_transfers.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn packed_receipt_survives_cancellation_after_body_before_import() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    let mut receipt = PrefetchReceipt::new(
        daemon.prefetch_receipts.clone(),
        PrefetchOrigin::default(),
        "pack-key",
        "pack",
        PrefetchOperation::Get,
    );
    receipt.event.request_count = 1;
    receipt.received(&crate::remote_backend::GetObject {
        body: bytes::Bytes::from_static(b"received before cancellation"),
        request_ms: 7,
        body_ms: 11,
    });
    let (ready, received) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _receipt = receipt;
        ready.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    received.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(daemon.finish_prefetch_receipts().await);
    let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
    assert_eq!(transfers.len(), 1);
    let event = &transfers[0];
    assert_eq!(event.compressed_bytes, 28);
    assert_eq!(event.request_count, 1);
    assert_eq!(event.request_ms, 7);
    assert_eq!(event.body_ms, 11);
    assert_eq!(event.outcome, "cancelled");
    assert!(!event.ok);
    assert!(event.accounting.as_ref().unwrap().bytes_complete);
    assert!(event.accounting.as_ref().unwrap().entries.is_empty());
    assert!(daemon.finish_prefetch_receipts().await);
    assert_eq!(
        events::read_transfers(&daemon.config.transfer_log_path())
            .unwrap()
            .len(),
        1
    );
}

enum TestCatalogHead {
    Missing,
    Valid,
    Invalid,
}

async fn packed_imports_with_discovery(
    listing: bool,
    refused: bool,
    head: Option<TestCatalogHead>,
) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote_key_listing = listing;
    config.prefetch_catalog_head = head.is_some();
    config.remote = Some(test_remote_config());
    let remote = config.remote.clone().unwrap();
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    daemon.listing_refused.store(refused, Ordering::Relaxed);
    let deps = vec![("serde".to_string(), "1.0.0".to_string())];
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &deps,
    )
    .unwrap();
    let key = test_cache_key("unlisted-pack");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    seed_packed_catalog(
        &backend,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload,
        }],
        None,
    )
    .await;
    if let Some(head) = head {
        use TestCatalogHead::{Invalid, Missing, Valid};
        let prefix = crate::remote_pack::catalog_prefix("prefix", &context.selector).unwrap();
        let key = format!("prefix/v4/prefetch/catalogs/{}/head.json", context.selector);
        let objects = backend.list(&prefix).await.unwrap();
        let reference =
            crate::remote_pack::latest_catalog_object("prefix", &context.selector, &objects)
                .unwrap()
                .unwrap();
        let digest = match head {
            Missing => None,
            Valid => Some(reference.digest.as_str()),
            Invalid => Some("../../other-prefix"),
        };
        if let Some(digest) = digest {
            let pointer = serde_json::json!({
                "created_at_ms": reference.created_at_ms,
                "digest": digest,
            });
            put_test_object(&backend, &key, &serde_json::to_vec(&pointer).unwrap()).await;
        }
    }
    let candidates = vec![(key.clone(), "serde".to_string(), daemon.entry_dir_for(&key))];
    let v3 = daemon.v3_remote().await.unwrap();
    daemon
        .try_packed_prefetch(
            &context,
            v3,
            &remote,
            &candidates,
            0,
            &PackedAttribution {
                origin: &PrefetchOrigin::default(),
                ranks: &HashMap::new(),
                sources: &HashMap::new(),
            },
        )
        .await
        .len()
}

#[tokio::test]
async fn packed_prefetch_discovers_catalogs_by_list_or_exact_key() {
    assert_eq!(packed_imports_with_discovery(true, false, None).await, 1);
    assert_eq!(packed_imports_with_discovery(false, false, None).await, 0);
    assert_eq!(packed_imports_with_discovery(true, true, None).await, 0);
    use TestCatalogHead::{Invalid, Missing, Valid};
    assert_eq!(
        packed_imports_with_discovery(false, false, Some(Valid)).await,
        1
    );
    assert_eq!(
        packed_imports_with_discovery(true, true, Some(Valid)).await,
        1
    );
    assert_eq!(
        packed_imports_with_discovery(false, false, Some(Missing)).await,
        0
    );
    assert_eq!(
        packed_imports_with_discovery(false, false, Some(Invalid)).await,
        0
    );
}

#[test]
fn a_zero_refresh_interval_means_no_periodic_refresh() {
    assert_eq!(key_cache_refresh_period(0), None);
    assert_eq!(
        key_cache_refresh_period(60),
        Some(std::time::Duration::from_secs(60))
    );
}

#[test]
fn only_a_refused_listing_marks_the_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    daemon.record_refresher_exit(RefresherExit::PeriodicRefreshDisabled);
    assert!(!daemon.listing_refused.load(Ordering::Relaxed));
    daemon.record_refresher_exit(RefresherExit::ListingRefused);
    assert!(daemon.listing_refused.load(Ordering::Relaxed));
}

#[tokio::test]
async fn packed_prefetch_discovers_one_pack_and_batch_imports_all_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    config.prefetch_max_bytes = 0;
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let deps = vec![("serde".to_string(), "1.0.0".to_string())];
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &deps,
    )
    .unwrap();
    let key_a = test_cache_key("packed-batch-a");
    let key_b = test_cache_key("packed-batch-b");
    let (payload_a, meta_a) = build_entry_pack_with_meta(&key_a, "serde");
    let (payload_b, meta_b) = build_entry_pack_with_meta(&key_b, "tokio");
    let payload_bytes = [payload_a.len() as u64, payload_b.len() as u64];
    let built = seed_packed_catalog(
        &backend,
        &context,
        vec![
            crate::remote_pack::PackInputEntry {
                cache_key: key_a.clone(),
                crate_name: "serde".into(),
                meta_digest: meta_a,
                payload: payload_a,
            },
            crate::remote_pack::PackInputEntry {
                cache_key: key_b.clone(),
                crate_name: "tokio".into(),
                meta_digest: meta_b,
                payload: payload_b,
            },
        ],
        None,
    )
    .await;

    let sentinel = test_cache_key("existing-prefetched-key");
    daemon
        .prefetched_keys
        .write()
        .await
        .insert(sentinel.clone());

    daemon.install_plan(
        "later-session",
        "later-plan",
        "fallback",
        [key_a.clone(), key_b.clone()].into_iter(),
        None,
    );
    let response = daemon
        .handle_prefetch_with_context(
            &PrefetchRequest {
                keys: vec![(key_a.clone(), "serde".into())],
                warm_all: false,
                origin: Some(PrefetchOrigin {
                    session_id: "packed-session".into(),
                    plan_id: "packed-plan".into(),
                    source: "advisory".into(),
                    ..Default::default()
                }),
                candidate_sources: HashMap::from([(
                    key_a.clone(),
                    kache_core::CandidateSource::Manifest,
                )]),
            },
            Some(context),
            Instant::now(),
        )
        .await;
    assert!(response.ok);
    wait_for_store_entry(&daemon, &key_a).await;
    wait_for_store_entry(&daemon, &key_b).await;
    assert!(
        daemon
            .with_store(|store| Ok(store.get(&key_a)?.is_some()))
            .unwrap()
    );
    assert!(
        daemon
            .with_store(|store| Ok(store.get(&key_b)?.is_some()))
            .unwrap()
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .pack_requests_total
            .load(Ordering::Relaxed),
        3
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_requests_total
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        daemon
            .active_plan
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .downloaded
            .is_empty(),
        "a later plan cannot claim these pack imports"
    );
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(2))
            .await
    );
    let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
    assert_eq!(transfers.len(), 3, "one LIST, catalog GET and pack GET");
    assert_eq!(
        transfers
            .iter()
            .map(|event| event.request_count)
            .sum::<u32>(),
        3
    );
    let list = transfers
        .iter()
        .find(|event| event.accounting.as_ref().unwrap().operation == PrefetchOperation::List)
        .unwrap();
    assert_eq!(list.accounting.as_ref().unwrap().list_result_count, Some(1));
    assert!(!list.accounting.as_ref().unwrap().bytes_complete);
    let pack = transfers
        .iter()
        .find(|event| event.format == "pack")
        .unwrap();
    assert_eq!(pack.compressed_bytes, built.bytes.len() as u64);
    assert_eq!(pack.outcome, "completed");
    assert!(pack.ok);
    assert_v3_transfer_timestamps(pack);
    assert!(pack.original_bytes > 0);
    let accounting = pack.accounting.as_ref().unwrap();
    assert!(accounting.bytes_complete && accounting.requests_complete);
    assert_eq!(accounting.entries.len(), 2);
    for (key, bytes, rank, crate_name) in [
        (&key_a, payload_bytes[0], Some(0), "serde"),
        (&key_b, payload_bytes[1], None, "tokio"),
    ] {
        let entry = accounting
            .entries
            .iter()
            .find(|entry| &entry.cache_key == key)
            .unwrap();
        assert_eq!(entry.compressed_bytes, bytes);
        assert_eq!(entry.crate_name, crate_name);
        assert_eq!(entry.outcome, "completed");
        assert!(entry.finished_at_ms >= pack.started_at_unix_ms);
        assert!(entry.finished_at_ms <= pack.finished_at_unix_ms);
        assert_eq!(entry.prefetch.session_id, "packed-session");
        assert_eq!(entry.prefetch.plan_id, "packed-plan");
        assert_eq!(entry.prefetch.candidate_rank, rank);
        assert_eq!(
            entry.prefetch.candidate_source,
            if rank.is_some() {
                kache_core::CandidateSource::Manifest
            } else {
                kache_core::CandidateSource::Unknown
            }
        );
    }
    assert!(
        pack.compressed_bytes > payload_bytes.iter().sum::<u64>(),
        "header bytes remain in physical denominator"
    );
    let prefetched = daemon.prefetched_keys.read().await;
    assert!(prefetched.contains(&sentinel));
    assert!(prefetched.contains(&key_a));
    assert!(prefetched.contains(&key_b));
}

#[tokio::test]
async fn packed_prefetch_drains_bodies_with_room_for_only_one_object() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    let remote = test_remote_config();
    config.remote = Some(remote.clone());
    config.prefetch_max_bytes = 0;
    config.s3_concurrency = 4;
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(
        crate::remote_backend::memory_backend_with_download_budget(1),
    );
    let daemon = Arc::new(Daemon::new(config));
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &[("serde".to_string(), "1.0.0".to_string())],
    )
    .unwrap();
    let mut packs = Vec::new();
    let mut candidates = Vec::new();
    for name in ["first", "second", "third"] {
        let key = test_cache_key(name);
        let (payload, meta_digest) = build_entry_pack_with_meta(&key, name);
        let built = crate::remote_pack::build_pack(
            "prefix",
            vec![crate::remote_pack::PackInputEntry {
                cache_key: key.clone(),
                crate_name: name.into(),
                meta_digest: meta_digest.clone(),
                payload,
            }],
            1 << 20,
        )
        .unwrap();
        put_test_object(&backend, &built.object_key, &built.bytes).await;
        packs.push(crate::remote_pack::CatalogPackRef {
            digest: built.digest,
            pack_bytes: built.bytes.len() as u64,
            entries: vec![crate::remote_pack::CatalogEntry {
                cache_key: key.clone(),
                crate_name: name.into(),
                meta_digest,
            }],
        });
        candidates.push((key.clone(), name.into(), daemon.entry_dir_for(&key)));
    }
    let now = unix_time_ms();
    let encoded = crate::remote_pack::encode_catalog(
        "prefix",
        crate::remote_pack::PackCatalog {
            version: crate::remote_pack::CATALOG_VERSION,
            key_schema: crate::cache_key::CACHE_KEY_VERSION,
            manifest_key: context.manifest_key.clone(),
            namespace: context.namespace.clone(),
            selector_hash: context.selector.clone(),
            shard_hashes: context.shard_hashes.clone(),
            created_at_ms: now,
            expires_at_ms: now + 60_000,
            packs,
            fallback_entries: Vec::new(),
        },
    )
    .unwrap();
    put_test_object(&backend, &encoded.object_key, &encoded.bytes).await;
    // A later pack holds the only reservation before the first GET starts.
    // Waiting for input order would retain that body and deadlock the first.
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(ReorderedPackBackend {
        inner: backend,
        first_key: crate::remote_pack::pack_object_key("prefix", &encoded.catalog.packs[0].digest)
            .unwrap(),
        later_downloaded: Notify::new(),
    });
    daemon.set_remote_backend_for_test(backend);
    let v3 = daemon.v3_remote().await.unwrap();
    let prefetch_started = Instant::now();
    let imported = tokio::time::timeout(
        Duration::from_secs(30),
        daemon.try_packed_prefetch(
            &context,
            v3,
            &remote,
            &candidates,
            0,
            &PackedAttribution {
                origin: &PrefetchOrigin::default(),
                ranks: &HashMap::new(),
                sources: &HashMap::new(),
            },
        ),
    )
    .await
    .unwrap_or_else(|error| {
        panic!(
            "catalog and pack bodies must be released while the queue is draining: {error}; \
             elapsed={:?}, requests={}, decoded_packs={}, imported_entries={}",
            prefetch_started.elapsed(),
            daemon
                .prefetch_stats
                .pack_requests_total
                .load(Ordering::Relaxed),
            daemon
                .transfer_counters
                .downloads_completed
                .load(Ordering::Relaxed),
            daemon
                .prefetch_stats
                .downloads_completed
                .load(Ordering::Relaxed),
        )
    });
    assert_eq!(imported.len(), 3);
    for (key, _, _) in candidates {
        assert!(imported.contains(&key));
        assert!(
            daemon
                .with_store(|store| Ok(store.get(&key)?.is_some()))
                .unwrap()
        );
    }
    assert_eq!(
        daemon
            .prefetch_stats
            .pack_requests_total
            .load(Ordering::Relaxed),
        5
    );
}

#[tokio::test]
async fn packed_prefetch_response_returns_before_blocked_pack_get() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let inner = test_remote_backend();
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &[("serde".to_string(), "1.0.0".to_string())],
    )
    .unwrap();
    let key = test_cache_key("nonblocking-prefetch-pack");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    seed_packed_catalog(
        &inner,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload,
        }],
        None,
    )
    .await;

    let pack_started = Arc::new(Notify::new());
    let release_pack = Arc::new(tokio::sync::Semaphore::new(0));
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(BlockingPackBackend {
        inner,
        pack_started: pack_started.clone(),
        release_pack: release_pack.clone(),
        v3_get_started: None,
    });
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend).is_ok());

    let started = pack_started.notified();
    tokio::pin!(started);
    started.as_mut().enable();
    let response = tokio::time::timeout(
        Duration::from_secs(10),
        daemon.handle_prefetch_with_context(
            &PrefetchRequest {
                keys: vec![(key.clone(), "serde".into())],
                warm_all: false,
                origin: None,
                candidate_sources: HashMap::new(),
            },
            Some(context),
            Instant::now(),
        ),
    )
    .await
    .expect("prefetch acknowledgement must not await the pack GET");
    assert!(response.ok);
    tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .expect("background coordinator should start the pack GET");
    assert!(!daemon.entry_dir_for(&key).exists());

    release_pack.add_permits(1);
    wait_for_store_entry(&daemon, &key).await;
}

#[tokio::test]
async fn demand_v3_read_completes_while_a_prefetch_pack_is_blocked() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let inner = test_remote_backend();
    let deps = vec![("serde".to_string(), "1.0.0".to_string())];
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &deps,
    )
    .unwrap();
    let packed_key = test_cache_key("blocked-prefetch-pack");
    let (packed_payload, packed_meta) = build_entry_pack_with_meta(&packed_key, "serde");
    seed_packed_catalog(
        &inner,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: packed_key.clone(),
            crate_name: "serde".into(),
            meta_digest: packed_meta,
            payload: packed_payload,
        }],
        None,
    )
    .await;

    let demand_key = test_cache_key("demand-during-packed-prefetch");
    let demand_payload = build_entry_pack(&demand_key, "tokio");
    put_test_object(
        &inner,
        &test_manifest_object_key(&demand_key, "tokio"),
        b"{}",
    )
    .await;
    put_test_object(
        &inner,
        &test_pack_object_key(&demand_key, "tokio"),
        &demand_payload,
    )
    .await;

    let pack_started = Arc::new(Notify::new());
    let release_pack = Arc::new(tokio::sync::Semaphore::new(0));
    let v3_get_started = Arc::new(Notify::new());
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(BlockingPackBackend {
        inner,
        pack_started: pack_started.clone(),
        release_pack: release_pack.clone(),
        v3_get_started: Some(v3_get_started.clone()),
    });
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend).is_ok());
    daemon.signal_warming_complete();

    let started = pack_started.notified();
    tokio::pin!(started);
    started.as_mut().enable();
    let packed_daemon = daemon.clone();
    let packed = tokio::spawn(async move {
        packed_daemon
            .handle_prefetch_with_context(
                &PrefetchRequest {
                    keys: vec![(packed_key, "serde".into())],
                    warm_all: false,
                    origin: None,
                    candidate_sources: HashMap::new(),
                },
                Some(context),
                Instant::now(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), started)
        .await
        .expect("pack GET should block in the injected backend");

    let v3_started = v3_get_started.notified();
    tokio::pin!(v3_started);
    v3_started.as_mut().enable();
    let demand_daemon = daemon.clone();
    let demand_entry_dir = daemon
        .entry_dir_for(&demand_key)
        .to_string_lossy()
        .into_owned();
    let demand_task = tokio::spawn(async move {
        demand_daemon
            .handle_remote_check(&RemoteCheckRequest {
                key: demand_key.clone(),
                entry_dir: demand_entry_dir,
                crate_name: "tokio".into(),
                deadline_ms: None,
                shard_dir: None,
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), v3_started)
        .await
        .expect("demand v3 GET must start while the pack GET remains blocked");
    let demand = tokio::time::timeout(Duration::from_secs(10), demand_task)
        .await
        .expect("demand v3 read must complete while the pack GET remains blocked")
        .expect("demand task must not panic");
    assert_eq!(demand.found, Some(true));

    release_pack.add_permits(1);
    assert!(packed.await.unwrap().ok);
}

#[tokio::test]
async fn corrupt_pack_falls_back_only_to_the_existing_v3_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let deps = vec![("serde".to_string(), "1.0.0".to_string())];
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &deps,
    )
    .unwrap();
    let key = test_cache_key("packed-corrupt-fallback");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    seed_packed_catalog(
        &backend,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload: payload.clone(),
        }],
        Some(b"corrupt immutable pack".to_vec()),
    )
    .await;
    put_test_object(&backend, &test_pack_object_key(&key, "serde"), &payload).await;

    let response = daemon
        .handle_prefetch_with_context(
            &PrefetchRequest {
                keys: vec![(key.clone(), "serde".into())],
                warm_all: false,
                origin: None,
                candidate_sources: HashMap::new(),
            },
            Some(context),
            Instant::now(),
        )
        .await;
    assert!(response.ok);
    wait_for_store_entry(&daemon, &key).await;
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_requests_total
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .pack_fallback_entries
            .load(Ordering::Relaxed),
        1
    );
    assert!(
        daemon
            .prefetch_stats
            .pack_validation_failures
            .load(Ordering::Relaxed)
            >= 1
    );
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(2))
            .await
    );
    let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
    let pack = transfers
        .iter()
        .find(|event| event.format == "pack")
        .unwrap();
    assert_eq!(pack.compressed_bytes, 22);
    assert_eq!(pack.outcome, "validation_error");
    assert!(!pack.ok);
    assert!(pack.accounting.as_ref().unwrap().bytes_complete);
    assert!(pack.accounting.as_ref().unwrap().entries.is_empty());
}

#[tokio::test]
async fn catalog_filename_timestamp_mismatch_rejects_context_and_uses_v3() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &[("serde".to_string(), "1.0.0".to_string())],
    )
    .unwrap();
    let key = test_cache_key("catalog-created-at-mismatch");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    let built = crate::remote_pack::build_pack(
        "prefix",
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest: meta_digest.clone(),
            payload: payload.clone(),
        }],
        crate::remote_pack::DEFAULT_MAX_PACK_BYTES,
    )
    .unwrap();
    put_test_object(&backend, &built.object_key, &built.bytes).await;
    let created_at_ms = unix_time_ms();
    let catalog = crate::remote_pack::PackCatalog {
        version: crate::remote_pack::CATALOG_VERSION,
        key_schema: crate::cache_key::CACHE_KEY_VERSION,
        manifest_key: context.manifest_key.clone(),
        namespace: context.namespace.clone(),
        selector_hash: context.selector.clone(),
        shard_hashes: context.shard_hashes.clone(),
        created_at_ms,
        expires_at_ms: created_at_ms + 60_000,
        packs: vec![crate::remote_pack::CatalogPackRef {
            digest: built.digest,
            pack_bytes: built.bytes.len() as u64,
            entries: vec![crate::remote_pack::CatalogEntry {
                cache_key: key.clone(),
                crate_name: "serde".into(),
                meta_digest,
            }],
        }],
        fallback_entries: Vec::new(),
    };
    let encoded = crate::remote_pack::encode_catalog("prefix", catalog).unwrap();
    let mismatched_key = crate::remote_pack::catalog_object_key(
        "prefix",
        &context.selector,
        created_at_ms + 1,
        &encoded.digest,
    )
    .unwrap();
    put_test_object(&backend, &mismatched_key, &encoded.bytes).await;
    put_test_object(&backend, &test_pack_object_key(&key, "serde"), &payload).await;

    let response = daemon
        .handle_prefetch_with_context(
            &PrefetchRequest {
                keys: vec![(key.clone(), "serde".into())],
                warm_all: false,
                origin: None,
                candidate_sources: HashMap::new(),
            },
            Some(context),
            Instant::now(),
        )
        .await;
    assert!(response.ok);
    wait_for_store_entry(&daemon, &key).await;
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_requests_total
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .pack_fallback_entries
            .load(Ordering::Relaxed),
        1
    );
    assert!(
        daemon
            .prefetch_stats
            .pack_validation_failures
            .load(Ordering::Relaxed)
            >= 1
    );
}

#[tokio::test]
async fn traversal_in_one_pack_entry_preserves_valid_batch_and_falls_back_per_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let deps = vec![("serde".to_string(), "1.0.0".to_string())];
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &deps,
    )
    .unwrap();
    let good_key = test_cache_key("packed-partial-good");
    let bad_key = test_cache_key("packed-partial-traversal");
    let (good_payload, good_meta) = build_entry_pack_with_meta(&good_key, "serde");
    let (fallback_payload, _) = build_entry_pack_with_meta(&bad_key, "tokio");
    seed_packed_catalog(
        &backend,
        &context,
        vec![
            crate::remote_pack::PackInputEntry {
                cache_key: good_key.clone(),
                crate_name: "serde".into(),
                meta_digest: good_meta,
                payload: good_payload,
            },
            crate::remote_pack::PackInputEntry {
                cache_key: bad_key.clone(),
                crate_name: "tokio".into(),
                meta_digest: blake3::hash(b"malicious-meta").to_hex().to_string(),
                payload: traversal_entry_payload(),
            },
        ],
        None,
    )
    .await;
    put_test_object(
        &backend,
        &test_pack_object_key(&bad_key, "tokio"),
        &fallback_payload,
    )
    .await;

    let response = daemon
        .handle_prefetch_with_context(
            &PrefetchRequest {
                keys: vec![
                    (good_key.clone(), "serde".into()),
                    (bad_key.clone(), "tokio".into()),
                ],
                warm_all: false,
                origin: None,
                candidate_sources: HashMap::new(),
            },
            Some(context),
            Instant::now(),
        )
        .await;
    assert!(response.ok);
    wait_for_store_entry(&daemon, &bad_key).await;
    assert!(
        daemon
            .with_store(|store| Ok(store.get(&good_key)?.is_some()))
            .unwrap()
    );
    assert!(!dir.path().join("escape.txt").exists());
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_requests_total
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .pack_fallback_entries
            .load(Ordering::Relaxed),
        1
    );
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(2))
            .await
    );
    let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
    let pack = transfers
        .iter()
        .find(|event| event.format == "pack")
        .unwrap();
    assert_eq!(pack.outcome, "import_error");
    assert!(!pack.ok);
    let accounting = pack.accounting.as_ref().unwrap();
    let good = accounting
        .entries
        .iter()
        .find(|entry| entry.cache_key == good_key)
        .unwrap();
    assert_eq!(good.crate_name, "serde");
    assert_eq!(good.outcome, "completed");
    let bad = accounting
        .entries
        .iter()
        .find(|entry| entry.cache_key == bad_key)
        .unwrap();
    assert_eq!(bad.crate_name, "tokio");
    assert_eq!(bad.outcome, "validation_error");
}

#[tokio::test]
async fn packed_receipt_keeps_cancelled_entries_when_claim_is_blocked() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let remote = config.remote.clone().unwrap();
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &[("serde".to_string(), "1.0.0".to_string())],
    )
    .unwrap();
    let key = test_cache_key("cancelled-packed-claim");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    seed_packed_catalog(
        &backend,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload,
        }],
        None,
    )
    .await;
    let v3 = daemon.v3_remote().await.unwrap().clone();
    let candidates = vec![(key.clone(), "serde".into(), daemon.entry_dir_for(&key))];
    let claim = daemon.downloading.write().await;
    let worker = daemon.clone();
    let task = tokio::spawn(async move {
        let origin = PrefetchOrigin::default();
        let ranks = HashMap::new();
        let sources = HashMap::new();
        worker
            .try_packed_prefetch(
                &context,
                &v3,
                &remote,
                &candidates,
                0,
                &PackedAttribution {
                    origin: &origin,
                    ranks: &ranks,
                    sources: &sources,
                },
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while daemon
            .transfer_counters
            .downloads_completed
            .load(Ordering::Relaxed)
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pack body should decode before the claim waits");
    tokio::time::sleep(Duration::from_millis(50)).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(claim);
    assert!(daemon.finish_prefetch_receipts().await);
    let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
    let pack = transfers
        .iter()
        .find(|event| event.format == "pack")
        .unwrap();
    assert_eq!(pack.outcome, "cancelled");
    let entry = pack
        .accounting
        .as_ref()
        .unwrap()
        .entries
        .iter()
        .find(|entry| entry.cache_key == key)
        .unwrap();
    assert_eq!(entry.crate_name, "serde");
    assert_eq!(entry.outcome, "cancelled");
}

#[tokio::test]
async fn packed_import_error_marks_the_pack_failed_without_entry_validation_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    // Catalog discovery is a LIST.
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    std::fs::create_dir_all(config.store_dir()).unwrap();
    std::fs::write(config.store_dir().join("blobs"), b"not a directory").unwrap();
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &[("serde".to_string(), "1.0.0".to_string())],
    )
    .unwrap();
    let key = test_cache_key("packed-import-error");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    seed_packed_catalog(
        &backend,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload,
        }],
        None,
    )
    .await;
    let response = daemon
        .handle_prefetch_with_context(
            &PrefetchRequest {
                keys: vec![(key.clone(), "serde".into())],
                warm_all: false,
                origin: None,
                candidate_sources: HashMap::new(),
            },
            Some(context),
            Instant::now(),
        )
        .await;
    assert!(response.ok);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if daemon
                .prefetch_stats
                .pack_validation_failures
                .load(Ordering::Relaxed)
                >= 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("packed import failure should be counted");
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(2))
            .await
    );
    let transfers = events::read_transfers(&daemon.config.transfer_log_path()).unwrap();
    let pack = transfers
        .iter()
        .find(|event| event.format == "pack")
        .unwrap();
    assert_eq!(pack.outcome, "import_error");
    assert!(!pack.ok);
    let entry = pack
        .accounting
        .as_ref()
        .unwrap()
        .entries
        .iter()
        .find(|entry| entry.cache_key == key)
        .unwrap();
    assert_eq!(entry.crate_name, "serde");
    assert_eq!(entry.outcome, "import_error");
}

#[test]
fn packed_import_cleanup_preserves_committed_entries_after_a_strict_flush_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.deferred_durability = false;
    let strict = Store::open(&config).unwrap();
    let mut deferred_config = config.clone();
    deferred_config.deferred_durability = true;
    let deferred = Store::open(&deferred_config).unwrap();
    let keys = ["healthy-packed", "pending-packed", "new-packed"].map(test_cache_key);
    let healthy_bytes = b"healthy packed artifact";
    let pending_bytes = b"pending packed artifact";
    let seed = |store: &Store, key: &str, bytes: &[u8]| {
        let source = dir.path().join(format!("{key}.rlib"));
        std::fs::write(&source, bytes).unwrap();
        store
            .put(
                key,
                "fixture",
                &["lib".to_string()],
                &[],
                "",
                "dev",
                &[(source, "libartifact.rlib".to_string())],
                "",
                "",
            )
            .unwrap();
        store.stored_meta(key).unwrap()
    };
    let healthy = seed(&strict, &keys[0], healthy_bytes);
    let pending = seed(&deferred, &keys[1], pending_bytes);
    let mut newly_imported = healthy.clone();
    newly_imported.cache_key = keys[2].clone();
    let mut batch = vec![
        crate::store::VerifiedRestoredEntry {
            cache_key: keys[0].clone(),
            meta: healthy,
        },
        crate::store::VerifiedRestoredEntry {
            cache_key: keys[2].clone(),
            meta: newly_imported,
        },
        crate::store::VerifiedRestoredEntry {
            cache_key: keys[1].clone(),
            meta: pending,
        },
    ];
    let metadata: Vec<_> = batch
        .iter()
        .map(|entry| {
            let entry_dir = strict.entry_dir(&entry.cache_key);
            std::fs::create_dir_all(&entry_dir).unwrap();
            let bytes = serde_json::to_vec_pretty(&entry.meta).unwrap();
            std::fs::write(entry_dir.join("meta.json"), &bytes).unwrap();
            let artifact = if entry.cache_key == keys[1] {
                &pending_bytes[..]
            } else {
                &healthy_bytes[..]
            };
            std::fs::write(entry_dir.join("libartifact.rlib"), artifact).unwrap();
            bytes
        })
        .collect();
    let blob = strict.blob_path(&batch[2].meta.files[0].hash);
    let mut permissions = std::fs::metadata(&blob).unwrap().permissions();
    permissions.set_readonly(false);
    std::fs::set_permissions(&blob, permissions).unwrap();
    std::fs::write(&blob, vec![b'x'; pending_bytes.len()]).unwrap();
    assert!(!strict.contains(&keys[2]));
    let daemon = Daemon::new(config);
    assert!(
        daemon
            .with_store(|store| store.import_verified_restored_entries(&batch))
            .is_err()
    );
    assert!(
        keys.iter().all(|key| strict.contains(key)),
        "the batch committed before strict flushing failed"
    );
    assert_eq!(strict.pending_durability().unwrap(), 1);

    // The same cleanup also handles pre-commit residue without deleting a
    // concurrent publisher's committed metadata.
    let residue_key = test_cache_key("uncommitted-packed-residue");
    let mut residue = batch[0].clone();
    residue.cache_key = residue_key.clone();
    residue.meta.cache_key = residue_key.clone();
    let residue_dir = strict.entry_dir(&residue_key);
    std::fs::create_dir_all(&residue_dir).unwrap();
    std::fs::write(
        residue_dir.join("meta.json"),
        serde_json::to_vec(&residue.meta).unwrap(),
    )
    .unwrap();
    batch.push(residue);
    daemon
        .with_store(|store| Daemon::discard_uncommitted_packed_entries(store, &batch))
        .unwrap();
    assert!(!residue_dir.exists());
    for (entry, expected) in batch.iter().zip(metadata) {
        assert!(strict.contains(&entry.cache_key));
        assert_eq!(
            std::fs::read(strict.entry_dir(&entry.cache_key).join("meta.json")).unwrap(),
            expected
        );
    }
    assert!(strict.get(&keys[0]).unwrap().is_some());
    assert!(strict.get(&keys[2]).unwrap().is_some());
    std::fs::write(&blob, pending_bytes).unwrap();
    assert!(strict.flush_entry_durability(&keys[1]).unwrap());
    assert_eq!(strict.pending_durability().unwrap(), 0);
}

fn extracted_import_entry(config: &Config, label: &str) -> crate::store::VerifiedRestoredEntry {
    let key = test_cache_key(label);
    let (payload, digest) = build_entry_pack_with_meta(&key, "fixture");
    crate::remote_layout::extract_verified_prefetch_entry(
        &key,
        "fixture",
        &digest,
        &payload,
        &config.store_dir().join(&key),
        None,
        config.restore_max_size,
    )
    .unwrap()
    .restored
}

/// A single async thread makes the channel a submission barrier: after the
/// sender runs, the import is registered and spawned before that task yields.
/// The store mutex remains held until cancellation and bounded shutdown finish.
fn cancel_packed_import_while_store_locked(
    daemon: &Arc<Daemon>,
    entries: Vec<crate::store::VerifiedRestoredEntry>,
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let keys: Vec<_> = entries
        .iter()
        .map(|entry| entry.cache_key.clone())
        .collect();
    daemon.install_plan(
        "session",
        "plan",
        "advisory",
        keys.clone().into_iter(),
        None,
    );
    let claims = runtime.block_on(async {
        let mut claims = Vec::new();
        for key in &keys {
            assert!(claim_download(&daemon.downloading, key).await.is_none());
            claims.push(DownloadingGuard::new(
                daemon.downloading.clone(),
                key.clone(),
            ));
        }
        claims
    });
    let lock = daemon.store_lock().unwrap().clone();
    let held = lock.lock().unwrap();
    runtime.block_on(async {
        let (submitted, received) = tokio::sync::oneshot::channel();
        let importing = daemon.clone();
        let task = tokio::spawn(async move {
            submitted.send(()).unwrap();
            importing.import_packed_batch(entries.into(), claims).await
        });
        received.await.unwrap();
        assert_eq!(daemon.import_tasks.active.load(Ordering::Acquire), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(daemon.import_tasks.active.load(Ordering::Acquire), 1);
        assert!(daemon.prefetch_accounting_incomplete());
        for key in &keys {
            assert!(daemon.downloading.read().await.contains_key(key));
        }

        // The coordinator was already joined; its detached blocking work
        // must still exhaust the existing budget and mark the summary incomplete.
        assert!(
            tokio::time::timeout(
                Duration::from_secs(5),
                daemon.finish_prefetch_shutdown(Duration::ZERO),
            )
            .await
            .unwrap()
        );
        let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].closure_reason, "shutdown_timeout");
        assert!(summaries[0].incomplete);
        assert!(summaries[0].cancelled);
        assert_eq!(daemon.import_tasks.active.load(Ordering::Acquire), 1);
        for key in &keys {
            assert!(daemon.downloading.read().await.contains_key(key));
        }
    });
    drop(held);
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), daemon.import_tasks.wait())
            .await
            .unwrap();
        assert!(daemon.downloading.read().await.is_empty());
        assert!(!daemon.prefetch_accounting_incomplete());
        assert!(
            !daemon
                .finish_prefetch_shutdown(Duration::from_secs(5))
                .await
        );
    });
}

#[test]
fn cancelled_packed_import_keeps_claims_until_success_and_shutdown_reports_pending_work() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let entry = extracted_import_entry(&config, "cancelled-packed-success");
    let key = entry.cache_key.clone();
    let daemon = Arc::new(Daemon::new(config));
    cancel_packed_import_while_store_locked(&daemon, vec![entry]);
    assert!(
        daemon
            .with_store(|store| Ok(store.get(&key)?.is_some()))
            .unwrap()
    );
}

#[test]
fn cancelled_packed_import_cleans_residue_without_removing_committed_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let healthy = extracted_import_entry(&config, "cancelled-packed-healthy");
    let residue = extracted_import_entry(&config, "cancelled-packed-residue");
    let daemon = Arc::new(Daemon::new(config));
    daemon
        .with_store(|store| store.import_verified_restored_entries(std::slice::from_ref(&healthy)))
        .unwrap();
    daemon
        .with_store(|store| {
            for file in &healthy.meta.files {
                std::fs::copy(
                    store.blob_path(&file.hash),
                    store.entry_dir(&healthy.cache_key).join(&file.name),
                )?;
            }
            Ok(())
        })
        .unwrap();
    let healthy_meta = daemon.entry_dir_for(&healthy.cache_key).join("meta.json");
    let expected = std::fs::read(&healthy_meta).unwrap();
    let residue_dir = daemon.entry_dir_for(&residue.cache_key);
    // Preserve valid in-memory metadata but invalidate the on-disk binding.
    std::fs::write(residue_dir.join("meta.json"), b"{}").unwrap();
    cancel_packed_import_while_store_locked(&daemon, vec![healthy.clone(), residue]);
    assert!(!residue_dir.exists());
    assert_eq!(std::fs::read(healthy_meta).unwrap(), expected);
    assert!(
        daemon
            .with_store(|store| Ok(store.get(&healthy.cache_key)?.is_some()))
            .unwrap()
    );
}

#[test]
fn cancelled_packed_import_preserves_rows_committed_before_strict_flush_failure() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let pending = extracted_import_entry(&config, "cancelled-packed-pending");
    let mut deferred_config = config.clone();
    deferred_config.deferred_durability = true;
    let deferred = Store::open(&deferred_config).unwrap();
    deferred
        .import_verified_restored_entries(std::slice::from_ref(&pending))
        .unwrap();
    for file in &pending.meta.files {
        std::fs::copy(
            deferred.blob_path(&file.hash),
            deferred.entry_dir(&pending.cache_key).join(&file.name),
        )
        .unwrap();
    }
    let fresh = extracted_import_entry(&config, "cancelled-packed-new");
    let blob = deferred.blob_path(&pending.meta.files[0].hash);
    let original = std::fs::read(&blob).unwrap();
    let mut permissions = std::fs::metadata(&blob).unwrap().permissions();
    permissions.set_readonly(false);
    std::fs::set_permissions(&blob, permissions).unwrap();
    std::fs::write(&blob, vec![b'x'; original.len()]).unwrap();
    let daemon = Arc::new(Daemon::new(config));
    let entries = vec![pending, fresh];
    let metadata: Vec<_> = entries
        .iter()
        .map(|entry| {
            std::fs::read(daemon.entry_dir_for(&entry.cache_key).join("meta.json")).unwrap()
        })
        .collect();
    cancel_packed_import_while_store_locked(&daemon, entries.clone());
    for (entry, expected) in entries.iter().zip(metadata) {
        assert!(
            daemon
                .with_store(|store| Ok(store.contains(&entry.cache_key)))
                .unwrap()
        );
        assert_eq!(
            std::fs::read(daemon.entry_dir_for(&entry.cache_key).join("meta.json")).unwrap(),
            expected
        );
    }
    assert!(daemon.with_store(Store::pending_durability).unwrap() > 0);
    std::fs::write(blob, original).unwrap();
    for entry in &entries {
        daemon
            .with_store(|store| store.flush_entry_durability(&entry.cache_key))
            .unwrap();
        assert!(
            daemon
                .with_store(|store| Ok(store.get(&entry.cache_key)?.is_some()))
                .unwrap()
        );
    }
    assert_eq!(daemon.with_store(Store::pending_durability).unwrap(), 0);
}

#[tokio::test]
async fn import_task_drain_waits_for_every_guard_and_wakes_all_waiters() {
    let tasks = Arc::new(ImportTasks::default());
    let first = tasks.start();
    let second = tasks.start();
    let mut waiters = Vec::new();
    for _ in 0..2 {
        let (ready, received) = tokio::sync::oneshot::channel();
        let waiting = tasks.clone();
        waiters.push(tokio::spawn(async move {
            ready.send(()).unwrap();
            waiting.wait().await;
        }));
        received.await.unwrap();
    }
    assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
    drop(first);
    assert_eq!(tasks.active.load(Ordering::Acquire), 1);
    tokio::task::yield_now().await;
    assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
    drop(second);
    for waiter in waiters {
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(Duration::ZERO, tasks.wait())
        .await
        .unwrap();
}

#[tokio::test]
async fn test_remote_check_success_records_v3_transfer_timestamps() {
    // a VALID pack GET: handle_remote_check downloads, extracts,
    // and imports the entry, returning found=true. Covers the HIT SUCCESS
    // path (download_entry + import_restored_entry).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = test_cache_key("successful-download");
    let pack = build_entry_pack(&key, "serde");
    // The wrapper passes entry_dir = store_dir/key; mirror that so the import
    // finds the extracted entry.
    let entry_dir = config.store_dir().join(&key);

    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(&client, &test_pack_object_key(&key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key: key.clone(),
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".to_string(),
            deadline_ms: None,
            shard_dir: None,
        })
        .await;

    assert!(resp.ok, "hit+download should succeed: {resp:?}");
    assert_eq!(resp.found, Some(true));
    assert!(
        config.store_dir().join(&key).join("meta.json").exists(),
        "entry should be imported into the local store"
    );
    assert_v3_transfer_timestamps(&latest_transfer(&daemon));
}

#[tokio::test]
async fn remote_check_with_configured_shard_dir_imports_into_the_shard() {
    let dir = tempfile::tempdir().unwrap();
    let main = dir.path().join("main");
    let shard = dir.path().join("shard");
    std::fs::create_dir_all(&main).unwrap();
    std::fs::create_dir_all(&shard).unwrap();
    let mut config = test_config(&main);
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    config.volume_stores = vec![crate::config::VolumeStore {
        volume: "/mnt/vol/".into(),
        store: shard.clone(),
        max_size: None,
    }];
    let key = test_cache_key("shard-download");
    let pack = build_entry_pack(&key, "serde");
    let entry_dir = shard.join("store").join(&key);

    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(&client, &test_pack_object_key(&key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key: key.clone(),
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".to_string(),
            deadline_ms: None,
            shard_dir: Some(shard.to_string_lossy().into_owned()),
        })
        .await;

    assert!(resp.ok, "hit+download should succeed: {resp:?}");
    assert_eq!(resp.found, Some(true));
    assert!(
        shard.join("store").join(&key).join("meta.json").exists(),
        "entry should land in the requesting shard"
    );
    assert!(
        !main.join("store").join(&key).join("meta.json").exists(),
        "the main store must not receive a shard-targeted import"
    );
}

#[tokio::test]
async fn remote_check_rejects_unconfigured_shard_dir() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);
    let key = test_cache_key("bad-shard");
    let resp = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key,
            entry_dir: "/unused".into(),
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: Some("/not/a/configured/shard".into()),
        })
        .await;
    assert!(!resp.ok);
    assert_eq!(
        resp.error.as_deref(),
        Some("remote-check shard_dir is not a configured volume store")
    );
}

#[tokio::test]
async fn remote_check_import_failure_is_not_reported_as_hit() {
    // The v3 GET/extraction can succeed while local publication fails. A
    // regular file at `store/blobs` deterministically makes the import's
    // `create_dir_all(store/blobs/<shard>)` fail on every platform, without
    // weakening or corrupting the otherwise-valid remote pack.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = test_cache_key("download-import-failure");
    let pack = build_entry_pack(&key, "serde");
    let entry_dir = config.store_dir().join(&key);
    std::fs::create_dir_all(config.store_dir()).unwrap();
    std::fs::write(config.store_dir().join("blobs"), b"not a directory").unwrap();

    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(&client, &test_pack_object_key(&key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(daemon.remote_backend.set(client).is_ok());

    let response = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key: key.clone(),
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: None,
        })
        .await;

    assert!(
        response.ok,
        "a cache fault must degrade to a miss: {response:?}"
    );
    assert_eq!(response.found, Some(false));
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_completed
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .transfer_counters
            .bytes_downloaded
            .load(Ordering::Relaxed),
        pack.len() as u64,
        "a local import failure must not hide bytes already transferred"
    );
    let transfer = latest_transfer(&daemon);
    assert!(!transfer.ok);
    assert_eq!(transfer.compressed_bytes, pack.len() as u64);
    assert!(
        !entry_dir.exists(),
        "failed extraction must not leave meta.json that a waiter can mistake for a hit"
    );
    assert!(!Store::open(&config).unwrap().contains(&key));
}

#[tokio::test]
async fn concurrent_remote_check_waiter_retries_after_leader_import_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = test_cache_key("concurrent-import-failure");
    let pack = build_entry_pack(&key, "serde");
    let entry_dir = config.store_dir().join(&key);
    std::fs::create_dir_all(config.store_dir()).unwrap();
    std::fs::write(config.store_dir().join("blobs"), b"not a directory").unwrap();

    let inner = test_remote_backend();
    put_test_object(&inner, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(&inner, &test_pack_object_key(&key, "serde"), &pack).await;
    let (v3_started_tx, mut v3_started_rx) = tokio::sync::mpsc::unbounded_channel();
    let release_v3_get = Arc::new(tokio::sync::Semaphore::new(0));
    let gated = Arc::new(BlockingV3Backend {
        inner,
        v3_get_started: v3_started_tx,
        release_v3_get: release_v3_get.clone(),
        v3_gets: AtomicU64::new(0),
    });
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = gated.clone();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend).is_ok());
    daemon.signal_warming_complete();

    let request = RemoteCheckRequest {
        key: key.clone(),
        entry_dir: entry_dir.to_string_lossy().into_owned(),
        crate_name: "serde".into(),
        deadline_ms: None,
        shard_dir: None,
    };
    let leader = {
        let daemon = daemon.clone();
        let request = request.clone();
        tokio::spawn(async move {
            daemon
                .handle_remote_check_leader(&request, RemoteDeadline::from_secs(10))
                .await
        })
    };
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), v3_started_rx.recv())
            .await
            .expect("leader must reach its gated v3 GET"),
        Some(1)
    );

    let waiter = {
        let daemon = daemon.clone();
        tokio::spawn(async move {
            daemon
                .handle_remote_check_leader(&request, RemoteDeadline::from_secs(10))
                .await
        })
    };
    wait_for_download_waiter(&daemon, &key).await;

    // Let the first valid pack finish. Its local import fails, releases the
    // claim, and wakes the attached waiter. The waiter must re-claim and
    // start a second GET; returning a hit from stale meta would skip it.
    release_v3_get.add_permits(1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), v3_started_rx.recv())
            .await
            .expect("waiter must retry rather than report the failed leader as a hit"),
        Some(2)
    );
    let leader_response = tokio::time::timeout(Duration::from_secs(5), leader)
        .await
        .expect("leader must finish after its GET is released")
        .expect("leader task must not panic");
    assert_eq!(leader_response.found, Some(false));

    release_v3_get.add_permits(1);
    let waiter_response = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter must finish after its retry is released")
        .expect("waiter task must not panic");
    assert_eq!(waiter_response.found, Some(false));
    assert_eq!(gated.v3_gets.load(Ordering::SeqCst), 2);
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_completed
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        2
    );
}

#[tokio::test]
async fn remote_check_waiter_rejects_uncommitted_meta_after_leader_import_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = test_cache_key("waiter-uncommitted-meta");
    let entry_dir = config.store_dir().join(&key);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let backend: Arc<dyn crate::remote_backend::RemoteBackend> = Arc::new(PanicOnGetBackend);
    assert!(daemon.remote_backend.set(backend).is_ok());
    daemon.signal_warming_complete();

    // Model a leader that has the download claim and lands meta.json, but
    // whose Store import fails before publishing a row. Keeping the residue
    // deliberately exercises the committed-state check independently of
    // best-effort cleanup.
    assert!(claim_download(&daemon.downloading, &key).await.is_none());
    let failed_leader = DownloadingGuard::new(daemon.downloading.clone(), key.clone());
    let request = RemoteCheckRequest {
        key: key.clone(),
        entry_dir: entry_dir.to_string_lossy().into_owned(),
        crate_name: "serde".into(),
        deadline_ms: None,
        shard_dir: None,
    };
    let waiter = {
        let daemon = daemon.clone();
        tokio::spawn(async move {
            daemon
                .handle_remote_check_leader(&request, RemoteDeadline::from_secs(10))
                .await
        })
    };
    wait_for_download_waiter(&daemon, &key).await;

    std::fs::create_dir_all(&entry_dir).unwrap();
    std::fs::write(entry_dir.join("meta.json"), b"{}").unwrap();
    let store = Store::open(&config).unwrap();
    assert!(store.import_downloaded_entry(&key).is_err());
    assert!(entry_dir.join("meta.json").exists());
    assert!(!store.contains(&key));
    drop(failed_leader);

    let response = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("failed leader must wake the waiter")
        .expect("waiter task must not panic");
    assert_eq!(
        response.found,
        Some(false),
        "meta.json without a committed Store row is never a hit"
    );
}

#[tokio::test]
async fn stale_meta_json_does_not_short_circuit_a_first_claim_leader() {
    // The under-claim meta.json re-check (#620) applies ONLY to a waiter
    // that won the re-claim after a failed leader; a first-claim leader
    // that finds a stale pre-existing meta.json on disk must still
    // download and import, or the entry never reaches the local index.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = test_cache_key("stale-meta");
    let pack = build_entry_pack(&key, "serde");
    let entry_dir = config.store_dir().join(&key);
    std::fs::create_dir_all(&entry_dir).unwrap();
    std::fs::write(entry_dir.join("meta.json"), "{}").unwrap(); // stale, no DB row

    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(&client, &test_pack_object_key(&key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(daemon.remote_backend.set(client).is_ok());

    let resp = daemon
        .handle_remote_check(&RemoteCheckRequest {
            key: key.clone(),
            entry_dir: entry_dir.to_string_lossy().into_owned(),
            crate_name: "serde".to_string(),
            deadline_ms: None,
            shard_dir: None,
        })
        .await;

    assert!(resp.ok, "leader download should succeed: {resp:?}");
    assert_eq!(resp.found, Some(true));
    let store = Store::open(&config).unwrap();
    assert!(
        store.contains(&key),
        "the leader must download and import — a stale meta.json is not a hit"
    );
}

#[tokio::test]
async fn test_handle_prefetch_disabled_ignores_explicit_keys() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let key = "0123456789abcdef".repeat(4);
    let pack = build_entry_pack(&key, "serde");

    let client = test_remote_backend();
    put_test_object(&client, &test_pack_object_key(&key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(daemon.remote_backend.set(client).is_ok());

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![(key.clone(), "serde".to_string())],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;

    assert!(resp.ok);
    assert!(!config.store_dir().join(&key).join("meta.json").exists());
    assert_eq!(
        daemon
            .prefetch_stats
            .downloads_completed
            .load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn test_handle_prefetch_success_records_v3_transfer_timestamps() {
    // handle_prefetch with an explicit key spawns the background download
    // coordinator. With the in-memory backend serving a valid pack, the
    // coordinator downloads + imports the entry. Covers the prefetch
    // coordinator + per-key download task (the biggest daemon block).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    // handle_prefetch validates the key: exactly 64 hex chars.
    let key = "abcdef0123456789".repeat(4);
    let key = key.as_str();
    let pack = build_entry_pack(key, "serde");

    let client = test_remote_backend();
    put_test_object(&client, &test_pack_object_key(key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let already_local = test_cache_key("already-local");
    std::fs::create_dir_all(config.store_dir().join(&already_local)).unwrap();
    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![
                (already_local, "old".to_string()),
                (key.to_string(), "serde".to_string()),
                (key.to_string(), "serde".to_string()),
            ],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(resp.ok, "prefetch dispatch should be ok: {resp:?}");

    // The coordinator runs in the background; poll until it imports the entry.
    let entry_meta = config.store_dir().join(key).join("meta.json");
    let mut imported = false;
    for _ in 0..100 {
        if entry_meta.exists() {
            imported = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        imported,
        "background prefetch coordinator should download + import the entry"
    );

    let mut transfer = None;
    for _ in 0..100 {
        transfer = daemon
            .recent_transfers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .rev()
            .find(|event| event.cache_key == key && event.outcome == "completed")
            .cloned();
        if transfer.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let transfer = transfer.expect("completed prefetch should record transfer timing");
    assert_v3_transfer_timestamps(&transfer);
    assert_eq!(transfer.outcome, "completed");
    assert_eq!(transfer.prefetch.as_ref().unwrap().source, "unscoped");
    assert_eq!(transfer.prefetch.as_ref().unwrap().candidate_rank, Some(1));
    assert!(
        transfer.elapsed_ms >= transfer.import_lock_wait_ms + transfer.import_ms,
        "end-to-end elapsed must include lock wait and import execution: {transfer:?}"
    );
}

#[tokio::test]
async fn test_handle_prefetch_failure_records_v3_transfer_timestamps() {
    // The in-memory backend serves garbage for the pack GET, so the coordinator's
    // download_entry fails and the per-key task takes its error branch:
    // downloads_failed++ and a failure TransferEvent, with no import.
    // Covers handle_prefetch's download-error path (daemon.rs 2006-2034).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let key = "abcdef0123456789".repeat(4);
    let key = key.as_str();

    let client = test_remote_backend();
    put_test_object(
        &client,
        &test_pack_object_key(key, "serde"),
        b"not a valid pack",
    )
    .await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![(key.to_string(), "serde".to_string())],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(
        resp.ok,
        "prefetch dispatch is ok even if downloads fail: {resp:?}"
    );

    // The download runs in the background. downloads_failed is bumped
    // before the TransferEvent is pushed, so waiting on the counter
    // alone races on Windows. Wait for both, same as
    // prefetch_import_failure_is_counted_as_failure.
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let failed = daemon
                .transfer_counters
                .downloads_failed
                .load(Ordering::Relaxed);
            let has_event = daemon
                .recent_transfers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .back()
                .is_some();
            if failed >= 1 && has_event {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        completed.is_ok(),
        "a garbage pack must record a failed download and a transfer event"
    );
    let transfer = latest_transfer(&daemon);
    assert_v3_transfer_timestamps(&transfer);
    assert_eq!(transfer.outcome, "error");
    assert_eq!(transfer.request_count, 1);
    assert_eq!(transfer.compressed_bytes, 16);
    assert!(transfer.accounting.as_ref().unwrap().bytes_complete);
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_requests_total
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_bytes_downloaded
            .load(Ordering::Relaxed),
        16
    );
    // Nothing was imported.
    assert!(!config.store_dir().join(key).join("meta.json").exists());
}

#[test]
fn plan_downloads_reject_a_different_origin() {
    let origin = PrefetchOrigin {
        session_id: "session".to_string(),
        plan_id: "plan".to_string(),
        source: "advisory".to_string(),
        ..PrefetchOrigin::default()
    };
    for (session, plan_id, source) in [
        ("other", "plan", "advisory"),
        ("session", "other", "advisory"),
        ("session", "plan", "fallback"),
    ] {
        let mut plan = ActivePlan::new(
            session.to_string(),
            plan_id.to_string(),
            source,
            HashSet::from(["key".to_string()]),
            0,
            0,
        );
        plan.record_download_from(&origin, "key", 42);
        assert!(plan.downloaded.is_empty());
    }
    let mut plan = ActivePlan::new(
        "session".to_string(),
        "plan".to_string(),
        "advisory",
        HashSet::from(["key".to_string()]),
        0,
        0,
    );
    plan.record_download_from(&origin, "key", 42);
    assert_eq!(plan.downloaded, HashMap::from([("key".to_string(), 42)]));
}

async fn shutdown_prefetch_fixture(
    key_count: usize,
) -> (
    tempfile::TempDir,
    Arc<Daemon>,
    Arc<BlockingV3Backend>,
    tokio::sync::mpsc::UnboundedReceiver<u64>,
    Vec<String>,
    u64,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 1;
    let inner = test_remote_backend();
    let keys: Vec<_> = (0..key_count)
        .map(|index| test_cache_key(&format!("shutdown-{index}")))
        .collect();
    let mut first_bytes = 0;
    for (index, key) in keys.iter().enumerate() {
        let pack = build_entry_pack(key, "serde");
        if index == 0 {
            first_bytes = pack.len() as u64;
        }
        put_test_object(&inner, &test_pack_object_key(key, "serde"), &pack).await;
    }
    let (started, received) = tokio::sync::mpsc::unbounded_channel();
    let backend = Arc::new(BlockingV3Backend {
        inner,
        v3_get_started: started,
        release_v3_get: Arc::new(tokio::sync::Semaphore::new(0)),
        v3_gets: AtomicU64::new(0),
    });
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    daemon.install_plan(
        "session",
        "plan",
        "advisory",
        keys.clone().into_iter(),
        Some("identity".into()),
    );
    let origin = PrefetchOrigin {
        session_id: "session".into(),
        plan_id: "plan".into(),
        source: "advisory".into(),
        ..PrefetchOrigin::default()
    };
    assert!(
        daemon
            .handle_prefetch(&PrefetchRequest {
                keys: keys
                    .iter()
                    .cloned()
                    .map(|key| (key, "serde".into()))
                    .collect(),
                warm_all: false,
                origin: Some(origin),
                candidate_sources: HashMap::new(),
            })
            .await
            .ok
    );
    (dir, daemon, backend, received, keys, first_bytes)
}

#[tokio::test]
async fn shutdown_prefetch_drains_started_child_before_summary_and_rejects_queued_work() {
    let (_dir, daemon, backend, mut started, keys, bytes) = shutdown_prefetch_fixture(2).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .unwrap(),
        Some(1)
    );
    daemon
        .active_plan
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .record_demand(&keys[0]);
    daemon.stop_prefetch_admission();
    assert!(
        !*daemon.prefetch_cancel.borrow(),
        "shutdown is not adaptive cancellation"
    );
    let draining = tokio::spawn({
        let daemon = daemon.clone();
        async move {
            daemon
                .finish_prefetch_shutdown(Duration::from_secs(2))
                .await
        }
    });
    tokio::task::yield_now().await;
    assert!(!draining.is_finished());
    assert!(
        !daemon.config.summary_log_path().exists(),
        "summary cannot precede an in-flight outcome"
    );
    backend.release_v3_get.add_permits(1);
    assert!(!draining.await.unwrap());
    assert_eq!(
        backend.v3_gets.load(Ordering::SeqCst),
        1,
        "queued candidate must not start"
    );
    assert!(!daemon.entry_dir_for(&keys[1]).exists());
    assert!(daemon.downloading.read().await.is_empty());
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    let summary = &summaries[0];
    assert_eq!(summary.schema, 2);
    assert_eq!(summary.closure_reason, "shutdown");
    assert!(summary.cancelled);
    assert!(!summary.incomplete);
    assert_eq!(summary.downloaded_keys, 1);
    assert_eq!(summary.downloaded_bytes, bytes);
    assert_eq!(summary.used_keys, 1);
    assert_eq!(summary.used_bytes, bytes);
    assert_eq!(
        daemon.prefetch_stats.keys_cancelled.load(Ordering::Relaxed),
        1
    );
    assert!(!daemon.maybe_publish_identity_manifest(Some("identity"), "session"));
    assert!(!daemon.finish_prefetch_shutdown(Duration::ZERO).await);
    assert_eq!(
        events::read_summaries(&daemon.config.summary_log_path())
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn shutdown_prefetch_rejects_a_child_waiting_for_the_download_claim() {
    let (_dir, daemon, backend, _started, _keys, _bytes) = shutdown_prefetch_fixture(2).await;
    let claims = daemon.downloading.write().await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while daemon.s3_semaphore.available_permits() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("child must reach the claim queue after taking its remote permit");
    daemon.stop_prefetch_admission();
    drop(claims);
    // A rejected candidate cannot consume this permit. Letting a wrongly
    // admitted GET finish makes the failure observable without a timeout.
    backend.release_v3_get.add_permits(1);
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(2))
            .await
    );
    assert_eq!(
        backend.v3_gets.load(Ordering::SeqCst),
        0,
        "a child queued on its claim must not start GET after shutdown"
    );
    assert!(daemon.downloading.read().await.is_empty());
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].cancelled);
    assert!(!summaries[0].incomplete);
    assert_eq!(summaries[0].downloaded_keys, 0);
    assert_eq!(
        daemon.prefetch_stats.keys_cancelled.load(Ordering::Relaxed),
        2
    );
    let transfer = latest_transfer(&daemon);
    assert_eq!(transfer.request_count, 0);
    assert_eq!(transfer.outcome, "cancelled");
    assert!(transfer.accounting.as_ref().unwrap().bytes_complete);
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_requests_total
            .load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn prefetch_receipt_skipped_claim_records_no_backend_get() {
    let (_dir, daemon, backend, mut started, keys, _bytes) = shutdown_prefetch_fixture(2).await;
    daemon
        .downloading
        .write()
        .await
        .insert(keys[0].clone(), Arc::new(Notify::new()));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .unwrap(),
        Some(1)
    );
    backend.release_v3_get.add_permits(1);
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(2))
            .await
    );
    let transfers = daemon.recent_transfers.lock().unwrap();
    let skipped = transfers
        .iter()
        .find(|event| event.cache_key == keys[0])
        .expect("claimed candidate receipt");
    assert_eq!(skipped.outcome, "skipped");
    assert!(!skipped.ok);
    assert_eq!(skipped.request_count, 0);
    assert_eq!(skipped.compressed_bytes, 0);
    assert!(skipped.accounting.as_ref().unwrap().bytes_complete);
    assert_eq!(backend.v3_gets.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_prefetch_marks_an_unstarted_request_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.install_plan(
        "session",
        "plan",
        "advisory",
        ["key".into()].into_iter(),
        None,
    );
    daemon.stop_prefetch_admission();
    assert!(
        daemon
            .handle_prefetch(&PrefetchRequest {
                keys: vec![("key".into(), "serde".into())],
                warm_all: false,
                origin: Some(PrefetchOrigin {
                    session_id: "session".into(),
                    plan_id: "plan".into(),
                    source: "advisory".into(),
                    ..PrefetchOrigin::default()
                }),
                candidate_sources: HashMap::new(),
            })
            .await
            .ok
    );
    assert!(!daemon.finish_prefetch_shutdown(Duration::ZERO).await);
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].cancelled);
    assert!(!summaries[0].incomplete);
    assert_eq!(summaries[0].downloaded_keys, 0);
}

#[tokio::test]
async fn shutdown_prefetch_timeout_drops_and_joins_the_actual_download_child() {
    let (_dir, daemon, backend, mut started, _keys, _bytes) = shutdown_prefetch_fixture(2).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .unwrap(),
        Some(1)
    );
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2),
            daemon.finish_prefetch_shutdown(Duration::from_millis(5))
        )
        .await
        .unwrap()
    );
    assert!(
        daemon.downloading.read().await.is_empty(),
        "child Drop must release its download claim before the summary"
    );
    backend.release_v3_get.add_permits(1);
    tokio::task::yield_now().await;
    assert_eq!(
        backend.release_v3_get.available_permits(),
        1,
        "no detached child may consume a released gate after shutdown"
    );
    assert_eq!(backend.v3_gets.load(Ordering::SeqCst), 1);
    let transfer = latest_transfer(&daemon);
    assert_eq!(transfer.request_count, 1);
    assert_eq!(transfer.outcome, "cancelled");
    assert_eq!(transfer.compressed_bytes, 0);
    assert!(!transfer.accounting.as_ref().unwrap().bytes_complete);
    assert!(transfer.accounting.as_ref().unwrap().requests_complete);
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].closure_reason, "shutdown_timeout");
    assert!(summaries[0].cancelled);
    assert!(
        summaries[0].incomplete,
        "aborted body bytes/attempts are unknown, not known zero"
    );
    assert_eq!(summaries[0].downloaded_keys, 0);
    assert!(
        daemon
            .prefetch_cancellations
            .lock()
            .unwrap()
            .origins
            .is_empty()
    );
}

#[tokio::test]
async fn prefetch_receipt_keeps_received_body_when_cancelled_before_import() {
    let (_dir, daemon, backend, mut started, keys, bytes) = shutdown_prefetch_fixture(2).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .unwrap(),
        Some(1)
    );
    let index = daemon.key_cache.index.write().await;
    backend.release_v3_get.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while daemon
            .prefetch_stats
            .v3_bytes_downloaded
            .load(Ordering::Relaxed)
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        daemon
            .finish_prefetch_shutdown(Duration::from_millis(5))
            .await
    );
    drop(index);
    let transfer = latest_transfer(&daemon);
    assert_eq!(transfer.cache_key, keys[0]);
    assert_eq!(transfer.outcome, "cancelled");
    assert_eq!(transfer.request_count, 1);
    assert_eq!(transfer.compressed_bytes, bytes);
    assert!(transfer.accounting.as_ref().unwrap().bytes_complete);
    assert_eq!(
        daemon
            .prefetch_stats
            .v3_bytes_downloaded
            .load(Ordering::Relaxed),
        bytes
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .bytes_downloaded
            .load(Ordering::Relaxed),
        bytes
    );
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries[0].downloaded_keys, 0);
    assert!(summaries[0].incomplete);
}

#[tokio::test]
async fn shutdown_prefetch_finalizes_a_short_session_without_waiting_for_inactivity() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.ensure_active_session(&BuildStartedRequest {
        intent: kache_core::BuildIntent::default(),
        client_epoch: 0,
        client_version: None,
        session_id: "short-session".into(),
    });
    daemon.finalize_inactive_plan(300_000);
    assert!(!daemon.config.summary_log_path().exists());
    assert!(!daemon.finish_prefetch_shutdown(Duration::ZERO).await);
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].session_id, "short-session");
    assert_eq!(summaries[0].closure_reason, "shutdown");
    assert!(!summaries[0].incomplete);
    assert!(!summaries[0].cancelled);
    assert!(daemon.active_plan.lock().unwrap().is_none());
}

#[tokio::test]
async fn shutdown_prefetch_marks_overflow_incomplete_without_timeout_or_matching_origin() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.install_plan("session", "plan", "advisory", std::iter::empty(), None);
    // Fill the bounded drop queue with another plan's cancellations. The
    // omitted origins are unknown, so they can still belong to this plan.
    for _ in 0..129 {
        drop(PrefetchTaskGuard {
            origin: Some(PrefetchOrigin {
                session_id: "other-session".into(),
                plan_id: "other-plan".into(),
                source: "other-source".into(),
                ..PrefetchOrigin::default()
            }),
            cancellations: daemon.prefetch_cancellations.clone(),
        });
    }
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(1))
            .await
    );
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].closure_reason, "shutdown");
    assert!(summaries[0].incomplete);
    assert!(summaries[0].cancelled);
}

#[tokio::test]
async fn shutdown_prefetch_cancellation_requires_the_complete_plan_origin() {
    for (session, plan, source, matches) in [
        ("session", "plan", "advisory", true),
        ("other-session", "plan", "advisory", false),
        ("session", "other-plan", "advisory", false),
        ("session", "plan", "fallback", false),
        ("other-session", "other-plan", "fallback", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let daemon = Arc::new(Daemon::new(test_config(dir.path())));
        daemon.install_plan("session", "plan", "advisory", std::iter::empty(), None);
        let completion = daemon
            .spawn_prefetch_task(
                PrefetchOrigin {
                    session_id: session.into(),
                    plan_id: plan.into(),
                    source: source.into(),
                    ..PrefetchOrigin::default()
                },
                async { panic!("cancel this plan's task") },
            )
            .unwrap();
        assert!(completion.await.is_err());
        assert!(
            !daemon
                .finish_prefetch_shutdown(Duration::from_secs(1))
                .await
        );
        let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
        assert_eq!(summaries.len(), 1);
        let summary = &summaries[0];
        assert_eq!(summary.session_id, "session");
        assert_eq!(summary.plan_id, "plan");
        assert_eq!(summary.plan_source, "advisory");
        assert_eq!(summary.closure_reason, "shutdown");
        assert_eq!(summary.incomplete, matches, "{session}/{plan}/{source}");
        assert_eq!(summary.cancelled, matches, "{session}/{plan}/{source}");
    }
}

#[test]
fn shutdown_prefetch_rejects_new_sessions_and_empty_session_ids() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::new(test_config(dir.path()));
    for session in ["", " \t "] {
        daemon.ensure_active_session(&BuildStartedRequest {
            intent: kache_core::BuildIntent::default(),
            client_epoch: 0,
            client_version: None,
            session_id: session.into(),
        });
        assert!(daemon.active_plan.lock().unwrap().is_none());
    }
    daemon.stop_prefetch_admission();
    daemon.ensure_active_session(&BuildStartedRequest {
        intent: kache_core::BuildIntent::default(),
        client_epoch: 0,
        client_version: None,
        session_id: "too-late".into(),
    });
    assert!(daemon.active_plan.lock().unwrap().is_none());
    assert!(!daemon.config.summary_log_path().exists());
}

#[tokio::test]
async fn shutdown_prefetch_rejected_child_counts_current_and_remaining_candidates() {
    for (remaining_count, expected_total) in [(0, 14), (3, 17)] {
        let dir = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(dir.path()));
        daemon
            .prefetch_stats
            .keys_cancelled
            .store(13, Ordering::Relaxed);
        daemon.stop_prefetch_admission();
        let polled = Arc::new(AtomicBool::new(false));
        let future_flag = polled.clone();
        let admission = daemon.spawn_prefetch_task(PrefetchOrigin::default(), async move {
            future_flag.store(true, Ordering::Relaxed);
        });
        assert!(admission.is_none());
        let mut remaining = (0..remaining_count).map(|i| (format!("key-{i}"), "serde".to_string()));
        daemon.record_rejected_prefetch_candidates(remaining.by_ref());
        assert!(
            remaining.next().is_none(),
            "rejection drains the pending candidates"
        );
        assert_eq!(
            daemon.prefetch_stats.keys_cancelled.load(Ordering::Relaxed),
            expected_total
        );
        assert!(!polled.load(Ordering::Relaxed));
    }
}

#[tokio::test]
async fn shutdown_prefetch_adaptive_cancel_rejects_queued_keys_before_shutdown() {
    let (_dir, daemon, backend, mut started, keys, _bytes) = shutdown_prefetch_fixture(3).await;
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started.recv())
            .await
            .unwrap(),
        Some(1)
    );
    assert!(!daemon.prefetch_stopping.load(Ordering::Acquire));
    daemon.prefetch_cancel.send(true).unwrap();
    // Candidate two passed the guard before waiting for candidate one.
    // Both may finish; candidate three must observe the adaptive latch.
    // A wrongly admitted third GET can finish and expose its request.
    backend.release_v3_get.add_permits(keys.len());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pending = {
                let mut tasks = daemon.prefetch_tasks.lock().unwrap();
                while tasks.try_join_next().is_some() {}
                !tasks.is_empty()
            };
            if !pending {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("prefetch coordinator and children must finish");
    assert_eq!(backend.v3_gets.load(Ordering::SeqCst), 2);
    assert_eq!(
        daemon.prefetch_stats.keys_cancelled.load(Ordering::Relaxed),
        1
    );
    assert!(daemon.entry_dir_for(&keys[1]).exists());
    assert!(!daemon.entry_dir_for(&keys[2]).exists());
    assert!(!daemon.prefetch_stopping.load(Ordering::Acquire));
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(1))
            .await
    );
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].cancelled);
    assert!(!summaries[0].incomplete);
}

#[tokio::test]
async fn shutdown_prefetch_inactivity_emits_once_then_leaves_shutdown_to_drain() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    daemon.install_plan("idle-session", "plan", "advisory", std::iter::empty(), None);
    daemon.finalize_inactive_plan(u64::MAX);
    assert!(!daemon.config.summary_log_path().exists());
    daemon
        .active_plan
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .last_activity_ms = 0;
    daemon.finalize_inactive_plan(1);
    assert!(daemon.active_plan.lock().unwrap().is_none());
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].session_id, "idle-session");
    assert_eq!(summaries[0].closure_reason, "inactivity");
    daemon.finalize_inactive_plan(0);
    daemon.install_plan(
        "last-session",
        "last-plan",
        "none",
        std::iter::empty(),
        None,
    );
    daemon.stop_prefetch_admission();
    daemon.finalize_inactive_plan(0);
    assert!(daemon.active_plan.lock().unwrap().is_some());
    assert_eq!(
        events::read_summaries(&daemon.config.summary_log_path())
            .unwrap()
            .len(),
        1
    );
    assert!(
        !daemon
            .finish_prefetch_shutdown(Duration::from_secs(1))
            .await
    );
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 2);
    assert_eq!(summaries[1].session_id, "last-session");
    assert_eq!(summaries[1].closure_reason, "shutdown");
}

#[tokio::test]
async fn shutdown_prefetch_registry_reaps_tasks_and_releases_panicked_completion() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    let origin = PrefetchOrigin::default();
    let panic = daemon
        .spawn_prefetch_task(origin.clone(), async { panic!("test child panic") })
        .unwrap();
    assert!(panic.await.is_err());
    for _ in 0..4 {
        daemon
            .spawn_prefetch_task(origin.clone(), async {})
            .unwrap()
            .await
            .unwrap();
    }
    assert_eq!(
        daemon.prefetch_tasks.lock().unwrap().len(),
        1,
        "completed registrations must be reaped on admission"
    );
    daemon.stop_prefetch_admission();
    let polled = Arc::new(AtomicBool::new(false));
    let future_flag = polled.clone();
    assert!(
        daemon
            .spawn_prefetch_task(origin, async move {
                future_flag.store(true, Ordering::Relaxed);
            })
            .is_none()
    );
    assert!(!daemon.finish_prefetch_shutdown(Duration::ZERO).await);
    assert!(!polled.load(Ordering::Relaxed));
    assert!(daemon.prefetch_tasks.lock().unwrap().is_empty());
}

#[test]
fn shutdown_prefetch_drop_records_are_bounded_and_only_record_cancelled_tasks() {
    let cancellations = Arc::new(Mutex::new(PrefetchCancellations::default()));
    drop(PrefetchTaskGuard {
        origin: None,
        cancellations: cancellations.clone(),
    });
    assert!(cancellations.lock().unwrap().origins.is_empty());
    for _ in 0..129 {
        drop(PrefetchTaskGuard {
            origin: Some(PrefetchOrigin::default()),
            cancellations: cancellations.clone(),
        });
    }
    let queue = cancellations.lock().unwrap();
    assert_eq!(queue.origins.len(), 128);
    assert!(queue.overflowed);
}

#[tokio::test]
async fn prefetch_not_found_keeps_its_origin_and_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let key = test_cache_key("prefetch-not-found");
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(test_remote_backend()).is_ok());
    let origin = PrefetchOrigin {
        session_id: "session-original".to_string(),
        plan_id: "plan-original".to_string(),
        source: "advisory".to_string(),
        candidate_rank: None,
        candidate_source: kache_core::CandidateSource::Unknown,
    };
    let response = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![(key.clone(), "serde".to_string())],
            warm_all: false,
            origin: Some(origin.clone()),
            candidate_sources: HashMap::from([(
                key.clone(),
                kache_core::CandidateSource::Manifest,
            )]),
        })
        .await;
    assert!(response.ok);
    // Superseding the active session must not relabel an already queued task.
    daemon.install_plan(
        "session-next",
        "plan-next",
        "fallback",
        std::iter::once(key.clone()),
        None,
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while daemon.recent_transfers.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("404 must produce a transfer record");
    let transfer = latest_transfer(&daemon);
    let mut expected = origin;
    expected.candidate_rank = Some(0);
    expected.candidate_source = kache_core::CandidateSource::Manifest;
    assert_eq!(transfer.prefetch, Some(expected));
    assert_eq!(transfer.outcome, "not_found");
    assert!(!transfer.ok);
    assert_eq!(transfer.request_count, 1);
    assert_eq!(transfer.compressed_bytes, 0);
    assert!(transfer.accounting.as_ref().unwrap().bytes_complete);
    assert!(transfer.accounting.as_ref().unwrap().requests_complete);
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn prefetch_import_failure_is_counted_as_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let key = test_cache_key("prefetch-import-failure");
    let pack = build_entry_pack(&key, "serde");
    let entry_dir = config.store_dir().join(&key);
    std::fs::create_dir_all(config.store_dir()).unwrap();
    std::fs::write(config.store_dir().join("blobs"), b"not a directory").unwrap();

    let client = test_remote_backend();
    put_test_object(&client, &test_pack_object_key(&key, "serde"), &pack).await;
    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(daemon.remote_backend.set(client).is_ok());
    daemon.install_plan(
        "test-session",
        "test-plan",
        "test",
        std::iter::once(key.clone()),
        None,
    );

    let response = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![(key.clone(), "serde".into())],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(
        response.ok,
        "prefetch dispatch should remain fire-and-forget"
    );

    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let failed = daemon
                .transfer_counters
                .downloads_failed
                .load(Ordering::Relaxed);
            let has_event = daemon
                .recent_transfers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .back()
                .is_some();
            if failed == 1 && has_event {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        completed.is_ok(),
        "prefetch import failure was not recorded"
    );

    assert_eq!(
        daemon
            .transfer_counters
            .downloads_completed
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .downloads_completed
            .load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon
            .transfer_counters
            .bytes_downloaded
            .load(Ordering::Relaxed),
        pack.len() as u64,
        "a local import failure must not hide bytes already transferred"
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .bytes_downloaded
            .load(Ordering::Relaxed),
        pack.len() as u64
    );
    let transfer = latest_transfer(&daemon);
    assert!(!transfer.ok);
    assert_eq!(transfer.outcome, "import_error");
    assert_eq!(transfer.compressed_bytes, pack.len() as u64);
    {
        let active_plan = daemon
            .active_plan
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(
            active_plan
                .as_ref()
                .expect("test plan should remain active")
                .downloaded
                .is_empty(),
            "a failed local import must not be attributed as a plan download"
        );
    }
    assert!(!daemon.prefetched_keys.read().await.contains(&key));
    assert!(!entry_dir.exists());
    assert!(!Store::open(&config).unwrap().contains(&key));
}

#[tokio::test]
async fn test_populate_key_cache_lists_and_populates() {
    // Injected mock returns a 2-key manifest listing -> populate_key_cache
    // lists S3 and seeds the in-memory key cache. Covers the background
    // key-cache population path.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let key_a = test_cache_key("listed-key-a");
    let key_b = test_cache_key("listed-key-b");
    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key_a, "serde"), b"{}").await;
    put_test_object(&client, &test_manifest_object_key(&key_b, "tokio"), b"{}").await;
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let count = populate_key_cache(&daemon)
        .await
        .expect("populate_key_cache should succeed");
    assert_eq!(count, 2);
    // The cache now answers positively for a listed key.
    assert_eq!(daemon.key_cache.check(&key_a).await, Some(true));
    assert!(daemon.finish_prefetch_receipts().await);
    let transfer = latest_transfer(&daemon);
    assert_eq!(
        transfer.accounting.as_ref().unwrap().operation,
        PrefetchOperation::List
    );
    assert_eq!(
        transfer.accounting.as_ref().unwrap().list_result_count,
        Some(2)
    );
    assert!(!transfer.accounting.as_ref().unwrap().bytes_complete);
    assert_eq!(transfer.request_count, 1);
    assert_eq!(transfer.outcome, "completed");
    assert_eq!(transfer.prefetch.as_ref().unwrap().source, "unscoped");
}

#[tokio::test]
async fn index_list_receipt_snapshots_origin_and_counts_only_backend_admission() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 1;
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(test_remote_backend()).is_ok());
    daemon.install_plan(
        "old-session",
        "old-plan",
        "advisory",
        std::iter::empty(),
        None,
    );
    let permit = daemon.s3_semaphore.acquire().await.unwrap();
    let listing = populate_key_cache(&daemon);
    tokio::pin!(listing);
    assert!(futures::poll!(listing.as_mut()).is_pending());
    assert_eq!(daemon.prefetch_receipts.lock().unwrap().active_receipts, 1);
    assert!(daemon.prefetch_receipts.lock().unwrap().events.is_empty());
    assert!(daemon.prefetch_accounting_incomplete());
    assert!(!daemon.finish_prefetch_receipts().await);
    assert_eq!(
        daemon
            .prefetch_stats
            .list_requests_total
            .load(Ordering::Relaxed),
        0
    );
    daemon.install_plan(
        "new-session",
        "new-plan",
        "fallback",
        std::iter::empty(),
        None,
    );
    assert!(events::read_summaries(&daemon.config.summary_log_path()).unwrap()[0].incomplete);
    drop(permit);
    assert_eq!(listing.await.unwrap(), 0);
    assert!(daemon.finish_prefetch_receipts().await);
    let transfer = latest_transfer(&daemon);
    assert_eq!(
        transfer.prefetch.as_ref().unwrap().session_id,
        "old-session"
    );
    assert_eq!(transfer.prefetch.as_ref().unwrap().plan_id, "old-plan");
    assert_eq!(transfer.prefetch.as_ref().unwrap().source, "advisory");
    assert_eq!(transfer.request_count, 1);
    assert_eq!(
        transfer.accounting.as_ref().unwrap().list_result_count,
        Some(0)
    );
    assert_eq!(
        daemon
            .prefetch_stats
            .list_requests_total
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(daemon.prefetch_receipts.lock().unwrap().active_receipts, 0);
    assert!(!daemon.finish_prefetch_shutdown(Duration::ZERO).await);
    let summaries = events::read_summaries(&daemon.config.summary_log_path()).unwrap();
    assert_eq!(summaries.len(), 2);
    assert_eq!(summaries[1].closure_reason, "shutdown");
    assert!(!summaries[1].incomplete);
}

#[tokio::test]
async fn index_list_receipt_cancelled_in_queue_has_no_physical_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 1;
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(test_remote_backend()).is_ok());
    let permit = daemon.s3_semaphore.acquire().await.unwrap();
    let mut listing = Box::pin(populate_key_cache(&daemon));
    assert!(futures::poll!(listing.as_mut()).is_pending());
    drop(listing);
    drop(permit);
    assert_eq!(daemon.prefetch_receipts.lock().unwrap().active_receipts, 0);
    assert!(daemon.finish_prefetch_receipts().await);
    let transfer = latest_transfer(&daemon);
    assert_eq!(transfer.request_count, 0);
    assert_eq!(transfer.outcome, "cancelled");
    assert_eq!(
        transfer.accounting.as_ref().unwrap().list_result_count,
        None
    );
    assert!(!transfer.accounting.as_ref().unwrap().bytes_complete);
    assert_eq!(
        daemon
            .prefetch_stats
            .list_requests_total
            .load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn index_list_receipt_keeps_backend_completion_when_bookkeeping_is_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = test_remote_backend();
    put_test_object(
        &backend,
        &test_manifest_object_key(&test_cache_key("listed"), "serde"),
        b"{}",
    )
    .await;
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend).is_ok());
    let index = daemon.key_cache.index.write().await;
    let producer = tokio::spawn({
        let daemon = daemon.clone();
        async move { populate_key_cache(&daemon).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while daemon
            .prefetch_stats
            .list_keys_total
            .load(Ordering::Relaxed)
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let returned_at = unix_time_ms();
    assert_eq!(daemon.prefetch_receipts.lock().unwrap().active_receipts, 1);
    assert!(!producer.is_finished());
    tokio::time::sleep(Duration::from_millis(20)).await;
    producer.abort();
    assert!(producer.await.unwrap_err().is_cancelled());
    drop(index);
    assert!(daemon.finish_prefetch_receipts().await);
    let transfer = latest_transfer(&daemon);
    assert_eq!(transfer.outcome, "completed");
    assert!(transfer.ok);
    assert_eq!(transfer.request_count, 1);
    assert!(transfer.finished_at_unix_ms <= returned_at);
    assert_eq!(
        transfer.accounting.as_ref().unwrap().list_result_count,
        Some(1)
    );
    assert!(!transfer.accounting.as_ref().unwrap().bytes_complete);
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn identity_manifest_candidates_protect_cheap_demands_across_planning() {
    let _lock = crate::config::config_path_lock();
    let _minimum = EnvVarForTest::remove("KACHE_MIN_COMPILE_MS");
    let _manifest_override = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    for timing in [
        "before-session",
        "before-plan",
        "after-plan",
        "after-advisory",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path());
        config.remote = Some(test_remote_config());
        config.remote_readonly = true;
        let backend = test_remote_backend();
        let daemon = Arc::new(Daemon::new(config));
        daemon.signal_warming_complete();
        assert!(daemon.remote_backend.set(backend.clone()).is_ok());
        let request = BuildStartedRequest {
            session_id: format!("manifest-{timing}"),
            intent: kache_core::BuildIntent {
                identity_key: Some("id/manifest-candidates".into()),
                ..Default::default()
            },
            client_epoch: 0,
            client_version: None,
        };
        let cheap: Vec<_> = (0..12)
            .map(|index| check_request(dir.path(), &format!("cheap-{timing}-{index}")))
            .collect();
        let expensive = test_cache_key(&format!("expensive-{timing}"));
        put_test_object(
            &backend,
            &test_pack_object_key(&expensive, "serde"),
            &build_entry_pack(&expensive, "serde"),
        )
        .await;
        let mut entries: Vec<_> = cheap
            .iter()
            .map(|entry| crate::remote::ManifestEntry {
                cache_key: entry.key.clone(),
                crate_name: "serde".into(),
                compile_time_ms: 0,
                artifact_size: 100,
            })
            .collect();
        entries.push(crate::remote::ManifestEntry {
            cache_key: expensive.clone(),
            crate_name: "serde".into(),
            compile_time_ms: 2_000,
            artifact_size: 100,
        });
        let manifest = crate::remote::BuildManifest {
            version: 3,
            created: "2026-10-29T00:00:00Z".into(),
            manifest_key: "id/manifest-candidates".into(),
            entries,
        };
        let capacity = daemon.prefetch_gate.available_permits();
        let held = daemon
            .prefetch_gate
            .acquire_many(capacity as u32)
            .await
            .unwrap();
        if timing != "before-session" {
            daemon.ensure_active_session(&request);
        }
        let planner_key = test_cache_key("planner-before-manifest");
        let (initial_plan_id, initial_source) = if timing == "after-advisory" {
            ("original-advisory-plan", "advisory")
        } else {
            ("", "fallback")
        };
        let planned_before_manifest = matches!(timing, "after-plan" | "after-advisory");
        if planned_before_manifest {
            daemon.install_plan(
                &request.session_id,
                initial_plan_id,
                initial_source,
                std::iter::once(planner_key.clone()),
                request.intent.identity_key.clone(),
            );
        }
        assert_eq!(
            identity_manifest_prefetch_from(&daemon, manifest.manifest_key.clone(), manifest).await,
            1
        );
        if timing == "before-session" {
            daemon.ensure_active_session(&request);
        }
        if !planned_before_manifest {
            daemon.install_plan(
                &request.session_id,
                "",
                "fallback",
                std::iter::once(planner_key.clone()),
                request.intent.identity_key.clone(),
            );
        }
        for demand in &cheap {
            let response = daemon.handle_remote_check(demand).await;
            assert!(response.ok, "{response:?}");
            assert_eq!(response.found, Some(false));
        }
        assert!(
            !*daemon.prefetch_cancel.borrow(),
            "{timing}: cheap manifest entries must not cancel queued prefetch"
        );
        {
            let slot = daemon.active_plan.lock().unwrap();
            let plan = slot.as_ref().unwrap();
            assert_eq!(plan.demanded_candidates.len(), 12, "{timing}");
            assert_eq!(
                plan.candidates.len(),
                14,
                "all manifest entries and the planner key count"
            );
            assert!(!plan.cancelled);
        }
        let replacement = test_cache_key("replacement-planner-key");
        daemon.install_plan(
            &request.session_id,
            "replacement",
            "advisory",
            std::iter::once(replacement.clone()),
            request.intent.identity_key.clone(),
        );
        {
            let slot = daemon.active_plan.lock().unwrap();
            let plan = slot.as_ref().unwrap();
            assert_eq!(plan.demanded_candidates.len(), 12);
            assert_eq!(plan.candidates.len(), 14);
            assert!(plan.candidates.contains(&replacement));
            assert!(!plan.candidates.contains(&planner_key));
        }
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if daemon
                    .recent_transfers
                    .lock()
                    .unwrap()
                    .back()
                    .is_some_and(|event| event.cache_key == expensive && event.ok)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the expensive entry must still finish prefetching");
        assert!(Store::open(&daemon.config).unwrap().contains(&expensive));
        let origin = latest_transfer(&daemon).prefetch.unwrap();
        assert_eq!(
            origin.session_id,
            if timing == "before-session" {
                ""
            } else {
                &request.session_id
            }
        );
        assert_eq!(origin.plan_id, initial_plan_id);
        assert_eq!(
            origin.source,
            match timing {
                "before-session" => "unscoped",
                "before-plan" => "none",
                "after-advisory" => "advisory",
                _ => "fallback",
            }
        );
        assert_eq!(
            origin.candidate_source,
            kache_core::CandidateSource::Manifest
        );
        assert_eq!(
            daemon
                .prefetch_stats
                .downloads_completed
                .load(Ordering::Relaxed),
            1,
            "cheap entries must not be downloaded"
        );

        for index in 0..50 {
            let unrelated = check_request(dir.path(), &format!("unrelated-{timing}-{index}"));
            assert!(daemon.handle_remote_check(&unrelated).await.ok);
        }
        assert!(
            *daemon.prefetch_cancel.borrow(),
            "genuinely unrelated demands must still cancel an unhelpful plan"
        );
    }
}

fn manifest_candidate_session(session: &str, identity: Option<&str>) -> BuildStartedRequest {
    BuildStartedRequest {
        session_id: session.into(),
        intent: kache_core::BuildIntent {
            identity_key: identity.map(str::to_owned),
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
    }
}

fn cheap_candidate_manifest(
    key: &str,
    keys: impl IntoIterator<Item = String>,
) -> crate::remote::BuildManifest {
    crate::remote::BuildManifest {
        version: 3,
        created: "2026-10-29T00:00:00Z".into(),
        manifest_key: key.into(),
        entries: keys
            .into_iter()
            .map(|cache_key| crate::remote::ManifestEntry {
                cache_key,
                crate_name: "serde".into(),
                compile_time_ms: 0,
                artifact_size: 100,
            })
            .collect(),
    }
}

fn manifest_candidate_daemon(path: &Path) -> Arc<Daemon> {
    let mut daemon = resilience_test_daemon(path, test_remote_backend());
    daemon.config.remote_readonly = true;
    Arc::new(daemon)
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn identity_manifest_candidates_wait_for_their_session_and_are_claimed_once() {
    let _lock = crate::config::config_path_lock();
    let _minimum = EnvVarForTest::remove("KACHE_MIN_COMPILE_MS");
    let _manifest_override = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let daemon = manifest_candidate_daemon(dir.path());
    let keys: Vec<_> = (0..12)
        .map(|i| test_cache_key(&format!("owned-manifest-{i}")))
        .collect();
    let manifest = cheap_candidate_manifest("id/first", keys.clone());
    assert_eq!(
        identity_manifest_prefetch_from(&daemon, "id/first".into(), manifest).await,
        0
    );

    let unrelated = manifest_candidate_session("unrelated", Some("id/second"));
    daemon.ensure_active_session(&unrelated);
    daemon.install_plan(
        "unrelated",
        "",
        "fallback",
        std::iter::once("unrelated-planner-key".into()),
        unrelated.intent.identity_key,
    );
    assert_eq!(
        daemon
            .active_plan
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .candidates,
        HashSet::from(["unrelated-planner-key".into()])
    );

    let matching = manifest_candidate_session("matching", Some("id/first"));
    daemon.ensure_active_session(&matching);
    daemon.install_plan(
        "matching",
        "",
        "fallback",
        std::iter::once("matching-planner-key".into()),
        matching.intent.identity_key,
    );
    {
        let mut slot = daemon.active_plan.lock().unwrap();
        let plan = slot.as_mut().unwrap();
        assert_eq!(
            plan.candidates.len(),
            13,
            "even an entirely cheap manifest provides candidate knowledge"
        );
        for key in &keys {
            assert!(!plan.record_demand(key));
        }
        assert_eq!(plan.demanded_candidates.len(), 12);
    }

    let later = manifest_candidate_session("later", Some("id/first"));
    daemon.ensure_active_session(&later);
    daemon.install_plan(
        "later",
        "",
        "fallback",
        std::iter::once("later-planner-key".into()),
        later.intent.identity_key,
    );
    let mut slot = daemon.active_plan.lock().unwrap();
    let plan = slot.as_mut().unwrap();
    assert_eq!(plan.candidates, HashSet::from(["later-planner-key".into()]));
    let mut cancelled = false;
    for key in &keys {
        cancelled |= plan.record_demand(key);
    }
    assert!(cancelled, "a later build must judge its own candidates");
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn legacy_manifest_candidates_can_be_claimed_without_an_identity_hint() {
    let _lock = crate::config::config_path_lock();
    let _minimum = EnvVarForTest::remove("KACHE_MIN_COMPILE_MS");
    let _manifest_override = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let daemon = manifest_candidate_daemon(dir.path());
    let keys: Vec<_> = (0..12)
        .map(|i| test_cache_key(&format!("legacy-manifest-{i}")))
        .collect();
    let legacy_key = crate::identity::host_target_triple();
    let manifest = cheap_candidate_manifest(&legacy_key, keys.clone());
    assert_eq!(
        identity_manifest_prefetch_from(&daemon, legacy_key, manifest).await,
        0
    );
    let request = manifest_candidate_session("legacy", None);
    daemon.ensure_active_session(&request);
    daemon.install_plan(
        "legacy",
        "",
        "fallback",
        std::iter::once("planner".into()),
        None,
    );
    let mut slot = daemon.active_plan.lock().unwrap();
    let plan = slot.as_mut().unwrap();
    assert_eq!(plan.candidates.len(), 13);
    for key in &keys {
        assert!(!plan.record_demand(key));
    }
    assert_eq!(plan.demanded_candidates.len(), 12);
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn late_manifest_candidates_reconsider_adaptive_cancel_but_preserve_shutdown() {
    let _lock = crate::config::config_path_lock();
    let _minimum = EnvVarForTest::remove("KACHE_MIN_COMPILE_MS");
    let _manifest_override = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    for state in ["matching", "unrelated", "stopping"] {
        let dir = tempfile::tempdir().unwrap();
        let daemon = manifest_candidate_daemon(dir.path());
        let request = manifest_candidate_session(state, Some("id/late-manifest"));
        daemon.ensure_active_session(&request);
        daemon.install_plan(
            state,
            "",
            "fallback",
            std::iter::once("planner".into()),
            request.intent.identity_key,
        );
        let demands: Vec<_> = (0..12)
            .map(|index| check_request(dir.path(), &format!("late-{state}-{index}")))
            .collect();
        for demand in &demands {
            assert!(daemon.handle_remote_check(demand).await.ok);
        }
        assert!(*daemon.prefetch_cancel.borrow());
        if state == "stopping" {
            daemon.stop_prefetch_admission();
        }
        let keys = demands.iter().enumerate().map(|(index, demand)| {
            if state == "unrelated" {
                test_cache_key(&format!("other-manifest-{index}"))
            } else {
                demand.key.clone()
            }
        });
        let manifest = cheap_candidate_manifest("id/late-manifest", keys);
        assert_eq!(
            identity_manifest_prefetch_from(&daemon, "id/late-manifest".into(), manifest).await,
            0
        );
        if state == "matching" {
            // A coordinator can have observed the old cancellation before
            // the manifest update acquired the active-plan lock.
            daemon.cancel_prefetch_plan(&PrefetchOrigin {
                session_id: state.into(),
                source: "fallback".into(),
                ..Default::default()
            });
        }
        let slot = daemon.active_plan.lock().unwrap();
        let plan = slot.as_ref().unwrap();
        let expected_cancel = state != "matching";
        assert_eq!(plan.cancelled, expected_cancel, "{state}");
        assert_eq!(*daemon.prefetch_cancel.borrow(), expected_cancel, "{state}");
        assert_eq!(
            plan.demanded_candidates.len(),
            if state == "unrelated" { 0 } else { 12 }
        );
    }
}

#[test]
fn explicit_manifest_candidates_use_the_selected_key_and_belong_to_one_session() {
    for before_session in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let daemon = manifest_candidate_daemon(dir.path());
        let request = manifest_candidate_session("explicit", Some("id/canonical-build"));
        let key = test_cache_key("explicit-manifest-entry");
        if !before_session {
            daemon.ensure_active_session(&request);
            daemon.install_plan(
                "explicit",
                "",
                "fallback",
                std::iter::empty(),
                request.intent.identity_key.clone(),
            );
        }
        let origin = daemon.register_manifest_candidates(
            "named-ci-manifest".into(),
            HashSet::from([key.clone()]),
            Some("named-ci-manifest"),
        );
        assert_eq!(origin.is_some(), !before_session);
        if before_session {
            daemon.ensure_active_session(&request);
            daemon.install_plan(
                "explicit",
                "",
                "fallback",
                std::iter::empty(),
                request.intent.identity_key.clone(),
            );
        }
        assert!(
            daemon
                .active_plan
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .candidates
                .contains(&key)
        );

        // The snapshot selects one key, not every custom-named manifest.
        let other = test_cache_key("unselected-manifest-entry");
        assert!(
            daemon
                .register_manifest_candidates(
                    "other-ci-manifest".into(),
                    HashSet::from([other.clone()]),
                    Some("named-ci-manifest")
                )
                .is_none()
        );
        assert!(
            !daemon
                .active_plan
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .candidates
                .contains(&other)
        );

        let next = manifest_candidate_session("next", Some("id/canonical-build"));
        daemon.ensure_active_session(&next);
        daemon.install_plan(
            "next",
            "",
            "fallback",
            std::iter::empty(),
            next.intent.identity_key,
        );
        assert!(
            daemon
                .active_plan
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .candidates
                .is_empty()
        );
    }
}

#[tokio::test]
async fn test_monolithic_manifest_prefetch_downloads_and_filters() {
    // Serve a build manifest whose single entry is below the prefetch cost
    // threshold, so identity_manifest_prefetch downloads + parses it, then
    // skips the cheap crate (no prefetch queued). Covers download_manifest +
    // the cost-benefit filter path.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    let remote = test_remote_config();
    config.remote = Some(remote.clone());

    let manifest = crate::remote::BuildManifest {
        version: 3,
        created: "2025-01-01T00:00:00Z".to_string(),
        manifest_key: crate::identity::host_target_triple(),
        entries: vec![crate::remote::ManifestEntry {
            cache_key: "cheapkey".to_string(),
            crate_name: "cheap".to_string(),
            compile_time_ms: 10, // below the 1000ms default threshold -> skipped
            artifact_size: 100,
        }],
    };
    let body = serde_json::to_vec(&manifest).unwrap();
    let client = test_remote_backend();
    put_test_object(&client, &test_build_manifest_object_key(), &body).await;
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(client).is_ok());

    // Should complete without panicking and without queuing the cheap crate.
    assert_eq!(identity_manifest_prefetch(&daemon, None).await, 0);
}

#[tokio::test]
async fn test_manifest_prefetch_skips_when_no_manifest() {
    // The mock 404s the manifest GET, so identity lookup finds nothing
    // and shard fallback has no lockfile. Covers the
    // "no manifest, skipping" arm (daemon.rs 2957-2960).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(client).is_ok());

    let queued = manifest_prefetch(&daemon, None, &dir.path().join("no-cargo-lock")).await;
    assert_eq!(queued, 0, "a missing manifest must queue no entries");
}

#[tokio::test]
async fn test_manifest_prefetch_dispatches_expensive_entries() {
    // A manifest with an entry above the cost threshold is kept, so the
    // function builds prefetch keys and dispatches handle_prefetch. Covers
    // the worth-prefetching dispatch path (daemon.rs 2986-2994).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    // handle_prefetch validates the key as 64 hex chars.
    let key = "abcdef0123456789".repeat(4);
    let manifest = crate::remote::BuildManifest {
        version: 3,
        created: "2025-01-01T00:00:00Z".to_string(),
        manifest_key: crate::identity::host_target_triple(),
        entries: vec![crate::remote::ManifestEntry {
            cache_key: key.clone(),
            crate_name: "expensive".to_string(),
            compile_time_ms: 5000, // above the 1000ms default -> kept
            artifact_size: 100,
        }],
    };
    let body = serde_json::to_vec(&manifest).unwrap();
    let client = test_remote_backend();
    put_test_object(&client, &test_build_manifest_object_key(), &body).await;
    // The background pack download may fail — dispatch is what this covers.
    put_test_object(&client, &test_pack_object_key(&key, "expensive"), b"nope").await;
    let daemon = Arc::new(Daemon::new(config));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let queued = manifest_prefetch(&daemon, None, &dir.path().join("no-cargo-lock")).await;
    assert_eq!(queued, 1, "the expensive manifest entry must be dispatched");
}

#[tokio::test]
async fn test_shard_prefetch_all_shards_missing_returns_zero() {
    // A Cargo.lock with two deps -> compute_shards -> one shard GET per
    // shard. The empty memory backend has no shard objects, so none match
    // and the prefetch queues nothing (Ok(0)). Covers shard computation + parallel
    // shard download + collection (miss path).
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let lock = dir.path().join("Cargo.lock");
    std::fs::write(
        &lock,
        "version = 3\n\n[[package]]\nname = \"serde\"\nversion = \"1.0.0\"\n\n\
             [[package]]\nname = \"tokio\"\nversion = \"1.0.0\"\n",
    )
    .unwrap();

    let client = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(client).is_ok());
    let v3 = daemon.v3_remote().await.expect("v3 remote");

    let count = shard_prefetch(&daemon, v3, "ns", &lock)
        .await
        .expect("shard prefetch should succeed");
    assert_eq!(count, 0, "no shards matched -> nothing queued");
}

/// Seed one local store entry per dep and a remote shard object listing
/// those entries under `prefix`/`namespace`. Returns the memory backend
/// and the number of shard entries seeded.
async fn seed_prefetch_shards(
    config: &Config,
    dir: &Path,
    namespace: &str,
    deps: &[(String, String)],
) -> (Arc<dyn crate::remote_backend::RemoteBackend>, usize) {
    let shard_set = crate::shards::compute_shards(deps);
    assert!(
        shard_set.shards.len() >= 2,
        "test deps must span at least two shards"
    );
    let client = test_remote_backend();
    let mut seeded = 0;
    for (hash, entries) in &shard_set.shards {
        let mut shard = crate::remote::Shard {
            version: 3,
            entries: Vec::new(),
        };
        for (name, version) in entries {
            let key = test_cache_key(&format!("seeded-shard-prefetch-{name}-{version}"));
            seed_store_entry(config, &key, name, dir);
            shard.entries.push(crate::remote::ShardEntry {
                cache_key: key,
                crate_name: name.clone(),
                compile_time_ms: Some(5000),
                artifact_size: Some(100),
            });
            seeded += 1;
        }
        put_test_object(
            &client,
            &crate::remote::shard_object_key("prefix", namespace, hash),
            &serde_json::to_vec(&shard).unwrap(),
        )
        .await;
    }
    (client, seeded)
}

#[tokio::test]
async fn shard_prefetch_for_deps_returns_seeded_shard_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let deps = vec![
        ("serde".to_string(), "1.0.0".to_string()),
        ("tokio".to_string(), "1.0.0".to_string()),
        ("anyhow".to_string(), "1.0.0".to_string()),
    ];
    let (client, seeded) = seed_prefetch_shards(&config, dir.path(), "workspace", &deps).await;
    assert_eq!(seeded, 3);
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(client).is_ok());

    let v3 = daemon.v3_remote().await.expect("v3 remote");
    let queued = shard_prefetch_for_deps(&daemon, v3, "workspace", &deps)
        .await
        .expect("seeded shard prefetch");
    assert_eq!(queued, 3, "one queued key per seeded shard entry");
}

#[tokio::test]
async fn shard_prefetch_reads_cargo_lock_and_returns_seeded_shard_entries() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let lock = dir.path().join("Cargo.lock");
    std::fs::write(
        &lock,
        "version = 3\n\n[[package]]\nname = \"serde\"\nversion = \"1.0.0\"\n\n\
             [[package]]\nname = \"tokio\"\nversion = \"1.0.0\"\n\n\
             [[package]]\nname = \"anyhow\"\nversion = \"1.0.0\"\n",
    )
    .unwrap();
    let deps = crate::shards::parse_cargo_lock(&lock).unwrap();
    assert_eq!(deps.len(), 3);
    let (client, seeded) = seed_prefetch_shards(&config, dir.path(), "ns", &deps).await;
    assert_eq!(seeded, 3);
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(client).is_ok());

    let v3 = daemon.v3_remote().await.expect("v3 remote");
    let count = shard_prefetch(&daemon, v3, "ns", &lock)
        .await
        .expect("seeded shard prefetch from Cargo.lock");
    assert_eq!(count, 3, "one queued key per Cargo.lock package");
}

// ── New protocol types serde tests ────────────────────────────

#[test]
fn test_batch_remote_check_request_serde() {
    let req = Request::BatchRemoteCheck(BatchRemoteCheckRequest {
        checks: vec![
            RemoteCheckRequest {
                key: "key1".into(),
                entry_dir: "/tmp/key1".into(),
                crate_name: String::new(),
                deadline_ms: None,
                shard_dir: None,
            },
            RemoteCheckRequest {
                key: "key2".into(),
                entry_dir: "/tmp/key2".into(),
                crate_name: String::new(),
                deadline_ms: None,
                shard_dir: None,
            },
        ],
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    assert!(json.contains("\"batch_remote_check\""));
    assert!(json.contains("\"key1\""));
    assert!(json.contains("\"key2\""));
}

#[test]
fn test_prefetch_request_serde() {
    let req = Request::Prefetch(PrefetchRequest {
        keys: vec![
            ("key_a".into(), "serde".into()),
            ("key_b".into(), "tokio".into()),
        ],
        warm_all: false,
        origin: None,
        candidate_sources: HashMap::new(),
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    assert!(json.contains("\"prefetch\""));
    assert!(json.contains("\"key_a\""));
}

#[test]
fn prefetch_origin_cannot_be_supplied_over_ipc() {
    let request: PrefetchRequest = serde_json::from_value(serde_json::json!({
        "keys": [], "origin": {"session_id": "other", "source": "advisory"},
        "candidate_sources": {"key": "manifest"}
    }))
    .unwrap();
    assert!(request.origin.is_none());
    assert!(request.candidate_sources.is_empty());
}

#[test]
fn prefetch_candidate_source_uses_the_first_valid_candidate() {
    let key = "b".repeat(64);
    let invalid_key = kache_core::PrefetchCandidate::new("not-a-cache-key".into(), "serde".into());
    let mut invalid = kache_core::PrefetchCandidate::new(key.clone(), "../evil".into());
    invalid.source = kache_core::CandidateSource::Shard;
    let mut first = kache_core::PrefetchCandidate::new(key.clone(), "serde".into());
    first.source = kache_core::CandidateSource::Manifest;
    let mut duplicate = first.clone();
    duplicate.source = kache_core::CandidateSource::History;
    let request = prefetch_from_plan(PrefetchPlan {
        plan_id: None,
        planner: None,
        disposition: PrefetchDisposition::Execute,
        candidates: vec![invalid_key, invalid, first, duplicate],
    });
    assert_eq!(
        request.keys,
        vec![(key.clone(), "serde".into()), (key.clone(), "serde".into())]
    );
    assert_eq!(
        request.candidate_sources,
        HashMap::from([(key, kache_core::CandidateSource::Manifest)])
    );
}

#[test]
fn test_hash_files_request_serde() {
    let req = Request::HashFiles(HashFilesRequest {
        files: vec![HashFileRequest {
            path: "/tmp/libfoo.rlib".into(),
            size: 123,
            mtime_ns: 456,
            ctime_ns: 789,
            inode: 1011,
            refs_id: None,
        }],
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);
    assert!(json.contains("\"hash_files\""));
}

#[test]
fn test_prefetch_request_empty_keys_serde() {
    let req = Request::Prefetch(PrefetchRequest {
        keys: vec![],
        warm_all: false,
        origin: None,
        candidate_sources: HashMap::new(),
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);
}

#[test]
fn test_prefetch_request_from_plan() {
    let valid_key = "a".repeat(64);
    let plan = PrefetchPlan {
        plan_id: Some("plan-1".into()),
        planner: Some("fallback".into()),
        disposition: PrefetchDisposition::Execute,
        candidates: vec![
            kache_core::PrefetchCandidate::new(valid_key.clone(), "serde".into()),
            // Malformed key from an untrusted planner: must be dropped.
            kache_core::PrefetchCandidate::new("../../../etc/passwd".into(), "serde".into()),
            // Valid key but path-escaping crate name: must be dropped.
            kache_core::PrefetchCandidate::new(valid_key.clone(), "../evil".into()),
        ],
    };

    let req = prefetch_from_plan(plan);
    assert_eq!(req.keys, vec![(valid_key, "serde".into())]);
}

// ── Warming barrier tests ─────────────────────────────────────

#[tokio::test]
async fn test_wait_for_warming_already_signaled() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);
    daemon.signal_warming_complete();

    // Should return immediately — no timeout hit
    let start = std::time::Instant::now();
    assert!(daemon.wait_for_warming(Duration::from_millis(100)).await);
    assert!(start.elapsed() < Duration::from_millis(500));
}

#[tokio::test]
async fn test_prefetch_disabled_remote_releases_warming_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));
    config.prefetch_enabled = false;
    let daemon = Arc::new(Daemon::new(config));

    assert!(
        start_manifest_warming(&daemon, PathBuf::from("Cargo.lock")).is_none(),
        "prefetch-disabled startup must not spawn a warming task"
    );
    let start = std::time::Instant::now();
    assert!(daemon.wait_for_warming(Duration::from_millis(100)).await);
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "prefetch-disabled exact checks must not pay the warming grace"
    );
}

#[tokio::test]
async fn enabled_manifest_warming_spawns_and_releases_its_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let remote = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.prefetch_enabled = true;
    config.remote = Some(crate::config::RemoteConfig {
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".into(),
        backend: crate::config::RemoteBackendConfig::Filesystem(
            crate::config::FilesystemRemoteConfig {
                root: remote.path().to_owned(),
                atomic_write_dir: remote.path().join("staging"),
            },
        ),
    });
    let daemon = Arc::new(Daemon::new(config));
    let warming = start_manifest_warming(&daemon, dir.path().join("absent/Cargo.lock"))
        .expect("enabled prefetch must start its warming task");
    tokio::time::timeout(Duration::from_secs(5), warming)
        .await
        .unwrap()
        .unwrap();
    assert!(daemon.wait_for_warming(Duration::from_millis(100)).await);
}

#[tokio::test]
async fn test_wait_for_warming_blocks_then_signals() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Arc::new(Daemon::new(config));

    let d = daemon.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        d.signal_warming_complete();
    });

    let start = std::time::Instant::now();
    assert!(daemon.wait_for_warming(Duration::from_secs(5)).await);
    let elapsed = start.elapsed();
    // Should have waited ~50ms, not the full 5s timeout
    assert!(elapsed >= Duration::from_millis(30));
    assert!(elapsed < Duration::from_secs(1));
}

#[tokio::test]
async fn test_wait_for_warming_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    // Never signal — should hit timeout
    let start = std::time::Instant::now();
    assert!(!daemon.wait_for_warming(Duration::from_millis(100)).await);
    let elapsed = start.elapsed();
    assert!(elapsed >= Duration::from_millis(90));
    assert!(elapsed < Duration::from_millis(500));
}

#[tokio::test]
async fn test_wait_for_warming_multiple_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Arc::new(Daemon::new(config));

    let d1 = daemon.clone();
    let d2 = daemon.clone();
    let h1 = tokio::spawn(async move { d1.wait_for_warming(Duration::from_secs(5)).await });
    let h2 = tokio::spawn(async move { d2.wait_for_warming(Duration::from_secs(5)).await });

    tokio::time::sleep(Duration::from_millis(50)).await;
    daemon.signal_warming_complete();

    // Both waiters should resolve
    let (r1, r2) = tokio::join!(h1, h2);
    assert!(r1.unwrap());
    assert!(r2.unwrap());
}

// RemoteBreaker state-transition tests live with the breaker in
// `remote_resilience`; the tests here cover the daemon paths that
// consult it.

#[tokio::test]
async fn test_handle_remote_check_skips_get_when_probe_circuit_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));
    let daemon = Daemon::new(config);
    daemon.signal_warming_complete();

    daemon.remote_breaker.note_failure("HEAD", "boom-1");
    daemon.remote_breaker.note_failure("HEAD", "boom-2");
    daemon.remote_breaker.note_failure("HEAD", "boom-3");

    let key = test_cache_key("open-read-breaker");
    let req = RemoteCheckRequest {
        entry_dir: daemon.entry_dir_for(&key).to_string_lossy().into_owned(),
        key,
        crate_name: "crate".into(),
        deadline_ms: None,
        shard_dir: None,
    };
    let resp = daemon.handle_remote_check(&req).await;
    assert!(resp.ok);
    assert_eq!(resp.found, Some(false));
    assert_eq!(
        daemon
            .remote_breaker
            .suppressed_ops(crate::remote_resilience::RemoteDirection::Read),
        1
    );
}

#[tokio::test]
async fn test_handle_remote_check_authoritative_key_cache_skips_s3() {
    // A freshly-populated key cache that doesn't contain the requested key is
    // authoritative (age <= KEY_CACHE_AUTHORITATIVE_FOR): the daemon answers
    // a definitive miss without ever touching the remote. Covers
    // handle_remote_check's Some(false)+authoritative branch.
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));
    let daemon = Daemon::new(config);
    daemon.signal_warming_complete();
    assert!(
        daemon
            .remote_backend
            .set(Arc::new(PanicOnGetBackend))
            .is_ok()
    );

    // Populate with a *different* key so the cache is fresh and authoritative
    // but the requested key is a known absence.
    let present = "a".repeat(64);
    let mut keys = HashMap::new();
    keys.insert(present.clone(), "othercrate".to_string());
    daemon.key_cache.populate(keys).await;

    let missing = "b".repeat(64);
    let req = RemoteCheckRequest {
        entry_dir: daemon
            .entry_dir_for(&missing)
            .to_string_lossy()
            .into_owned(),
        key: missing,
        crate_name: "crate".into(),
        deadline_ms: None,
        shard_dir: None,
    };
    let resp = daemon.handle_remote_check(&req).await;
    assert!(resp.ok);
    assert_eq!(
        resp.found,
        Some(false),
        "fresh key cache should authoritatively report the missing key as not found"
    );
    // The authoritative short-circuit must NOT have suppressed a remote op —
    // it never reached the degraded-breaker path.
    assert_eq!(
        daemon
            .remote_breaker
            .suppressed_ops(crate::remote_resilience::RemoteDirection::Read),
        0
    );
}

// A restore backend with no manifest lookup and a gate for concurrent demand.
struct DirectRestoreBackend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    gets: std::sync::atomic::AtomicU64,
    started: tokio::sync::Semaphore,
    release: Option<tokio::sync::Semaphore>,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for DirectRestoreBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        panic!("exact-key restore must not issue HEAD");
    }

    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.started.add_permits(1);
        if let Some(release) = &self.release {
            release.acquire().await.unwrap().forget();
        }
        self.inner.get(key, max_bytes).await
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        panic!("restore must not upload");
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        panic!("exact-key restore must not list");
    }

    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

#[tokio::test]
async fn direct_restore_fetches_one_pack_without_a_listing_manifest() {
    for knowledge in [None, Some(true), Some(false)] {
        let dir = tempfile::tempdir().unwrap();
        let req = check_request(dir.path(), "direct-get-hit");
        let inner = test_remote_backend();
        put_test_object(
            &inner,
            &test_pack_object_key(&req.key, "serde"),
            &build_entry_pack(&req.key, "serde"),
        )
        .await;
        let backend = Arc::new(DirectRestoreBackend {
            inner,
            gets: 0.into(),
            started: tokio::sync::Semaphore::new(0),
            release: None,
        });
        let mut config = test_config(dir.path());
        config.remote = Some(test_remote_config());
        // A listing with refresh disabled is not authoritative for misses.
        config.remote_key_cache_refresh_secs = 0;
        let daemon = Daemon::new(config);
        daemon.signal_warming_complete();
        assert!(daemon.remote_backend.set(backend.clone()).is_ok());
        if let Some(present) = knowledge {
            let indexed = if present {
                req.key.clone()
            } else {
                "a".repeat(64)
            };
            daemon
                .key_cache
                .populate(HashMap::from([(indexed, "serde".into())]))
                .await;
        }
        assert_eq!(daemon.key_cache.check(&req.key).await, knowledge);
        let response = daemon.handle_remote_check(&req).await;
        assert!(response.ok, "{response:?}");
        assert_eq!(response.found, Some(true), "knowledge: {knowledge:?}");
        assert_eq!(backend.gets.load(Ordering::Relaxed), 1);
        assert_eq!(
            daemon
                .transfer_counters
                .remote_check_roundtrips
                .load(Ordering::Relaxed),
            1
        );
        {
            let transfers = daemon.recent_transfers.lock().unwrap();
            assert_eq!(transfers.len(), 1);
            assert_eq!(transfers[0].head_ms, 0);
            assert_eq!(transfers[0].request_count, 1);
            assert!(transfers[0].ok);
        }
        assert!(daemon.downloading.read().await.is_empty());
        assert_eq!(daemon.negative_keys.len(), 0);
        assert!(daemon.import_store_contains(dir.path(), &req.key).await);
    }
}

#[tokio::test]
async fn direct_restore_coalesces_simultaneous_unknown_key_hits() {
    let dir = tempfile::tempdir().unwrap();
    let req = check_request(dir.path(), "direct-get-dedup");
    let inner = test_remote_backend();
    put_test_object(
        &inner,
        &test_pack_object_key(&req.key, "serde"),
        &build_entry_pack(&req.key, "serde"),
    )
    .await;
    let backend = Arc::new(DirectRestoreBackend {
        inner,
        gets: 0.into(),
        started: tokio::sync::Semaphore::new(0),
        release: Some(tokio::sync::Semaphore::new(0)),
    });
    let daemon = Arc::new(resilience_test_daemon(dir.path(), backend.clone()));
    let leader_daemon = daemon.clone();
    let leader_req = req.clone();
    let leader = tokio::spawn(async move { leader_daemon.handle_remote_check(&leader_req).await });
    tokio::time::timeout(Duration::from_secs(2), backend.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let follower = daemon.handle_remote_check(&req);
    tokio::pin!(follower);
    // RemoteCheck's singleflight is claimed before its first await, so one
    // poll parks this follower behind the blocked leader.
    assert!(futures::poll!(&mut follower).is_pending());
    assert_eq!(backend.gets.load(Ordering::Relaxed), 1);
    backend.release.as_ref().unwrap().add_permits(1);
    assert_eq!(leader.await.unwrap().found, Some(true));
    let response = tokio::time::timeout(Duration::from_secs(2), follower)
        .await
        .unwrap();
    assert_eq!(response.found, Some(true));
    assert_eq!(backend.gets.load(Ordering::Relaxed), 1);
    assert!(daemon.downloading.read().await.is_empty());
}

// ── Remote resilience tests (#327, #564) ──────────────────────

/// Backend that panics on GET: proves a gated path never reached S3.
struct PanicOnGetBackend;

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for PanicOnGetBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        Ok(true)
    }

    async fn get(
        &self,
        key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        panic!("GET {key} must not be issued while the remote is degraded");
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        panic!("PUT must not be issued while the remote is degraded");
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("panic-on-get://test/{key}")
    }
}

/// Backend whose GET stalls forever: the restore-deadline case.
struct StallingGetBackend;

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for StallingGetBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        Ok(true)
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        std::future::pending::<()>().await;
        unreachable!()
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("stalling://test/{key}")
    }
}

/// GET blocks the polling thread. An async `pending()` still lets the
/// handler's deadline run; this one does not.
struct BlockingGetBackend {
    started: tokio::sync::mpsc::UnboundedSender<()>,
    release: std::sync::Mutex<mpsc::Receiver<()>>,
    finished: mpsc::Sender<()>,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for BlockingGetBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        Ok(true)
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        let _ = self.started.send(());
        let released = self
            .release
            .lock()
            .unwrap()
            .recv_timeout(BLOCKING_GET_WATCHDOG);
        let _ = self.finished.send(());
        released.context("blocked test GET was not released")?;
        Ok(None)
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("blocking://test/{key}")
    }
}

/// Backend whose GET fails with the given error class on every call.
struct FailingGetBackend {
    timeout: bool,
    calls: std::sync::atomic::AtomicU64,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for FailingGetBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        panic!("exact-key restore must not issue HEAD");
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.timeout {
            Err(anyhow::Error::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "connect timed out",
            )))
        } else {
            Err(anyhow::Error::new(
                opendal::Error::new(opendal::ErrorKind::RateLimited, "503 Service Unavailable")
                    .set_temporary(),
            ))
        }
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        Ok(())
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("failing-get://test/{key}")
    }
}

fn resilience_test_daemon(
    dir: &Path,
    backend: Arc<dyn crate::remote_backend::RemoteBackend>,
) -> Daemon {
    let mut config = test_config(dir);
    config.remote = Some(test_remote_config());
    let daemon = Daemon::new(config);
    daemon.signal_warming_complete();
    assert!(
        daemon.remote_backend.set(backend).is_ok(),
        "inject mock backend"
    );
    daemon
}

fn check_request(dir: &Path, key: &str) -> RemoteCheckRequest {
    let key = test_cache_key(key);
    RemoteCheckRequest {
        entry_dir: dir.join("store").join(&key).to_string_lossy().into_owned(),
        key,
        crate_name: "serde".into(),
        deadline_ms: None,
        shard_dir: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_demand_timeout_restores_after_the_legacy_three_seconds() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let store = toml::Value::String(dir.path().join("store").to_string_lossy().into_owned());
    let runtime = toml::Value::String(dir.path().to_string_lossy().into_owned());
    fs::write(
        &config_path,
        format!(
            "[cache]\nignore_env = true\nlocal_store = {store}\nruntime_dir = {runtime}\n\
             demand_timeout_secs = 10\nremote_restore_timeout_secs = 30\n"
        ),
    )
    .unwrap();
    let invocation = kache_config::InvocationEnv::from_parts(
        [
            ("KACHE_CONFIG", config_path.to_str().unwrap()),
            ("KACHE_HOST_CONFIG", ""),
        ],
        Some(dir.path().to_owned()),
        None,
        dir.path().to_owned(),
    );
    let mut config = Config::load_for(&invocation).unwrap();
    config.remote = Some(test_remote_config());
    let key = test_cache_key("restore-after-three-seconds");
    let inner = test_remote_backend();
    put_test_object(
        &inner,
        &test_pack_object_key(&key, "serde"),
        &build_entry_pack(&key, "serde"),
    )
    .await;
    let backend = Arc::new(DirectRestoreBackend {
        inner,
        gets: 0.into(),
        started: tokio::sync::Semaphore::new(0),
        release: Some(tokio::sync::Semaphore::new(0)),
    });
    let daemon = Arc::new(Daemon::new(config.clone()));
    daemon.signal_warming_complete();
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let entry = daemon.entry_dir_for(&key);
    let socket = config.socket_path();
    let listener = bind_listener(&socket);
    let serving = daemon.clone();
    let server = tokio::spawn(async move {
        let mut handlers = tokio::task::JoinSet::new();
        // send_remote_check first probes reachability, then sends its request.
        for _ in 0..2 {
            let stream = listener.accept().await.unwrap();
            let daemon = serving.clone();
            handlers.spawn(async move {
                let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
            });
        }
        while let Some(result) = handlers.join_next().await {
            result.unwrap();
        }
    });
    let client_entry = entry.clone();
    let client = tokio::task::spawn_blocking(move || {
        send_remote_check(&config, &key, &client_entry, "serde", None)
    });
    tokio::time::timeout(Duration::from_secs(5), backend.started.acquire())
        .await
        .expect("the wrapper must reach the daemon's restore")
        .unwrap()
        .forget();
    tokio::time::sleep(Duration::from_millis(3_250)).await;
    backend.release.as_ref().unwrap().add_permits(1);
    let response = client.await.unwrap().expect("configured wrapper wait");
    server.await.unwrap();
    assert!(
        response.found,
        "the raised demand budget must restore the entry"
    );
    assert!(entry.join("meta.json").is_file());
    assert!(!daemon.remote_breaker.is_degraded());
}

/// #564: the second check for the same definitively-missing key must be
/// answered from the negative cache — one S3 round trip, one negative
/// hit — and a successful upload of the key must clear the entry.
#[tokio::test]
async fn test_negative_cache_second_check_skips_s3_and_upload_invalidates() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = resilience_test_daemon(dir.path(), test_remote_backend());
    let req = check_request(dir.path(), "cafe0123deadbeef");

    let resp = daemon.handle_remote_check(&req).await;
    assert_eq!(resp.found, Some(false));
    let roundtrips_after_first = daemon
        .transfer_counters
        .remote_check_roundtrips
        .load(Ordering::Relaxed);
    assert_eq!(roundtrips_after_first, 1, "first check pays one GET");
    assert_eq!(daemon.negative_keys.len(), 1, "definitive miss remembered");

    let resp = daemon.handle_remote_check(&req).await;
    assert_eq!(resp.found, Some(false));
    assert_eq!(
        daemon
            .transfer_counters
            .remote_check_roundtrips
            .load(Ordering::Relaxed),
        roundtrips_after_first,
        "second check must not touch S3"
    );
    assert_eq!(daemon.negative_keys.hits(), 1);

    // An upload observing the key present flips it positive immediately.
    // (The key-cache side of `note_key_present` is a no-op until the
    // first LIST populate — S3KeyCache's own tests cover insert — so the
    // invariant asserted here is the #564 one: no stale negative entry.)
    daemon.note_key_present(&req.key, &req.crate_name).await;
    assert_eq!(
        daemon.negative_keys.len(),
        0,
        "upload invalidates the negative entry"
    );
    let resp = daemon.handle_remote_check(&req).await;
    assert_eq!(
        resp.found,
        Some(false),
        "the check after invalidation reaches S3 again instead of the negative cache"
    );
    assert_eq!(
        daemon
            .transfer_counters
            .remote_check_roundtrips
            .load(Ordering::Relaxed),
        2,
        "post-invalidation check pays a fresh round trip"
    );
}

/// #327: while the breaker is degraded, a key-cache positive must NOT
/// reach S3 — the restore reports a miss immediately and rustc
/// recompiles locally. `PanicOnGetBackend` proves no GET was issued.
#[tokio::test]
async fn test_degraded_breaker_gates_the_download_path() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = resilience_test_daemon(dir.path(), Arc::new(PanicOnGetBackend));
    let req = check_request(dir.path(), "cafe0123deadbeef");
    daemon
        .key_cache
        .populate(HashMap::from([(req.key.clone(), "serde".to_string())]))
        .await;

    daemon.remote_breaker.note_failure("GET", "boom-1");
    daemon.remote_breaker.note_failure("GET", "boom-2");
    daemon.remote_breaker.note_failure("GET", "boom-3");
    assert!(daemon.remote_breaker.is_degraded());

    let resp = daemon.handle_remote_check(&req).await;
    assert!(resp.ok);
    assert_eq!(resp.found, Some(false));
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_suppressed
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon.negative_keys.len(),
        0,
        "a suppressed check is not a definitive miss"
    );
}

/// One worker, so a worker parked on the store mutex leaves no other worker
/// to run the probe tasks of [`run_with_the_store_locked`].
fn one_worker_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

/// What happened while `work` imported into a store whose mutex another
/// thread held.
struct LockedStoreRun<R> {
    extracted: bool,
    probes_run: usize,
    finished_while_locked: bool,
    result: R,
}

impl<R> LockedStoreRun<R> {
    fn assert_waited_without_holding_a_worker(&self) {
        assert!(self.extracted, "the download was never extracted");
        assert_eq!(self.probes_run, 5, "the import held the only async worker");
        assert!(
            !self.finished_while_locked,
            "the import must wait for the store mutex"
        );
    }
}

/// Lock the main store on another thread, run `work` on `runtime` and wait
/// until it has extracted `entry_dir`. Then spawn five probe tasks one at a
/// time and count those that run while the import waits for the mutex.
fn run_with_the_store_locked<R: Send + 'static>(
    runtime: &tokio::runtime::Runtime,
    daemon: &Arc<Daemon>,
    entry_dir: &Path,
    work: impl std::future::Future<Output = R> + Send + 'static,
) -> LockedStoreRun<R> {
    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let busy = daemon.clone();
    let holder = std::thread::spawn(move || {
        let _guard = busy.store_lock().unwrap().lock().unwrap();
        locked_tx.send(()).unwrap();
        let _ = release_rx.recv();
    });
    locked_rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let task = runtime.spawn(work);

    // Extraction writes meta.json before the import asks for the store.
    let meta = entry_dir.join("meta.json");
    let extract_by = Instant::now() + Duration::from_secs(30);
    while !meta.exists() && Instant::now() < extract_by {
        std::thread::sleep(Duration::from_millis(10));
    }
    let extracted = meta.exists();

    let mut probes_run = 0;
    for _ in 0..5 {
        let (ran_tx, ran_rx) = mpsc::channel();
        // A probe that only runs after the timeout finds no receiver.
        runtime.spawn(async move {
            let _ = ran_tx.send(());
        });
        if ran_rx.recv_timeout(Duration::from_secs(5)).is_ok() {
            probes_run += 1;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // Keep the store locked well past the 250 ms that callers expect the
    // import to have waited, so a slow start of the import cannot shorten it.
    std::thread::sleep(Duration::from_millis(500));
    let finished_while_locked = task.is_finished();

    // Release before the caller asserts: a worker still parked on the mutex
    // would otherwise keep the runtime from shutting down.
    drop(release_tx);
    holder.join().unwrap();
    let result = runtime.block_on(task).unwrap();
    LockedStoreRun {
        extracted,
        probes_run,
        finished_while_locked,
        result,
    }
}

#[test]
fn demand_restore_waits_for_the_store_without_holding_an_async_worker() {
    let runtime = one_worker_runtime();
    let dir = tempfile::tempdir().unwrap();
    let req = check_request(dir.path(), "import-off-worker");
    let backend = test_remote_backend();
    runtime.block_on(put_test_object(
        &backend,
        &test_pack_object_key(&req.key, &req.crate_name),
        &build_entry_pack(&req.key, &req.crate_name),
    ));
    let daemon = Arc::new(resilience_test_daemon(dir.path(), backend));

    let checking = daemon.clone();
    let check_req = req.clone();
    let run = run_with_the_store_locked(&runtime, &daemon, Path::new(&req.entry_dir), async move {
        checking.handle_remote_check(&check_req).await
    });

    run.assert_waited_without_holding_a_worker();
    assert_eq!(run.result.found, Some(true));
    assert!(
        daemon
            .with_store(|store| Ok(store.contains(&req.key)))
            .unwrap()
    );
    let transfers = daemon.recent_transfers.lock().unwrap();
    assert_eq!(transfers.len(), 1);
    assert!(
        transfers[0].import_lock_wait_ms >= 250,
        "the import waited while the store stayed locked: {}",
        transfers[0].import_lock_wait_ms
    );
}

#[test]
fn packed_prefetch_import_waits_for_the_store_without_holding_an_async_worker() {
    let runtime = one_worker_runtime();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let remote = config.remote.clone().unwrap();
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let deps = vec![("serde".to_string(), "1.0.0".to_string())];
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &deps,
    )
    .unwrap();
    let key = test_cache_key("packed-import-off-worker");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    runtime.block_on(seed_packed_catalog(
        &backend,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload,
        }],
        None,
    ));
    let entry_dir = daemon.entry_dir_for(&key);
    let candidates = vec![(key.clone(), "serde".to_string(), entry_dir.clone())];

    let prefetching = daemon.clone();
    let run = run_with_the_store_locked(&runtime, &daemon, &entry_dir, async move {
        let v3 = prefetching.v3_remote().await.unwrap();
        let origin = PrefetchOrigin::default();
        let ranks = HashMap::new();
        let sources = HashMap::new();
        prefetching
            .try_packed_prefetch(
                &context,
                v3,
                &remote,
                &candidates,
                0,
                &PackedAttribution {
                    origin: &origin,
                    ranks: &ranks,
                    sources: &sources,
                },
            )
            .await
            .len()
    });

    run.assert_waited_without_holding_a_worker();
    assert_eq!(run.result, 1);
    assert!(daemon.with_store(|store| Ok(store.contains(&key))).unwrap());
}

#[test]
fn cancelled_packed_coordinator_moves_claims_into_its_blocking_import() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote_key_listing = true;
    config.remote = Some(test_remote_config());
    let remote = config.remote.clone().unwrap();
    let backend = test_remote_backend();
    let daemon = Arc::new(Daemon::new(config));
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());
    let context = PackPrefetchContext::from_deps(
        crate::identity::host_target_triple(),
        "linux/toolchain/release",
        &[("serde".to_string(), "1.0.0".to_string())],
    )
    .unwrap();
    let key = test_cache_key("cancelled-packed-coordinator");
    let (payload, meta_digest) = build_entry_pack_with_meta(&key, "serde");
    runtime.block_on(seed_packed_catalog(
        &backend,
        &context,
        vec![crate::remote_pack::PackInputEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            meta_digest,
            payload,
        }],
        None,
    ));
    let candidates = vec![(key.clone(), "serde".to_string(), daemon.entry_dir_for(&key))];
    let lock = daemon.store_lock().unwrap().clone();
    let held = lock.lock().unwrap();
    runtime.block_on(async {
        let (submitted, received) = tokio::sync::oneshot::channel();
        let prefetching = daemon.clone();
        let task = tokio::spawn(async move {
            let v3 = prefetching.v3_remote().await.unwrap();
            let origin = PrefetchOrigin::default();
            let ranks = HashMap::new();
            let sources = HashMap::new();
            let attribution = PackedAttribution {
                origin: &origin,
                ranks: &ranks,
                sources: &sources,
            };
            let work = prefetching.try_packed_prefetch(
                &context,
                v3,
                &remote,
                &candidates,
                0,
                &attribution,
            );
            tokio::pin!(work);
            let mut submitted = Some(submitted);
            // Observe the production future after each poll. The held mutex
            // makes its import await pending once registration has happened.
            std::future::poll_fn(|cx| {
                let result = work.as_mut().poll(cx);
                if prefetching.import_tasks.active.load(Ordering::Acquire) != 0
                    && let Some(submitted) = submitted.take()
                {
                    let _ = submitted.send(());
                }
                result
            })
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), received)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(daemon.import_tasks.active.load(Ordering::Acquire), 1);
        assert!(daemon.downloading.read().await.contains_key(&key));
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(daemon.downloading.read().await.contains_key(&key));
        assert!(claim_download(&daemon.downloading, &key).await.is_some());
        assert!(daemon.prefetch_accounting_incomplete());
    });
    drop(held);
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), daemon.import_tasks.wait())
            .await
            .unwrap();
        assert!(daemon.downloading.read().await.is_empty());
        assert!(daemon.import_store_contains(dir.path(), &key).await);
    });
}

#[tokio::test]
async fn demand_queue_timeouts_do_not_suppress_recovery_after_permits_are_released() {
    let dir = tempfile::tempdir().unwrap();
    let backend = test_remote_backend();
    let recovery = check_request(dir.path(), "queue-timeout-recovery");
    let pack = build_entry_pack(&recovery.key, &recovery.crate_name);
    put_test_object(
        &backend,
        &test_pack_object_key(&recovery.key, &recovery.crate_name),
        &pack,
    )
    .await;
    let daemon = resilience_test_daemon(dir.path(), backend);
    let capacity = daemon.s3_semaphore.available_permits();
    let occupied = daemon
        .s3_semaphore
        .acquire_many(capacity as u32)
        .await
        .unwrap();

    for key in [
        "queue-timeout-one",
        "queue-timeout-two",
        "queue-timeout-three",
    ] {
        let mut queued = check_request(dir.path(), key);
        queued.deadline_ms = Some(200);
        assert_eq!(daemon.handle_remote_check(&queued).await.found, Some(false));
    }
    assert!(!daemon.remote_breaker.is_degraded());
    assert_eq!(
        daemon
            .transfer_counters
            .remote_check_roundtrips
            .load(Ordering::Relaxed),
        0,
        "local queue timeouts must not dispatch backend requests"
    );
    drop(occupied);
    assert_eq!(daemon.s3_semaphore.available_permits(), capacity);

    let response = daemon.handle_remote_check(&recovery).await;
    assert_eq!(
        response.found,
        Some(true),
        "three local queue timeouts must not suppress a valid hit after capacity returns"
    );
    assert!(
        daemon
            .config
            .store_dir()
            .join(&recovery.key)
            .join("meta.json")
            .exists()
    );
}

#[tokio::test]
async fn demand_deadlines_do_not_suppress_a_healthy_remote_hit() {
    let dir = tempfile::tempdir().unwrap();
    let inner = test_remote_backend();
    let recovery = check_request(dir.path(), "in-flight-deadline-recovery");
    put_test_object(
        &inner,
        &test_pack_object_key(&recovery.key, &recovery.crate_name),
        &build_entry_pack(&recovery.key, &recovery.crate_name),
    )
    .await;
    let backend = Arc::new(DirectRestoreBackend {
        inner,
        gets: 0.into(),
        started: tokio::sync::Semaphore::new(0),
        release: Some(tokio::sync::Semaphore::new(0)),
    });
    let daemon = resilience_test_daemon(dir.path(), backend.clone());

    for label in ["in-flight-one", "in-flight-two", "in-flight-three"] {
        let mut request = check_request(dir.path(), label);
        request.deadline_ms = Some(200);
        let response = daemon.handle_remote_check(&request).await;
        assert!(
            response.ok,
            "a local deadline must return a miss: {response:?}"
        );
        assert_eq!(response.found, Some(false));
    }
    assert_eq!(backend.gets.load(Ordering::Relaxed), 3);
    assert_eq!(daemon.negative_keys.len(), 0);
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        3
    );
    assert!(
        !daemon.remote_breaker.is_degraded(),
        "local deadlines are not evidence of a remote outage"
    );

    backend.release.as_ref().unwrap().add_permits(1);
    let response = daemon.handle_remote_check(&recovery).await;
    assert!(response.ok, "{response:?}");
    assert_eq!(
        response.found,
        Some(true),
        "a healthy remote hit must remain available after three expired demand budgets"
    );
    assert_eq!(backend.gets.load(Ordering::Relaxed), 4);
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_suppressed
            .load(Ordering::Relaxed),
        0
    );
    assert!(
        daemon
            .config
            .store_dir()
            .join(&recovery.key)
            .join("meta.json")
            .is_file()
    );
}

#[tokio::test]
async fn configured_demand_timeout_returns_a_miss_and_keeps_the_remote_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let inner = test_remote_backend();
    let mut request = check_request(dir.path(), "configured-demand-recovery");
    request.deadline_ms = Some(60_000);
    put_test_object(
        &inner,
        &test_pack_object_key(&request.key, &request.crate_name),
        &build_entry_pack(&request.key, &request.crate_name),
    )
    .await;
    let backend = Arc::new(DirectRestoreBackend {
        inner,
        gets: 0.into(),
        started: tokio::sync::Semaphore::new(0),
        release: Some(tokio::sync::Semaphore::new(0)),
    });
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.remote_restore_timeout_secs = 0;
    config.demand_timeout_secs = 1;
    let daemon = Daemon::new(config);
    daemon.signal_warming_complete();
    assert!(daemon.remote_backend.set(backend.clone()).is_ok());

    let response = tokio::time::timeout(
        Duration::from_millis(2_500),
        daemon.handle_remote_check(&request),
    )
    .await
    .expect("the daemon's one-second demand limit must bound a longer client request");
    assert!(response.ok);
    assert_eq!(response.found, Some(false));
    assert_eq!(daemon.negative_keys.len(), 0);
    assert!(!daemon.remote_breaker.is_degraded());
    assert!(
        !daemon
            .entry_dir_for(&request.key)
            .join("meta.json")
            .exists()
    );
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        1
    );

    backend.release.as_ref().unwrap().add_permits(1);
    let response = daemon.handle_remote_check(&request).await;
    assert!(response.ok);
    assert_eq!(response.found, Some(true));
    assert_eq!(backend.gets.load(Ordering::Relaxed), 2);
    assert!(!daemon.remote_breaker.is_degraded());
    assert!(
        daemon
            .entry_dir_for(&request.key)
            .join("meta.json")
            .is_file()
    );
}

/// The handler budget already returned. A permit that shows up afterwards
/// belongs to the next check, not to the GET still parked on the worker.
/// Tokio's timeout polls that GET before the deadline, which is the Windows
/// miss in `configured_demand_timeout_returns_a_miss_and_keeps_the_remote_healthy`.
#[tokio::test]
async fn abandoned_compile_download_does_not_take_a_later_permit() {
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let consumed = Arc::new(AtomicBool::new(false));
    let release_worker = Arc::clone(&release);
    let entered_worker = Arc::clone(&entered);
    let consumed_worker = Arc::clone(&consumed);
    let pending = tokio::spawn(async move {
        finish_compile_remote_download(RemoteDeadline::from_millis(1_000), async move {
            entered_worker.add_permits(1);
            release_worker
                .acquire()
                .await
                .expect("release semaphore stays open")
                .forget();
            consumed_worker.store(true, Ordering::SeqCst);
            Ok::<(), anyhow::Error>(())
        })
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), entered.acquire())
        .await
        .expect("the download must reach the parked GET")
        .expect("entered semaphore stays open")
        .forget();

    let result = tokio::time::timeout(Duration::from_secs(3), pending)
        .await
        .expect("the handler budget must answer while the GET stays parked")
        .expect("download task");
    assert!(
        result.is_err(),
        "an elapsed budget is a miss for that request"
    );

    release.add_permits(1);
    let next = tokio::time::timeout(Duration::from_secs(2), release.acquire()).await;
    assert!(
        next.is_ok(),
        "a permit released after the budget belongs to the next check"
    );
    assert!(
        !consumed.load(Ordering::SeqCst),
        "the abandoned GET must not finish"
    );
}

/// Hold a second request open on the demand download's connection while
/// the download finishes. The response must survive its worker's exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compile_download_connection_survives_the_download_thread() {
    use axum::{Router, extract::ConnectInfo, routing::get};
    use std::net::SocketAddr;
    use tokio::sync::{Notify, Semaphore, oneshot, watch};

    // Hyper races a fresh dial against a connection returning to the pool.
    // Admit just the first dial so scheduling cannot choose a second socket.
    struct SingleDial(SocketAddr, Arc<Semaphore>);
    impl reqwest::dns::Resolve for SingleDial {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            let address = self.0;
            let permits = Arc::clone(&self.1);
            Box::pin(async move {
                permits.acquire().await?.forget();
                Ok(Box::new(std::iter::once(address)) as reqwest::dns::Addrs)
            })
        }
    }

    crate::planner_client::ensure_crypto_provider();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let second_started = Arc::new(Notify::new());
    let second_seen = Arc::clone(&second_started);
    let (release, released) = watch::channel(false);
    let app = Router::new()
        .route(
            "/first",
            get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
        )
        .route(
            "/second",
            get(move |ConnectInfo(peer): ConnectInfo<SocketAddr>| {
                let second_seen = Arc::clone(&second_seen);
                let mut released = released.clone();
                async move {
                    second_seen.notify_one();
                    released
                        .wait_for(|done| *done)
                        .await
                        .expect("release the response");
                    peer.to_string()
                }
            }),
        );
    let (shutdown, stop) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async {
            let _ = stop.await;
        })
        .await
        .expect("serve test requests");
    });

    let timeout = Duration::from_secs(10);
    let dials = Arc::new(Semaphore::new(1));
    let client = reqwest::Client::builder()
        .dns_resolver(SingleDial(address, Arc::clone(&dials)))
        .http1_only()
        .no_proxy()
        .timeout(timeout)
        .build()
        .unwrap();
    let base = format!("http://fixture.invalid:{}", address.port());
    let first_request = client.get(format!("{base}/first"));
    let (first_read, idle) = oneshot::channel();
    let download = tokio::spawn(finish_compile_remote_download(
        RemoteDeadline::from_millis(10_000),
        async move {
            let first = first_request
                .send()
                .await?
                .error_for_status()?
                .bytes()
                .await?;
            first_read.send(()).expect("announce the idle connection");
            second_started.notified().await;
            Ok(first)
        },
    ));
    tokio::time::timeout(timeout, idle)
        .await
        .expect("first GET deadline")
        .expect("first GET finished");
    let second = tokio::spawn(client.get(format!("{base}/second")).send());
    let first_peer = download
        .await
        .expect("download task")
        .expect("demand download");
    release.send(true).expect("release the second response");
    let second_peer = second
        .await
        .expect("second GET task")
        .expect("pooled connection after worker exit")
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();

    dials.close();
    drop(client);
    shutdown.send(()).expect("request server shutdown");
    tokio::time::timeout(timeout, server)
        .await
        .expect("server shutdown deadline")
        .expect("server task");
    assert_eq!(
        first_peer, second_peer,
        "both requests must use the same TCP connection"
    );
}

#[tokio::test]
async fn demand_queue_errors_preserve_prior_remote_failures() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = resilience_test_daemon(dir.path(), Arc::new(PanicOnGetBackend));
    daemon
        .remote_breaker
        .note_failure("GET", "first backend failure");
    daemon.s3_semaphore.close();

    let req = check_request(dir.path(), "closed-demand-queue");
    assert_eq!(daemon.handle_remote_check(&req).await.found, Some(false));
    daemon
        .remote_breaker
        .note_failure("GET", "second backend failure");
    assert!(
        !daemon.remote_breaker.is_degraded(),
        "local admission errors must not count as remote failures"
    );
    daemon
        .remote_breaker
        .note_failure("GET", "third backend failure");
    assert!(
        daemon.remote_breaker.is_degraded(),
        "local admission errors must not erase earlier remote failures"
    );
    assert_eq!(
        daemon
            .transfer_counters
            .remote_check_roundtrips
            .load(Ordering::Relaxed),
        0
    );
}

/// #327: a restore that exceeds `remote_restore_timeout_secs` is dropped
/// and answered as a miss within the deadline, without changing remote health.
#[tokio::test]
async fn test_restore_deadline_returns_miss_instead_of_hanging() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.remote_restore_timeout_secs = 1;
    let daemon = Daemon::new(config);
    daemon.signal_warming_complete();
    assert!(
        daemon
            .remote_backend
            .set(Arc::new(StallingGetBackend) as Arc<dyn crate::remote_backend::RemoteBackend>)
            .is_ok()
    );
    let req = check_request(dir.path(), "cafe0123deadbeef");
    daemon
        .key_cache
        .populate(HashMap::from([(req.key.clone(), "serde".to_string())]))
        .await;

    let start = std::time::Instant::now();
    let resp = daemon.handle_remote_check(&req).await;
    let elapsed = start.elapsed();
    assert!(resp.ok);
    assert_eq!(resp.found, Some(false), "deadline elapse answers miss");
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed < Duration::from_secs(5),
        "restore must return at ~the 1s deadline, took {elapsed:?}"
    );
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon.negative_keys.len(),
        0,
        "a timeout is never negative-cached"
    );
}

/// A compile-path remote op that does not yield is abandoned with the
/// handler's budget. The client gets a miss (local compile), stats is not
/// stuck behind that handler, and shutdown does not wait the op out.
const BLOCKING_REMOTE_OP: Duration = Duration::from_secs(3);
const BLOCKING_GET_WATCHDOG: Duration = Duration::from_secs(15);

#[tokio::test]
async fn blocking_remote_op_is_abandoned_and_stats_stays_inside_the_bound() {
    let shutdown = CONNECTION_HANDLER_DRAIN_TIMEOUT
        + PREFETCH_SHUTDOWN_TIMEOUT
        + UPLOAD_PIPELINE_DRAIN_TIMEOUT
        + RUNTIME_SHUTDOWN_TIMEOUT;
    assert!(
        shutdown < Duration::from_secs(35),
        "restart waits 35s for the run lock, shutdown took {shutdown:?}"
    );
    assert_eq!(shutdown, Duration::from_secs(12 + 5 + 8 + 1));
    assert_blocked_handler_is_abandoned_at_the_drain();

    let skipped = Arc::new(AtomicBool::new(false));
    let skipped_flag = Arc::clone(&skipped);
    let already_elapsed = RemoteDeadline::from_millis_at(
        Instant::now()
            .checked_sub(Duration::from_secs(5))
            .expect("elapsed budget fits"),
        1,
    );
    let skipped_download = finish_compile_remote_download(already_elapsed, async move {
        skipped_flag.store(true, Ordering::SeqCst);
        std::thread::sleep(BLOCKING_REMOTE_OP);
        Ok::<(), anyhow::Error>(())
    })
    .await;
    assert!(
        skipped_download.is_err(),
        "an elapsed budget is a remote miss"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !skipped.load(Ordering::SeqCst),
        "an elapsed budget must not start the remote op"
    );

    let dir = tempfile::tempdir().unwrap();
    let (started_get, mut starts) = tokio::sync::mpsc::unbounded_channel();
    let (release, gate) = mpsc::channel();
    let (finished, completion) = mpsc::channel();
    let backend = Arc::new(BlockingGetBackend {
        started: started_get,
        release: std::sync::Mutex::new(gate),
        finished,
    });
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    // The configured limits must outlast the watchdog to exercise the request budget.
    config.remote_restore_timeout_secs = 60;
    config.demand_timeout_secs = 60;
    let daemon = Arc::new(Daemon::new(config));
    daemon.signal_warming_complete();
    assert!(
        daemon
            .remote_backend
            .set(backend.clone() as Arc<dyn crate::remote_backend::RemoteBackend>)
            .is_ok()
    );
    let mut check = check_request(dir.path(), "blocking-remote-op");
    check.deadline_ms = Some(800);
    daemon
        .key_cache
        .populate(HashMap::from([(check.key.clone(), "serde".to_string())]))
        .await;

    // A second in the handler queue exhausts this explicit budget, but not the
    // legacy 3s fallback. The same request with a fresh accept time must reach GET.
    let queued = daemon
        .handle_remote_check_started_at(&check, Instant::now() - Duration::from_secs(1))
        .await;
    assert!(queued.ok);
    assert_eq!(queued.found, Some(false));
    assert_eq!(
        starts.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty),
        "the expired wire budget must prevent GET"
    );

    let socket_path = daemon.config.socket_path();
    let listener = bind_listener(&socket_path);
    let limiter = Arc::new(tokio::sync::Semaphore::new(1));
    let server_daemon = Arc::clone(&daemon);
    let server_limiter = Arc::clone(&limiter);
    let server = tokio::spawn(async move {
        let lifecycle = Arc::new(Lifecycle::default());
        let mut handlers = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let stream = listener.accept().await.expect("accept");
            let daemon = Arc::clone(&server_daemon);
            let limiter = Arc::clone(&server_limiter);
            let lifecycle = Arc::clone(&lifecycle);
            let started_at = Instant::now();
            handlers.spawn(async move {
                handle_connection_after_queue(stream, &daemon, &lifecycle, limiter, started_at)
                    .await
                    .expect("connection handler");
            });
        }
        while handlers.join_next().await.is_some() {}
    });

    let request = Request::RemoteCheck(check);
    let remote_socket = socket_path.clone();
    let started = Instant::now();
    let remote_client =
        tokio::spawn(async move { client_roundtrip(&remote_socket, &request).await });

    tokio::time::timeout(BLOCKING_GET_WATCHDOG, starts.recv())
        .await
        .expect("the remote op must start")
        .expect("backend still available");

    let stats_socket = socket_path.clone();
    let stats_client = tokio::spawn(async move {
        client_roundtrip(
            &stats_socket,
            &Request::Stats(StatsRequest {
                include_entries: false,
                include_summaries: false,
                sort_by: None,
                event_hours: None,
                event_secs: None,
                client_epoch: 0,
                client_version: None,
            }),
        )
        .await
    });

    let (remote_response, stats_response) = tokio::time::timeout(BLOCKING_GET_WATCHDOG, async {
        let remote_response = remote_client.await.expect("remote client");
        assert!(
            started.elapsed() >= Duration::from_millis(800),
            "the remote check returned before its requested deadline"
        );
        let stats_response = stats_client.await.expect("stats client");
        server.await.expect("server");
        (remote_response, stats_response)
    })
    .await
    .expect("the request deadline must free the only handler for stats");

    assert!(remote_response.ok);
    assert_eq!(remote_response.found, Some(false));
    assert!(
        remote_response.error.is_none(),
        "a remote failure is a miss the client compiles locally, got {remote_response:?}"
    );
    assert!(stats_response.ok, "stats must answer: {stats_response:?}");
    assert!(stats_response.stats.is_some());
    assert_eq!(
        completion.try_recv(),
        Err(mpsc::TryRecvError::Empty),
        "the handler waited for the remote op to finish"
    );
    release.send(()).expect("release the remote GET");
    completion
        .recv_timeout(BLOCKING_GET_WATCHDOG)
        .expect("remote GET exited");
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_failed
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(daemon.negative_keys.len(), 0);
    assert!(!daemon.remote_breaker.is_degraded());
}

fn assert_blocked_handler_is_abandoned_at_the_drain() {
    let (tx, rx) = mpsc::channel();
    let worker = std::thread::Builder::new()
        .name("kache-drain-probe".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("drain probe runtime");
            let measured = runtime.block_on(async {
                let aborted = Arc::new(AtomicBool::new(false));
                let entered = Arc::new(AtomicBool::new(false));
                let mut handlers = tokio::task::JoinSet::new();
                let flag = Arc::clone(&aborted);
                handlers.spawn(async move {
                    let _observed = AbortObserved(flag);
                    std::future::pending::<()>().await;
                });
                let entered_flag = Arc::clone(&entered);
                handlers.spawn(async move {
                    entered_flag.store(true, Ordering::SeqCst);
                    std::thread::sleep(BLOCKING_REMOTE_OP);
                });
                tokio::time::timeout(Duration::from_secs(1), async {
                    while !entered.load(Ordering::SeqCst) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("blocked handler was polled");
                let started_at = Instant::now();
                let abandoned =
                    drain_connection_handlers(&mut handlers, Duration::from_millis(20)).await;
                (
                    abandoned,
                    started_at.elapsed(),
                    handlers.is_empty(),
                    aborted.load(Ordering::SeqCst),
                )
            });
            let _ = tx.send(measured);
            runtime.shutdown_timeout(Duration::from_millis(20));
        })
        .expect("spawn drain probe");
    let (abandoned, elapsed, empty, aborted) = rx.recv_timeout(Duration::from_secs(2)).unwrap_or((
        false,
        BLOCKING_REMOTE_OP,
        false,
        false,
    ));
    drop(worker);
    assert!(
        abandoned,
        "a drained handler that does not finish is abandoned"
    );
    assert!(empty, "abandoned handlers leave the drain set");
    assert!(aborted, "abort must drop a parked handler");
    assert!(
        elapsed < Duration::from_secs(1),
        "drain joined a handler blocked in the remote op, took {elapsed:?}"
    );
}

struct AbortObserved(Arc<AtomicBool>);

impl Drop for AbortObserved {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn expired_remote_check_queued_by_handler_limiter_never_reaches_backend() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(FailingGetBackend {
        timeout: false,
        calls: 0.into(),
    });
    let daemon = Arc::new(resilience_test_daemon(dir.path(), backend.clone()));
    let socket_path = daemon.config.socket_path();
    let listener = bind_listener(&socket_path);

    // Model a saturated production handler limiter. The accepted request
    // parks before parsing/dispatch, but its monotonic budget has already
    // started at accept time.
    let limiter = Arc::new(tokio::sync::Semaphore::new(1));
    let held_slot = limiter.clone().acquire_owned().await.unwrap();
    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    let server_daemon = daemon.clone();
    let server_limiter = limiter.clone();
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        let request_started_at = Instant::now();
        accepted_tx.send(()).unwrap();
        handle_connection_after_queue(
            stream,
            &server_daemon,
            &Arc::new(Lifecycle::default()),
            server_limiter,
            request_started_at,
        )
        .await
    });

    let mut check = check_request(dir.path(), "expired-handler-queue");
    check.deadline_ms = Some(10);
    let request = Request::RemoteCheck(check);
    let client_socket = socket_path.clone();
    let client = tokio::spawn(async move { client_roundtrip(&client_socket, &request).await });

    accepted_rx.await.expect("server accepted request");
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(held_slot);

    let response = tokio::time::timeout(Duration::from_secs(2), client)
        .await
        .expect("expired queued request must receive a prompt miss")
        .expect("client task");
    assert!(response.ok);
    assert_eq!(response.found, Some(false));
    assert_eq!(
        backend.calls.load(Ordering::Relaxed),
        0,
        "an expired request must not start GET after leaving the handler queue"
    );
    server
        .await
        .expect("server task")
        .expect("connection handler");
}

/// #327: while degraded, `do_upload` defers the durable job without touching S3.
#[tokio::test]
async fn test_do_upload_suppressed_while_degraded() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(resilience_test_daemon(
        dir.path(),
        Arc::new(PanicOnGetBackend),
    ));

    daemon.remote_breaker.note_failure("PUT", "boom-1");
    daemon.remote_breaker.note_failure("PUT", "boom-2");
    daemon.remote_breaker.note_failure("PUT", "boom-3");

    let job = UploadJob {
        key: test_cache_key("deferred-upload"),
        entry_dir: dir.path().join("entry").to_string_lossy().into_owned(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    seed_store_entry(&daemon.config, &job.key, "serde", dir.path());
    let durable_job = persist_upload_job(&daemon.config, &job).unwrap();
    let resp = daemon.do_upload(&durable_job).await;
    assert!(!resp.ok, "a deferred upload must stay retryable: {resp:?}");
    assert!(
        resp.error
            .as_deref()
            .is_some_and(|error| error.starts_with("retryable:")),
        "the worker must retain and retry the durable intent: {resp:?}"
    );
    assert!(upload_spool_path(&daemon.config, &job.key).is_file());
    assert_eq!(
        daemon
            .transfer_counters
            .uploads_suppressed
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        daemon
            .transfer_counters
            .uploads_failed
            .load(Ordering::Relaxed),
        0,
        "no PUT was attempted"
    );
}

/// #327/#564: GET has exactly one daemon attempt for every soft failure;
/// neither transient failures nor timeouts are negative-cached.
#[tokio::test]
async fn test_get_failure_classes_drive_retries_and_skip_negative_cache() {
    // Transient: one attempt. Retry ownership must not be nested under the
    // daemon's semaphore/deadline/breaker boundary.
    let dir = tempfile::tempdir().unwrap();
    let transient = Arc::new(FailingGetBackend {
        timeout: false,
        calls: 0.into(),
    });
    let daemon = resilience_test_daemon(dir.path(), transient.clone());
    let resp = daemon
        .handle_remote_check(&check_request(dir.path(), "cafe0123deadbeef"))
        .await;
    assert_eq!(resp.found, Some(false), "fail-safe answer is miss");
    assert_eq!(
        transient.calls.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the daemon must issue one transport attempt"
    );
    assert_eq!(
        daemon.negative_keys.len(),
        0,
        "soft failures are not misses"
    );

    // Timeout: exactly one attempt, and three such checks degrade the
    // breaker so the fourth never reaches the backend.
    let dir = tempfile::tempdir().unwrap();
    let timeouts = Arc::new(FailingGetBackend {
        timeout: true,
        calls: 0.into(),
    });
    let daemon = resilience_test_daemon(dir.path(), timeouts.clone());
    for key in ["aaaa000000000001", "aaaa000000000002", "aaaa000000000003"] {
        let resp = daemon
            .handle_remote_check(&check_request(dir.path(), key))
            .await;
        assert_eq!(resp.found, Some(false));
    }
    assert_eq!(
        timeouts.calls.load(std::sync::atomic::Ordering::Relaxed),
        3,
        "a timeout must not be retried at the daemon level"
    );
    assert!(daemon.remote_breaker.is_degraded());
    let resp = daemon
        .handle_remote_check(&check_request(dir.path(), "aaaa000000000004"))
        .await;
    assert_eq!(resp.found, Some(false));
    assert_eq!(
        timeouts.calls.load(std::sync::atomic::Ordering::Relaxed),
        3,
        "a degraded breaker suppresses the probe entirely"
    );
    assert_eq!(daemon.negative_keys.len(), 0);
}

// ── Prefetch handler tests ────────────────────────────────────

#[tokio::test]
async fn test_handle_prefetch_no_remote() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let daemon = Arc::new(Daemon::new(config));

    let req = PrefetchRequest {
        keys: vec![("k".into(), "mycrate".into())],
        warm_all: false,
        origin: None,
        candidate_sources: HashMap::new(),
    };
    let resp = daemon.handle_prefetch(&req).await;
    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("no remote configured")
    );
}

/// The key budget bounds a plan, and the truncation is reported rather than
/// silent (kunobi-ninja/kache#616).
///
/// The budget applies AFTER the already-local / already-in-flight filters,
/// so it bounds work actually to be done. Three remote keys, budget of one:
/// one is admitted and two are counted as dropped over budget.
#[tokio::test]
async fn test_prefetch_key_budget_truncates_and_reports() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_max_keys = 1;
    // Keep the coordinator from racing the assertions: no download can
    // start, so nothing is removed from the plan for any other reason.
    config.s3_concurrency = 2;

    let keys = [
        "1111111111111111".repeat(4),
        "2222222222222222".repeat(4),
        "3333333333333333".repeat(4),
    ];
    let client = test_remote_backend();
    for key in &keys {
        put_test_object(&client, &test_manifest_object_key(key, "serde"), b"{}").await;
        put_test_object(
            &client,
            &test_pack_object_key(key, "serde"),
            &build_entry_pack(key, "serde"),
        )
        .await;
    }

    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );
    let _gate = daemon
        .prefetch_gate
        .clone()
        .acquire_owned()
        .await
        .expect("gate permit");

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: keys
                .iter()
                .map(|k| (k.clone(), "serde".to_string()))
                .collect(),
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(resp.ok, "prefetch dispatch should be ok: {resp:?}");

    assert_eq!(
        daemon
            .prefetch_stats
            .keys_over_budget
            .load(Ordering::Relaxed),
        2,
        "two of three candidates should be reported as dropped over budget"
    );
}

/// The key budget arithmetic, including the `0 = unlimited` sentinel (#616).
#[test]
fn test_prefetch_key_budget_overflow() {
    assert_eq!(prefetch_key_budget_overflow(10, 4), 6);
    assert_eq!(prefetch_key_budget_overflow(4, 4), 0, "exactly at budget");
    assert_eq!(prefetch_key_budget_overflow(3, 4), 0, "under budget");
    assert_eq!(prefetch_key_budget_overflow(0, 4), 0, "empty plan");
    assert_eq!(
        prefetch_key_budget_overflow(10_000, 0),
        0,
        "0 disables the key budget"
    );
}

/// The byte budget predicate, including the `0 = unlimited` sentinel (#616).
#[test]
fn test_prefetch_byte_budget_exhausted() {
    assert!(!prefetch_byte_budget_exhausted(1024, 0));
    assert!(!prefetch_byte_budget_exhausted(1024, 1023));
    assert!(
        prefetch_byte_budget_exhausted(1024, 1024),
        "a budget exactly met stops the next download"
    );
    assert!(prefetch_byte_budget_exhausted(1024, 4096), "overshot");
    assert!(
        !prefetch_byte_budget_exhausted(0, u64::MAX),
        "0 disables the byte budget"
    );
}

/// `prefetch_deadline_secs = 0` disables the deadline rather than dropping
/// the plan immediately (#616).
#[tokio::test]
async fn test_prefetch_deadline_stops_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    // The coordinator checks the deadline before starting each candidate,
    // so a zero-length budget drops the whole plan on the first iteration.
    config.prefetch_deadline_secs = 0;

    let key = "4444444444444444".repeat(4);
    let client = test_remote_backend();
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(
        &client,
        &test_pack_object_key(&key, "serde"),
        &build_entry_pack(&key, "serde"),
    )
    .await;

    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![(key.clone(), "serde".to_string())],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(resp.ok, "prefetch dispatch should be ok: {resp:?}");

    // `0` means "no deadline", so the plan must still run.
    let entry_meta = config.store_dir().join(&key).join("meta.json");
    let mut imported = false;
    for _ in 0..100 {
        if entry_meta.exists() {
            imported = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        imported,
        "prefetch_deadline_secs = 0 disables the deadline rather than dropping the plan"
    );
}

/// An empty candidate list must mean "nothing to prefetch", never
/// "download the whole bucket" (kunobi-ninja/kache#615).
///
/// The remote here holds an entry that is missing locally, so the old
/// empty-list sentinel would have LISTed the bucket and queued it.
#[tokio::test]
async fn test_empty_prefetch_request_does_not_warm_the_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let key = "cccccccccccccccc".repeat(4);
    let client = test_remote_backend();
    // Both objects, so the key IS discoverable by listing — otherwise this
    // test would pass even with the old empty-list-means-everything path.
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(
        &client,
        &test_pack_object_key(&key, "serde"),
        &build_entry_pack(&key, "serde"),
    )
    .await;

    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: Vec::new(),
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(
        resp.ok,
        "an empty request is a no-op, not an error: {resp:?}"
    );

    // Nothing may be claimed, queued, or imported.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        daemon.downloading.read().await.is_empty(),
        "an empty prefetch request must not claim any key"
    );
    assert!(
        !config.store_dir().join(&key).join("meta.json").exists(),
        "an empty prefetch request must not download anything"
    );
    assert_eq!(
        daemon
            .transfer_counters
            .downloads_completed
            .load(Ordering::Relaxed),
        0
    );
}

/// Whole-remote warming still works, but only when asked for (#615).
#[tokio::test]
async fn test_warm_all_prefetch_request_downloads_missing_keys() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());

    let key = "dddddddddddddddd".repeat(4);
    let client = test_remote_backend();
    // `list_keys` discovers keys from the manifest objects, not the packs.
    put_test_object(&client, &test_manifest_object_key(&key, "serde"), b"{}").await;
    put_test_object(
        &client,
        &test_pack_object_key(&key, "serde"),
        &build_entry_pack(&key, "serde"),
    )
    .await;

    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: Vec::new(),
            warm_all: true,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(resp.ok, "warm_all dispatch should be ok: {resp:?}");

    let entry_meta = config.store_dir().join(&key).join("meta.json");
    let mut imported = false;
    for _ in 0..100 {
        if entry_meta.exists() {
            imported = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        imported,
        "warm_all should discover the key by listing and import it"
    );
}

/// A demanded key must never queue behind speculation
/// (kunobi-ninja/kache#613).
///
/// Candidates used to be claimed in `downloading` the moment the plan was
/// installed, so a `RemoteCheck` for a candidate the coordinator had not
/// reached yet parked on its `Notify` for up to `DOWNLOAD_JOIN_BUDGET`
/// (30s) waiting for a leader that did not exist — while the S3 permits
/// the prefetch cap reserves for demand sat idle.
///
/// The test pins the coordinator: `s3_concurrency = 2` makes the prefetch
/// gate a single permit, and holding that permit stalls every prefetch
/// download before it starts. The demanded key is the one the coordinator
/// has NOT reached.
#[tokio::test]
async fn test_demand_does_not_wait_behind_unstarted_prefetch_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    // Prefetch gate = prefetch_concurrency_cap(2) = 1 permit.
    config.s3_concurrency = 2;

    let stalled_key = "aaaaaaaaaaaaaaaa".repeat(4);
    let demanded_key = "bbbbbbbbbbbbbbbb".repeat(4);

    let client = test_remote_backend();
    for key in [&stalled_key, &demanded_key] {
        // The manifest makes the entry discoverable to bulk sync.
        put_test_object(&client, &test_manifest_object_key(key, "serde"), b"{}").await;
        put_test_object(
            &client,
            &test_pack_object_key(key, "serde"),
            &build_entry_pack(key, "serde"),
        )
        .await;
    }

    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(client).is_ok(),
        "inject mock backend"
    );
    // Skip the startup warming barrier: this test is about the dedup map,
    // not about racing manifest prefetch.
    daemon.signal_warming_complete();

    // Take the only prefetch gate permit, so no prefetch download can
    // begin. The coordinator parks its first task on the gate and never
    // reaches the second candidate.
    let _gate = daemon
        .prefetch_gate
        .clone()
        .acquire_owned()
        .await
        .expect("gate permit");

    let resp = daemon
        .handle_prefetch(&PrefetchRequest {
            keys: vec![
                (stalled_key.clone(), "serde".to_string()),
                (demanded_key.clone(), "serde".to_string()),
            ],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        })
        .await;
    assert!(resp.ok, "prefetch dispatch should be ok: {resp:?}");

    // Give the coordinator time to spawn and park on the gate.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // A candidate that has not started downloading holds no claim, so
    // nothing can park on it.
    assert!(
        !daemon.downloading.read().await.contains_key(&demanded_key),
        "an unstarted prefetch candidate must not be claimed in `downloading`"
    );

    // The demanded key must be served now, out of the reserved permits,
    // rather than waiting for the stalled plan to drain. Before the fix
    // this parked for the full 30s join budget and blew the timeout.
    let resp = tokio::time::timeout(
        Duration::from_secs(5),
        daemon.handle_remote_check(&RemoteCheckRequest {
            key: demanded_key.clone(),
            entry_dir: config
                .store_dir()
                .join(&demanded_key)
                .to_string_lossy()
                .into_owned(),
            crate_name: "serde".into(),
            deadline_ms: None,
            shard_dir: None,
        }),
    )
    .await
    .expect("demand must not block behind an unstarted prefetch candidate");

    assert!(resp.ok, "demand download should succeed: {resp:?}");
    assert_eq!(
        resp.found,
        Some(true),
        "the demanded entry should have been downloaded"
    );
}

// ── Upload queue tests ────────────────────────────────────────

async fn queued_upload_response(daemon: &Arc<Daemon>, job: &UploadJob) -> Response {
    // These fixtures have no competing GC. A persisted intent must not keep
    // publication retrying instead of acknowledging the queued upload.
    tokio::time::timeout(Duration::from_secs(5), daemon.handle_upload(job))
        .await
        .expect("a queued upload acknowledgement must finish")
}

#[tokio::test]
async fn test_handle_upload_with_queue_returns_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));

    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_upload_tx(tx);

    let job = UploadJob {
        key: test_cache_key("queued-upload"),
        entry_dir: "/tmp/test".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    seed_store_entry(&daemon.config, &job.key, "serde", dir.path());

    // Should return ok immediately (queued, not executed)
    let resp = queued_upload_response(&daemon, &job).await;
    assert!(resp.ok);
    assert!(resp.error.is_none());
    assert!(
        upload_spool_path(&daemon.config, &job.key).is_file(),
        "queue acknowledgement must follow durable persistence"
    );
}

#[tokio::test]
async fn test_handle_upload_queue_closed() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_upload_tx(tx);

    // Drop receiver to close the channel
    drop(rx);

    let job = UploadJob {
        key: test_cache_key("closed-upload-queue"),
        entry_dir: "/tmp/test".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    seed_store_entry(&daemon.config, &job.key, "serde", dir.path());
    let resp = queued_upload_response(&daemon, &job).await;
    assert!(!resp.ok);
    assert!(resp.error.as_deref().unwrap().contains("queue closed"));
}

#[tokio::test]
async fn test_handle_upload_dedup() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_upload_tx(tx);

    let job = UploadJob {
        key: test_cache_key("deduplicated-upload"),
        entry_dir: "/tmp/test".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    seed_store_entry(&daemon.config, &job.key, "serde", dir.path());

    // First send succeeds and queues
    let resp1 = queued_upload_response(&daemon, &job).await;
    assert!(resp1.ok);
    let intent_bytes = fs::read(upload_spool_path(&daemon.config, &job.key)).unwrap();
    let queued = rx.try_recv().expect("the first upload must queue");
    assert_eq!(queued.key, job.key);
    assert_eq!(queued.client_epoch, 0);

    // Second send with same key is deduped (returns ok, not queued again)
    let mut duplicate = job.clone();
    duplicate.client_epoch = 7;
    let resp2 = queued_upload_response(&daemon, &duplicate).await;
    assert!(resp2.ok);
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    let pending = daemon.pending_uploads.read().await;
    assert_eq!(pending.len(), 1);
    assert!(pending.contains(&job.key));
    assert_eq!(
        fs::read(upload_spool_path(&daemon.config, &job.key)).unwrap(),
        intent_bytes,
        "a duplicate must preserve the original durable intent"
    );
}

#[tokio::test]
async fn test_close_upload_queue_closes_buffer_with_daemon_clones_alive() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Arc::new(Daemon::new(test_config(dir.path())));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    daemon.set_upload_tx(tx);

    // Upload workers hold Arc<Daemon> clones while they wait on the worker
    // channel. Closing the buffer must not rely on dropping those clones.
    let worker_daemon = daemon.clone();
    daemon.close_upload_queue();

    let recv = tokio::time::timeout(Duration::from_millis(100), rx.recv())
        .await
        .expect("upload buffer should close promptly after close_upload_queue");
    assert!(
        recv.is_none(),
        "upload buffer must close even while daemon clones remain alive"
    );
    drop(worker_daemon);
}

#[tokio::test]
async fn test_handle_upload_after_queue_close_rejects_without_direct_upload() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(crate::config::RemoteConfig::test_s3("test", "artifacts"));

    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_upload_tx(tx);
    daemon.close_upload_queue();

    let job = UploadJob {
        key: test_cache_key("late-upload"),
        entry_dir: "/tmp/test".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    seed_store_entry(&daemon.config, &job.key, "serde", dir.path());
    let resp = daemon.handle_upload(&job).await;
    assert!(!resp.ok);
    assert!(resp.error.as_deref().unwrap().contains("queue closed"));
}

#[test]
fn upload_spool_policy_helpers_cover_boundaries_and_error_kinds() {
    let not_found = std::io::Error::new(std::io::ErrorKind::NotFound, "missing");
    let denied = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied");
    let exists = std::io::Error::new(std::io::ErrorKind::AlreadyExists, "exists");
    assert!(upload_spool_error_is_not_found(&not_found));
    assert!(!upload_spool_error_is_not_found(&denied));
    assert!(upload_spool_error_is_already_exists(&exists));
    assert!(!upload_spool_error_is_already_exists(&denied));

    assert!(upload_intent_size_is_valid(UPLOAD_SPOOL_MAX_BYTES - 1));
    assert!(upload_intent_size_is_valid(UPLOAD_SPOOL_MAX_BYTES));
    assert!(!upload_intent_size_is_valid(UPLOAD_SPOOL_MAX_BYTES + 1));
    assert!(upload_spool_has_capacity(UPLOAD_SPOOL_MAX_JOBS - 1));
    assert!(!upload_spool_has_capacity(UPLOAD_SPOOL_MAX_JOBS));

    let count =
        count_upload_spool_entries([Ok::<_, std::io::Error>(()), Ok::<_, std::io::Error>(())])
            .unwrap();
    assert_eq!(count, 2);
    let count_error = count_upload_spool_entries([Err::<(), _>(std::io::Error::new(
        std::io::ErrorKind::PermissionDenied,
        "injected unreadable entry",
    ))])
    .unwrap_err();
    assert!(format!("{count_error:#}").contains("injected unreadable entry"));
}

#[test]
fn upload_spool_paths_and_normalization_are_config_derived() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("spool-path");
    assert_eq!(config.upload_spool_dir(), dir.path().join("upload-queue"));
    assert_eq!(
        upload_spool_path(&config, &key),
        dir.path().join("upload-queue").join(format!("{key}.json"))
    );

    let normalized = normalize_upload_job(
        &config,
        &UploadJob {
            key: key.clone(),
            entry_dir: "/untrusted/client/path".into(),
            crate_name: "serde".into(),
            client_epoch: 17,
            client_version: None,
        },
    )
    .unwrap();
    assert_eq!(normalized.key, key);
    assert_eq!(
        Path::new(&normalized.entry_dir),
        config.store_dir().join(&normalized.key)
    );
    assert_eq!(normalized.crate_name, "serde");
    assert_eq!(normalized.client_epoch, 17);
}

#[test]
fn upload_job_normalization_rejects_each_untrusted_component() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let invalid_key = normalize_upload_job(
        &config,
        &UploadJob {
            key: "../escape".into(),
            entry_dir: "/ignored".into(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap_err();
    assert!(invalid_key.to_string().contains("invalid upload cache key"));

    let invalid_crate = normalize_upload_job(
        &config,
        &UploadJob {
            key: test_cache_key("invalid-crate"),
            entry_dir: "/ignored".into(),
            crate_name: "../serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap_err();
    assert!(
        invalid_crate
            .to_string()
            .contains("invalid upload crate name")
    );
}

#[test]
fn existing_upload_intent_accepts_the_exact_size_limit_only() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("exact-size-intent");
    fs::create_dir_all(config.upload_spool_dir()).unwrap();
    assert!(existing_upload_job(&config, &key).unwrap().is_none());

    let path = upload_spool_path(&config, &key);
    fs::create_dir(&path).unwrap();
    let non_file = existing_upload_job(&config, &key).unwrap_err();
    assert!(non_file.to_string().contains("not a regular file"));
    fs::remove_dir(&path).unwrap();

    let job = UploadJob {
        key: key.clone(),
        entry_dir: "/hostile/serialized/path".into(),
        crate_name: "serde".into(),
        client_epoch: 23,
        client_version: None,
    };
    let mut exact = serde_json::to_vec(&job).unwrap();
    assert!(exact.len() < UPLOAD_SPOOL_MAX_BYTES as usize);
    exact.resize(UPLOAD_SPOOL_MAX_BYTES as usize, b' ');
    fs::write(&path, &exact).unwrap();

    let loaded = existing_upload_job(&config, &key).unwrap().unwrap();
    assert_eq!(loaded.key, key);
    assert_eq!(
        Path::new(&loaded.entry_dir),
        config.store_dir().join(&loaded.key)
    );

    exact.push(b' ');
    fs::write(&path, exact).unwrap();
    let oversized = existing_upload_job(&config, &key).unwrap_err();
    assert!(oversized.to_string().contains("upload intent exceeds"));
}

#[test]
fn create_only_upload_publication_preserves_the_first_winner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("intent.json");
    assert!(publish_upload_job_create_only(&path, b"first").unwrap());
    assert!(!publish_upload_job_create_only(&path, b"second").unwrap());
    assert_eq!(fs::read(path).unwrap(), b"first");
}

#[test]
fn upload_spool_directory_sync_follows_creation() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("upload-queue");
    let steps = std::cell::RefCell::new(Vec::new());

    ensure_upload_spool_dir_with(
        &spool,
        |path| {
            steps.borrow_mut().push("create");
            std::fs::create_dir_all(path)
        },
        |parent| {
            assert_eq!(parent, dir.path());
            assert!(spool.is_dir(), "parent sync must follow directory creation");
            steps.borrow_mut().push("sync-parent");
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(steps.borrow().as_slice(), &["create", "sync-parent"]);
}

#[test]
fn upload_spool_directory_sync_failure_is_propagated() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("upload-queue");

    let error = ensure_upload_spool_dir_with(
        &spool,
        |path| std::fs::create_dir_all(path),
        |_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "injected upload-spool parent fsync failure",
            ))
        },
    )
    .unwrap_err();

    assert!(
        format!("{error:#}").contains("injected upload-spool parent fsync failure"),
        "unexpected error: {error:#}"
    );
}

#[test]
fn upload_spool_directory_creation_failure_is_propagated_before_sync() {
    let dir = tempfile::tempdir().unwrap();
    let spool = dir.path().join("upload-queue");
    let error = ensure_upload_spool_dir_with(
        &spool,
        |_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "injected upload-spool creation failure",
            ))
        },
        |_| panic!("sync must not run after creation fails"),
    )
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("injected upload-spool creation failure"),
        "unexpected error: {error:#}"
    );
}

#[test]
fn upload_intent_removal_is_idempotent_but_propagates_other_errors() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("remove-upload-intent");
    fs::create_dir_all(config.upload_spool_dir()).unwrap();

    remove_upload_job(&config, &key).expect("a missing intent is already removed");

    let path = upload_spool_path(&config, &key);
    fs::create_dir(&path).unwrap();
    let error = remove_upload_job(&config, &key).unwrap_err();
    assert!(format!("{error:#}").contains("removing"));
    assert!(path.is_dir(), "a failed removal must not hide the obstacle");
}

#[test]
fn upload_intent_loading_distinguishes_missing_from_unreadable_spools() {
    let missing_dir = tempfile::tempdir().unwrap();
    let missing_config = test_config(missing_dir.path());
    assert!(load_upload_jobs(&missing_config).unwrap().is_empty());

    let blocked_dir = tempfile::tempdir().unwrap();
    let blocked_config = test_config(blocked_dir.path());
    fs::write(blocked_config.upload_spool_dir(), b"not a directory").unwrap();
    let error = load_upload_jobs(&blocked_config).unwrap_err();
    assert!(format!("{error:#}").contains("reading"));
}

#[test]
fn upload_intent_loading_filters_each_invalid_shape_and_normalizes_paths() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let spool = config.upload_spool_dir();
    fs::create_dir_all(&spool).unwrap();

    let exact_key = test_cache_key("load-exact-size");
    let exact_job = UploadJob {
        key: exact_key.clone(),
        entry_dir: "/hostile/replayed/path".into(),
        crate_name: "serde".into(),
        client_epoch: 31,
        client_version: None,
    };
    let mut exact_bytes = serde_json::to_vec(&exact_job).unwrap();
    exact_bytes.resize(UPLOAD_SPOOL_MAX_BYTES as usize, b' ');
    fs::write(upload_spool_path(&config, &exact_key), exact_bytes).unwrap();

    let oversized_key = test_cache_key("load-oversized");
    let oversized_job = UploadJob {
        key: oversized_key.clone(),
        entry_dir: "/ignored".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    let mut oversized_bytes = serde_json::to_vec(&oversized_job).unwrap();
    oversized_bytes.resize(UPLOAD_SPOOL_MAX_BYTES as usize + 1, b' ');
    fs::write(upload_spool_path(&config, &oversized_key), oversized_bytes).unwrap();

    let directory_key = test_cache_key("load-directory");
    fs::create_dir(upload_spool_path(&config, &directory_key)).unwrap();

    let mismatched_file_key = test_cache_key("load-mismatched-file");
    let mismatched_job = UploadJob {
        key: test_cache_key("load-mismatched-payload"),
        entry_dir: "/ignored".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    fs::write(
        upload_spool_path(&config, &mismatched_file_key),
        serde_json::to_vec(&mismatched_job).unwrap(),
    )
    .unwrap();

    let invalid_crate_key = test_cache_key("load-invalid-crate");
    let invalid_crate_job = UploadJob {
        key: invalid_crate_key.clone(),
        entry_dir: "/ignored".into(),
        crate_name: "../serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    fs::write(
        upload_spool_path(&config, &invalid_crate_key),
        serde_json::to_vec(&invalid_crate_job).unwrap(),
    )
    .unwrap();

    let jobs = load_upload_jobs(&config).unwrap();
    assert_eq!(jobs.len(), 1, "only the exact-limit valid job may replay");
    let loaded = &jobs[0];
    assert_eq!(loaded.key, exact_key);
    assert_eq!(loaded.crate_name, "serde");
    assert_eq!(loaded.client_epoch, 31);
    assert_eq!(
        Path::new(&loaded.entry_dir),
        config.store_dir().join(&loaded.key),
        "serialized entry_dir must never be trusted"
    );
}

#[test]
fn durable_upload_intent_replays_after_restart_and_normalizes_paths() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("restart-upload");
    let job = UploadJob {
        key: key.clone(),
        entry_dir: "/untrusted/client/path".into(),
        crate_name: "serde".into(),
        client_epoch: 7,
        client_version: None,
    };
    seed_store_entry(&config, &key, "serde", dir.path());

    let persisted = persist_upload_job(&config, &job).unwrap();
    assert_eq!(
        Path::new(&persisted.entry_dir),
        config.store_dir().join(&key)
    );

    // Loading through a fresh config value models daemon restart: intent
    // state comes solely from the durable spool, never process memory.
    let restarted_config = config.clone();
    let replayed = load_upload_jobs(&restarted_config).unwrap();
    assert_eq!(replayed, vec![persisted]);

    remove_upload_job(&restarted_config, &key).unwrap();
    assert!(load_upload_jobs(&restarted_config).unwrap().is_empty());
}

#[test]
fn duplicate_upload_intent_persistence_reuses_one_valid_create_only_winner() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("double-persist-upload");
    seed_store_entry(&config, &key, "serde", dir.path());
    let first_job = UploadJob {
        key: key.clone(),
        entry_dir: "/wrapper/path".into(),
        crate_name: "serde".into(),
        client_epoch: 7,
        client_version: Some("1.0.0".into()),
    };
    let first = persist_upload_job(&config, &first_job).unwrap();
    let path = upload_spool_path(&config, &key);
    let first_bytes = fs::read(&path).unwrap();

    // Models the daemon persisting the wrapper's already-durable request.
    // Durable bytes keep the first winner, while the live return carries
    // the current caller release needed for daemon replacement.
    let second = persist_upload_job(
        &config,
        &UploadJob {
            entry_dir: "/daemon/path".into(),
            client_epoch: 99,
            client_version: Some("2.0.0".into()),
            ..first_job
        },
    )
    .unwrap();
    assert_eq!(second.key, first.key);
    assert_eq!(second.entry_dir, first.entry_dir);
    assert_eq!(second.crate_name, first.crate_name);
    assert_eq!(second.client_epoch, 99);
    assert_eq!(second.client_version.as_deref(), Some("2.0.0"));
    assert_eq!(fs::read(&path).unwrap(), first_bytes);
    assert_eq!(fs::read_dir(config.upload_spool_dir()).unwrap().count(), 1);
    assert_eq!(load_upload_jobs(&config).unwrap(), vec![first]);
}

#[test]
fn first_upload_intent_requires_a_committed_local_payload() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("missing-upload-payload");
    let error = persist_upload_job(
        &config,
        &UploadJob {
            key: key.clone(),
            entry_dir: "/missing".into(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap_err();
    assert!(format!("{error:#}").contains("local cache entry missing"));
    assert!(!upload_spool_path(&config, &key).exists());
}

#[test]
fn first_upload_intent_publication_serializes_with_gc_in_both_orders() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("upload-gc-ordering");
    seed_store_entry(&config, &key, "serde", dir.path());
    let store = Store::open(&config).unwrap();
    store.set_last_accessed_for_test(&key, "-48 hours");
    let held_gc = store.acquire_gc_lock().unwrap();
    let job = UploadJob {
        key: key.clone(),
        entry_dir: "/ignored".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    let path = upload_spool_path(&config, &key);
    let publisher_config = config.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let publisher = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        done_tx
            .send(persist_upload_job(&publisher_config, &job))
            .unwrap();
    });

    started_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("publisher started");
    match done_rx.recv_timeout(Duration::from_millis(100)) {
        Err(mpsc::RecvTimeoutError::Timeout) => {}
        other => panic!("publisher must wait behind GC, got {other:?}"),
    }
    assert!(
        !path.exists(),
        "GC-first ordering must not publish outside gc.lock"
    );

    drop(held_gc);
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("publisher unblocked")
        .expect("publication succeeds after GC");
    publisher.join().unwrap();
    assert!(path.is_file());

    // Reverse order: once publication wins, a later GC snapshots the
    // intent and pins its deliberately stale payload.
    let _gc_after_publication = store.acquire_gc_lock().unwrap();
    let stats = store.evict_older_than(24).unwrap();
    assert_eq!(stats.entries_pinned, 1);
    assert!(store.contains(&key));
}

#[tokio::test]
async fn upload_pipeline_drain_deadline_includes_a_blocked_enqueue_task() {
    let job = UploadJob {
        key: test_cache_key("blocked-shutdown-enqueue"),
        entry_dir: "/unused".into(),
        crate_name: "serde".into(),
        client_epoch: 0,
        client_version: None,
    };
    let (worker_tx, _worker_rx) = tokio::sync::mpsc::channel::<UploadJob>(1);
    worker_tx.send(job.clone()).await.unwrap();
    let (buffer_tx, mut buffer_rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    buffer_tx.send(job).unwrap();
    drop(buffer_tx);

    let enqueue_handle = tokio::spawn(async move {
        while let Some(job) = buffer_rx.recv().await {
            if worker_tx.send(job).await.is_err() {
                break;
            }
        }
    });

    let timed_out = tokio::time::timeout(
        Duration::from_secs(1),
        drain_upload_pipeline(enqueue_handle, Vec::new(), Duration::from_millis(10)),
    )
    .await
    .expect("the outer guard must not expire");
    assert!(
        timed_out,
        "a full, non-draining worker channel must consume the shared drain deadline"
    );
}

#[tokio::test]
async fn upload_pipeline_drain_reports_clean_completion() {
    let enqueue = tokio::spawn(async {});
    let workers = vec![tokio::spawn(async {}), tokio::spawn(async {})];
    let timed_out = tokio::time::timeout(
        Duration::from_secs(1),
        drain_upload_pipeline(enqueue, workers, Duration::from_millis(100)),
    )
    .await
    .expect("completed tasks must drain promptly");
    assert!(!timed_out);
}

#[tokio::test]
async fn upload_pipeline_drain_deadline_includes_workers() {
    let enqueue = tokio::spawn(async {});
    let worker = tokio::spawn(std::future::pending::<()>());
    let timed_out = tokio::time::timeout(
        Duration::from_secs(1),
        drain_upload_pipeline(enqueue, vec![worker], Duration::from_millis(10)),
    )
    .await
    .expect("the outer guard must not expire");
    assert!(
        timed_out,
        "a pending worker must consume the shared deadline"
    );
}

// ── Semaphore test ────────────────────────────────────────────

#[test]
fn test_semaphore_created_with_config() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.s3_concurrency = 4;

    let daemon = Daemon::new(config);
    assert_eq!(daemon.s3_semaphore.available_permits(), 4);
}

#[test]
fn test_semaphore_min_one_permit() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.s3_concurrency = 0; // edge case

    let daemon = Daemon::new(config);
    assert_eq!(daemon.s3_semaphore.available_permits(), 1);
}

// ── Socket integration tests for new types ────────────────────

#[tokio::test]
async fn test_socket_prefetch_no_remote_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let daemon = Arc::new(Daemon::new(config));
    let resp = one_shot_request(
        &daemon,
        &socket_path,
        &Request::Prefetch(PrefetchRequest {
            keys: vec![("key1".into(), "mycrate".into())],
            warm_all: false,
            origin: None,
            candidate_sources: HashMap::new(),
        }),
    )
    .await;

    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("no remote configured")
    );
}

// ── S3KeyCache staleness tests ──────────────────────────────

#[tokio::test]
async fn test_key_cache_age_none_before_populate() {
    let cache = S3KeyCache::new();
    assert!(cache.age().await.is_none());
}

#[tokio::test]
async fn test_key_cache_age_some_after_populate() {
    let cache = S3KeyCache::new();
    cache.populate(HashMap::new()).await;
    let age = cache.age().await;
    assert!(age.is_some());
    assert!(age.unwrap() < Duration::from_secs(1));
}

// ── BuildStarted protocol tests ─────────────────────────────

#[test]
fn test_build_started_request_serde() {
    let req = Request::BuildStarted(BuildStartedRequest {
        intent: kache_core::BuildIntent {
            crate_names: vec!["serde".into(), "tokio".into(), "anyhow".into()],
            namespace: Some("x86_64/hash/release".into()),
            cargo_lock_deps: vec![("serde".into(), "1.0.0".into())],
            identity_key: None,
            lock_path: None,
        },
        client_epoch: 0,
        client_version: None,
        session_id: String::new(),
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);

    assert!(json.contains("\"build_started\""));
    assert!(json.contains("\"serde\""));
    assert!(json.contains("\"tokio\""));
    assert!(json.contains("x86_64/hash/release"));
}

#[test]
fn test_build_started_request_empty_serde() {
    let req = Request::BuildStarted(BuildStartedRequest {
        intent: kache_core::BuildIntent::default(),
        client_epoch: 0,
        client_version: None,
        session_id: String::new(),
    });
    let json = serde_json::to_string(&req).unwrap();
    let parsed: Request = serde_json::from_str(&json).unwrap();
    assert_eq!(req, parsed);
}

#[tokio::test]
async fn test_send_build_started_client_roundtrip() {
    // CLIENT side: the fire-and-forget send_build_started reaches a live
    // in-process server and takes its Ok(()) success arm (daemon.rs
    // 3408-3411). No response is read (fire-and-forget), so a single accept
    // suffices.
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        let stream = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("the build-started client must send its hint")
            .expect("accept");
        let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
    });

    let cfg = config.clone();
    tokio::task::spawn_blocking(move || {
        send_build_started(
            &cfg,
            BuildStartedRequest {
                intent: kache_core::BuildIntent {
                    crate_names: vec!["serde".into()],
                    ..Default::default()
                },
                client_epoch: 0,
                client_version: None,
                session_id: String::new(),
            },
        )
    })
    .await
    .unwrap();
    // The server received and handled the hint without error.
    server.await.unwrap();
}

/// A prestage hint reaches the daemon, which stages the executable the
/// target directory recorded beside its missing destination.
#[tokio::test]
async fn a_prestage_hint_stages_the_recorded_executable() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let content = b"an executable";
    let hash = blake3::hash(content).to_hex().to_string();
    let blob = crate::store::blob_path_in_store_dir(&config.store_dir(), &hash);
    std::fs::create_dir_all(blob.parent().unwrap()).unwrap();
    std::fs::write(&blob, content).unwrap();
    let target = dir.path().join("work/target");
    let dest = target.join("debug/deps/app-0123456789abcdef");
    std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
    crate::prestage::remember(
        &config.cache_dir,
        &target,
        &dest,
        &hash,
        crate::prestage::MIN_BYTES,
    );

    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();
    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        let stream = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("the hint reaches the daemon")
            .expect("accept");
        let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
    });
    let cfg = config.clone();
    let hinted = target.clone();
    tokio::task::spawn_blocking(move || send_prestage(&cfg, &hinted))
        .await
        .unwrap();
    server.await.unwrap();

    let staged = crate::prestage::staged_path(&dest, &hash).unwrap();
    for _ in 0..100 {
        if crate::prestage::take(&dest, &hash) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(std::fs::read(&dest).unwrap(), content);
    assert!(!staged.exists());
}

#[tokio::test]
async fn test_send_upload_job_client_roundtrip() {
    // CLIENT side: send_upload_job's first fire-and-forget try_send reaches a
    // live server and returns Ok(()) immediately (daemon.rs 3177-3178),
    // without the start-daemon/retry fallback. The server has an upload queue
    // so handle_upload enqueues cleanly.
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = "a".repeat(64);
    seed_store_entry(&config, &key, "serde", dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    daemon.set_upload_tx(tx);
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
    });

    let cfg = config.clone();
    let result = tokio::task::spawn_blocking(move || {
        send_upload_job(&cfg, &key, Path::new("/tmp/test"), "serde")
    })
    .await
    .unwrap();
    assert!(result.is_ok(), "upload job should send to a live daemon");
    assert_eq!(
        load_upload_jobs(&config).unwrap().len(),
        1,
        "the client must durably publish the upload before sending"
    );
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .expect("the upload request must reach the live daemon")
        .unwrap();
}

#[tokio::test]
async fn test_send_upload_job_client_roundtrip_for_cc_object() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("cc-object-upload");
    seed_cc_store_entry(&config, &key, "foo.c", dir.path());
    let socket_path = config.socket_path();
    std::fs::create_dir_all(socket_path.parent().unwrap()).unwrap();

    let listener = bind_listener(&socket_path);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel::<UploadJob>();
    daemon.set_upload_tx(tx);
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.expect("accept");
        let _ = handle_connection(stream, &daemon, &Arc::new(Lifecycle::default())).await;
    });

    let cfg = config.clone();
    let result = tokio::task::spawn_blocking(move || {
        send_upload_job(&cfg, &key, Path::new("/tmp/test"), "foo.c")
    })
    .await
    .unwrap();
    assert!(
        result.is_ok(),
        "a C object upload job should send to a live daemon: {result:?}"
    );
    let jobs = load_upload_jobs(&config).unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].crate_name, "foo.c");
    tokio::time::timeout(Duration::from_secs(1), server)
        .await
        .expect("the cc upload request must reach the live daemon")
        .unwrap();
}

#[tokio::test]
async fn test_handle_build_started_no_remote() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path()); // remote = None
    let daemon = Arc::new(Daemon::new(config));

    let req = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            crate_names: vec!["mycrate".into()],
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: String::new(),
    };
    let resp = daemon.handle_build_started(&req).await;
    assert!(!resp.ok);
    assert!(
        resp.error
            .as_deref()
            .unwrap()
            .contains("no remote configured")
    );
}

#[tokio::test]
async fn test_handle_build_started_prefetch_disabled_is_a_no_op() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.prefetch_enabled = false;
    let daemon = Arc::new(Daemon::new(config));

    let resp = daemon
        .handle_build_started(&BuildStartedRequest {
            intent: kache_core::BuildIntent {
                crate_names: vec!["serde".into(), "tokio".into()],
                ..Default::default()
            },
            client_epoch: 0,
            client_version: None,
            session_id: "disabled-prefetch".into(),
        })
        .await;

    assert!(resp.ok);
    let plan = daemon.active_plan.lock().unwrap();
    let plan = plan
        .as_ref()
        .expect("disabled prefetch must still track the build session");
    assert_eq!(plan.session_id, "disabled-prefetch");
    assert!(plan.candidates.is_empty());
    assert_eq!(
        daemon.prefetch_stats.plans_advisory.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon.prefetch_stats.plans_fallback.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn do_nothing_cancels_identity_resolution_started_with_planner_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = Arc::new(BlockingIdentityBackend {
        inner: test_remote_backend(),
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(true),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());

    let planner_backend = backend.clone();
    let planner_lookup = async move {
        tokio::time::timeout(
            Duration::from_secs(1),
            planner_backend.identity_started.notified(),
        )
        .await
        .expect("identity metadata lookup must start before the planner returns");
        Ok(Some(PrefetchPlan {
            plan_id: Some("no-prefetch".into()),
            planner: Some("test".into()),
            disposition: PrefetchDisposition::DoNothing,
            candidates: Vec::new(),
        }))
    };
    let request = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            crate_names: vec!["serde".into()],
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "do-nothing".into(),
    };

    let response = tokio::time::timeout(
        Duration::from_secs(2),
        daemon.handle_build_started_with_planner(&request, planner_lookup),
    )
    .await
    .expect("do_nothing must cancel the blocked metadata read");

    assert!(response.ok);
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 1);
    assert_eq!(backend.identity_cancellations.load(Ordering::Relaxed), 1);
    assert_eq!(backend.artifact_gets.load(Ordering::Relaxed), 0);
    assert_eq!(
        daemon.prefetch_stats.plans_advisory.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        daemon.prefetch_stats.plans_fallback.load(Ordering::Relaxed),
        0
    );
}

#[tokio::test]
async fn execute_cancels_pending_identity_before_artifact_prefetch_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = Arc::new(BlockingIdentityBackend {
        inner: test_remote_backend(),
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(true),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());

    let planner_backend = backend.clone();
    let planner_lookup = async move {
        tokio::time::timeout(
            Duration::from_secs(1),
            planner_backend.identity_started.notified(),
        )
        .await
        .expect("identity metadata lookup must start before the planner returns");
        Ok(Some(PrefetchPlan {
            plan_id: Some("execute".into()),
            planner: Some("test".into()),
            disposition: PrefetchDisposition::Execute,
            candidates: vec![kache_core::PrefetchCandidate::new(
                "a".repeat(64),
                "serde".into(),
            )],
        }))
    };
    let request = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            crate_names: vec!["serde".into()],
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "execute".into(),
    };

    let response = daemon
        .handle_build_started_with_planner(&request, planner_lookup)
        .await;
    wait_for_test_condition(|| backend.artifact_gets.load(Ordering::Relaxed) > 0).await;

    assert!(response.ok);
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 1);
    assert_eq!(backend.identity_cancellations.load(Ordering::Relaxed), 1);
    assert!(
        backend.artifact_gets.load(Ordering::Relaxed) > 0,
        "the advisory plan must reach the artifact backend"
    );
    assert!(
        !backend
            .artifact_started_before_identity_cancel
            .load(Ordering::Acquire),
        "artifact GET started before the pending identity GET was cancelled"
    );
    assert_eq!(
        daemon.prefetch_stats.plans_advisory.load(Ordering::Relaxed),
        1
    );
    wait_for_test_condition(|| !daemon.recent_transfers.lock().unwrap().is_empty()).await;
    let origin = latest_transfer(&daemon).prefetch.unwrap();
    assert_eq!(origin.session_id, "execute");
    assert_eq!(origin.plan_id, "execute");
    assert_eq!(origin.source, "advisory");
}

#[tokio::test(flavor = "current_thread")]
#[allow(clippy::await_holding_lock)]
async fn execute_failure_retries_cancelled_identity_through_ordinary_fallback() {
    let _lock = crate::config::config_path_lock();
    let _manifest_key_env = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let inner = test_remote_backend();
    crate::remote::upload_manifest(
        inner.as_ref(),
        "prefix",
        "id/test",
        &crate::remote::BuildManifest {
            version: 3,
            created: "2026-08-31T00:00:00Z".into(),
            manifest_key: "id/test".into(),
            entries: Vec::new(),
        },
        None,
    )
    .await
    .unwrap();
    let backend = Arc::new(BlockingIdentityBackend {
        inner,
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(true),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());
    let planner_backend = backend.clone();
    let planner_lookup = async move {
        tokio::time::timeout(
            Duration::from_secs(1),
            planner_backend.identity_started.notified(),
        )
        .await
        .expect("identity metadata lookup must start before the planner returns");
        Ok(Some(PrefetchPlan {
            plan_id: Some("execute-then-fail".into()),
            planner: Some("test".into()),
            disposition: PrefetchDisposition::Execute,
            candidates: vec![kache_core::PrefetchCandidate::new(
                "a".repeat(64),
                "serde".into(),
            )],
        }))
    };
    let request = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            crate_names: vec!["serde".into()],
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "execute-failure".into(),
    };
    let executor_backend = backend.clone();

    let response = tokio::time::timeout(
        Duration::from_secs(1),
        daemon.handle_build_started_with_planner_and_prefetch(
            &request,
            planner_lookup,
            move |_daemon, _request, _pack_context, _plan_started_at| {
                let backend = executor_backend.clone();
                async move {
                    assert_eq!(
                        backend.identity_cancellations.load(Ordering::Acquire),
                        1,
                        "identity lookahead must be cancelled before advisory execution"
                    );
                    backend.block_identity.store(false, Ordering::Release);
                    Response::err("forced advisory execution failure")
                }
            },
        ),
    )
    .await
    .expect("fallback after advisory failure must not await cancelled speculation");

    assert!(response.ok);
    assert_eq!(backend.identity_cancellations.load(Ordering::Relaxed), 1);
    assert_eq!(
        backend.identity_gets.load(Ordering::Relaxed),
        2,
        "fallback must retry the cancelled lookup once through ordinary admission"
    );
    assert_eq!(backend.artifact_gets.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn speculative_identity_does_not_consume_half_open_read_probe() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let backend = Arc::new(BlockingIdentityBackend {
        inner: test_remote_backend(),
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(false),
    });
    let mut daemon = Daemon::new(config);
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::ZERO));
    daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .unwrap()
        .failure(RemoteErrorClass::Timeout, "open read direction");
    let daemon = Arc::new(daemon);
    daemon.set_remote_backend_for_test(backend.clone());

    let planner_lookup = async {
        tokio::task::yield_now().await;
        Ok(Some(PrefetchPlan {
            plan_id: Some("no-prefetch".into()),
            planner: Some("test".into()),
            disposition: PrefetchDisposition::DoNothing,
            candidates: Vec::new(),
        }))
    };
    let request = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "half-open-do-nothing".into(),
    };

    let response = daemon
        .handle_build_started_with_planner(&request, planner_lookup)
        .await;

    assert!(response.ok);
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 0);
    assert!(
        daemon
            .remote_breaker
            .is_direction_degraded(crate::remote_resilience::RemoteDirection::Read)
    );
    let probe = daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .expect("the demand path must retain the half-open probe");
    probe.success();
}

#[tokio::test]
async fn open_breaker_rejects_speculative_identity_before_saturated_gate() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 1;
    let backend = Arc::new(BlockingIdentityBackend {
        inner: test_remote_backend(),
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(false),
    });
    let mut daemon = Daemon::new(config);
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::from_secs(60)));
    daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .unwrap()
        .failure(RemoteErrorClass::Timeout, "open read direction");
    let daemon = Arc::new(daemon);
    daemon.set_remote_backend_for_test(backend.clone());
    let held_gate = daemon.prefetch_gate.clone().acquire_owned().await.unwrap();
    assert_eq!(daemon.prefetch_gate.available_permits(), 0);

    let outcome = tokio::time::timeout(
        Duration::from_millis(100),
        daemon.download_planner_manifest_speculative("id/test"),
    )
    .await
    .expect("an open breaker must reject before waiting on the speculative gate")
    .unwrap();

    assert!(matches!(outcome, SpeculativeManifestOutcome::NotAdmitted));
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 0);
    assert_eq!(daemon.prefetch_gate.available_permits(), 0);
    drop(held_gate);
}

#[tokio::test]
async fn aborting_build_started_cancels_identity_lookup_and_releases_permit() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 1;
    let backend = Arc::new(BlockingIdentityBackend {
        inner: test_remote_backend(),
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(true),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());
    let request = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "cancelled-handler".into(),
    };

    let task_daemon = daemon.clone();
    let task = tokio::spawn(async move {
        task_daemon
            .handle_build_started_with_planner(
                &request,
                std::future::pending::<Result<Option<PrefetchPlan>>>(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), backend.identity_started.notified())
        .await
        .expect("identity lookup must start");
    assert_eq!(daemon.s3_semaphore.available_permits(), 0);

    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(backend.identity_cancellations.load(Ordering::Relaxed), 1);
    assert_eq!(daemon.s3_semaphore.available_permits(), 1);
    assert_eq!(daemon.prefetch_gate.available_permits(), 1);
}

#[tokio::test(flavor = "current_thread")]
#[allow(clippy::await_holding_lock)]
async fn planner_selected_fallback_uses_reserve_while_lookahead_is_saturated() {
    let _lock = crate::config::config_path_lock();
    let _manifest_key_env = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 4;
    let inner = test_remote_backend();
    let manifest_key = crate::identity::manifest_lookup_keys(Some("id/test"))
        .into_iter()
        .next()
        .expect("identity lookup must have a primary key");
    crate::remote::upload_manifest(
        inner.as_ref(),
        "prefix",
        &manifest_key,
        &crate::remote::BuildManifest {
            version: 3,
            created: "2026-08-31T00:00:00Z".into(),
            manifest_key: manifest_key.clone(),
            entries: Vec::new(),
        },
        None,
    )
    .await
    .unwrap();
    let backend = Arc::new(BlockingIdentityBackend {
        inner,
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(true),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());
    let intent = kache_core::BuildIntent {
        identity_key: Some("id/test".into()),
        ..Default::default()
    };

    let mut tasks = Vec::new();
    for _ in 0..4 {
        let daemon = daemon.clone();
        let intent = intent.clone();
        tasks.push(tokio::spawn(async move {
            crate::fallback_planner::resolve_identity_candidates_speculative(&daemon, &intent).await
        }));
    }
    wait_for_test_condition(|| backend.identity_gets.load(Ordering::Relaxed) == 3).await;

    assert_eq!(daemon.prefetch_gate.available_permits(), 0);
    assert_eq!(daemon.s3_semaphore.available_permits(), 1);
    let demand_permit = daemon
        .s3_semaphore
        .try_acquire()
        .expect("one S3 permit must remain available for demand");
    drop(demand_permit);

    // Existing speculative GETs stay blocked, but a newly admitted
    // ordinary fallback GET may complete through the reserved S3 permit.
    backend.block_identity.store(false, Ordering::Release);
    let response = tokio::time::timeout(
        Duration::from_secs(1),
        daemon.handle_build_started_with_planner(
            &BuildStartedRequest {
                intent: intent.clone(),
                client_epoch: 0,
                client_version: None,
                session_id: "reserved-fallback".into(),
            },
            async {
                Ok(Some(PrefetchPlan {
                    plan_id: Some("fallback".into()),
                    planner: Some("test".into()),
                    disposition: PrefetchDisposition::UseFallback,
                    candidates: Vec::new(),
                }))
            },
        ),
    )
    .await
    .expect("selected fallback must not wait on the saturated speculative gate");
    assert!(response.ok);
    assert_eq!(
        backend.identity_gets.load(Ordering::Relaxed),
        4,
        "fallback must perform one ordinary manifest GET through the reserve"
    );
    assert_eq!(daemon.prefetch_gate.available_permits(), 0);
    assert_eq!(daemon.s3_semaphore.available_permits(), 1);

    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        assert!(task.await.unwrap_err().is_cancelled());
    }
    assert_eq!(backend.identity_cancellations.load(Ordering::Relaxed), 3);
    assert_eq!(daemon.s3_semaphore.available_permits(), 4);
    assert_eq!(daemon.prefetch_gate.available_permits(), 3);
}

#[tokio::test(flavor = "current_thread")]
#[allow(clippy::await_holding_lock)]
async fn fallback_reuses_early_identity_candidates_without_second_manifest_get() {
    let _lock = crate::config::config_path_lock();
    let _manifest_key_env = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let inner = test_remote_backend();
    let manifest = crate::remote::BuildManifest {
        version: 3,
        created: "2026-08-31T00:00:00Z".into(),
        manifest_key: "id/test".into(),
        entries: vec![crate::remote::ManifestEntry {
            cache_key: "a".repeat(64),
            crate_name: "serde".into(),
            compile_time_ms: 1200,
            artifact_size: 4096,
        }],
    };
    crate::remote::upload_manifest(inner.as_ref(), "prefix", "id/test", &manifest, None)
        .await
        .unwrap();
    let backend = Arc::new(BlockingIdentityBackend {
        inner,
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(false),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());
    let intent = kache_core::BuildIntent {
        identity_key: Some("id/test".into()),
        crate_names: vec!["serde".into()],
        ..Default::default()
    };

    let early =
        crate::fallback_planner::resolve_identity_candidates_speculative(&daemon, &intent).await;
    assert!(matches!(
        &early,
        crate::fallback_planner::SpeculativeIdentityOutcome::Resolved(candidates)
            if candidates.len() == 1
    ));
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 1);
    let plan = crate::fallback_planner::build_prefetch_plan_with_identity(&daemon, &intent, early)
        .await
        .unwrap();

    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 1);
    assert_eq!(plan.candidates.len(), 1);
    assert_eq!(plan.candidates[0].cache_key, "a".repeat(64));
}

#[tokio::test]
async fn queued_speculative_identity_rechecks_breaker_before_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.s3_concurrency = 1;
    let backend = Arc::new(BlockingIdentityBackend {
        inner: test_remote_backend(),
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(false),
    });
    let mut daemon = Daemon::new(config);
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::from_secs(60)));
    let daemon = Arc::new(daemon);
    daemon.set_remote_backend_for_test(backend.clone());
    let held_s3 = daemon.s3_semaphore.clone().acquire_owned().await.unwrap();
    let intent = kache_core::BuildIntent {
        identity_key: Some("id/test".into()),
        ..Default::default()
    };

    let task_daemon = daemon.clone();
    let task = tokio::spawn(async move {
        crate::fallback_planner::resolve_identity_candidates_speculative(&task_daemon, &intent)
            .await
    });
    wait_for_test_condition(|| daemon.prefetch_gate.available_permits() == 0).await;
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 0);
    daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .unwrap()
        .failure(RemoteErrorClass::Timeout, "open while lookahead is queued");
    drop(held_s3);
    let outcome = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("queued lookahead must finish after the S3 permit is released")
        .unwrap();

    assert!(matches!(
        outcome,
        crate::fallback_planner::SpeculativeIdentityOutcome::NotAdmitted(keys)
            if !keys.is_empty()
    ));
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 0);
    assert!(
        daemon
            .remote_breaker
            .is_direction_degraded(crate::remote_resilience::RemoteDirection::Read),
        "queued speculative work must not recover or bypass the open breaker"
    );
    assert_eq!(daemon.s3_semaphore.available_permits(), 1);
    assert_eq!(daemon.prefetch_gate.available_permits(), 1);
}

#[tokio::test(flavor = "current_thread")]
#[allow(clippy::await_holding_lock)]
async fn denied_speculative_identity_is_retried_by_ordinary_fallback_lookup() {
    let _lock = crate::config::config_path_lock();
    let _manifest_key_env = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let inner = test_remote_backend();
    let cache_key = "d".repeat(64);
    let manifest = crate::remote::BuildManifest {
        version: 3,
        created: "2026-08-31T00:00:00Z".into(),
        manifest_key: "id/test".into(),
        entries: vec![crate::remote::ManifestEntry {
            cache_key: cache_key.clone(),
            crate_name: "serde".into(),
            compile_time_ms: 1200,
            artifact_size: 4096,
        }],
    };
    crate::remote::upload_manifest(inner.as_ref(), "prefix", "id/test", &manifest, None)
        .await
        .unwrap();
    let backend = Arc::new(BlockingIdentityBackend {
        inner,
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(false),
    });
    let mut daemon = Daemon::new(config);
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::ZERO));
    daemon
        .remote_breaker
        .try_acquire(RemoteOperation::DemandGet)
        .unwrap()
        .failure(RemoteErrorClass::Timeout, "open read direction");
    let daemon = Arc::new(daemon);
    daemon.set_remote_backend_for_test(backend.clone());
    let intent = kache_core::BuildIntent {
        identity_key: Some("id/test".into()),
        crate_names: vec!["serde".into()],
        ..Default::default()
    };

    let speculative =
        crate::fallback_planner::resolve_identity_candidates_speculative(&daemon, &intent).await;
    assert!(matches!(
        &speculative,
        crate::fallback_planner::SpeculativeIdentityOutcome::NotAdmitted(keys)
            if !keys.is_empty()
    ));
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 0);

    let plan =
        crate::fallback_planner::build_prefetch_plan_with_identity(&daemon, &intent, speculative)
            .await
            .expect("ordinary fallback lookup must use the half-open probe");

    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 1);
    assert_eq!(plan.candidates.len(), 1);
    assert_eq!(plan.candidates[0].cache_key, cache_key);
    assert!(
        !daemon
            .remote_breaker
            .is_direction_degraded(crate::remote_resilience::RemoteDirection::Read)
    );
}

#[tokio::test]
async fn speculative_error_class_controls_retry_without_repeating_permanent_failures() {
    let intent = kache_core::BuildIntent {
        identity_key: Some("id/test".into()),
        crate_names: vec!["serde".into()],
        ..Default::default()
    };

    let transient_dir = tempfile::tempdir().unwrap();
    let mut transient_config = test_config(transient_dir.path());
    transient_config.remote = Some(test_remote_config());
    let transient_backend = Arc::new(FailingIdentityBackend {
        inner: test_remote_backend(),
        kind: Some(std::io::ErrorKind::ConnectionReset),
        identity_keys: Mutex::new(Vec::new()),
    });
    let mut transient_daemon = Daemon::new(transient_config);
    transient_daemon.remote_breaker =
        Arc::new(RemoteBreaker::with_policy(1, Duration::from_secs(60)));
    let transient_daemon = Arc::new(transient_daemon);
    transient_daemon.set_remote_backend_for_test(transient_backend.clone());

    let transient = crate::fallback_planner::resolve_identity_candidates_speculative(
        &transient_daemon,
        &intent,
    )
    .await;
    assert!(matches!(
        &transient,
        crate::fallback_planner::SpeculativeIdentityOutcome::NotAdmitted(keys)
            if !keys.is_empty()
    ));
    assert_eq!(transient_backend.identity_keys.lock().unwrap().len(), 1);
    assert!(
        transient_daemon
            .remote_breaker
            .is_direction_degraded(crate::remote_resilience::RemoteDirection::Read)
    );
    let plan = crate::fallback_planner::build_prefetch_plan_with_identity(
        &transient_daemon,
        &intent,
        transient,
    )
    .await
    .unwrap();
    assert!(plan.candidates.is_empty());
    assert_eq!(
        transient_backend.identity_keys.lock().unwrap().len(),
        1,
        "the ordinary retry must be suppressed while threshold=1 keeps the breaker open"
    );

    let permanent_dir = tempfile::tempdir().unwrap();
    let mut permanent_config = test_config(permanent_dir.path());
    permanent_config.remote = Some(test_remote_config());
    let permanent_backend = Arc::new(FailingIdentityBackend {
        inner: test_remote_backend(),
        kind: Some(std::io::ErrorKind::PermissionDenied),
        identity_keys: Mutex::new(Vec::new()),
    });
    let permanent_daemon = Arc::new(Daemon::new(permanent_config));
    permanent_daemon.set_remote_backend_for_test(permanent_backend.clone());

    let permanent = crate::fallback_planner::resolve_identity_candidates_speculative(
        &permanent_daemon,
        &intent,
    )
    .await;
    assert!(matches!(
        &permanent,
        crate::fallback_planner::SpeculativeIdentityOutcome::NonRetryableFailures(failures)
            if !failures.is_empty()
                && failures.iter().all(|(_, class)| !matches!(
                    class,
                    RemoteErrorClass::Transient | RemoteErrorClass::Timeout
                ))
    ));
    let attempted_keys = permanent_backend.identity_keys.lock().unwrap().clone();
    assert!(!attempted_keys.is_empty());
    assert_eq!(
        attempted_keys.iter().collect::<HashSet<_>>().len(),
        attempted_keys.len(),
        "each identity alias may be tried once, but none may be repeated"
    );
    assert!(
        !permanent_daemon
            .remote_breaker
            .is_direction_degraded(crate::remote_resilience::RemoteDirection::Read)
    );
    let plan = crate::fallback_planner::build_prefetch_plan_with_identity(
        &permanent_daemon,
        &intent,
        permanent,
    )
    .await
    .unwrap();
    assert!(plan.candidates.is_empty());
    assert_eq!(
        permanent_backend.identity_keys.lock().unwrap().as_slice(),
        attempted_keys.as_slice(),
        "authentication/permanent failures must be authoritative for this plan"
    );
}

#[tokio::test(flavor = "current_thread")]
#[allow(clippy::await_holding_lock)]
async fn speculative_timeout_is_not_retried_within_build_started() {
    let _lock = crate::config::config_path_lock();
    let _manifest_key = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    for (kind, expected) in [
        (
            Some(std::io::ErrorKind::TimedOut),
            RemoteErrorClass::Timeout,
        ),
        (None, RemoteErrorClass::Deadline),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path());
        config.remote = Some(test_remote_config());
        let backend = Arc::new(FailingIdentityBackend {
            inner: test_remote_backend(),
            kind,
            identity_keys: Mutex::new(Vec::new()),
        });
        let daemon = Arc::new(Daemon::new(config));
        daemon.set_remote_backend_for_test(backend.clone());
        let intent = kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            crate_names: vec!["serde".into()],
            ..Default::default()
        };

        let outcome =
            crate::fallback_planner::resolve_identity_candidates_speculative(&daemon, &intent)
                .await;
        assert!(matches!(
            &outcome,
            crate::fallback_planner::SpeculativeIdentityOutcome::NonRetryableFailures(failures)
                if failures.len() == 1 && failures[0].1 == expected
        ));
        assert_eq!(backend.identity_keys.lock().unwrap().len(), 1);

        let plan =
            crate::fallback_planner::build_prefetch_plan_with_identity(&daemon, &intent, outcome)
                .await
                .unwrap();
        assert!(plan.candidates.is_empty());
        assert_eq!(
            backend.identity_keys.lock().unwrap().len(),
            1,
            "a timed-out speculative GET must not start a second manifest deadline"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
#[allow(clippy::await_holding_lock)]
async fn identity_first_handler_fallback_reuses_manifest_candidates() {
    let _lock = crate::config::config_path_lock();
    let _manifest_key_env = EnvVarForTest::remove("KACHE_MANIFEST_KEY");
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let inner = test_remote_backend();
    let cache_key = "b".repeat(64);
    let manifest = crate::remote::BuildManifest {
        version: 3,
        created: "2026-08-31T00:00:00Z".into(),
        manifest_key: "id/test".into(),
        entries: vec![crate::remote::ManifestEntry {
            cache_key: cache_key.clone(),
            crate_name: "serde".into(),
            compile_time_ms: 1200,
            artifact_size: 4096,
        }],
    };
    crate::remote::upload_manifest(inner.as_ref(), "prefix", "id/test", &manifest, None)
        .await
        .unwrap();
    let backend = Arc::new(BlockingIdentityBackend {
        inner,
        identity_gets: AtomicU64::new(0),
        identity_cancellations: AtomicU64::new(0),
        artifact_gets: AtomicU64::new(0),
        artifact_started_before_identity_cancel: AtomicBool::new(false),
        identity_started: Notify::new(),
        block_identity: AtomicBool::new(false),
    });
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(backend.clone());
    let planner_backend = backend.clone();
    let planner_lookup = async move {
        tokio::time::timeout(
            Duration::from_secs(1),
            planner_backend.identity_started.notified(),
        )
        .await
        .expect("speculative identity lookup must start before fallback is selected");
        Ok(Some(PrefetchPlan {
            plan_id: Some("fallback".into()),
            planner: Some("test".into()),
            disposition: PrefetchDisposition::UseFallback,
            candidates: Vec::new(),
        }))
    };
    let request = BuildStartedRequest {
        intent: kache_core::BuildIntent {
            identity_key: Some("id/test".into()),
            crate_names: vec!["serde".into()],
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: "identity-first-fallback".into(),
    };

    let response = daemon
        .handle_build_started_with_planner(&request, planner_lookup)
        .await;

    assert!(response.ok);
    assert_eq!(backend.identity_gets.load(Ordering::Relaxed), 1);
    assert_eq!(
        daemon.prefetch_stats.plans_fallback.load(Ordering::Relaxed),
        1
    );
    wait_for_test_condition(|| !daemon.recent_transfers.lock().unwrap().is_empty()).await;
    let origin = latest_transfer(&daemon).prefetch.unwrap();
    assert_eq!(origin.session_id, "identity-first-fallback");
    assert!(origin.plan_id.is_empty());
    assert_eq!(origin.source, "fallback");
    assert_eq!(
        origin.candidate_source,
        kache_core::CandidateSource::Manifest
    );
    let plan = daemon.active_plan.lock().unwrap();
    let plan = plan.as_ref().expect("fallback plan must be installed");
    assert_eq!(plan.plan_source, "fallback");
    assert_eq!(plan.candidates, HashSet::from([cache_key]));
}

#[test]
fn test_handle_request_sync_rejects_build_started() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);

    let req = Request::BuildStarted(BuildStartedRequest {
        intent: kache_core::BuildIntent {
            crate_names: vec!["c".into()],
            ..Default::default()
        },
        client_epoch: 0,
        client_version: None,
        session_id: String::new(),
    });
    let resp = daemon.handle_request_sync(&req);
    assert!(!resp.ok);
    assert!(resp.error.as_deref().unwrap().contains("async"));
}

// ── Download dedup tests ────────────────────────────────────

#[tokio::test]
async fn test_downloading_map_starts_empty() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let daemon = Daemon::new(config);
    assert!(daemon.downloading.read().await.is_empty());
}

#[tokio::test]
async fn packed_download_claim_rejects_disk_and_inflight_entries_independently() {
    let tmp = tempfile::tempdir().unwrap();
    let map = RwLock::new(HashMap::new());

    let existing_key = test_cache_key("packed-existing-on-disk");
    let existing_dir = tmp.path().join("existing");
    std::fs::create_dir_all(&existing_dir).unwrap();
    assert!(
        !try_claim_packed_download(&map, &existing_key, &existing_dir).await,
        "an on-disk entry must not be claimed again"
    );
    assert!(map.read().await.is_empty());

    let inflight_key = test_cache_key("packed-inflight");
    assert!(claim_download(&map, &inflight_key).await.is_none());
    assert!(
        !try_claim_packed_download(&map, &inflight_key, &tmp.path().join("absent")).await,
        "an in-flight entry must not acquire a second claim"
    );

    let fresh_key = test_cache_key("packed-fresh");
    assert!(
        try_claim_packed_download(&map, &fresh_key, &tmp.path().join("fresh")).await,
        "an absent unclaimed entry must become the download leader"
    );
    let claims = map.read().await;
    assert!(claims.contains_key(&inflight_key));
    assert!(claims.contains_key(&fresh_key));
}

/// Waiter-side wait, mirroring the pattern in `handle_remote_check`:
/// register interest in the Notify FIRST (`enable`), re-check the map
/// (skip waiting if the leader is already gone), then await the wakeup.
async fn park_on_claim(map: &RwLock<HashMap<String, Arc<Notify>>>, notify: &Notify, key: &str) {
    let notified = notify.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if map.read().await.contains_key(key) {
        let _ = tokio::time::timeout(Duration::from_secs(10), notified).await;
    }
}

#[tokio::test]
async fn downloading_guard_removes_key_via_runtime_when_lock_contended() {
    let notify = Arc::new(Notify::new());
    // Branch: DownloadingGuard contended-drop runtime fallback. The
    // spawned removal must both clear the key and wake waiters parked on
    // the key's Notify (notify runs AFTER the removal).

    let mut keys = HashMap::new();
    keys.insert("cache-key".to_string(), notify.clone());
    let map = Arc::new(RwLock::new(keys));

    let waiter = tokio::spawn({
        let map = map.clone();
        let notify = notify.clone();
        async move {
            park_on_claim(&map, &notify, "cache-key").await;
            // Woken by the async removal task: the key must already be gone.
            !map.read().await.contains_key("cache-key")
        }
    });
    // Let the waiter register with the Notify before the guard drops.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let write_guard = map.write().await;
    let guard = DownloadingGuard::new(map.clone(), "cache-key".to_string());
    drop(guard);
    assert!(write_guard.contains_key("cache-key"));
    drop(write_guard);

    let mut removed = false;
    for _ in 0..20 {
        if !map.read().await.contains_key("cache-key") {
            removed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(removed, "contended drop should eventually remove the key");
    let key_gone_at_wake = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter should be notified by the contended drop path")
        .unwrap();
    assert!(key_gone_at_wake, "wake must happen after the map removal");
}

#[tokio::test]
async fn waiter_wakes_promptly_and_reclaims_when_leader_fails() {
    // A leader claims the key, a waiter parks on the claim's Notify, and
    // the leader's guard drops WITHOUT producing meta.json (failed
    // download). The waiter must wake promptly (not sit out a 30s budget)
    // and win the atomic re-claim.
    let map: Arc<RwLock<HashMap<String, Arc<Notify>>>> = Arc::new(RwLock::new(HashMap::new()));
    assert!(
        claim_download(&map, "k").await.is_none(),
        "first claim is the leader"
    );
    let leader_guard = DownloadingGuard::new(map.clone(), "k".to_string());
    let notify = claim_download(&map, "k")
        .await
        .expect("second claim is a waiter");

    let waiter = tokio::spawn({
        let map = map.clone();
        async move {
            let start = Instant::now();
            park_on_claim(&map, &notify, "k").await;
            let won = claim_download(&map, "k").await.is_none();
            (start.elapsed(), won)
        }
    });

    tokio::time::sleep(Duration::from_millis(50)).await; // let the waiter park
    drop(leader_guard); // leader fails: claim released, no meta.json
    let (elapsed, won) = waiter.await.unwrap();
    assert!(won, "waiter should win the re-claim after leader failure");
    assert!(
        elapsed < Duration::from_secs(5),
        "waiter should wake promptly, waited {elapsed:?}"
    );
}

#[tokio::test]
async fn exactly_one_waiter_wins_reclaim_after_leader_failure() {
    // Two waiters park behind the same leader; the leader fails. The
    // atomic insert-if-absent re-claim must elect exactly ONE new leader.
    // (The old poll-based code re-inserted the key IGNORING the result,
    // so both timed-out waiters proceeded as owners and double-downloaded
    // — the destructive-extraction hazard #213 guarded against.)
    let map: Arc<RwLock<HashMap<String, Arc<Notify>>>> = Arc::new(RwLock::new(HashMap::new()));
    assert!(claim_download(&map, "k").await.is_none());
    let leader_guard = DownloadingGuard::new(map.clone(), "k".to_string());
    let n1 = claim_download(&map, "k").await.unwrap();
    let n2 = claim_download(&map, "k").await.unwrap();

    let spawn_waiter = |notify: Arc<Notify>| {
        let map = map.clone();
        tokio::spawn(async move {
            park_on_claim(&map, &notify, "k").await;
            claim_download(&map, "k").await.is_none()
        })
    };
    let w1 = spawn_waiter(n1);
    let w2 = spawn_waiter(n2);

    tokio::time::sleep(Duration::from_millis(50)).await; // let both park
    drop(leader_guard);
    let (r1, r2) = tokio::join!(w1, w2);
    let wins = usize::from(r1.unwrap()) + usize::from(r2.unwrap());
    assert_eq!(wins, 1, "exactly one waiter must win the re-claim");
}

/// A waiter registered on a STALE Notify generation (its leader failed
/// and another task re-claimed with a fresh Notify before this waiter
/// re-checked the map) must adopt the current generation and then wake
/// promptly when THAT leader finishes — not sit out the deadline parked
/// on a Notify nobody will ever signal (#620 refactor guard; the arm the
/// diff mutation gate found uncovered).
#[tokio::test]
async fn waiter_adopts_the_current_leader_generation() {
    let dir = tempfile::tempdir().unwrap();
    let entry_dir = dir.path().join("entry");
    std::fs::create_dir_all(&entry_dir).unwrap();

    let map: Arc<RwLock<HashMap<String, Arc<Notify>>>> = Arc::new(RwLock::new(HashMap::new()));
    assert!(claim_download(&map, "k").await.is_none());
    let leader_guard = DownloadingGuard::new(map.clone(), "k".to_string());

    // A Notify from a generation that no longer exists in the map.
    let stale = Arc::new(Notify::new());
    let waiter = tokio::spawn({
        let map = map.clone();
        let entry_dir = entry_dir.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            join_inflight_download(&map, "k", &entry_dir, stale, deadline).await
        }
    });

    tokio::time::sleep(Duration::from_millis(50)).await; // let the waiter adopt + park
    std::fs::write(entry_dir.join("meta.json"), "{}").unwrap();
    drop(leader_guard);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("an adopted leader's completion must wake the waiter promptly")
            .unwrap(),
        JoinOutcome::Found
    );
}

/// kunobi-ninja/kache#620: when the budget expires while a leader still
/// holds the claim (a wedged download), the waiter must give up as a miss
/// — never proceed as a second, unclaimed writer racing the leader's
/// destructive extraction. The wedged leader's claim stays in place.
#[tokio::test]
async fn waiter_gives_up_as_miss_when_leader_holds_claim_past_budget() {
    let dir = tempfile::tempdir().unwrap();
    let entry_dir = dir.path().join("entry"); // no meta.json ever appears

    let map: Arc<RwLock<HashMap<String, Arc<Notify>>>> = Arc::new(RwLock::new(HashMap::new()));
    assert!(
        claim_download(&map, "k").await.is_none(),
        "first claim is the (wedged) leader"
    );
    // The leader never drops a guard: its download is wedged.
    let notify = claim_download(&map, "k").await.expect("waiter");

    let start = Instant::now();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
    let outcome = join_inflight_download(&map, "k", &entry_dir, notify, deadline).await;
    assert_eq!(outcome, JoinOutcome::GaveUp);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "give-up must be prompt once the budget expires"
    );
    assert!(
        map.read().await.contains_key("k"),
        "the wedged leader's claim must remain in place — the waiter took nothing over"
    );
}

#[test]
fn download_join_deadline_uses_the_earliest_budget() {
    let now = tokio::time::Instant::now();
    let join_budget = now.checked_add(DOWNLOAD_JOIN_BUDGET).unwrap();
    let sooner = now.checked_add(Duration::from_secs(1)).unwrap();
    let later = now
        .checked_add(DOWNLOAD_JOIN_BUDGET + Duration::from_secs(1))
        .unwrap();

    assert_eq!(download_join_deadline(now, None), join_budget);
    assert_eq!(download_join_deadline(now, Some(later)), join_budget);
    assert_eq!(download_join_deadline(now, Some(sooner)), sooner);
}

/// The extracted join loop still elects a new leader when the old one
/// fails, and reports Found when the old one lands the entry (#620
/// refactor guard).
#[tokio::test]
async fn join_inflight_download_reclaims_on_failure_and_finds_on_success() {
    let dir = tempfile::tempdir().unwrap();
    let entry_dir = dir.path().join("entry");
    std::fs::create_dir_all(&entry_dir).unwrap();

    // Failure path: leader's guard drops without meta.json → Reclaimed.
    let map: Arc<RwLock<HashMap<String, Arc<Notify>>>> = Arc::new(RwLock::new(HashMap::new()));
    assert!(claim_download(&map, "k").await.is_none());
    let leader_guard = DownloadingGuard::new(map.clone(), "k".to_string());
    let notify = claim_download(&map, "k").await.unwrap();
    let waiter = tokio::spawn({
        let map = map.clone();
        let entry_dir = entry_dir.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            join_inflight_download(&map, "k", &entry_dir, notify, deadline).await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await; // let the waiter park
    drop(leader_guard);
    // Promptness is part of the contract: pre-#620 the loop held the map's
    // read guard across the Notify await, so waiters only proceeded at
    // deadline (10s here) instead of at the leader's guard drop.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("failed leader must wake the waiter promptly")
            .unwrap(),
        JoinOutcome::Reclaimed
    );
    assert!(
        map.read().await.contains_key("k"),
        "Reclaimed means the waiter now holds the claim"
    );
    map.write().await.clear();

    // Success path: leader writes meta.json before releasing → Found.
    assert!(claim_download(&map, "k").await.is_none());
    let leader_guard = DownloadingGuard::new(map.clone(), "k".to_string());
    let notify = claim_download(&map, "k").await.unwrap();
    let waiter = tokio::spawn({
        let map = map.clone();
        let entry_dir = entry_dir.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            join_inflight_download(&map, "k", &entry_dir, notify, deadline).await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    std::fs::write(entry_dir.join("meta.json"), "{}").unwrap();
    drop(leader_guard);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("successful leader must wake the waiter promptly")
            .unwrap(),
        JoinOutcome::Found
    );
    assert!(map.read().await.is_empty(), "claim fully released");
}

#[tokio::test]
async fn waiter_sees_meta_json_at_wake_on_leader_success() {
    // Leader success path: the leader writes meta.json BEFORE its guard
    // drops. A woken waiter must observe the file (-> found) and not need
    // to re-claim.
    let dir = tempfile::tempdir().unwrap();
    let entry_dir = dir.path().join("entry");
    std::fs::create_dir_all(&entry_dir).unwrap();
    let meta = entry_dir.join("meta.json");

    let map: Arc<RwLock<HashMap<String, Arc<Notify>>>> = Arc::new(RwLock::new(HashMap::new()));
    assert!(claim_download(&map, "k").await.is_none());
    let leader_guard = DownloadingGuard::new(map.clone(), "k".to_string());
    let notify = claim_download(&map, "k").await.unwrap();

    let waiter = tokio::spawn({
        let map = map.clone();
        let meta = meta.clone();
        async move {
            park_on_claim(&map, &notify, "k").await;
            meta.exists()
        }
    });

    tokio::time::sleep(Duration::from_millis(50)).await; // let the waiter park
    std::fs::write(&meta, "{}").unwrap(); // leader lands the entry...
    drop(leader_guard); // ...then releases the claim
    let found = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("waiter should wake when the leader's guard drops")
        .unwrap();
    assert!(found, "waiter must observe meta.json at wake");
    assert!(map.read().await.is_empty(), "claim fully released");
}

// ── Bounded request-frame reader (#216) ─────────────────────────

#[tokio::test]
async fn read_bounded_line_strips_and_handles_eof() {
    let data = b"hello\nwith-cr\r\n\nlast"; // LF, CRLF, empty line, unterminated
    let mut reader = BufReader::new(&data[..]);
    let mut buf = Vec::new();
    let r = |res: std::io::Result<Option<String>>| res.unwrap();
    assert_eq!(
        r(read_bounded_line(&mut reader, &mut buf).await).as_deref(),
        Some("hello")
    );
    assert_eq!(
        r(read_bounded_line(&mut reader, &mut buf).await).as_deref(),
        Some("with-cr")
    );
    assert_eq!(
        r(read_bounded_line(&mut reader, &mut buf).await).as_deref(),
        Some("")
    );
    assert_eq!(
        r(read_bounded_line(&mut reader, &mut buf).await).as_deref(),
        Some("last")
    );
    // Clean EOF.
    assert_eq!(r(read_bounded_line(&mut reader, &mut buf).await), None);
}

#[tokio::test]
async fn read_bounded_line_rejects_oversized_frame() {
    // A frame with no newline, larger than the cap, must be rejected
    // instead of buffered without limit.
    let big = vec![b'x'; MAX_REQUEST_FRAME_BYTES + 4096];
    let mut reader = BufReader::new(&big[..]);
    let mut buf = Vec::new();
    let err = read_bounded_line(&mut reader, &mut buf).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
}

#[tokio::test]
async fn request_read_refuses_frames_across_both_shutdown_boundaries() {
    let lifecycle = Arc::new(Lifecycle::default());
    lifecycle.start_drain();
    let read_was_polled = AtomicBool::new(false);
    let before_read = read_request_before_shutdown(&lifecycle, async {
        read_was_polled.store(true, Ordering::Relaxed);
        Ok::<_, std::io::Error>(Some("must-not-run".to_string()))
    })
    .await
    .unwrap();
    assert!(before_read.is_none(), "shutdown must skip the next read");
    assert!(
        !read_was_polled.load(Ordering::Relaxed),
        "a queued handler must not poll its request after shutdown"
    );

    let lifecycle = Arc::new(Lifecycle::default());
    let completed_during_shutdown = read_request_before_shutdown(&lifecycle, async {
        // Models another connection initiating shutdown while this handler
        // is parked in its request read.
        lifecycle.start_drain();
        Ok::<_, std::io::Error>(Some("late-frame".to_string()))
    })
    .await
    .unwrap();
    assert!(
        completed_during_shutdown.is_none(),
        "a frame completed after shutdown must not be dispatched"
    );
}

#[test]
fn a_shutdown_warns_only_about_hand_offs_left_unstored() {
    assert_eq!(publish_drain_warning(0), None);
    assert_eq!(
        publish_drain_warning(1).as_deref(),
        Some("publish worker stalled at shutdown; 1 queued hand-offs were not stored")
    );
}

/// A permanently failed upload retires its durable intent. The intent pins its
/// entry against eviction, so a kept one holds the store above its size limit
/// for as long as the remote refuses writes; retired, GC brings the store back
/// under the limit.
#[tokio::test]
async fn a_permanently_failed_upload_retires_its_intent_so_gc_holds_the_size_limit() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.max_size = 1;
    let key = test_cache_key("denied-upload");
    seed_store_entry(&config, &key, "serde", dir.path());
    // Only the store keeps the bytes (no source hardlink holds the blob).
    std::fs::remove_dir_all(dir.path().join(format!("{key}-src"))).unwrap();
    let job = persist_upload_job(
        &config,
        &UploadJob {
            key: key.clone(),
            entry_dir: String::new(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap();

    let daemon = Arc::new(Daemon::new(config.clone()));
    assert!(
        daemon.remote_backend.set(Arc::new(PutFailBackend)).is_ok(),
        "inject mock backend"
    );
    daemon.pending_uploads.write().await.insert(key.clone());
    let resp = tokio::time::timeout(Duration::from_secs(5), run_upload_job(&daemon, &job))
        .await
        .expect("a permanent upload refusal must finish without retrying");
    assert!(!resp.ok, "the remote refuses the PUT: {resp:?}");
    assert!(
        !upload_spool_path(&config, &key).exists(),
        "a terminal failure must retire the intent"
    );
    assert!(daemon.pending_uploads.read().await.is_empty());
    assert!(
        Store::open(&config).unwrap().contains(&key),
        "retiring an intent does not remove its local cache entry"
    );

    let store = Store::open(&config).unwrap();
    store.set_last_accessed_for_test(&key, "-1 hour");
    store.evict().unwrap();
    assert!(!store.contains(&key), "GC may now evict the entry");
    assert!(
        store.physical_size().unwrap() <= config.max_size,
        "the store is back under its size limit"
    );
}

#[tokio::test]
async fn enqueue_republishes_an_intent_retired_after_initial_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("retirement-race");
    seed_store_entry(&config, &key, "serde", dir.path());
    let job = persist_upload_job(
        &config,
        &UploadJob {
            key: key.clone(),
            entry_dir: String::new(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap();
    let daemon = Daemon::new(config.clone());
    daemon.pending_uploads.write().await.insert(key.clone());
    // A second handler reused the old intent, then waited while the worker
    // retired that intent and cleared its pending marker.
    let stale_job = persist_upload_job(&config, &job).unwrap();
    daemon.retire_upload_job(&key).await.unwrap();
    assert!(!upload_spool_path(&config, &key).exists());

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let resp = daemon.enqueue_upload_job(tx, stale_job).await;
    assert!(
        resp.ok,
        "a new upload may enqueue after retirement: {resp:?}"
    );
    let queued = rx.try_recv().expect("a new upload was queued");
    assert_eq!(queued.key, key);
    assert!(
        upload_spool_path(&config, &key).is_file(),
        "acknowledging the new upload must leave a durable intent"
    );
    assert!(daemon.pending_uploads.read().await.contains(&key));
}

#[tokio::test]
async fn enqueue_refuses_a_retired_intent_if_gc_has_removed_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("evicted-retirement-race");
    seed_store_entry(&config, &key, "serde", dir.path());
    let stale_job = persist_upload_job(
        &config,
        &UploadJob {
            key: key.clone(),
            entry_dir: String::new(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap();
    let daemon = Daemon::new(config.clone());
    daemon.retire_upload_job(&key).await.unwrap();
    Store::open(&config).unwrap().remove_entry(&key).unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let response = daemon.enqueue_upload_job(tx, stale_job).await;
    assert!(!response.ok, "an evicted entry cannot be re-published");
    assert!(
        response
            .error
            .unwrap()
            .contains("local cache entry missing")
    );
    assert!(rx.try_recv().is_err(), "an unreplayable job must not queue");
    assert!(!upload_spool_path(&config, &key).exists());
    assert!(daemon.pending_uploads.read().await.is_empty());
}

#[tokio::test]
async fn upload_retirement_waits_for_the_enqueue_guard() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let key = test_cache_key("serialized-retirement");
    seed_store_entry(&config, &key, "serde", dir.path());
    persist_upload_job(
        &config,
        &UploadJob {
            key: key.clone(),
            entry_dir: String::new(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap();
    let daemon = Arc::new(Daemon::new(config.clone()));
    let mut enqueue_guard = daemon.pending_uploads.write().await;
    enqueue_guard.insert(key.clone());
    let worker_daemon = daemon.clone();
    let worker_key = key.clone();
    let mut worker =
        tokio::spawn(async move { worker_daemon.retire_upload_job(&worker_key).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut worker)
            .await
            .is_err(),
        "retirement must wait until enqueue leaves its critical section"
    );
    assert!(upload_spool_path(&config, &key).is_file());
    assert!(enqueue_guard.contains(&key));
    drop(enqueue_guard);
    worker.await.unwrap().unwrap();
    assert!(!upload_spool_path(&config, &key).exists());
    assert!(daemon.pending_uploads.read().await.is_empty());
}

#[tokio::test]
async fn a_slow_upload_retirement_flush_does_not_block_other_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let mut jobs = Vec::new();
    for name in ["slow-retirement", "upload-during-flush"] {
        let key = test_cache_key(name);
        seed_store_entry(&config, &key, "serde", dir.path());
        jobs.push(
            persist_upload_job(
                &config,
                &UploadJob {
                    key,
                    entry_dir: String::new(),
                    crate_name: "serde".into(),
                    client_epoch: 0,
                    client_version: None,
                },
            )
            .unwrap(),
        );
    }
    let daemon = Arc::new(Daemon::new(config.clone()));
    let retired_key = jobs[0].key.clone();
    daemon
        .pending_uploads
        .write()
        .await
        .insert(retired_key.clone());
    let (flush_started_tx, flush_started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let worker_daemon = daemon.clone();
    let worker_key = retired_key.clone();
    let worker = tokio::spawn(async move {
        worker_daemon
            .retire_upload_job_with(&worker_key, move |parent| {
                flush_started_tx.send(()).unwrap();
                release_rx.recv().context("test flush release dropped")?;
                crate::atomic::fsync_dir(&parent).context("flushing upload spool removal")
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), flush_started_rx)
        .await
        .expect("retirement must reach its directory flush")
        .unwrap();
    assert!(!upload_spool_path(&config, &retired_key).exists());

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let next_job = jobs.pop().unwrap();
    let next_key = next_job.key.clone();
    let response = tokio::time::timeout(
        Duration::from_secs(1),
        daemon.enqueue_upload_job(tx, next_job),
    )
    .await;
    // Always release the simulated disk stall before asserting the result.
    release_tx.send(()).unwrap();
    worker.await.unwrap().unwrap();
    assert!(
        response
            .expect("another upload must enqueue while the flush is stalled")
            .ok
    );
    assert_eq!(rx.try_recv().unwrap().key, next_key);
    let pending = daemon.pending_uploads.read().await;
    assert!(!pending.contains(&retired_key));
    assert!(pending.contains(&next_key));
    assert!(upload_spool_path(&config, &next_key).is_file());
}

#[tokio::test]
async fn upload_retirement_reports_flush_errors_and_skips_already_missing_intents() {
    for exists in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let key = test_cache_key("retirement-flush-error");
        fs::create_dir_all(config.upload_spool_dir()).unwrap();
        if exists {
            fs::write(upload_spool_path(&config, &key), b"intent").unwrap();
        }
        let daemon = Daemon::new(config.clone());
        daemon.pending_uploads.write().await.insert(key.clone());
        let flushes = Arc::new(AtomicU64::new(0));
        let worker_flushes = flushes.clone();
        let result = daemon
            .retire_upload_job_with(&key, move |_| {
                worker_flushes.fetch_add(1, Ordering::Relaxed);
                anyhow::bail!("injected retirement flush failure")
            })
            .await;
        if exists {
            assert!(
                format!("{:#}", result.unwrap_err()).contains("injected retirement flush failure")
            );
            assert_eq!(flushes.load(Ordering::Relaxed), 1);
        } else {
            result.expect("a missing intent requires no flush");
            assert_eq!(flushes.load(Ordering::Relaxed), 0);
        }
        assert!(!upload_spool_path(&config, &key).exists());
        assert!(daemon.pending_uploads.read().await.is_empty());
    }
}

#[test]
fn upload_retry_backoff_grows_and_stays_bounded() {
    let delays: Vec<_> = (1..=7)
        .map(|attempt| upload_retry_delay(attempt, Duration::from_secs(5)).as_secs())
        .collect();
    assert_eq!(delays, [5, 10, 20, 40, 60, 60, 60]);
    assert_eq!(
        upload_retry_delay(u32::MAX, Duration::from_secs(5)),
        Duration::from_secs(60)
    );
    assert_eq!(upload_retry_delay(1, Duration::ZERO), Duration::ZERO);
}

struct BoundedRetryUploadBackend {
    attempts: AtomicU64,
    succeeds_at: u64,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for BoundedRetryUploadBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        let attempt = self.attempts.fetch_add(1, Ordering::Relaxed) + 1;
        if attempt == self.succeeds_at {
            return Ok(true);
        }
        RemoteDeadline::from_instant(Some(Instant::now())).check("repeated upload timeout")?;
        unreachable!()
    }
    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        panic!("upload must not download");
    }
    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        panic!("a failed HEAD must not reach PUT");
    }
    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        panic!("upload must not list");
    }
    fn describe(&self, key: &str) -> String {
        format!("retry-test://{key}")
    }
}

#[tokio::test]
async fn repeated_upload_failures_stop_at_the_configured_limit_and_release_gc_pins() {
    for (limit, succeeds_at) in [(1, 0), (3, 0), (3, 3), (3, 2)] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(BoundedRetryUploadBackend {
            attempts: AtomicU64::new(0),
            succeeds_at,
        });
        let mut daemon = resilience_test_daemon(dir.path(), backend.clone());
        daemon.config.remote_upload_max_attempts = limit;
        let daemon = Arc::new(daemon);
        let key = test_cache_key("bounded-retries");
        seed_store_entry(&daemon.config, &key, "serde", dir.path());
        let job = persist_upload_job(
            &daemon.config,
            &UploadJob {
                key: key.clone(),
                entry_dir: String::new(),
                crate_name: "serde".into(),
                client_epoch: 0,
                client_version: None,
            },
        )
        .unwrap();
        daemon.pending_uploads.write().await.insert(key.clone());
        let response = tokio::time::timeout(
            Duration::from_secs(2),
            run_upload_job_with_delay(&daemon, &job, Duration::ZERO),
        )
        .await
        .expect("failed upload must stop without waiting for remote recovery");
        assert_eq!(
            backend.attempts.load(Ordering::Relaxed),
            if succeeds_at == 0 {
                u64::from(limit)
            } else {
                succeeds_at
            }
        );
        assert_eq!(response.ok, succeeds_at != 0);
        if succeeds_at == 0 {
            let error = response.error.unwrap();
            assert!(error.starts_with("upload retry limit reached"), "{error}");
            assert!(!error.starts_with("retryable:"));
        }
        assert!(!upload_spool_path(&daemon.config, &key).exists());
        assert!(daemon.pending_uploads.read().await.is_empty());
        assert!(
            Store::open(&daemon.config).unwrap().contains(&key),
            "retry exhaustion keeps the local entry"
        );
    }
}

#[tokio::test]
async fn write_breaker_deferrals_do_not_spend_the_upload_attempt_limit() {
    let dir = tempfile::tempdir().unwrap();
    let backend = Arc::new(BoundedRetryUploadBackend {
        attempts: AtomicU64::new(0),
        succeeds_at: 1,
    });
    let mut daemon = resilience_test_daemon(dir.path(), backend.clone());
    daemon.config.remote_upload_max_attempts = 1;
    daemon.remote_breaker = Arc::new(RemoteBreaker::with_policy(1, Duration::from_secs(1)));
    let daemon = Arc::new(daemon);
    let key = test_cache_key("breaker-defers-upload");
    seed_store_entry(&daemon.config, &key, "serde", dir.path());
    let job = persist_upload_job(
        &daemon.config,
        &UploadJob {
            key: key.clone(),
            entry_dir: String::new(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap();
    daemon.pending_uploads.write().await.insert(key.clone());
    // Open the breaker only now: its one-second cooldown starts here, so a
    // setup slowed by a loaded machine (the store's first open) cannot use
    // it up before the worker first asks for a permit.
    daemon
        .remote_breaker
        .try_acquire(RemoteOperation::UploadPut)
        .unwrap()
        .failure(RemoteErrorClass::Transient, "test outage");
    let task_daemon = daemon.clone();
    let mut worker =
        tokio::spawn(
            async move { run_upload_job_with_delay(&task_daemon, &job, Duration::ZERO).await },
        );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut worker)
            .await
            .is_err()
    );
    assert_eq!(backend.attempts.load(Ordering::Relaxed), 0);
    assert!(upload_spool_path(&daemon.config, &key).is_file());
    let response = tokio::time::timeout(Duration::from_secs(3), worker)
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.ok,
        "recovery must get its first admitted attempt: {response:?}"
    );
    assert_eq!(backend.attempts.load(Ordering::Relaxed), 1);
    assert!(!upload_spool_path(&daemon.config, &key).exists());
    assert!(daemon.pending_uploads.read().await.is_empty());
}

#[tokio::test]
async fn daemon_applies_upload_memory_configuration_before_starting_put() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    config.remote_upload_memory_bytes = 2048;
    let key = test_cache_key("configured-upload-memory");
    seed_store_entry(&config, &key, "serde", dir.path());
    let store = Store::open(&config).unwrap();
    let path = store.entry_dir(&key).join("meta.json");
    let mut meta: crate::store::EntryMeta =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    meta.stderr = (0_u64..256)
        .map(|n| blake3::hash(&n.to_le_bytes()).to_hex().to_string())
        .collect();
    std::fs::write(path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let daemon = Arc::new(Daemon::new(config));
    daemon.set_remote_backend_for_test(Arc::new(PutFailBackend));
    let job = persist_upload_job(
        &daemon.config,
        &UploadJob {
            key,
            entry_dir: String::new(),
            crate_name: "serde".into(),
            client_epoch: 0,
            client_version: None,
        },
    )
    .unwrap();
    let response = daemon.do_upload(&job).await;
    let error = response.error.unwrap();
    assert!(
        error.contains("cache.remote_upload_memory_bytes"),
        "memory rejection must precede injected PUT failure: {error}"
    );
}

struct RetryableThenTerminalUploadBackend {
    heads: AtomicU64,
    first_failure: tokio::sync::Semaphore,
    deadline: bool,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for RetryableThenTerminalUploadBackend {
    async fn head(&self, _key: &str) -> Result<bool> {
        if self.heads.fetch_add(1, Ordering::Relaxed) == 0 {
            self.first_failure.add_permits(1);
            if self.deadline {
                RemoteDeadline::from_instant(Some(Instant::now())).check("upload HEAD")?;
            }
            let error = std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "temporary upload refusal",
            );
            return Err(error.into());
        }
        anyhow::bail!("terminal upload refusal")
    }

    async fn get(
        &self,
        _key: &str,
        _max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        panic!("upload test must not GET");
    }

    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        panic!("failed upload HEAD must not PUT");
    }

    async fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    fn describe(&self, key: &str) -> String {
        format!("upload-failure-sequence://test/{key}")
    }
}

#[tokio::test]
async fn retried_upload_keeps_its_intent_until_cancellation_or_a_terminal_outcome() {
    for (deadline, cancel) in [(false, true), (false, false), (true, true), (true, false)] {
        let dir = tempfile::tempdir().unwrap();
        let backend = Arc::new(RetryableThenTerminalUploadBackend {
            heads: AtomicU64::new(0),
            first_failure: tokio::sync::Semaphore::new(0),
            deadline,
        });
        let daemon = Arc::new(resilience_test_daemon(dir.path(), backend.clone()));
        let key = test_cache_key("retry-upload-retirement");
        seed_store_entry(&daemon.config, &key, "serde", dir.path());
        let job = persist_upload_job(
            &daemon.config,
            &UploadJob {
                key: key.clone(),
                entry_dir: String::new(),
                crate_name: "serde".into(),
                client_epoch: 0,
                client_version: None,
            },
        )
        .unwrap();
        daemon.pending_uploads.write().await.insert(key.clone());
        let worker_daemon = daemon.clone();
        let worker = tokio::spawn(async move { run_upload_job(&worker_daemon, &job).await });
        tokio::time::timeout(Duration::from_secs(2), backend.first_failure.acquire())
            .await
            .expect("the first upload attempt must start")
            .unwrap()
            .forget();
        assert!(upload_spool_path(&daemon.config, &key).is_file());
        assert!(daemon.pending_uploads.read().await.contains(&key));
        assert!(
            !worker.is_finished(),
            "a transient error must keep retrying"
        );

        if cancel {
            worker.abort();
            assert!(worker.await.unwrap_err().is_cancelled());
            assert!(
                upload_spool_path(&daemon.config, &key).is_file(),
                "shutdown during retry must preserve the intent for replay"
            );
        } else {
            let response = tokio::time::timeout(Duration::from_secs(10), worker)
                .await
                .expect("the second attempt must finish")
                .unwrap();
            assert!(!response.ok);
            assert!(response.error.unwrap().contains("terminal upload refusal"));
            assert_eq!(backend.heads.load(Ordering::Relaxed), 2);
            assert!(!upload_spool_path(&daemon.config, &key).exists());
            assert!(daemon.pending_uploads.read().await.is_empty());
        }
        assert!(Store::open(&daemon.config).unwrap().contains(&key));
    }
}

#[tokio::test]
async fn upload_workers_receive_while_another_job_is_stalled() {
    let (sender, receiver) = tokio::sync::mpsc::channel(8);
    let receiver = Arc::new(tokio::sync::Mutex::new(receiver));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let receiver = receiver.clone();
        let release = release.clone();
        let started = started_tx.clone();
        workers.push(tokio::spawn(async move {
            while let Some(job) = next_upload_job(&receiver).await {
                started.send(job.key).unwrap();
                release.acquire().await.unwrap().forget();
            }
        }));
    }
    drop(started_tx);
    for index in 0..8 {
        sender
            .send(UploadJob {
                key: index.to_string(),
                entry_dir: String::new(),
                crate_name: "serde".into(),
                client_epoch: 0,
                client_version: None,
            })
            .await
            .unwrap();
    }
    drop(sender);
    let mut seen = HashSet::new();
    for _ in 0..4 {
        let key = tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
            .await
            .expect("all four workers must receive before any upload completes")
            .unwrap();
        assert!(seen.insert(key));
    }
    assert!(
        receiver.try_lock().is_ok(),
        "uploads cannot retain the receiver lock"
    );
    release.add_permits(8);
    for worker in workers {
        tokio::time::timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap();
    }
    while let Some(key) = started_rx.recv().await {
        assert!(seen.insert(key));
    }
    assert_eq!(seen.len(), 8, "every queued job is processed exactly once");
    assert!(next_upload_job(&receiver).await.is_none());
}

#[test]
fn requested_age_gc_waits_for_an_automatic_sweep_and_keeps_its_policy() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    seed_store_entry(&config, "aged-entry", "serde", dir.path());
    let store = Store::open(&config).unwrap();
    store.remove_clone_for_test(&dir.path().join("aged-entry-src/libfoo.rlib"));
    store.set_last_accessed_for_test("aged-entry", "-48 hours");
    let held = store.acquire_gc_lock().unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        let daemon = Daemon::new(config);
        started_tx.send(()).unwrap();
        done_tx
            .send(daemon.handle_gc(&GcRequest::explicit_age(24)))
            .unwrap();
    });
    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(
        done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
        "explicit GC must wait for the automatic sweep"
    );
    drop(held);
    let response = done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    worker.join().unwrap();
    assert!(response.ok);
    assert!(!response.skipped);
    assert_eq!(response.gc.unwrap().mode, GcRequestMode::ExplicitAge);
    assert!(!store.contains("aged-entry"));
}

#[tokio::test]
async fn timed_out_gc_request_is_never_sent_again() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket = config.socket_path();
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let listener = bind_listener(&socket);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
            .await
            .unwrap();
        let stream = listener.accept().await.unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).await.unwrap();
        let request: Request = serde_json::from_str(&line).unwrap();
        assert!(matches!(request, Request::GcV2(_)));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), listener.accept())
                .await
                .is_err(),
            "accepted GC must not be retried or capability-probed again"
        );
        drop(stream);
    });
    let error = tokio::task::spawn_blocking(move || {
        send_gc_request_with_timeout(&config, Some(24), Duration::from_millis(75), || {
            panic!("an accepted GC request cannot start another daemon")
        })
    })
    .await
    .unwrap()
    .err()
    .expect("the daemon never replies to GC");
    assert!(format!("{error:#}").contains("request was not resent"));
    assert!(!error.is::<DaemonConnectionFailure>());
    server.await.unwrap();
    assert_eq!(GC_REQUEST_TIMEOUT, Duration::from_secs(60 * 60));
}

#[test]
fn an_unconnected_request_can_be_retried_safely() {
    let dir = tempfile::tempdir().unwrap();
    let error = send_request_with_timeout(
        &dir.path().join("missing.sock"),
        &Request::Health,
        Duration::from_secs(1),
    )
    .unwrap_err();
    assert!(error.is::<DaemonConnectionFailure>());
    assert_eq!(
        error.to_string(),
        "daemon connection failed before sending request"
    );
}

struct ReadOnlyConsumerBackend {
    inner: Arc<dyn crate::remote_backend::RemoteBackend>,
    writes: AtomicU64,
}

#[async_trait::async_trait]
impl crate::remote_backend::RemoteBackend for ReadOnlyConsumerBackend {
    async fn head(&self, key: &str) -> Result<bool> {
        self.inner.head(key).await
    }
    async fn get(
        &self,
        key: &str,
        max_bytes: Option<u64>,
    ) -> Result<Option<crate::remote_backend::GetObject>> {
        self.inner.get(key, max_bytes).await
    }
    async fn put(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("read-only consumer attempted a write")
    }
    async fn put_if_absent(
        &self,
        _key: &str,
        _body: bytes::Bytes,
        _content_type: Option<&str>,
    ) -> Result<crate::remote_backend::PutIfAbsentResult> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        anyhow::bail!("read-only consumer attempted a conditional write")
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix).await
    }
    fn describe(&self, key: &str) -> String {
        self.inner.describe(key)
    }
}

#[tokio::test]
async fn a_stopped_read_only_gcs_consumer_starts_for_reads_without_uploading() {
    assert_read_only_consumer_can_restore(true).await;
    assert_read_only_consumer_can_restore(false).await;
}

async fn assert_read_only_consumer_can_restore(daemon_readonly: bool) {
    let donor = tempfile::tempdir().unwrap();
    let consumer = tempfile::tempdir().unwrap();
    let mut config = test_config(consumer.path());
    let remote = crate::config::RemoteConfig {
        restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "amh/v1".into(),
        backend: crate::config::RemoteBackendConfig::Gcs(crate::config::GcsRemoteConfig {
            bucket: "consumer-fixture".into(),
            endpoint: None,
        }),
    };
    config.remote = Some(remote.clone());
    config.remote_readonly = true;
    config.prefetch_enabled = false;
    let key = test_cache_key("readonly-cold-restore");
    let donor_config = test_config(donor.path());
    seed_store_entry(&donor_config, &key, "serde", donor.path());
    let backend = test_remote_backend();
    crate::remote_layout::RemoteLayout::new(backend.as_ref(), &remote)
        .upload_entry_until(
            &key,
            "serde",
            &donor_config.store_dir().join(&key),
            &Store::open(&donor_config).unwrap().blobs_dir(),
            3,
            None,
        )
        .await
        .unwrap();
    let shard = crate::remote::Shard {
        version: 3,
        entries: vec![crate::remote::ShardEntry {
            cache_key: key.clone(),
            crate_name: "serde".into(),
            compile_time_ms: Some(1234),
            artifact_size: Some(5678),
        }],
    };
    put_test_object(
        &backend,
        &crate::remote::shard_object_key(&remote.prefix, "workspace", "abc"),
        &serde_json::to_vec(&shard).unwrap(),
    )
    .await;
    let backend = Arc::new(ReadOnlyConsumerBackend {
        inner: backend,
        writes: AtomicU64::new(0),
    });
    let mut daemon_config = config.clone();
    daemon_config.remote_readonly = daemon_readonly;
    let daemon = Arc::new(Daemon::new(daemon_config));
    daemon.set_remote_backend_for_test(backend.clone());
    daemon.signal_warming_complete();
    let socket = config.socket_path();
    assert!(
        !crate::transport::is_reachable(&socket),
        "consumer starts without a daemon"
    );
    let runtime = tokio::runtime::Handle::current();
    let server_daemon = daemon.clone();
    let starter_config = config.clone();
    let starter_calls = Arc::new(AtomicU64::new(0));
    let calls = starter_calls.clone();
    let (server_tx, server_rx) = std::sync::mpsc::channel();
    let client = tokio::task::spawn_blocking(move || {
        let request = || BuildStartedRequest {
            intent: kache_core::BuildIntent {
                identity_key: Some("id/readonly-fixture".into()),
                ..Default::default()
            },
            session_id: "readonly-fixture".into(),
            client_epoch: 0,
            client_version: None,
        };
        send_build_started_with(&config, request(), move || {
            calls.fetch_add(1, Ordering::SeqCst);
            let socket = starter_config.socket_path();
            std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
            let listener = bind_listener(&socket);
            let server = runtime.spawn(async move {
                accept_loop(
                    &listener,
                    &server_daemon,
                    &Arc::new(Lifecycle::default()),
                    None,
                    Duration::from_secs(1),
                    std::future::pending(),
                )
                .await;
            });
            server_tx.send(server).unwrap();
            Ok(true)
        });
        send_build_started_with(&config, request(), || {
            panic!("live daemon needs no startup probe")
        });
        let result =
            send_remote_check(&config, &key, &config.store_dir().join(&key), "serde", None)
                .expect("read-only consumers can ask the daemon for remote entries");
        assert!(result.found);
        let store = Store::open(&config).unwrap();
        assert!(store.contains(&key));
        send_upload_job(&config, &key, &store.entry_dir(&key), "serde").unwrap();
        assert!(load_upload_jobs(&config).unwrap().is_empty());
    });
    client.await.unwrap();
    {
        let plan = daemon.active_plan.lock().unwrap();
        let plan = plan.as_ref().expect("read-only session is still tracked");
        assert_eq!(
            plan.identity_key, None,
            "a writable daemon cannot auto-publish a read-only caller's identity"
        );
    }
    daemon.finalize_inactive_plan(0);
    assert!(daemon.active_plan.lock().unwrap().is_none());
    let restored_shard = daemon
        .download_planner_shard("workspace", "abc")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        restored_shard.entries, shard.entries,
        "read-only consumers still read planner shards"
    );
    let server = server_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    server.abort();
    assert_eq!(starter_calls.load(Ordering::SeqCst), 1);
    assert_eq!(backend.writes.load(Ordering::SeqCst), 0);
    assert_eq!(
        daemon
            .transfer_counters
            .uploads_completed
            .load(Ordering::Relaxed),
        0
    );
}

#[test]
fn an_auto_spawn_preserves_the_explicit_read_only_write_restriction() {
    let mut command = std::process::Command::new("kache");
    command.env("KACHE_REMOTE_READONLY", "1");
    strip_ambient_remote_env(&mut command);
    assert_eq!(
        command
            .get_envs()
            .find(|(name, _)| *name == "KACHE_REMOTE_READONLY")
            .unwrap()
            .1,
        Some(std::ffi::OsStr::new("1"))
    );
}

#[test]
fn a_local_only_build_hint_does_not_start_a_daemon() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    send_build_started_with(
        &config,
        BuildStartedRequest {
            intent: kache_core::BuildIntent::default(),
            session_id: "local".into(),
            client_epoch: 0,
            client_version: None,
        },
        || panic!("a local-only build must not start a remote daemon"),
    );
}

#[tokio::test]
async fn a_writable_build_hint_keeps_its_identity() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = test_config(dir.path());
    config.remote = Some(test_remote_config());
    let socket = config.socket_path();
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let listener = bind_listener(&socket);
    let server = tokio::spawn(async move {
        let stream = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("the writable build hint must reach the daemon")
            .unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).await.unwrap();
        let request: Request = serde_json::from_str(&line).unwrap();
        let Request::BuildStarted(request) = request else {
            panic!("expected build hint")
        };
        assert_eq!(request.intent.identity_key.as_deref(), Some("id/writer"));
    });
    tokio::task::spawn_blocking(move || {
        send_build_started_with(
            &config,
            BuildStartedRequest {
                intent: kache_core::BuildIntent {
                    identity_key: Some("id/writer".into()),
                    ..Default::default()
                },
                session_id: "writer".into(),
                client_epoch: 0,
                client_version: None,
            },
            || panic!("live daemon does not need startup"),
        )
    })
    .await
    .unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn async_daemon_transport_reads_the_actual_response() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket = config.socket_path();
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let listener = bind_listener(&socket);
    let daemon = Arc::new(Daemon::new(config));
    let server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
            .await
            .unwrap();
    });
    let line = format!("{}\n", serde_json::to_string(&Request::Health).unwrap());
    let response = tokio::time::timeout(
        Duration::from_secs(2),
        send_request_with_async_transport(&socket, line, Duration::from_secs(2)),
    )
    .await
    .unwrap()
    .unwrap();
    let response: Response = serde_json::from_str(&response).unwrap();
    assert!(response.ok);
    assert_eq!(response.health.unwrap().version, VERSION);
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn async_daemon_transport_marks_connection_failures_before_send() {
    let dir = tempfile::tempdir().unwrap();
    let line = format!("{}\n", serde_json::to_string(&Request::Health).unwrap());
    let error = send_request_with_async_transport(
        &dir.path().join("missing.sock"),
        line,
        Duration::from_secs(1),
    )
    .await
    .unwrap_err();
    assert!(error.is::<DaemonConnectionFailure>());
}

#[tokio::test]
async fn gc_retries_when_the_probed_daemon_disappears_before_send() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let socket = config.socket_path();
    std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
    let listener = bind_listener(&socket);
    let daemon = Arc::new(Daemon::new(config.clone()));
    let first_daemon = daemon.clone();
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let first_server = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap();
        // The connected stats probe can finish after the listener disappears.
        // Its response therefore proves that the next connect must be retried.
        drop(listener);
        handle_connection(stream, &first_daemon, &Arc::new(Lifecycle::default()))
            .await
            .unwrap();
        closed_tx.send(()).unwrap();
    });
    let runtime = tokio::runtime::Handle::current();
    let calls = Arc::new(AtomicU64::new(0));
    let starter_calls = calls.clone();
    let (server_tx, server_rx) = std::sync::mpsc::channel();
    let outcome = tokio::task::spawn_blocking(move || {
        send_gc_request_with_timeout(&config, Some(17), Duration::from_secs(2), || {
            starter_calls.fetch_add(1, Ordering::SeqCst);
            closed_rx.recv_timeout(Duration::from_secs(2))?;
            // Windows may still hold the old named-pipe instance while its
            // asynchronous close finishes. The old handler has exited above.
            #[cfg(windows)]
            let deadline = Instant::now() + Duration::from_secs(2);
            #[cfg(windows)]
            let listener = loop {
                match ListenerOptions::new()
                    .name(socket_name(&socket)?)
                    .create_tokio()
                {
                    Ok(listener) => break listener,
                    #[cfg(windows)]
                    Err(error)
                        if error.kind() == std::io::ErrorKind::PermissionDenied
                            && Instant::now() < deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            #[cfg(not(windows))]
            let listener = bind_listener(&socket);
            let daemon = daemon.clone();
            let server = runtime.spawn(async move {
                for _ in 0..2 {
                    let stream = listener.accept().await.unwrap();
                    handle_connection(stream, &daemon, &Arc::new(Lifecycle::default()))
                        .await
                        .unwrap();
                }
            });
            server_tx.send(server).unwrap();
            Ok(true)
        })
    })
    .await
    .unwrap()
    .expect("a pre-send connection failure safely restarts and retries GC");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!outcome.skipped);
    assert_eq!(outcome.breakdown.unwrap().mode, GcRequestMode::ExplicitAge);
    first_server.await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        server_rx.recv_timeout(Duration::from_secs(2)).unwrap(),
    )
    .await
    .unwrap()
    .unwrap();
}

#[test]
fn daemon_stats_include_rotated_events() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_config(dir.path());
    let log = config.event_log_path();
    let mut hit = events::BuildEvent::new_for_test("archived", events::EventResult::LocalHit);
    hit.ts = jiff::Timestamp::now() - jiff::SignedDuration::from_mins(10);
    for _ in 0..12 {
        events::log_event(&log, &hit).unwrap();
    }
    let max_size = std::fs::metadata(&log).unwrap().len() / 2;
    events::rotate_events_if_needed(
        &log,
        max_size,
        1,
        &config.cache_dir,
        events::ArchiveLimits::default(),
    )
    .unwrap();
    assert!(events::read_events(&log).unwrap().len() < 12);
    let miss = events::BuildEvent::new_for_test("live", events::EventResult::Miss);
    events::log_event(&log, &miss).unwrap();
    let daemon = Daemon::new(config);
    let request = StatsRequest {
        include_entries: false,
        include_summaries: false,
        sort_by: None,
        event_hours: Some(24),
        event_secs: None,
        client_epoch: 0,
        client_version: None,
    };
    let snapshot = daemon.handle_stats(&request).stats.unwrap();
    assert_eq!(snapshot.events.local_hits, 12);
    assert_eq!(snapshot.events.misses, 1);
}

/// Run `work` on a thread and fail the test if it has not finished in 20 s:
/// the hang these tests guard against must fail them, not stall the run.
#[cfg(windows)]
fn within_20s<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(work());
    });
    finished
        .recv_timeout(Duration::from_secs(20))
        .expect("the request hung on a stalled daemon pipe")
}

/// A daemon that stopped accepting: its only pipe instance is taken. A
/// fire-and-forget request gives up within its wait instead of holding the
/// wrapper until the pipe frees.
#[cfg(windows)]
#[test]
fn a_fire_and_forget_request_to_a_busy_pipe_gives_up_within_its_wait() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let _listener = ListenerOptions::new()
        .name(socket_name(&socket).unwrap())
        .create_sync()
        .expect("bind listener");
    let _first =
        crate::transport::connect_sync(&socket, Duration::from_millis(300)).expect("first client");

    let started = std::time::Instant::now();
    let result = within_20s(move || {
        send_line_fire_and_forget(&socket, "{}\n".to_owned(), Duration::from_millis(500))
    });
    let waited = started.elapsed();
    assert!(result.is_err(), "a busy pipe cannot take the request");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
}

/// A daemon that accepted the pipe but never reads it: a request larger than
/// the pipe's buffer cannot be written in full. Windows pipes have no send
/// timeout, so the wait bounds the whole hand-off.
#[cfg(windows)]
#[test]
fn a_fire_and_forget_request_to_a_daemon_that_never_reads_gives_up_within_its_wait() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let _listener = ListenerOptions::new()
        .name(socket_name(&socket).unwrap())
        .create_sync()
        .expect("bind listener");

    let line = format!("{}\n", "x".repeat(4 << 20));
    let started = std::time::Instant::now();
    let result =
        within_20s(move || send_line_fire_and_forget(&socket, line, Duration::from_millis(500)));
    let waited = started.elapsed();
    assert!(result.is_err(), "4 MiB cannot fit in a pipe nobody reads");
    assert!(waited < Duration::from_secs(5), "{waited:?}");
}

/// The same hand-off still delivers its line to a daemon that reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fire_and_forget_request_reaches_a_daemon_that_reads_it() {
    use tokio::io::AsyncBufReadExt;

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("daemon.sock");
    let listener = crate::transport::bind_daemon_listener(&socket)
        .await
        .unwrap()
        .unwrap();
    let line = format!("{{\"pad\":\"{}\"}}\n", "y".repeat(256 << 10));
    let expected = line.clone();
    let (release, held) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(20), async {
            let stream = listener.accept().await.expect("accept");
            #[cfg(windows)]
            let _discard = crate::transport::discard_pipe_writes_on_drop(&stream);
            let mut received = String::new();
            tokio::io::BufReader::new(&stream)
                .read_line(&mut received)
                .await
                .unwrap();
            held.await.unwrap();
            received
        })
        .await
        .expect("the fire-and-forget request was never delivered")
    });
    tokio::task::spawn_blocking(move || {
        send_line_fire_and_forget(&socket, line, Duration::from_secs(10))
    })
    .await
    .unwrap()
    .expect("send");
    release.send(()).unwrap();
    assert_eq!(reader.await.unwrap(), expected);
}

/// Measure the actual request, including creation and destruction of its
/// runtime, against a pipe whose only instance remains occupied.
#[cfg(windows)]
#[test]
fn a_busy_windows_request_honors_its_short_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("request-busy.sock");
    let _listener = ListenerOptions::new()
        .name(socket_name(&socket).unwrap())
        .create_sync()
        .unwrap();
    let _first = crate::transport::connect_sync(&socket, Duration::ZERO).unwrap();
    let started = Instant::now();
    let result = within_20s(move || {
        send_request_with_timeout(&socket, &Request::Health, Duration::from_millis(75))
    });
    assert!(result.is_err());
    assert!(started.elapsed() < Duration::from_millis(750));
}

/// Even a short write that fits in the kernel buffer must not escape into
/// interprocess's unbounded background flush when the peer never reads.
#[cfg(windows)]
#[test]
fn a_buffered_fire_and_forget_request_is_bounded_through_flush() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("buffered-write.sock");
    let _listener = ListenerOptions::new()
        .name(socket_name(&socket).unwrap())
        .create_sync()
        .unwrap();
    let started = Instant::now();
    let result = within_20s(move || {
        send_line_fire_and_forget(&socket, "{}\n".to_owned(), Duration::from_millis(500))
    });
    assert!(
        result.is_err(),
        "a peer that never reads cannot finish a flush"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

mod hash_warmup_tests {
    use super::*;
    use crate::cache_key::{FileFingerprint, FileHashLookup, HASH_SETTLE_NS, ObservedFingerprint};
    use std::sync::atomic::AtomicUsize;

    fn file(root: &Path, name: &str) -> HashFileRequest {
        HashFileRequest {
            path: root.join(name).to_string_lossy().into_owned(),
            size: 65_537,
            mtime_ns: 1,
            ctime_ns: 2,
            inode: 3,
            refs_id: None,
        }
    }

    fn observation(key: &FileHashCacheKey) -> ObservedFingerprint {
        ObservedFingerprint {
            fingerprint: key.fingerprint(),
            observed_ns: HASH_SETTLE_NS + 2,
        }
    }

    fn wait_state(daemon: &Daemon, predicate: impl Fn(&FileHashWarmupState) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut state = daemon.file_hash_warmup.state.lock().unwrap();
        while !predicate(&state) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "warmup worker did not reach its expected state"
            );
            state = daemon
                .file_hash_warmup
                .changed
                .wait_timeout(state, remaining)
                .unwrap()
                .0;
        }
    }

    fn stop(daemon: &Daemon) {
        daemon.file_hash_warmup.stop();
        wait_state(daemon, |state| !state.running);
        if let Some(worker) = daemon.file_hash_warmup.worker.lock().unwrap().take() {
            worker.join().unwrap();
        }
    }

    #[test]
    fn warmup_ack_and_health_do_not_wait_for_reads_and_duplicates_share_one_worker() {
        let root = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(root.path()));
        let request = file(root.path(), "first");
        let digest = test_cache_key("first");
        let (started, reads) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let count = Arc::new(AtomicUsize::new(0));
        let operations = count.clone();
        let hash = digest.clone();
        let first = daemon
            .file_hash_warmup
            .respond(
                std::slice::from_ref(&request),
                &daemon.file_hash_cache,
                move |_| {
                    let index = operations.fetch_add(1, Ordering::SeqCst);
                    started.send(std::thread::current().id()).unwrap();
                    if index == 0 {
                        blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                    }
                    Ok(Some(hash.clone()))
                },
            )
            .unwrap();
        assert_eq!(first, vec![FileHashCacheKey::from(&request).result(None)]);
        let worker = reads.recv_timeout(Duration::from_secs(5)).unwrap();
        let duplicate = daemon
            .file_hash_warmup
            .respond(
                &[request.clone(), request.clone()],
                &daemon.file_hash_cache,
                |_| panic!("a duplicate must not start another worker"),
            )
            .unwrap();
        assert!(
            duplicate
                .iter()
                .all(|result| result.hash.is_none() && result.error.is_none())
        );
        assert!(daemon.handle_request_sync(&Request::Health).ok);
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert_eq!(
            daemon.file_hash_warmup.state.lock().unwrap().pending.len(),
            1
        );
        release.send(()).unwrap();
        wait_state(&daemon, |state| state.pending.is_empty());
        assert!(
            daemon
                .file_hash_warmup
                .state
                .lock()
                .unwrap()
                .failed
                .is_empty()
        );
        assert!(
            daemon
                .file_hash_warmup
                .state
                .lock()
                .unwrap()
                .active
                .is_none()
        );
        let ready = daemon
            .file_hash_warmup
            .respond(
                std::slice::from_ref(&request),
                &daemon.file_hash_cache,
                |_| panic!("ready memory does not need another operation"),
            )
            .unwrap();
        assert_eq!(
            ready,
            vec![FileHashCacheKey::from(&request).result(Some(digest))]
        );
        let second = file(root.path(), "second");
        daemon
            .file_hash_warmup
            .respond(&[second], &daemon.file_hash_cache, |_| {
                panic!("the existing worker owns subsequent requests")
            })
            .unwrap();
        assert_eq!(reads.recv_timeout(Duration::from_secs(5)).unwrap(), worker);
        wait_state(&daemon, |state| state.pending.is_empty());
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert_eq!(daemon.file_hash_cache.lock().unwrap().len(), 2);
        stop(&daemon);
    }

    #[test]
    fn warmup_bounds_include_active_work_and_shutdown_discards_queued_items() {
        let root = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(root.path()));
        let (started, read) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let count = Arc::new(AtomicUsize::new(0));
        let operations = count.clone();
        let batch = |begin| {
            (begin..begin + 64)
                .map(|n| file(root.path(), &format!("input-{n}")))
                .collect::<Vec<_>>()
        };
        let first = batch(0);
        daemon
            .file_hash_warmup
            .respond(&first, &daemon.file_hash_cache, move |_| {
                operations.fetch_add(1, Ordering::SeqCst);
                started.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                Ok(Some(test_cache_key("ready")))
            })
            .unwrap();
        read.recv_timeout(Duration::from_secs(5)).unwrap();
        daemon
            .file_hash_warmup
            .respond(&batch(64), &daemon.file_hash_cache, |_| unreachable!())
            .unwrap();
        let saturated = daemon
            .file_hash_warmup
            .respond(&batch(128), &daemon.file_hash_cache, |_| unreachable!())
            .unwrap();
        assert_eq!(saturated.len(), 64);
        assert!(
            saturated
                .iter()
                .all(|result| result.hash.is_none() && result.error.is_none())
        );
        {
            let state = daemon.file_hash_warmup.state.lock().unwrap();
            assert_eq!(state.pending.len(), 128);
            assert_eq!(state.queue.len(), 127);
        }
        let too_many = (0..65)
            .map(|n| file(root.path(), &format!("oversized-{n}")))
            .collect::<Vec<_>>();
        assert!(
            daemon
                .file_hash_warmup
                .respond(&too_many, &daemon.file_hash_cache, |_| unreachable!())
                .is_err()
        );
        daemon.file_hash_warmup.stop();
        {
            let state = daemon.file_hash_warmup.state.lock().unwrap();
            assert!(state.queue.is_empty());
            assert_eq!(state.pending.len(), 1);
        }
        assert!(
            daemon
                .file_hash_warmup
                .respond(&first, &daemon.file_hash_cache, |_| unreachable!())
                .is_err()
        );
        release.send(()).unwrap();
        stop(&daemon);
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(
            daemon
                .file_hash_warmup
                .state
                .lock()
                .unwrap()
                .failed
                .is_empty()
        );
        assert!(
            daemon
                .file_hash_warmup
                .state
                .lock()
                .unwrap()
                .pending
                .is_empty()
        );
    }

    #[test]
    fn warmup_worker_errors_and_panics_clear_state_and_allow_retry() {
        for panics in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let daemon = Daemon::new(test_config(root.path()));
            let request = file(root.path(), "retry");
            let (started, reading) = mpsc::channel();
            let (release, blocked) = mpsc::channel();
            daemon
                .file_hash_warmup
                .respond(
                    &[request.clone(), file(root.path(), "queued")],
                    &daemon.file_hash_cache,
                    move |_| {
                        started.send(()).unwrap();
                        blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                        if panics {
                            panic!("injected worker failure");
                        }
                        anyhow::bail!("injected read error")
                    },
                )
                .unwrap();
            reading.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(daemon.file_hash_warmup.state.lock().unwrap().queue.len(), 1);
            release.send(()).unwrap();
            wait_state(&daemon, |state| !state.running);
            assert!(
                daemon
                    .file_hash_warmup
                    .state
                    .lock()
                    .unwrap()
                    .active
                    .is_none()
            );
            assert!(
                daemon
                    .file_hash_warmup
                    .state
                    .lock()
                    .unwrap()
                    .queue
                    .is_empty()
            );
            assert!(
                daemon
                    .file_hash_warmup
                    .state
                    .lock()
                    .unwrap()
                    .pending
                    .is_empty()
            );
            assert!(
                daemon
                    .file_hash_warmup
                    .respond(
                        std::slice::from_ref(&request),
                        &daemon.file_hash_cache,
                        |_| panic!("one-shot failure must return before retrying work")
                    )
                    .is_err()
            );
            assert!(
                daemon
                    .file_hash_warmup
                    .state
                    .lock()
                    .unwrap()
                    .failed
                    .is_empty()
            );
            let digest = test_cache_key("recovered");
            let hash = digest.clone();
            daemon
                .file_hash_warmup
                .respond(
                    std::slice::from_ref(&request),
                    &daemon.file_hash_cache,
                    move |_| Ok(Some(hash.clone())),
                )
                .unwrap();
            wait_state(&daemon, |state| state.pending.is_empty());
            assert_eq!(
                daemon
                    .file_hash_cache
                    .lock()
                    .unwrap()
                    .get(&FileHashCacheKey::from(&request)),
                Some(&digest)
            );
            stop(&daemon);
        }
    }

    #[test]
    fn warmup_failed_evidence_is_bounded_consumed_once_and_cleared_on_stop() {
        let root = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(root.path()));
        for n in 0..129 {
            daemon.file_hash_warmup.state.lock().unwrap().active = Some(FileHashCacheKey::from(
                &file(root.path(), &format!("failed-{n}")),
            ));
            daemon.file_hash_warmup.reset_worker(true);
        }
        let latest = file(root.path(), "failed-128");
        {
            let state = daemon.file_hash_warmup.state.lock().unwrap();
            assert_eq!(state.failed.len(), 128);
            assert!(state.failed.contains(&FileHashCacheKey::from(&latest)));
        }
        assert!(
            daemon
                .file_hash_warmup
                .respond(
                    std::slice::from_ref(&latest),
                    &daemon.file_hash_cache,
                    |_| unreachable!()
                )
                .is_err()
        );
        assert_eq!(
            daemon.file_hash_warmup.state.lock().unwrap().failed.len(),
            127
        );
        let active = FileHashCacheKey::from(&file(root.path(), "normal-stop"));
        daemon.file_hash_warmup.state.lock().unwrap().active = Some(active.clone());
        daemon.file_hash_warmup.reset_worker(false);
        assert!(
            !daemon
                .file_hash_warmup
                .state
                .lock()
                .unwrap()
                .failed
                .contains(&active)
        );
        daemon.file_hash_warmup.stop();
        daemon.file_hash_warmup.state.lock().unwrap().active = Some(active);
        daemon.file_hash_warmup.reset_worker(true);
        assert!(
            daemon
                .file_hash_warmup
                .state
                .lock()
                .unwrap()
                .failed
                .is_empty()
        );
    }

    #[test]
    fn warmup_ready_results_match_every_fingerprint_field_and_memory_stays_bounded() {
        let root = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(root.path()));
        let request = file(root.path(), "ready");
        let key = FileHashCacheKey::from(&request);
        let hash = test_cache_key("ready");
        daemon
            .file_hash_cache
            .lock()
            .unwrap()
            .insert(key.clone(), hash.clone());
        let mut changed = Vec::new();
        for field in 0..5 {
            let mut file = request.clone();
            match field {
                0 => file.path.push('x'),
                1 => file.size += 1,
                2 => file.mtime_ns += 1,
                3 => file.ctime_ns += 1,
                _ => file.inode += 1,
            }
            changed.push(file);
        }
        let response = daemon
            .file_hash_warmup
            .respond(&changed, &daemon.file_hash_cache, |_| Ok(None))
            .unwrap();
        assert!(response.iter().all(|result| result.hash.is_none()));
        wait_state(&daemon, |state| state.pending.is_empty());
        daemon
            .file_hash_cache
            .lock()
            .unwrap()
            .insert(key, "invalid".into());
        let invalid = daemon
            .file_hash_warmup
            .respond(
                std::slice::from_ref(&request),
                &daemon.file_hash_cache,
                |_| unreachable!(),
            )
            .unwrap();
        assert_eq!(invalid[0].hash, None);
        wait_state(&daemon, |state| state.pending.is_empty());
        stop(&daemon);
        // A new daemon gives this capacity control an accepting queue.
        let daemon = Daemon::new(test_config(root.path()));
        {
            let mut cache = daemon.file_hash_cache.lock().unwrap();
            for n in 0..4096 {
                cache.insert(
                    FileHashCacheKey::from(&file(root.path(), &format!("cached-{n}"))),
                    hash.clone(),
                );
            }
        }
        let value = hash.clone();
        daemon
            .file_hash_warmup
            .respond(&[request], &daemon.file_hash_cache, move |_| {
                Ok(Some(value.clone()))
            })
            .unwrap();
        wait_state(&daemon, |state| state.pending.is_empty());
        assert_eq!(daemon.file_hash_cache.lock().unwrap().len(), 1);
        stop(&daemon);
    }

    #[test]
    fn warmup_rejects_weak_invalid_and_async_only_requests() {
        let root = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(root.path()));
        let valid = file(root.path(), "valid");
        for field in 0..5 {
            let mut invalid = valid.clone();
            match field {
                0 => invalid.path = "relative".into(),
                1 => invalid.size = 0,
                2 => invalid.inode = 0,
                3 => invalid.mtime_ns = -1,
                _ => invalid.ctime_ns = 0,
            }
            assert!(hash_warmup_keys(&[invalid]).is_err());
        }
        let mut epoch = valid.clone();
        epoch.mtime_ns = 0;
        assert!(hash_warmup_keys(&[epoch]).is_ok());
        assert!(
            daemon
                .handle_hash_files_warmup(&HashFilesRequest {
                    files: vec![file(root.path(), "bad")]
                })
                .ok
        );
        let response = daemon.handle_request_sync(&Request::HashFilesWarmup(HashFilesRequest {
            files: vec![valid],
        }));
        assert!(!response.ok);
        assert!(response.error.unwrap().contains("async"));
        assert_eq!(HASH_WARMUP_TIMEOUT, Duration::from_millis(100));
        assert!(
            send_hash_files_warmup_request(
                &root.path().join("absent.sock"),
                vec![file(root.path(), "absent")]
            )
            .is_err()
        );
        assert!(
            send_hash_files_warmup_request(&root.path().join("absent.sock"), Vec::new())
                .unwrap()
                .is_empty()
        );
        stop(&daemon);
    }

    #[test]
    fn dropping_the_daemon_stops_its_idle_warmup_worker() {
        let root = tempfile::tempdir().unwrap();
        let daemon = Daemon::new(test_config(root.path()));
        daemon
            .file_hash_warmup
            .respond(
                &[file(root.path(), "input")],
                &daemon.file_hash_cache,
                |_| Ok(Some(test_cache_key("ready"))),
            )
            .unwrap();
        wait_state(&daemon, |state| state.pending.is_empty());
        let warmup = daemon.file_hash_warmup.clone();
        drop(daemon);
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut state = warmup.state.lock().unwrap();
        assert!(state.stopping);
        while state.running {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "idle warmup worker did not stop");
            state = warmup.changed.wait_timeout(state, remaining).unwrap().0;
        }
        assert!(state.queue.is_empty());
        assert!(state.pending.is_empty());
        assert!(state.active.is_none());
        drop(state);
        warmup
            .worker
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn warmup_response_requires_complete_matching_ready_or_pending_payloads() {
        let root = tempfile::tempdir().unwrap();
        let request = file(root.path(), "ready");
        let key = FileHashCacheKey::from(&request);
        let keys = [key.clone()];
        let digest = test_cache_key("ready");
        for result in [key.result(None), key.result(Some(digest.clone()))] {
            let json =
                serde_json::to_string(&Response::ok_hash_results(vec![result.clone()])).unwrap();
            assert_eq!(
                hash_warmup_results_from_response(&json, &keys).unwrap(),
                vec![result]
            );
        }
        for (ok, error) in [(true, Some("legacy error".to_owned())), (false, None)] {
            let mut response = Response::ok_hash_results(vec![key.result(Some(digest.clone()))]);
            response.ok = ok;
            response.error = error;
            let json = serde_json::to_string(&response).unwrap();
            assert!(hash_warmup_results_from_response(&json, &keys).is_err());
        }
        for response in [
            "{}",
            "{bad",
            "{\"ok\":true}",
            "{\"ok\":false,\"error\":\"unknown variant hash_files_warmup\"}",
            "{\"ok\":true,\"hash_results\":[]}",
        ] {
            assert!(
                hash_warmup_results_from_response(response, &keys).is_err(),
                "{response}"
            );
        }
        for field in 0..11 {
            let mut invalid = key.result(Some(digest.clone()));
            match field {
                0 => invalid.path.push('x'),
                1 => invalid.size += 1,
                2 => invalid.mtime_ns += 1,
                3 => invalid.ctime_ns += 1,
                4 => invalid.inode += 1,
                5 => invalid.error = Some("error".into()),
                6 => invalid.bytes_hashed = 1,
                7 => invalid.cache_hit = false,
                8 => invalid.hash = Some("invalid".into()),
                9 => invalid.hash = None,
                _ => {
                    invalid.hash = None;
                    invalid.bytes_hashed = 1;
                    invalid.cache_hit = false;
                }
            }
            let json = serde_json::to_string(&Response::ok_hash_results(vec![invalid])).unwrap();
            assert!(
                hash_warmup_results_from_response(&json, &keys).is_err(),
                "field {field}"
            );
        }
    }

    #[test]
    fn warmup_preparation_records_its_own_worker_trace_even_on_read_failure() {
        let root = tempfile::tempdir().unwrap();
        let traces = root.path().join("traces");
        let env = crate::invocation::InvocationEnv::from_parts(
            [("KACHE_PHASE_TRACE_DIR", traces.as_os_str())],
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        );
        let key = FileHashCacheKey::from(&file(root.path(), "missing-runtime.lib"));
        let config = test_config(root.path());
        let result =
            std::thread::spawn(move || prepare_hash_warmup(&config, &mut None, &key, &env))
                .join()
                .unwrap();
        assert!(result.is_err());
        let entries: Vec<_> = std::fs::read_dir(traces)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(entries.len(), 1);
        let trace: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&entries[0]).unwrap()).unwrap();
        assert_eq!(trace["kache_trace"]["scope"], "worker-thread");
        let events = trace["traceEvents"].as_array().unwrap();
        assert_eq!(events[0]["name"], "native-runtime-warmup");
        assert!(events.iter().any(|event| {
            event["name"] == "native_msvc_runtime_warmup"
                && event["cat"] == "native-runtime-warmup"
                && event["tid"] == events[0]["tid"]
        }));
    }

    #[test]
    fn warmup_preparation_revalidates_content_before_recording_or_publishing() {
        let root = tempfile::tempdir().unwrap();
        let key = FileHashCacheKey::from(&file(root.path(), "input"));
        let before = observation(&key);
        let digest = test_cache_key("read bytes");
        let records = std::cell::RefCell::new(Vec::new());
        let value = prepare_hash_warmup_with(
            &key,
            |_| Ok(before.clone()),
            |_| Ok(FileHashLookup::NeedsHash(key.fingerprint())),
            |_| Ok(digest.clone()),
            |fingerprint, hash| {
                records
                    .borrow_mut()
                    .push((fingerprint.clone(), hash.to_owned()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(value, Some(digest.clone()));
        assert_eq!(*records.borrow(), vec![(key.fingerprint(), digest.clone())]);
        assert_eq!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| Ok(FileHashLookup::Hit(digest.clone())),
                |_| panic!("a settled memo needs no read"),
                |_, _| panic!("a memo hit needs no record")
            )
            .unwrap(),
            Some(digest.clone())
        );
        assert_eq!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| Ok(FileHashLookup::Uncacheable),
                |_| Ok(digest.clone()),
                |_, _| panic!("uncacheable lookups cannot write a memo")
            )
            .unwrap(),
            Some(digest)
        );
        for field in 0..7 {
            let calls = std::cell::Cell::new(0);
            let mut after = before.clone();
            match field {
                0 => after.fingerprint.path.push('x'),
                1 => after.fingerprint.size += 1,
                2 => after.fingerprint.mtime_ns += 1,
                3 => after.fingerprint.ctime_ns += 1,
                4 => after.fingerprint.inode += 1,
                5 => after.observed_ns -= 1,
                _ => after.fingerprint.inode = 0,
            }
            assert_eq!(
                prepare_hash_warmup_with(
                    &key,
                    |_| {
                        let index = calls.get();
                        calls.set(index + 1);
                        Ok(if index == 0 {
                            before.clone()
                        } else {
                            after.clone()
                        })
                    },
                    |_| Ok(FileHashLookup::NeedsHash(key.fingerprint())),
                    |_| Ok(test_cache_key("bytes")),
                    |_, _| panic!("changed evidence must not publish a memo")
                )
                .unwrap(),
                None
            );
        }
    }

    #[test]
    fn warmup_preparation_refuses_unsettled_weak_changed_and_failed_inputs() {
        let root = tempfile::tempdir().unwrap();
        let key = FileHashCacheKey::from(&file(root.path(), "input"));
        let before = observation(&key);
        for mode in 0..3 {
            let mut expected = key.clone();
            let mut observed = before.clone();
            match mode {
                0 => observed.fingerprint.size += 1,
                1 => {
                    expected.inode = 0;
                    observed.fingerprint.inode = 0;
                }
                _ => observed.observed_ns -= 1,
            }
            assert_eq!(
                prepare_hash_warmup_with(
                    &expected,
                    |_| Ok(observed.clone()),
                    |_| panic!("ineligible evidence must not reach the store"),
                    |_| unreachable!(),
                    |_, _| unreachable!()
                )
                .unwrap(),
                None
            );
        }
        let mut changed = key.fingerprint();
        changed.size += 1;
        assert_eq!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| Ok(FileHashLookup::NeedsHash(changed)),
                |_| panic!("a changed lookup cannot be read"),
                |_, _| unreachable!()
            )
            .unwrap(),
            None
        );
        assert!(
            prepare_hash_warmup_with(
                &key,
                |_| anyhow::bail!("stat error"),
                |_| unreachable!(),
                |_| unreachable!(),
                |_, _| unreachable!()
            )
            .is_err()
        );
        assert!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| anyhow::bail!("lookup error"),
                |_| unreachable!(),
                |_, _| unreachable!()
            )
            .is_err()
        );
        assert!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| Ok(FileHashLookup::NeedsHash(key.fingerprint())),
                |_| anyhow::bail!("read error"),
                |_, _| unreachable!()
            )
            .is_err()
        );
        assert!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| Ok(FileHashLookup::Hit("invalid".into())),
                |_| unreachable!(),
                |_, _| unreachable!()
            )
            .is_err()
        );
        assert!(
            prepare_hash_warmup_with(
                &key,
                |_| Ok(before.clone()),
                |_| Ok(FileHashLookup::NeedsHash(key.fingerprint())),
                |_| Ok(test_cache_key("bytes")),
                |_, _| anyhow::bail!("record error")
            )
            .is_err()
        );
    }

    #[test]
    fn blocking_hash_publisher_does_not_remember_inputs_changed_after_read() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("input");
        std::fs::write(&path, b"before").unwrap();
        let (request, _) = hash_files_request(&path);
        let key = FileHashCacheKey::from(&request.files[0]);
        let digest = crate::cache_key::hash_file(&path).unwrap();
        let cache = Mutex::new(HashMap::new());
        remember_ready_file_hash(&cache, &key, &digest, true, |path| {
            std::fs::write(path, b"changed after the read")?;
            FileFingerprint::from_path(path)
        });
        assert!(cache.lock().unwrap().is_empty());
        remember_ready_file_hash(&cache, &key, &digest, false, |_| {
            panic!("unsettled data cannot be published")
        });
        remember_ready_file_hash(&cache, &key, &digest, true, |_| {
            anyhow::bail!("stat failed")
        });
        assert!(cache.lock().unwrap().is_empty());
        for field in 0..5 {
            let mut changed = key.fingerprint();
            match field {
                0 => changed.path.push('x'),
                1 => changed.size += 1,
                2 => changed.mtime_ns += 1,
                3 => changed.ctime_ns += 1,
                _ => changed.inode += 1,
            }
            remember_ready_file_hash(&cache, &key, &digest, true, |_| Ok(changed));
            assert!(cache.lock().unwrap().is_empty());
        }
        remember_ready_file_hash(&cache, &key, &digest, true, |_| Ok(key.fingerprint()));
        assert_eq!(cache.lock().unwrap().get(&key), Some(&digest));
        {
            let mut cache = cache.lock().unwrap();
            cache.clear();
            for n in 0..4096 {
                cache.insert(
                    FileHashCacheKey::from(&file(root.path(), &format!("cached-{n}"))),
                    digest.clone(),
                );
            }
        }
        remember_ready_file_hash(&cache, &key, &digest, true, |_| Ok(key.fingerprint()));
        assert_eq!(cache.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn warmup_async_dispatch_returns_ready_memory_without_a_worker() {
        let root = tempfile::tempdir().unwrap();
        let config = test_config(root.path());
        let socket = config.socket_path();
        std::fs::create_dir_all(socket.parent().unwrap()).unwrap();
        let daemon = Arc::new(Daemon::new(config));
        let request = file(root.path(), "ready");
        let key = FileHashCacheKey::from(&request);
        let digest = test_cache_key("ready");
        daemon
            .file_hash_cache
            .lock()
            .unwrap()
            .insert(key.clone(), digest.clone());
        let response = one_shot_request(
            &daemon,
            &socket,
            &Request::HashFilesWarmup(HashFilesRequest {
                files: vec![request],
            }),
        )
        .await;
        assert!(response.ok);
        assert_eq!(
            response.hash_results.unwrap(),
            vec![key.result(Some(digest))]
        );
        assert!(!daemon.file_hash_warmup.state.lock().unwrap().running);
    }

    #[test]
    fn real_warmup_reuses_its_store_and_persistent_hashes() {
        let root = tempfile::tempdir().unwrap();
        let paths = [
            root.path().join("first.lib"),
            root.path().join("second.lib"),
        ];
        for (index, path) in paths.iter().enumerate() {
            std::fs::write(path, vec![index as u8; 65_537]).unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut requests = Vec::new();
        for path in &paths {
            loop {
                let observed = ObservedFingerprint::from_path(path).unwrap();
                if observed.settled() {
                    break;
                }
                assert!(Instant::now() < deadline, "fixture inputs did not settle");
                std::thread::sleep(Duration::from_millis(10));
            }
            requests.push(hash_files_request(path).0.files.remove(0));
        }
        let daemon = Daemon::new(test_config(root.path()));
        for request in &requests {
            let response = daemon.handle_hash_files_warmup(&HashFilesRequest {
                files: vec![request.clone()],
            });
            assert_eq!(response.hash_results.unwrap()[0].hash, None);
            wait_state(&daemon, |state| state.pending.is_empty());
            let expected = crate::cache_key::hash_file(Path::new(&request.path)).unwrap();
            let ready = daemon.handle_hash_files_warmup(&HashFilesRequest {
                files: vec![request.clone()],
            });
            assert_eq!(
                ready.hash_results.unwrap(),
                vec![FileHashCacheKey::from(request).result(Some(expected.clone()))]
            );
            daemon.with_store(|store| {
                assert!(matches!(store.file_hash_lookup(Path::new(&request.path)), FileHashLookup::Hit(hash) if hash == expected));
                Ok(())
            }).unwrap();
        }
        daemon.file_hash_cache.lock().unwrap().clear();
        daemon.handle_hash_files_warmup(&HashFilesRequest {
            files: vec![requests[0].clone()],
        });
        wait_state(&daemon, |state| state.pending.is_empty());
        assert!(
            daemon
                .file_hash_cache
                .lock()
                .unwrap()
                .contains_key(&FileHashCacheKey::from(&requests[0]))
        );
        stop(&daemon);
    }
}

/// The heartbeat's state write (a temporary file that is fsynced, then
/// renamed) runs on the blocking pool: on a runtime of one worker, a beat
/// stuck for 1.5 s must not delay another task's 50 ms timer. Inline, the
/// stuck beat held the only worker and the timer woke 1.5 s late. A stop
/// waits for the beat in progress, so the state write cannot land after the
/// heartbeat has returned.
#[test]
fn heartbeat_file_work_never_holds_a_runtime_worker() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        let stop = Arc::new(Notify::new());
        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));
        let (beat_started, beat_finished) = (Arc::clone(&started), Arc::clone(&finished));
        let heartbeat = tokio::spawn(run_heartbeat(
            Duration::from_millis(20),
            Arc::clone(&stop),
            move || {
                beat_started.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(1500));
                beat_finished.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        ));
        let deadline = Instant::now() + Duration::from_secs(10);
        while started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "the heartbeat never beat");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let asked = Instant::now();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let late = asked.elapsed();
        stop.notify_one();
        tokio::time::timeout(Duration::from_secs(10), heartbeat)
            .await
            .expect("a stop ends the heartbeat")
            .expect("the heartbeat does not panic");
        assert!(
            late < Duration::from_millis(1000),
            "a stuck beat held the runtime's only worker: a 50 ms sleep took {late:?}"
        );
        assert_eq!(
            started.load(Ordering::SeqCst),
            finished.load(Ordering::SeqCst),
            "the heartbeat returned while a beat's state write was still running"
        );
    });
}
