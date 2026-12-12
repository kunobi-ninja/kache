//! Kache policy adapter for the shared exclusive replacement transaction.
use super::*;
use kunobi_daemon::{
    ProcessLock,
    replacement::{self, Budgets, Driver, Mode, Progress, Step},
};

pub(super) fn ensure(config: &Config, force: bool) -> Result<bool> {
    Ok(ensure_outcome(config, force)?.is_ready())
}

/// What [`ensure_outcome`] found or did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ensured {
    /// A ready daemon was already running; its version when it said.
    AlreadyRunning(Option<String>),
    /// This call started or replaced the daemon, and it is ready.
    Started,
    /// Another process owns startup. The compiler client can proceed locally.
    StartingElsewhere,
    /// No daemon became ready in time.
    TimedOut,
}

impl Ensured {
    pub fn is_ready(&self) -> bool {
        matches!(self, Ensured::Started | Ensured::AlreadyRunning(_))
    }
}

/// What a finished replacement transaction means for the caller. Another
/// process can start the daemon between the first probe and taking the
/// coordinator lock; the locked recheck then changes nothing, and that
/// daemon was already running. `version` asks it which release it is.
fn ensured_after_replacement(
    outcome: replacement::Outcome,
    version: impl FnOnce() -> Option<String>,
) -> Ensured {
    match outcome {
        replacement::Outcome::Unchanged => {
            Ensured::AlreadyRunning(version().filter(|version| !version.is_empty()))
        }
        _ => Ensured::Started,
    }
}

pub(super) fn ensure_outcome(config: &Config, force: bool) -> Result<Ensured> {
    ensure_with_lock(config, force, true)
}

pub(super) fn start_for_compiler(config: &Config) -> Result<Ensured> {
    ensure_with_lock(config, false, false)
}

fn ensure_with_lock(config: &Config, force: bool, wait_for_starter: bool) -> Result<Ensured> {
    // Fail before starting a daemon that could never bind its sockets. The
    // control endpoint's path is derived from the socket's, so check both.
    let socket = config.available_socket_path()?;
    for endpoint in [&socket, &super::lifecycle_control::endpoint(config)] {
        if let Some(problem) = crate::transport::socket_path_problem(endpoint) {
            anyhow::bail!(problem);
        }
    }
    let deadline = Instant::now() + DAEMON_START_TIMEOUT;
    if !force && let Some(health) = current(config, deadline)? {
        return Ok(Ensured::AlreadyRunning(
            (!health.version.is_empty()).then_some(health.version),
        ));
    }
    // A client with an empty credential chain never spawns the shared daemon,
    // explicitly or implicitly: the daemon would run anonymously and skip
    // every later credentialed client's uploads. The client runs in-process
    // instead. A running daemon is still used above; only the spawn is
    // skipped. Explicit commands (`daemon start`, `restart`) add their own
    // loud error before calling; this stays silent because the wrapper calls
    // it on every compile.
    if super::client_credential_chain_empty(config) {
        tracing::debug!(
            "not starting a shared daemon: the S3 credential chain is empty; \
             running in-process instead"
        );
        return Ok(Ensured::TimedOut);
    }
    super::prepare_daemon_socket_dir(config, &socket)?;
    let start_lock = socket.with_extension("lock");
    let lock = if wait_for_starter {
        let Some(lock) = kunobi_daemon::readiness::wait_until(deadline, |_| {
            ProcessLock::try_acquire(&start_lock)
        })?
        else {
            return Ok(Ensured::TimedOut);
        };
        lock
    } else {
        let Some(lock) = ProcessLock::try_acquire(&start_lock)? else {
            return Ok(Ensured::StartingElsewhere);
        };
        lock
    };
    let mut driver = KacheReplacement {
        config,
        force,
        child: None,
        executable: None,
        stopping: false,
        retiring_pid: None,
        log_start: None,
    };
    match replacement::run(
        &lock,
        Mode::Exclusive,
        Budgets::new(DAEMON_START_TIMEOUT, Some(Duration::from_secs(35))),
        &mut driver,
    ) {
        Ok(outcome) => Ok(ensured_after_replacement(outcome, || {
            current(config, Instant::now() + Duration::from_secs(2))
                .ok()
                .flatten()
                .map(|health| health.version)
        })),
        Err(error) if matches!(error.reason, replacement::Reason::Deadline) => {
            Ok(Ensured::TimedOut)
        }
        Err(error) => Err(anyhow::anyhow!(error.to_string())),
    }
}

/// Legacy readiness adapter. New lifecycle control uses its own identity proof;
/// this response remains necessary while older Kache daemons are supported.
enum ObservedOwner {
    Ready(DaemonHealth),
    Pending,
    AbsentOrOutdated,
}

pub(super) fn current(config: &Config, deadline: Instant) -> Result<Option<DaemonHealth>> {
    Ok(match observe(config, deadline)? {
        ObservedOwner::Ready(health) => Some(health),
        ObservedOwner::Pending | ObservedOwner::AbsentOrOutdated => None,
    })
}

fn observe(config: &Config, deadline: Instant) -> Result<ObservedOwner> {
    match lifecycle_control::health(config, deadline) {
        Ok(Some(health)) => {
            if client_version_is_newer(VERSION, &health.build) {
                return Ok(ObservedOwner::AbsentOrOutdated);
            }
            return Ok(if health.ready && !health.draining {
                ObservedOwner::Ready(DaemonHealth {
                    version: health.build,
                    build_epoch: health.revision,
                    remote_readonly: None,
                    remote_anonymous: None,
                })
            } else {
                ObservedOwner::Pending
            });
        }
        Ok(None) => {
            if let Some(health) = current_socket(&config.socket_path(), deadline)? {
                return Ok(ObservedOwner::Ready(health));
            }
        }
        Err(error) if transient(&error) => {}
        Err(error) => return Err(error),
    }
    // This legacy record plus a held lock permits waiting, never claiming ready.
    Ok(if starting_daemon_epoch(config).is_some() {
        ObservedOwner::Pending
    } else {
        ObservedOwner::AbsentOrOutdated
    })
}

pub(super) fn current_socket(socket: &Path, deadline: Instant) -> Result<Option<DaemonHealth>> {
    let timeout = deadline
        .saturating_duration_since(Instant::now())
        .min(Duration::from_secs(2));
    if timeout.is_zero() {
        return Ok(None);
    }
    let response =
        match lifecycle_control::legacy_request(socket, &Request::Health, Instant::now() + timeout)
        {
            Ok(response) => response,
            Err(error) if !transient(&error) => return Err(error),
            Err(_) => return Ok(None),
        };
    let response: Response = serde_json::from_str(&response)?;
    let Some(health) = response.health.filter(|_| response.ok) else {
        return Ok(None);
    };
    Ok((!client_version_is_newer(VERSION, &health.version)).then_some(health))
}

struct KacheReplacement<'a> {
    config: &'a Config,
    force: bool,
    /// The candidate this run started. Dropping it leaves the daemon running
    /// and reaps it once it exits: a timeout does not prove that the child
    /// stopped, and its process lock and next live probe stay authoritative.
    child: Option<kunobi_daemon::launch::DaemonChild>,
    executable: Option<PathBuf>,
    stopping: bool,
    retiring_pid: Option<u32>,
    /// The daemon log and its length when the candidate was started, so a
    /// candidate that dies early can be reported with what it wrote.
    log_start: Option<(PathBuf, u64)>,
}

struct ReadinessProbe<'a>(&'a Config);

impl kunobi_daemon::selection::Evidence for ReadinessProbe<'_> {
    type Proof = DaemonHealth;
    type Error = anyhow::Error;

    fn committed(&mut self) -> Result<bool> {
        Ok(false)
    }

    fn probe(&mut self, deadline: Instant) -> Result<Option<Self::Proof>> {
        current(self.0, deadline)
    }
}
impl Driver for KacheReplacement<'_> {
    type Error = anyhow::Error;
    fn perform(&mut self, step: Step, deadline: Option<Instant>) -> Result<Progress> {
        let config = self.config;
        let socket = config.socket_path();
        let deadline = deadline.context("kache replacement requires an explicit phase budget")?;
        match step {
            Step::Recheck => {
                if !self.force {
                    match observe(config, deadline)? {
                        ObservedOwner::Ready(_) => return Ok(Progress::Unchanged),
                        ObservedOwner::Pending => return Ok(Progress::Pending),
                        ObservedOwner::AbsentOrOutdated => {}
                    }
                }
            }
            Step::Prepare => {
                self.executable = Some(replacement_executable()?);
                std::fs::metadata(self.executable.as_ref().unwrap())
                    .context("reading replacement executable")?;
            }
            Step::Drain => {
                if !self.stopping {
                    if daemon_run_lock_is_held(&socket)? {
                        // The daemon owns persistence and its allowed cancellation
                        // policy. Never kill it merely because readiness is slow.
                        match lifecycle_control::request(
                            config,
                            kunobi_daemon::wire::operation::DRAIN,
                            deadline,
                        ) {
                            Ok(Some(proof)) => self.retiring_pid = Some(proof.process_id),
                            Ok(None) => {
                                // A legacy record is only a waiting hint. It never
                                // authorizes signalling that PID.
                                self.retiring_pid =
                                    read_daemon_state(&socket).map(|state| state.pid);
                                let _ = lifecycle_control::legacy_request(
                                    &socket,
                                    &Request::Shutdown,
                                    deadline,
                                );
                            }
                            Err(error) if transient(&error) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    self.stopping = true;
                }
                if daemon_run_lock_is_held(&socket)?
                    || self.retiring_pid.is_some_and(process_is_alive)
                {
                    return Ok(Progress::Pending);
                }
            }
            Step::Start => {
                // A service manager may already have restarted after the drain.
                match observe(config, deadline)? {
                    ObservedOwner::Ready(_) | ObservedOwner::Pending => return Ok(Progress::Done),
                    ObservedOwner::AbsentOrOutdated => {}
                }
                let managed = crate::service::manages_instance_until(config, deadline)?;
                if Instant::now() >= deadline {
                    return Ok(Progress::Pending);
                }
                if managed {
                    anyhow::ensure!(
                        crate::service::kickstart(deadline)?,
                        "installed service disappeared during replacement"
                    );
                } else {
                    let log = socket.with_extension("log");
                    rotate_daemon_log_if_large(&log);
                    let written = std::fs::metadata(&log).map_or(0, |meta| meta.len());
                    self.log_start = Some((log.clone(), written));
                    let stderr = || {
                        std::fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&log)
                            .map(kunobi_daemon::launch::DaemonOutput::File)
                            .unwrap_or(kunobi_daemon::launch::DaemonOutput::Null)
                    };
                    warn_if_remote_is_env_only(config);
                    self.child = Some(spawn_daemon(
                        self.executable.as_ref().unwrap(),
                        deadline,
                        stderr,
                    )?);
                }
            }
            Step::Verify | Step::Validate => {
                if let Some(child) = &mut self.child
                    && let Some(exit) = child.try_wait()?
                {
                    anyhow::ensure!(
                        exit.success(),
                        "{}",
                        candidate_exit_message(exit, self.log_start.as_ref())
                    );
                    self.child = None; // A concurrent service owner may have won.
                }
                if step == Step::Verify
                    && let Some(channel) =
                        self.child.as_mut().and_then(|child| child.take_readiness())
                {
                    use kunobi_daemon::readiness::channel::{NotReady, Signaled, SignaledError};
                    use kunobi_daemon::selection::{Budget, Selection, await_selection};
                    let mut evidence =
                        Signaled::new(ReadinessProbe(config), channel, DAEMON_START_TIMEOUT);
                    match await_selection(
                        Budget::new(
                            deadline.saturating_duration_since(Instant::now()),
                            Duration::ZERO,
                        ),
                        &mut evidence,
                    ) {
                        Ok(Selection::Current(_)) => return Ok(Progress::Done),
                        Err(SignaledError::Evidence(error)) => return Err(error),
                        Err(SignaledError::NotReady(NotReady::Malformed)) => {
                            anyhow::bail!("daemon sent a malformed readiness notification")
                        }
                        // Recheck the child's exit and a possible winning service
                        // owner on the next round. The original deadline still applies.
                        _ => return Ok(Progress::Pending),
                    }
                }
                if current(config, deadline)?.is_none() {
                    if step == Step::Verify {
                        return Ok(Progress::Pending);
                    }
                    anyhow::bail!("daemon lost readiness before activation");
                }
            }
            Step::Commit => {}
            _ => anyhow::bail!("unsupported daemon replacement step {step:?}"),
        }
        Ok(Progress::Done)
    }
}

/// The binary a new daemon runs: this one.
///
/// Not in unit tests. There this is the libtest harness, which takes
/// `daemon run` as test name filters: the "daemon" ran every test matching
/// them in the background, detached, and one that never finished kept it
/// alive for good.
fn replacement_executable() -> Result<PathBuf> {
    if cfg!(test) {
        anyhow::bail!("unit tests never start the test binary as a daemon");
    }
    std::env::current_exe().context("locating replacement executable")
}

pub(super) fn transient(error: &anyhow::Error) -> bool {
    if let Some(control) = error.downcast_ref::<kunobi_daemon::client::RequestError>() {
        return control.is_transient();
    }
    error.chain().any(|error| {
        matches!(
            error.downcast_ref::<kunobi_daemon::local::ConnectError>(),
            Some(kunobi_daemon::local::ConnectError::ConnectTimeout)
        ) || error.downcast_ref::<std::io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                std::io::ErrorKind::NotFound
                    | std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::WouldBlock
            )
        })
    })
}

/// Enough of the daemon log to hold its fatal error, without flooding the terminal.
const EXIT_LOG_TAIL_BYTES: u64 = 2048;

/// What `kache daemon start` reports when the new daemon exits before it is
/// ready. The exit status alone does not say why; the daemon writes its fatal
/// error to its log, so the lines it wrote since it was started are included.
fn candidate_exit_message(exit: impl std::fmt::Display, log: Option<&(PathBuf, u64)>) -> String {
    let mut message = format!("daemon candidate exited before readiness: {exit}");
    if let Some((path, start)) = log
        && let Some(written) = written_since(path, *start)
    {
        message.push_str(&format!("\n{}:", path.display()));
        for line in written.lines() {
            message.push_str(&format!("\n  {line}"));
        }
    }
    message
}

/// The text appended to `path` after `start` bytes, at most
/// [`EXIT_LOG_TAIL_BYTES`] of it. A cut that lands mid-line drops that partial
/// line. `None` when nothing was written or the log cannot be read.
fn written_since(path: &Path, start: u64) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len <= start {
        return None;
    }
    let from = start.max(len - EXIT_LOG_TAIL_BYTES.min(len));
    file.seek(SeekFrom::Start(from)).ok()?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).ok()?;
    let mut text = String::from_utf8_lossy(&bytes).into_owned();
    if from > start
        && let Some(newline) = text.find('\n')
    {
        text.drain(..=newline);
    }
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture_config(root: &Path) -> Config {
        let config = super::super::tests::test_config(root);
        prepare_daemon_socket_dir(&config, &config.socket_path()).unwrap();
        config
    }

    /// A daemon another process started while this one waited for the
    /// coordinator lock was already running; this call started nothing.
    #[test]
    fn an_unchanged_replacement_reports_the_running_daemon() {
        use replacement::Outcome;
        assert_eq!(
            ensured_after_replacement(Outcome::Unchanged, || Some("1.2.3".into())),
            Ensured::AlreadyRunning(Some("1.2.3".into()))
        );
        assert_eq!(
            ensured_after_replacement(Outcome::Unchanged, || Some(String::new())),
            Ensured::AlreadyRunning(None)
        );
        assert_eq!(
            ensured_after_replacement(Outcome::Unchanged, || None),
            Ensured::AlreadyRunning(None)
        );
        for started in [Outcome::Complete, Outcome::RetirementPending] {
            assert_eq!(
                ensured_after_replacement(started, || panic!("not asked")),
                Ensured::Started
            );
        }
    }

    #[test]
    fn control_failures_keep_the_shared_clients_retry_decision() {
        use kunobi_daemon::{client::RequestError, local::ConnectError, peer::Rejected};
        let unavailable =
            anyhow::Error::from(RequestError::Unavailable(ConnectError::ConnectTimeout))
                .context("observing lifecycle");
        assert!(transient(&unavailable));
        for failure in [
            RequestError::Peer(Rejected::OtherUser),
            RequestError::Credentials(std::io::ErrorKind::TimedOut.into()),
            RequestError::Protocol(std::io::ErrorKind::UnexpectedEof.into()),
            RequestError::Protocol(std::io::ErrorKind::ConnectionReset.into()),
            RequestError::Unavailable(ConnectError::PermissionDenied),
            RequestError::Unavailable(ConnectError::Failed(std::io::ErrorKind::InvalidInput)),
            RequestError::Late,
        ] {
            let error = anyhow::Error::from(failure).context("observing lifecycle");
            assert!(!transient(&error), "{error:?} must remain terminal");
        }
        assert!(
            transient(&anyhow::Error::from(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof,
            ))),
            "legacy connection closure remains retryable"
        );
    }

    #[test]
    fn unit_tests_never_start_the_test_binary_as_a_daemon() {
        let error = replacement_executable().unwrap_err().to_string();
        assert!(error.contains("test binary"), "{error}");
    }

    fn driver(config: &Config) -> KacheReplacement<'_> {
        KacheReplacement {
            config,
            force: true,
            child: None,
            executable: None,
            stopping: false,
            retiring_pid: None,
            log_start: None,
        }
    }

    #[test]
    fn only_what_the_candidate_wrote_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("daemon.log");
        std::fs::write(&log, "old run: fine\n").unwrap();
        let start = std::fs::metadata(&log).unwrap().len();
        assert_eq!(written_since(&log, start), None, "nothing written yet");

        let mut file = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
        std::io::Write::write_all(&mut file, b"Error: acquiring daemon socket\n\n").unwrap();
        assert_eq!(
            written_since(&log, start).as_deref(),
            Some("Error: acquiring daemon socket")
        );
        assert_eq!(written_since(&dir.path().join("absent.log"), 0), None);
    }

    #[test]
    fn whitespace_alone_is_not_worth_reporting() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("daemon.log");
        std::fs::write(&log, "\n  \n").unwrap();
        assert_eq!(written_since(&log, 0), None);
    }

    #[test]
    fn a_long_log_keeps_its_last_whole_lines() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("daemon.log");
        let line = "x".repeat(99);
        let mut text = String::new();
        for _ in 0..100 {
            text.push_str(&line);
            text.push('\n');
        }
        text.push_str("Error: the cause\n");
        std::fs::write(&log, &text).unwrap();

        let tail = written_since(&log, 0).unwrap();
        assert!(tail.ends_with("Error: the cause"), "{tail}");
        assert!(tail.len() as u64 <= EXIT_LOG_TAIL_BYTES);
        // The cut landed mid-line; only whole lines remain.
        assert!(tail.lines().all(|l| l == line || l == "Error: the cause"));
        // Exactly the window, less the partial first line.
        let window = &text[text.len() - EXIT_LOG_TAIL_BYTES as usize..];
        let expected = window[window.find('\n').unwrap() + 1..].trim();
        assert_eq!(tail, expected);
    }

    #[test]
    fn a_log_shorter_than_the_window_is_read_from_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("daemon.log");
        std::fs::write(&log, "first line\nsecond line\n").unwrap();
        assert_eq!(
            written_since(&log, 0).as_deref(),
            Some("first line\nsecond line")
        );
    }

    #[test]
    fn the_exit_message_carries_the_log_lines_when_there_are_any() {
        assert_eq!(
            candidate_exit_message("exit status: 1", None),
            "daemon candidate exited before readiness: exit status: 1"
        );
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("daemon.log");
        std::fs::write(&log, "Error: one\ncaused by: two\n").unwrap();
        assert_eq!(
            candidate_exit_message("exit status: 1", Some(&(log.clone(), 0))),
            format!(
                "daemon candidate exited before readiness: exit status: 1\n{}:\n  Error: one\n  caused by: two",
                log.display()
            )
        );
        let len = std::fs::metadata(&log).unwrap().len();
        assert_eq!(
            candidate_exit_message("exit status: 1", Some(&(log, len))),
            "daemon candidate exited before readiness: exit status: 1"
        );
    }

    #[cfg(unix)]
    #[test]
    fn abandoned_startup_reaps_the_child_without_terminating_it() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let release = root.path().join("release");
        let mut command = kunobi_daemon::launch::DaemonCommand::new("sh");
        command.args(["-c", "while [ ! -e \"$1\" ]; do sleep 0.05; done", "sh"]);
        command.arg(&release);
        let child = command.spawn().unwrap();
        let pid = child.id().get() as libc::pid_t;
        let mut replacement = driver(&config);
        replacement.child = Some(child);
        drop(replacement);
        // Signal zero observes this owned child without signalling it.
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
        std::fs::write(&release, "").unwrap();
        let reaped =
            kunobi_daemon::readiness::wait_until(Instant::now() + Duration::from_secs(3), |_| {
                Ok::<_, std::io::Error>((unsafe { libc::kill(pid, 0) } != 0).then_some(()))
            })
            .unwrap()
            .is_some();
        if !reaped {
            // Clean the fixture even if the reaper regression is reintroduced.
            unsafe {
                libc::waitpid(pid, std::ptr::null_mut(), 0);
            }
        }
        assert!(reaped, "abandoned startup left a zombie child");
    }

    #[test]
    fn failed_ownership_probe_remains_an_error() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        std::fs::create_dir(daemon_run_lock_path(&config.socket_path())).unwrap();
        assert!(
            ensure(&config, true).is_err(),
            "unreadable ownership is not a startup timeout"
        );
    }

    #[test]
    fn legacy_initializer_is_waited_for_without_claiming_readiness() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let _lock = ProcessLock::try_acquire(daemon_run_lock_path(&config.socket_path()))
            .unwrap()
            .unwrap();
        let coord = DaemonCoordFile::for_socket(&config.socket_path());
        coord.write_phase(DaemonPhase::Starting).unwrap();
        assert!(matches!(
            observe(&config, Instant::now() + Duration::from_secs(1)).unwrap(),
            ObservedOwner::Pending
        ));
    }

    #[test]
    fn drain_waits_for_both_exclusive_lock_and_retiring_process() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let mut replacement = driver(&config);
        replacement.stopping = true;
        replacement.retiring_pid = Some(std::process::id());
        let deadline = Some(Instant::now() + Duration::from_secs(1));
        assert_eq!(
            replacement.perform(Step::Drain, deadline).unwrap(),
            Progress::Pending
        );
        replacement.retiring_pid = None;
        let lock = ProcessLock::try_acquire(daemon_run_lock_path(&config.socket_path()))
            .unwrap()
            .unwrap();
        assert_eq!(
            replacement.perform(Step::Drain, deadline).unwrap(),
            Progress::Pending
        );
        drop(lock);
        assert_eq!(
            replacement.perform(Step::Drain, deadline).unwrap(),
            Progress::Done
        );
    }

    #[test]
    fn drain_keeps_waiting_when_the_held_owner_has_not_bound_control_yet() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let _lock = ProcessLock::try_acquire(daemon_run_lock_path(&config.socket_path()))
            .unwrap()
            .unwrap();
        let mut coord = DaemonCoordFile::for_socket(&config.socket_path());
        coord.control_version = Some(kunobi_daemon::wire::VERSION);
        coord.write_phase(DaemonPhase::Starting).unwrap();
        assert_eq!(
            driver(&config)
                .perform(Step::Drain, Some(Instant::now() + Duration::from_secs(1)))
                .unwrap(),
            Progress::Pending
        );
    }

    #[test]
    fn drain_does_not_hide_an_unsupported_control_protocol() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let _lock = ProcessLock::try_acquire(daemon_run_lock_path(&config.socket_path()))
            .unwrap()
            .unwrap();
        let mut coord = DaemonCoordFile::for_socket(&config.socket_path());
        coord.control_version = Some(u32::MAX);
        coord.write_phase(DaemonPhase::Ready).unwrap();
        let error = driver(&config)
            .perform(Step::Drain, Some(Instant::now() + Duration::from_secs(1)))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unsupported lifecycle control version")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replacement_requests_drain_before_waiting_for_cache_ownership() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let lock = ProcessLock::try_acquire(daemon_run_lock_path(&config.socket_path()))
            .unwrap()
            .unwrap();
        let lifecycle = Arc::new(Lifecycle::default());
        let mut server = lifecycle_control::serve(&config, Arc::clone(&lifecycle))
            .await
            .unwrap();
        server.service.mark_ready();
        let mut coord = DaemonCoordFile::for_socket(&config.socket_path());
        coord.control_version = Some(kunobi_daemon::wire::VERSION);
        coord.write_phase(DaemonPhase::Ready).unwrap();
        let pending = lifecycle.begin().unwrap();
        let progress = tokio::task::spawn_blocking(move || {
            let mut driver = KacheReplacement {
                config: &config,
                force: true,
                child: None,
                executable: None,
                stopping: false,
                retiring_pid: None,
                log_start: None,
            };
            driver.perform(Step::Drain, Some(Instant::now() + Duration::from_secs(2)))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(progress, Progress::Pending);
        assert!(
            !lifecycle.accepting_calls(),
            "replacement must request drain before waiting"
        );
        assert_eq!(lifecycle.snapshot().active, 1);
        drop(pending);
        drop(lock);
        server.finish().await;
    }

    #[cfg(unix)]
    #[test]
    fn readiness_candidate_fixture() {
        use std::io::Write;
        use std::os::fd::FromRawFd;

        let Some(release) = std::env::var_os("KACHE_TEST_READINESS_RELEASE") else {
            return;
        };
        let fd = std::env::var("KUNOBI_DAEMON_READY")
            .unwrap()
            .parse()
            .unwrap();
        // SAFETY: DaemonCommand passed this child its owned readiness pipe.
        let mut channel = unsafe { std::fs::File::from_raw_fd(fd) };
        // A verifier that fails on its own probe first stops reading, so the
        // write can meet a closed pipe. The fixture still has to exit cleanly.
        let _ = writeln!(
            channel,
            "{}",
            std::env::var("KACHE_TEST_READINESS_MESSAGE").unwrap()
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while !Path::new(&release).exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(unix)]
    fn verify_signaled_candidate(config: &Config, message: &str) -> Result<Progress> {
        let root = tempfile::tempdir().unwrap();
        let release = root.path().join("release");
        let mut command =
            kunobi_daemon::launch::DaemonCommand::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "daemon::lifecycle_client::tests::readiness_candidate_fixture",
                "--nocapture",
            ])
            .env("KACHE_TEST_READINESS_RELEASE", &release)
            .env("KACHE_TEST_READINESS_MESSAGE", message)
            .readiness_channel();
        let mut replacement = driver(config);
        replacement.child = Some(command.spawn().unwrap());
        let result =
            replacement.perform(Step::Verify, Some(Instant::now() + Duration::from_secs(3)));
        std::fs::write(&release, "").unwrap();
        if let Some(mut child) = replacement.child.take() {
            assert!(
                child
                    .wait_until(Instant::now() + Duration::from_secs(3))
                    .unwrap()
                    .unwrap()
                    .success()
            );
        }
        result
    }

    #[cfg(unix)]
    #[test]
    fn candidate_verification_rejects_malformed_readiness() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let error = verify_signaled_candidate(&config, "not-a-readiness-message").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("malformed readiness notification"),
            "{error}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn candidate_verification_preserves_health_protocol_errors() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let mut coord = DaemonCoordFile::for_socket(&config.socket_path());
        coord.control_version = Some(u32::MAX);
        coord.write_phase(DaemonPhase::Ready).unwrap();
        let error = verify_signaled_candidate(&config, "ready").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unsupported lifecycle control version"),
            "{error}"
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn candidate_verification_returns_done_only_with_fresh_health_proof() {
        let root = tempfile::tempdir().unwrap();
        let config = fixture_config(root.path());
        let lifecycle = Arc::new(Lifecycle::default());
        let mut server = lifecycle_control::serve(&config, lifecycle).await.unwrap();
        server.service.mark_ready();
        let mut coord = DaemonCoordFile::for_socket(&config.socket_path());
        coord.control_version = Some(kunobi_daemon::wire::VERSION);
        coord.write_phase(DaemonPhase::Ready).unwrap();
        let result =
            tokio::task::spawn_blocking(move || verify_signaled_candidate(&config, "ready"))
                .await
                .unwrap();
        server.finish().await;
        assert_eq!(result.unwrap(), Progress::Done);
    }
}
