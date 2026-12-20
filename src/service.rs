use crate::term::{self, human_println as println};
use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

const LABEL: &str = "ninja.kunobi.kache";
const MACOS_BUNDLE_IDENTIFIER: &str = LABEL;
const PLIST_NAME: &str = "ninja.kunobi.kache.plist";
const LEGACY_LABEL: &str = "com.zondax.kache";
const LEGACY_PLIST_NAME: &str = "com.zondax.kache.plist";
const UNIT_NAME: &str = "kache.service";
const TASK_NAME: &str = "kache-daemon";

#[cfg(target_os = "linux")]
mod systemd_environment;

// ── Path helpers ─────────────────────────────────────────────────

fn plist_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_default()
        .join("Library/LaunchAgents")
        .join(PLIST_NAME)
}

fn legacy_plist_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_default()
        .join("Library/LaunchAgents")
        .join(LEGACY_PLIST_NAME)
}

fn unit_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_default()
        .join(".config/systemd/user")
        .join(UNIT_NAME)
}

/// Path to the local copy of the Task Scheduler XML definition (Windows).
/// The authoritative copy lives inside the Task Scheduler database; this
/// file is kept as a reference for exe-path mismatch checks in `doctor`.
fn task_xml_path() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("kache")
        .join("kache-task.xml")
}

/// Returns the service file path for the current platform, or None on unsupported OS.
pub fn service_file_path() -> Option<PathBuf> {
    if cfg!(target_os = "macos") {
        Some(plist_path())
    } else if cfg!(target_os = "linux") {
        Some(unit_path())
    } else if cfg!(windows) {
        Some(task_xml_path())
    } else {
        None
    }
}

fn log_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_default()
        .join("Library/Logs/kache")
}

fn stop_launchd_service(uid: u32, label: &str, plist: &std::path::Path) {
    let bootout = std::process::Command::new("launchctl")
        .args(["bootout", &format!("gui/{uid}/{label}")])
        .output();

    if !matches!(bootout, Ok(out) if out.status.success()) {
        let _ = std::process::Command::new("launchctl")
            .args(["unload", &plist.display().to_string()])
            .output();
    }
}

fn launchd_service_registered(uid: u32) -> bool {
    std::process::Command::new("launchctl")
        .args(["print", &format!("gui/{uid}/{LABEL}")])
        .output()
        .is_ok_and(|out| out.status.success())
}

fn canonical_or_original(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// What is wrong with the binary a service file runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ServiceExeProblem {
    Missing {
        recorded: PathBuf,
    },
    NotExecutable {
        recorded: PathBuf,
    },
    OtherBinary {
        recorded: PathBuf,
        current: PathBuf,
    },
    /// The running kache cannot be read, so the two cannot be compared.
    Unverifiable {
        recorded: PathBuf,
        current: PathBuf,
    },
}

impl ServiceExeProblem {
    pub(crate) fn detail(&self) -> String {
        match self {
            Self::Missing { recorded } => {
                format!(
                    "the service runs {}, which no longer exists",
                    recorded.display()
                )
            }
            Self::NotExecutable { recorded } => {
                format!(
                    "the service runs {}, which is not executable",
                    recorded.display()
                )
            }
            Self::OtherBinary { recorded, current } => format!(
                "the service runs {}, a different file from this kache ({})",
                recorded.display(),
                current.display()
            ),
            Self::Unverifiable { recorded, current } => format!(
                "the service runs {}, which cannot be compared with this kache ({}): its file cannot be read",
                recorded.display(),
                current.display()
            ),
        }
    }
}

/// By file identity, so a link, hardlink or bind mount of the same file matches.
fn recorded_exe_problem(
    recorded: &Path,
    current: &Path,
    current_id: Option<kache_shims::InodeId>,
    frontend_id: Option<kache_shims::InodeId>,
    fs: &dyn kache_shims::Fs,
) -> Option<ServiceExeProblem> {
    let recorded_id = fs.identity(recorded);
    if recorded_id.is_none() {
        return Some(ServiceExeProblem::Missing {
            recorded: recorded.to_path_buf(),
        });
    }
    if !fs.is_executable_file(recorded) {
        return Some(ServiceExeProblem::NotExecutable {
            recorded: recorded.to_path_buf(),
        });
    }
    let (recorded, current) = (recorded.to_path_buf(), current.to_path_buf());
    match current_id {
        None => Some(ServiceExeProblem::Unverifiable { recorded, current }),
        Some(id) if recorded_id != Some(id) && recorded_id != frontend_id => {
            Some(ServiceExeProblem::OtherBinary { recorded, current })
        }
        Some(_) => None,
    }
}

pub(crate) fn service_exe_problem(path: &Path) -> Option<ServiceExeProblem> {
    let recorded = parse_exe_from_service_file(path)?;
    let current = std::env::current_exe().unwrap_or_default();
    let current_id = kache_shims::running_identity();
    // A pre-v2 service may still enter through the paired frontend. Selection
    // verifies this installation before accepting that path as an alias.
    let fs = kache_shims::RealFs;
    let frontend_id = crate::platform::frontend_selection()
        .ok()
        .filter(|_| {
            kache_shims::engine_for(&recorded)
                .ok()
                .and_then(|engine| kache_shims::Fs::identity(&fs, &engine))
                == current_id
        })
        .and_then(|selection| kache_shims::Fs::identity(&fs, &selection.path));
    recorded_exe_problem(&recorded, &current, current_id, frontend_id, &fs)
}

// ── Install ──────────────────────────────────────────────────────

/// Whether [`install`] can register a login service on this machine.
///
/// Linux needs a reachable systemd user manager. Containers and most CI
/// runners have none, and every `systemctl --user` call there fails with
/// "Failed to connect to bus" (#1080).
pub fn login_service_available() -> bool {
    if !cfg!(target_os = "linux") {
        return true;
    }
    systemd_user_manager_reachable()
}

fn systemd_user_manager_reachable() -> bool {
    std::process::Command::new("systemctl")
        .args(["--user", "show-environment"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

pub fn install() -> Result<()> {
    let selection = crate::platform::frontend_selection().context("locating the kache binary")?;
    for line in selection_lines(&selection) {
        if line.starts_with("warning:") {
            eprintln!("{line}");
        } else {
            println!("{line}");
        }
    }
    let exe = kache_shims::engine_beside(&selection.path).context("locating the daemon engine")?;

    if cfg!(target_os = "macos") {
        install_launchd(&exe)
    } else if cfg!(target_os = "linux") {
        install_systemd(&exe)
    } else if cfg!(windows) {
        install_task_scheduler(&exe)
    } else {
        anyhow::bail!("unsupported platform");
    }
}

/// What `kache daemon install` says about the path it records.
fn selection_lines(selection: &kache_shims::Selection) -> Vec<String> {
    let mut lines = vec![format!(
        "Recording {} ({}, {}).",
        selection.path.display(),
        selection.kind,
        selection.stability
    )];
    match selection.stability {
        kache_shims::Stability::Versioned => lines.push(format!(
            "note: {}. Rerun `kache daemon install` after upgrading kache.",
            selection.reason
        )),
        kache_shims::Stability::Unverified => lines.push(format!(
            "warning: {}. The service may run as a user who cannot reach this path.",
            selection.reason
        )),
        _ => {}
    }
    lines
}

pub(crate) fn finish_launchd_reload(reload: bool, job: Option<&str>) -> Result<()> {
    anyhow::ensure!(
        !(reload && job == Some(LABEL)),
        "configuration changed, requesting restart from launchd"
    );
    Ok(())
}

/// Render the launchd plist that runs `exe daemon run` with the given log paths.
/// Pure (no I/O) so the generated XML is unit-testable without touching launchd.
fn launchd_plist_content(
    exe: &std::path::Path,
    stdout_log: &std::path::Path,
    stderr_log: &std::path::Path,
) -> String {
    let exe_str = exe.display();
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>{LABEL}</string>
    <key>ProgramArguments</key>
    <array>
        <string>{exe_str}</string>
        <string>daemon</string>
        <string>run</string>
    </array>
    <key>AssociatedBundleIdentifiers</key>
    <array>
        <string>{MACOS_BUNDLE_IDENTIFIER}</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <dict>
        <key>SuccessfulExit</key>
        <false/>
    </dict>
    <key>StandardOutPath</key>
    <string>{stdout}</string>
    <key>StandardErrorPath</key>
    <string>{stderr}</string>
    <key>EnvironmentVariables</key>
    <dict>
        <key>KACHE_LOG</key>
        <string>kache=info</string>
    </dict>
    <key>ThrottleInterval</key>
    <integer>5</integer>
</dict>
</plist>
"#,
        stdout = stdout_log.display(),
        stderr = stderr_log.display(),
    )
}

fn install_launchd(exe: &std::path::Path) -> Result<()> {
    let plist = plist_path();
    let legacy_plist = legacy_plist_path();
    let uid = crate::platform::current_uid();

    // If already installed, stop old service first
    if plist.exists() || legacy_plist.exists() {
        println!("Existing service found — upgrading in place...");
        stop_launchd_service(uid, LABEL, &plist);
        stop_launchd_service(uid, LEGACY_LABEL, &legacy_plist);
    }

    if legacy_plist.exists() {
        std::fs::remove_file(&legacy_plist).context("removing legacy plist")?;
    }

    // Ensure directories exist
    if let Some(parent) = plist.parent() {
        std::fs::create_dir_all(parent).context("creating LaunchAgents directory")?;
    }
    let log_dir = log_dir();
    std::fs::create_dir_all(&log_dir).context("creating log directory")?;

    let stdout_log = log_dir.join("out.log");
    let stderr_log = log_dir.join("err.log");

    let content = launchd_plist_content(exe, &stdout_log, &stderr_log);

    std::fs::write(&plist, &content).context("writing plist")?;

    // Load the service — try modern API first, fall back to legacy
    let bootstrap = std::process::Command::new("launchctl")
        .args([
            "bootstrap",
            &format!("gui/{uid}"),
            &plist.display().to_string(),
        ])
        .output();

    match bootstrap {
        Ok(out) if out.status.success() => {}
        bootstrap_result => {
            // Fallback to legacy load
            let load = std::process::Command::new("launchctl")
                .args(["load", "-w", &plist.display().to_string()])
                .output()
                .context("running launchctl load")?;
            if !load.status.success() {
                let bootstrap_stderr = bootstrap_result
                    .as_ref()
                    .ok()
                    .map(|out| String::from_utf8_lossy(&out.stderr).trim().to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "launchctl bootstrap failed".to_string());
                let stderr = String::from_utf8_lossy(&load.stderr);
                anyhow::bail!(
                    "launchctl bootstrap failed: {bootstrap_stderr}; launchctl load failed: {stderr}"
                );
            }
        }
    }

    if !launchd_service_registered(uid) {
        anyhow::bail!(
            "launchctl did not register {LABEL}; try running `launchctl bootstrap gui/{uid} {}`",
            plist.display()
        );
    }

    println!("Service installed and started.");
    println!("  plist: {}", plist.display());
    println!("  logs:  {}", log_dir.display());
    println!("\nThe daemon will now start automatically on login and restart on crash.");
    println!("Use `kache daemon` to verify, `kache daemon log` to stream logs.");
    Ok(())
}

/// Render the systemd user unit that runs `exe daemon run`. Pure (no I/O) so the
/// generated unit text is unit-testable without touching systemctl.
fn systemd_unit_content(exe: &std::path::Path) -> String {
    format!(
        r#"[Unit]
Description=kache build cache daemon
After=default.target

[Service]
Type=simple
ExecStart={exe} daemon run
Restart=on-failure
RestartSec=5s
Environment=KACHE_LOG=kache=info

[Install]
WantedBy=default.target
"#,
        exe = exe.display(),
    )
}

fn install_systemd(exe: &std::path::Path) -> Result<()> {
    // Check before writing the unit, so a failed install leaves no file behind.
    anyhow::ensure!(
        systemd_user_manager_reachable(),
        "no systemd user session is available (systemctl --user cannot connect); \
         start the daemon with `kache daemon start` instead"
    );
    let unit = unit_path();

    // If already installed, stop old service first
    if unit.exists() {
        println!("Existing service found — upgrading in place...");
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "stop", UNIT_NAME])
            .output();
    }

    // Ensure directory exists
    if let Some(parent) = unit.parent() {
        std::fs::create_dir_all(parent).context("creating systemd user directory")?;
    }

    let content = systemd_unit_content(exe);

    let created = !unit.exists();
    std::fs::write(&unit, &content).context("writing systemd unit")?;

    let registered = run_systemctl_user(&["daemon-reload"])
        .and_then(|()| run_systemctl_user(&["enable", "--now", UNIT_NAME]));
    if let Err(error) = registered {
        // Do not leave a unit behind that systemd never accepted.
        if created {
            let _ = std::fs::remove_file(&unit);
        }
        return Err(error);
    }

    // Best-effort: enable linger so user services survive logout
    let user = std::env::var("USER").unwrap_or_default();
    if !user.is_empty() {
        let _ = std::process::Command::new("loginctl")
            .args(["enable-linger", &user])
            .output();
    }

    println!("Service installed and started.");
    println!("  unit: {}", unit.display());
    println!("  logs: journalctl --user -u {UNIT_NAME}");
    println!("\nThe daemon will now start automatically on login and restart on crash.");
    println!("Use `kache daemon` to verify, `kache daemon log` to stream logs.");
    Ok(())
}

fn run_systemctl_user(args: &[&str]) -> Result<()> {
    let command = args.join(" ");
    let output = std::process::Command::new("systemctl")
        .arg("--user")
        .args(args)
        .output()
        .with_context(|| format!("running systemctl --user {command}"))?;
    anyhow::ensure!(
        output.status.success(),
        "systemctl --user {command} failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(())
}

/// Render the Windows Task Scheduler XML that runs `exe daemon run` at logon and
/// restarts it on crash. Pure (no I/O) so the generated XML is unit-testable
/// without touching `schtasks` — mirrors [`launchd_plist_content`] /
/// [`systemd_unit_content`]. The exe path is backslash-normalized for Windows.
fn task_scheduler_xml_content(exe: &std::path::Path, username: &str) -> String {
    let exe_str = exe.display().to_string().replace('/', "\\");
    format!(
        r#"<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>kache build cache daemon — starts at login, restarts on crash</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Enabled>true</Enabled>
      <UserId>{username}</UserId>
    </LogonTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <UserId>{username}</UserId>
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>
    <RestartOnFailure>
      <Interval>PT1M</Interval>
      <Count>999</Count>
    </RestartOnFailure>
    <Hidden>false</Hidden>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>conhost.exe</Command>
      <Arguments>--headless "{exe_str}" daemon run</Arguments>
    </Exec>
  </Actions>
</Task>
"#,
    )
}

fn install_task_scheduler(exe: &std::path::Path) -> Result<()> {
    let xml_path = task_xml_path();

    // If already installed, remove old task first
    if task_scheduler_installed() {
        println!("Existing task found — upgrading in place...");
        let _ = std::process::Command::new("schtasks")
            .args(["/delete", "/tn", TASK_NAME, "/f"])
            .output();
    }

    // Ensure directory for the reference XML copy exists
    if let Some(parent) = xml_path.parent() {
        std::fs::create_dir_all(parent).context("creating kache data directory")?;
    }

    let username = std::env::var("USERNAME").unwrap_or_else(|_| "".into());
    let log_path = crate::config::Config::load()
        .map(|c| c.socket_path().with_extension("log"))
        .unwrap_or_else(|_| {
            dirs::data_local_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("kache")
                .join("daemon.log")
        });

    let content = task_scheduler_xml_content(exe, &username);

    // Write the XML task definition
    // schtasks /create /xml requires UTF-16 LE with BOM for reliable parsing
    let utf16: Vec<u16> = content.encode_utf16().collect();
    let mut bytes = vec![0xFF, 0xFE]; // UTF-16 LE BOM
    for word in &utf16 {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    std::fs::write(&xml_path, &bytes).context("writing task XML")?;

    // Create the scheduled task from the XML file
    let create = std::process::Command::new("schtasks")
        .args([
            "/create",
            "/tn",
            TASK_NAME,
            "/xml",
            &xml_path.display().to_string(),
            "/f",
        ])
        .output()
        .context("running schtasks /create")?;

    if !create.status.success() {
        let stderr = String::from_utf8_lossy(&create.stderr);
        if stderr.contains("Access") || stderr.contains("acceso") || stderr.contains("denied") {
            anyhow::bail!(
                "schtasks requires administrator privileges.\n\
                 Run this command from an elevated (admin) terminal:\n\n\
                 kache daemon install"
            );
        }
        anyhow::bail!("schtasks /create failed: {stderr}");
    }

    // Start the task immediately
    let _ = std::process::Command::new("schtasks")
        .args(["/run", "/tn", TASK_NAME])
        .output();

    println!("Service installed and started.");
    println!("  task: {TASK_NAME}");
    println!("  xml:  {}", xml_path.display());
    println!("  logs: {}", log_path.display());
    println!("\nThe daemon will now start automatically on login and restart on crash.");
    println!("Use `kache daemon` to verify, `kache daemon log` to stream logs.");
    Ok(())
}

fn task_scheduler_installed() -> bool {
    if !cfg!(windows) {
        return false;
    }
    std::process::Command::new("schtasks")
        .args(["/query", "/tn", TASK_NAME])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

fn ownership_probe_deadline() -> std::time::Instant {
    std::time::Instant::now() + std::time::Duration::from_millis(500)
}

/// Whether the installed login service owns this configured runtime instance.
/// The manager's environment can differ from a build's in either direction.
/// Failed or unsupported ownership probes start the requested instance directly.
pub(crate) fn manages_instance_until(
    config: &crate::config::Config,
    deadline: std::time::Instant,
) -> Result<bool> {
    let Ok(requested_socket) = config.available_socket_path() else {
        return Ok(false);
    };
    let Some(service) = service_file_path().filter(|path| path.is_file()) else {
        return Ok(false);
    };
    #[cfg(target_os = "linux")]
    {
        let budget = deadline.min(ownership_probe_deadline());
        let Some(socket) = systemd_environment::socket(&service, budget) else {
            return Ok(false);
        };
        Ok(canonical_or_original(&requested_socket) == canonical_or_original(&socket))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (service, deadline);
        // Keep the existing platform defaults. A caller-selected XDG file is
        // ambiguous without a manager-specific environment probe.
        let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/tmp"));
        let xdg = std::env::var_os("XDG_CONFIG_HOME");
        if unknown_non_linux_environment(&home, xdg.as_deref()) {
            return Ok(false);
        }
        let Some(default_host) = crate::config::default_host_config_path() else {
            return Ok(false);
        };
        let host = std::env::var_os("KACHE_HOST_CONFIG");
        login_service_instance_matches(
            &requested_socket,
            crate::config::default_cache_dir(),
            default_host,
            host.as_deref(),
            crate::config::config_file_path(),
        )
    }
}

#[cfg(any(test, not(target_os = "linux")))]
fn unknown_non_linux_environment(home: &Path, xdg: Option<&std::ffi::OsStr>) -> bool {
    xdg.is_some_and(|path| Path::new(path) != home.join(".config"))
}

/// Whether the login service runs the requested instance, read from the
/// service's default host file and its user config. A build's
/// `KACHE_HOST_CONFIG` may or may not be set where the service manager
/// starts the daemon too, so a host file the build names counts only when the
/// service runs the same instance with it as without it: for example, when
/// neither it nor the default host file sets a store or runtime directory
/// the user config leaves unset.
#[cfg(any(test, not(target_os = "linux")))]
fn login_service_instance_matches(
    requested_socket: &Path,
    store: PathBuf,
    default_host: PathBuf,
    build_host: Option<&std::ffi::OsStr>,
    service_config: PathBuf,
) -> Result<bool> {
    if !configured_instance_matches(
        requested_socket,
        store.clone(),
        [default_host, service_config.clone()],
    )? {
        return Ok(false);
    }
    let Some(build_host) = build_host else {
        return Ok(true);
    };
    // An empty override disables the host layer for the build.
    if build_host.is_empty() {
        return configured_instance_matches(requested_socket, store, [service_config]);
    }
    // The service's working directory is unknown, so a relative path names
    // no file in particular.
    let Some(build_host) = build_host
        .to_str()
        .map(crate::config::shellexpand)
        .filter(|path| path.is_absolute())
    else {
        return Ok(false);
    };
    // A build ignores a host file it cannot read or parse, and so does a
    // service that is given one; either way the answer is unverified.
    Ok(
        configured_instance_matches(requested_socket, store, [build_host, service_config])
            .unwrap_or(false),
    )
}

/// Where a daemon started for this instance writes the error that stops it
/// from starting (kunobi-ninja/kache#1218). The tracing log is opened only
/// once the daemon is up, so it never holds that error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartupLog {
    File(PathBuf),
    /// The systemd journal of the user unit.
    Journal,
    /// The Task Scheduler task runs headless and keeps no stderr.
    Discarded,
}

impl StartupLog {
    /// The log for people to read: a file under home starts with `~`.
    fn human(&self) -> String {
        match self {
            Self::File(path) => term::home_path(path),
            other => other.to_string(),
        }
    }
}

impl std::fmt::Display for StartupLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::File(path) => write!(f, "{}", path.display()),
            Self::Journal => write!(f, "journalctl --user -u {UNIT_NAME}"),
            Self::Discarded => write!(
                f,
                "not kept by the scheduled task; run `kache daemon run` to see it"
            ),
        }
    }
}

pub(crate) fn startup_log(config: &crate::config::Config) -> StartupLog {
    startup_log_for(
        manages_instance_until(config, ownership_probe_deadline()).unwrap_or(false),
        config.socket_path().with_extension("log"),
    )
}

/// The installed service starts a daemon it manages, with its own stderr;
/// anything else starts it through `daemon start` or auto-start, which send
/// stderr to `runtime_log`.
fn startup_log_for(managed: bool, runtime_log: PathBuf) -> StartupLog {
    if !managed {
        return StartupLog::File(runtime_log);
    }
    if cfg!(target_os = "macos") {
        StartupLog::File(log_dir().join("err.log"))
    } else if cfg!(windows) {
        StartupLog::Discarded
    } else {
        StartupLog::Journal
    }
}

#[cfg(any(test, not(target_os = "linux")))]
fn configured_instance_matches(
    requested_socket: &Path,
    mut store: PathBuf,
    config_paths: impl IntoIterator<Item = PathBuf>,
) -> Result<bool> {
    let mut runtime = None;
    for path in config_paths {
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error).context("reading login service configuration"),
        };
        let file: crate::config::FileConfig =
            toml::from_str(&text).context("parsing login service configuration")?;
        if let Some(cache) = file.cache {
            if let Some(path) = cache.local_store {
                store = crate::config::shellexpand(&path);
            }
            if let Some(path) = cache.runtime_dir {
                runtime = Some(crate::config::shellexpand(&path));
            }
        }
    }
    let socket = match runtime {
        // This probe does not know the login service's working directory.
        // Resolving a relative store in the caller's cwd can identify a different daemon.
        #[cfg(unix)]
        None if !store.is_absolute() => return Ok(false),
        #[cfg(unix)]
        None => match kache_config::config::unix_ipc::shared_store_socket(&store) {
            Ok(Some(socket)) => socket,
            Ok(None) => crate::config::default_daemon_socket(&store, &store, None),
            Err(_) => return Ok(false),
        },
        other => {
            crate::config::default_daemon_socket(&store, other.as_deref().unwrap_or(&store), None)
        }
    };
    Ok(canonical_or_original(requested_socket) == canonical_or_original(&socket))
}

// ── Kickstart ────────────────────────────────────────────────────

/// Start the installed service after the coordinator has drained its old owner.
/// Never terminate a process the manager may have started in the meantime.
///
/// Returns `Ok(false)` if no service is installed on this platform.
pub fn kickstart(deadline: std::time::Instant) -> Result<bool> {
    #[cfg(target_os = "macos")]
    {
        let plist = plist_path();
        if !plist.exists() {
            return Ok(false);
        }
        let uid = crate::platform::current_uid();
        let target = format!("gui/{uid}/{LABEL}");
        let domain = format!("gui/{uid}");
        start_launchd_job(
            &target,
            || {
                command_output_until(
                    std::process::Command::new("launchctl").args(["kickstart", &target]),
                    deadline,
                )
                .context("running launchctl kickstart")
            },
            || {
                command_output_until(
                    std::process::Command::new("launchctl")
                        .arg("bootstrap")
                        .arg(&domain)
                        .arg(&plist),
                    deadline,
                )
                .context("running launchctl bootstrap")
            },
        )
    }
    #[cfg(target_os = "linux")]
    {
        let unit = unit_path();
        if !unit.exists() {
            return Ok(false);
        }
        let out = command_output_until(
            std::process::Command::new("systemctl").args(["--user", "start", UNIT_NAME]),
            deadline,
        )
        .context("running systemctl --user start")?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            anyhow::bail!("systemctl --user start {UNIT_NAME} failed: {stderr}");
        }
        Ok(true)
    }
    #[cfg(windows)]
    {
        let installed = command_output_until(
            std::process::Command::new("schtasks").args(["/query", "/tn", TASK_NAME]),
            deadline,
        )?;
        start_scheduled_task(installed, || {
            command_output_until(
                std::process::Command::new("schtasks").args(["/run", "/tn", TASK_NAME]),
                deadline,
            )
            .context("running schtasks /run")
        })
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = deadline;
        Ok(false)
    }
}

/// `launchctl kickstart` exits with this when launchd has no job by that
/// label: "Could not find service".
#[cfg(any(target_os = "macos", all(test, unix)))]
const LAUNCHCTL_NO_SUCH_SERVICE: i32 = 113;

/// Start the installed launchd job, loading it first when launchd does not
/// have it (kunobi-ninja/kache#720).
///
/// A plist in `~/Library/LaunchAgents` is loaded at login, but a job booted
/// out since then (`launchctl bootout`, an interrupted reinstall) stays
/// unknown to launchd until the next login, and `kickstart` refuses it.
/// Bootstrapping the plist loads it, and `RunAtLoad` starts it.
#[cfg(any(target_os = "macos", all(test, unix)))]
fn start_launchd_job(
    target: &str,
    kickstart: impl FnOnce() -> Result<std::process::Output>,
    bootstrap: impl FnOnce() -> Result<std::process::Output>,
) -> Result<bool> {
    let started = kickstart()?;
    if started.status.success() {
        return Ok(true);
    }
    if started.status.code() != Some(LAUNCHCTL_NO_SUCH_SERVICE) {
        anyhow::bail!(
            "launchctl kickstart {target} failed: {}",
            String::from_utf8_lossy(&started.stderr).trim()
        );
    }
    let loaded = bootstrap()?;
    anyhow::ensure!(
        loaded.status.success(),
        "{target} is installed but not loaded, and launchctl bootstrap failed: {}",
        String::from_utf8_lossy(&loaded.stderr).trim()
    );
    Ok(true)
}

/// Interpret Task Scheduler results independently of the Windows command adapter.
#[cfg(any(windows, test))]
fn start_scheduled_task(
    query: std::process::Output,
    start: impl FnOnce() -> Result<std::process::Output>,
) -> Result<bool> {
    if !query.status.success() {
        return Ok(false);
    }
    let started = start()?;
    anyhow::ensure!(
        started.status.success(),
        "schtasks /run {TASK_NAME} failed: {}",
        String::from_utf8_lossy(&started.stderr)
    );
    Ok(true)
}

/// Bound the manager client process, preserving a capped diagnostic on failure.
/// Killing a timed-out client does not undo a manager operation already accepted.
#[cfg(any(target_os = "macos", target_os = "linux", windows, test))]
fn command_output_until(
    command: &mut std::process::Command,
    deadline: std::time::Instant,
) -> Result<std::process::Output> {
    use std::io::{Read, Seek};
    anyhow::ensure!(
        std::time::Instant::now() < deadline,
        "service command deadline expired"
    );
    let mut stderr = tempfile::tempfile()?;
    let process = command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(stderr.try_clone()?)
        .spawn()?;
    let mut child = kunobi_daemon::Candidate::new(process);
    let status = kunobi_daemon::readiness::wait_until(deadline, |_| child.try_wait())?
        .context("service manager command timed out; startup remains unverified")?;
    stderr.rewind()?;
    let mut diagnostic = Vec::new();
    stderr.take(16_384).read_to_end(&mut diagnostic)?;
    Ok(std::process::Output {
        status,
        stdout: Vec::new(),
        stderr: diagnostic,
    })
}

// ── Uninstall ────────────────────────────────────────────────────

pub fn uninstall() -> Result<()> {
    if cfg!(target_os = "macos") {
        uninstall_launchd()
    } else if cfg!(target_os = "linux") {
        uninstall_systemd()
    } else if cfg!(windows) {
        uninstall_task_scheduler()
    } else {
        anyhow::bail!("unsupported platform");
    }
}

fn uninstall_launchd() -> Result<()> {
    let plist = plist_path();
    let legacy_plist = legacy_plist_path();
    let uid = crate::platform::current_uid();
    let had_plist = plist.exists();
    let had_legacy_plist = legacy_plist.exists();

    if !had_plist && !had_legacy_plist {
        println!("Service is not installed (no plist found).");
        return Ok(());
    }

    stop_launchd_service(uid, LABEL, &plist);
    stop_launchd_service(uid, LEGACY_LABEL, &legacy_plist);

    if had_plist {
        std::fs::remove_file(&plist).context("removing plist")?;
    }

    if had_legacy_plist {
        std::fs::remove_file(&legacy_plist).context("removing legacy plist")?;
    }

    println!("Service stopped and removed.");
    if had_plist {
        println!("  removed: {}", plist.display());
    }
    if had_legacy_plist {
        println!("  removed: {}", legacy_plist.display());
    }
    Ok(())
}

fn uninstall_systemd() -> Result<()> {
    let unit = unit_path();

    if !unit.exists() {
        println!("Service is not installed (no unit file found).");
        return Ok(());
    }

    let _ = std::process::Command::new("systemctl")
        .args(["--user", "disable", "--now", UNIT_NAME])
        .output();

    std::fs::remove_file(&unit).context("removing unit file")?;

    let _ = std::process::Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .output();

    println!("Service stopped and removed.");
    println!("  removed: {}", unit.display());
    Ok(())
}

fn uninstall_task_scheduler() -> Result<()> {
    if !task_scheduler_installed() {
        println!("Service is not installed (no scheduled task found).");
        return Ok(());
    }

    // Stop the running task
    let _ = std::process::Command::new("schtasks")
        .args(["/end", "/tn", TASK_NAME])
        .output();

    // Delete the task
    let delete = std::process::Command::new("schtasks")
        .args(["/delete", "/tn", TASK_NAME, "/f"])
        .output()
        .context("running schtasks /delete")?;

    if !delete.status.success() {
        let stderr = String::from_utf8_lossy(&delete.stderr);
        anyhow::bail!("schtasks /delete failed: {stderr}");
    }

    // Remove the reference XML copy
    let xml_path = task_xml_path();
    if xml_path.exists() {
        let _ = std::fs::remove_file(&xml_path);
    }

    println!("Service stopped and removed.");
    println!("  task: {TASK_NAME}");
    Ok(())
}

// ── Status ───────────────────────────────────────────────────────

pub fn status(json: bool) -> Result<()> {
    let config = crate::config::Config::load().ok();
    let service_path = service_file_path();
    let installed_service_path = service_path
        .as_ref()
        .and_then(|path| {
            if cfg!(windows) {
                // On Windows, check the Task Scheduler directly
                task_scheduler_installed().then(|| path.clone())
            } else {
                path.exists().then(|| path.clone())
            }
        })
        .or_else(|| {
            if cfg!(target_os = "macos") {
                let legacy_path = legacy_plist_path();
                legacy_path.exists().then_some(legacy_path)
            } else {
                None
            }
        });
    let legacy_service_installed = installed_service_path
        .as_ref()
        .and_then(|path| path.file_name().and_then(|name| name.to_str()))
        == Some(LEGACY_PLIST_NAME);

    // Daemon running? (check IPC socket / named pipe)
    let running = if let Some(ref cfg) = config {
        crate::transport::is_reachable(&cfg.socket_path())
    } else {
        false
    };

    let daemon_stats = if running {
        config
            .as_ref()
            .and_then(|cfg| crate::daemon::send_stats_request_without_restart(cfg, false).ok())
    } else {
        None
    };
    let exe_problem = installed_service_path
        .as_deref()
        .and_then(service_exe_problem);

    if json {
        #[derive(serde::Serialize)]
        struct Body {
            version: &'static str,
            epoch: u64,
            daemon_running: bool,
            service_installed: bool,
            service_path: Option<String>,
            socket: Option<String>,
            daemon_version: Option<String>,
            daemon_epoch: Option<u64>,
            daemon_config_path: Option<String>,
            startup_log: Option<String>,
            service_executable_mismatch: bool,
        }
        return crate::machine::emit(
            "daemon-status",
            Body {
                version: crate::VERSION,
                epoch: crate::daemon::build_epoch(),
                daemon_running: running,
                service_installed: installed_service_path.is_some(),
                service_path: installed_service_path
                    .as_ref()
                    .map(|path| path.display().to_string()),
                socket: config
                    .as_ref()
                    .map(|cfg| cfg.socket_path().display().to_string()),
                daemon_version: daemon_stats.as_ref().map(|stats| stats.version.clone()),
                daemon_epoch: daemon_stats.as_ref().map(|stats| stats.build_epoch),
                daemon_config_path: daemon_stats
                    .as_ref()
                    .and_then(|stats| stats.effective_config.as_ref())
                    .map(|config| config.config_path.clone()),
                startup_log: config.as_ref().map(|cfg| startup_log(cfg).to_string()),
                service_executable_mismatch: exe_problem.is_some(),
            },
            if running {
                Vec::new()
            } else {
                vec![crate::machine::NextAction {
                    argv: vec!["kache".into(), "daemon".into(), "start".into()],
                    why: "daemon is not running".into(),
                }]
            },
        );
    }

    let mut status_rows = vec![("CLI", format!("v{}", crate::VERSION), String::new())];
    status_rows.push(daemon_row(
        running,
        daemon_stats.as_ref().map(|stats| stats.version.as_str()),
        crate::VERSION,
    ));
    status_rows.extend(format_service_line(
        installed_service_path.as_deref(),
        legacy_service_installed,
        service_path.is_some(),
    ));

    let mut runtime_rows = Vec::new();
    if let Some(ref cfg) = config {
        // Spelled out in full, never with `~`: kache-action finds
        // `<KACHE_RUNTIME_DIR>/daemon.sock` in this output to tell whether the
        // release honors the runtime directory, and GitHub runners keep that
        // directory under $HOME.
        runtime_rows.push((
            "Socket",
            cfg.socket_path().display().to_string(),
            String::new(),
        ));
    }
    let diag = crate::diagnostic_log_path();
    if diag.exists() {
        runtime_rows.push(("Logs", term::home_path(&diag), String::new()));
    } else if cfg!(target_os = "macos") {
        runtime_rows.push((
            "Logs",
            term::home_path(&log_dir().join("err.log")),
            String::new(),
        ));
    } else if cfg!(target_os = "linux") {
        runtime_rows.push((
            "Logs",
            format!("journalctl --user -u {UNIT_NAME}"),
            String::new(),
        ));
    }
    if let Some(ref cfg) = config {
        runtime_rows.push((
            "Startup",
            startup_log(cfg).human(),
            "why a daemon failed to start".into(),
        ));
    }
    // The config file the DAEMON loaded (kunobi-ninja/kache#689), not
    // necessarily the one this invocation resolves, which is what
    // `kache stats` warns about when the two disagree on rendered values.
    runtime_rows.extend(format_config_status(
        daemon_stats
            .as_ref()
            .and_then(|stats| stats.effective_config.as_ref())
            .map(|effective| effective.config_path.as_str()),
    ));

    println!("{}\n", term::heading("kache · daemon"));
    for line in term::named_sections(&[("Status", status_rows), ("Runtime", runtime_rows)]) {
        println!("{line}");
    }

    if let Some(problem) = exe_problem {
        eprintln!(
            "warning: {}; run `kache daemon install` to update",
            problem.detail()
        );
    }

    println!();
    Ok(())
}

fn format_config_status(config_path: Option<&str>) -> Option<term::Row<'static>> {
    config_path.map(|path| {
        (
            "Config",
            term::home_path(Path::new(path)),
            "loaded by the daemon".to_string(),
        )
    })
}

/// The "Service" row(s) for `status`: installed (with an optional
/// legacy-label migration note), not-installed (with a setup hint), or
/// unsupported-platform. Pure so the branches are testable without an installed
/// service file.
fn format_service_line(
    installed_path: Option<&Path>,
    legacy: bool,
    supported: bool,
) -> Vec<term::Row<'static>> {
    if let Some(path) = installed_path {
        let mut rows = vec![(
            "Service",
            term::paint("installed", term::Style::Success),
            term::home_path(path),
        )];
        if legacy {
            rows.push((
                "",
                term::paint("legacy label", term::Style::Warning),
                format!("run `kache daemon install` to migrate to {LABEL}"),
            ));
        }
        rows
    } else if supported {
        vec![(
            "Service",
            term::paint("not installed", term::Style::Warning),
            "run `kache daemon install` to set up".into(),
        )]
    } else {
        vec![(
            "Service",
            term::paint("unsupported platform", term::Style::Muted),
            String::new(),
        )]
    }
}

/// The "Daemon" row for `status`: whether it runs and its release next to
/// the CLI's, without inferring an upgrade from file timestamps.
fn daemon_row(
    running: bool,
    daemon_version: Option<&str>,
    cli_version: &str,
) -> term::Row<'static> {
    if !running {
        return (
            "Daemon",
            term::paint("not running", term::Style::Error),
            "start it with `kache daemon start`".into(),
        );
    }
    let Some(daemon_version) = daemon_version else {
        return (
            "Daemon",
            term::paint("running", term::Style::Success),
            String::new(),
        );
    };
    let (style, note) = match crate::daemon::compare_daemon_version(cli_version, daemon_version) {
        Some(std::cmp::Ordering::Equal) => (term::Style::Success, format!("v{daemon_version}")),
        Some(std::cmp::Ordering::Greater) => (
            term::Style::Warning,
            format!("v{daemon_version}; upgrade to v{cli_version} available"),
        ),
        Some(std::cmp::Ordering::Less) => (
            term::Style::Success,
            format!("v{daemon_version}; newer than the CLI, kept"),
        ),
        None => (
            term::Style::Warning,
            "version unknown; automatic upgrade disabled".into(),
        ),
    };
    ("Daemon", term::paint("running", style), note)
}

/// Extract the executable path from a service file.
pub(crate) fn parse_exe_from_service_file(path: &std::path::Path) -> Option<PathBuf> {
    let content = std::fs::read_to_string(path).ok()?;

    if cfg!(target_os = "macos") {
        // Find first <string> inside <array> after ProgramArguments
        let after_prog = content.split("ProgramArguments").nth(1)?;
        let start = after_prog.find("<string>")? + "<string>".len();
        let end = after_prog[start..].find("</string>")? + start;
        Some(PathBuf::from(after_prog[start..end].trim()))
    } else if cfg!(windows) {
        // The task wraps kache via conhost --headless, so the exe path is
        // in <Arguments>: --headless "C:\path\to\kache.exe" daemon run
        let args_start = content.find("<Arguments>")? + "<Arguments>".len();
        let args_end = content[args_start..].find("</Arguments>")? + args_start;
        let args = content[args_start..args_end].trim();
        // Extract the quoted path after --headless
        let exe = args
            .strip_prefix("--headless ")?
            .split("\" ")
            .next()?
            .trim_matches('"');
        Some(PathBuf::from(exe))
    } else {
        // ExecStart=<exe> daemon
        for line in content.lines() {
            if let Some(rest) = line.strip_prefix("ExecStart=") {
                let exe = rest.split_whitespace().next()?;
                return Some(PathBuf::from(exe));
            }
        }
        None
    }
}

// ── Log ──────────────────────────────────────────────────────────

pub fn log() -> Result<()> {
    if cfg!(target_os = "macos") {
        let diag_log = crate::diagnostic_log_path();
        let err_log = log_dir().join("err.log");

        // Prefer the diagnostic log (debug-level, both daemon + client).
        // Fall back to the launchd err.log if diagnostic log doesn't exist yet.
        let log_file = if diag_log.exists() {
            diag_log
        } else if err_log.exists() {
            err_log
        } else {
            anyhow::bail!(
                "no log files found in {}\nIs the service installed? Run `kache daemon install`",
                log_dir().display()
            );
        };

        eprintln!("Streaming {}", log_file.display());
        let status = std::process::Command::new("tail")
            .args(["-f", &log_file.display().to_string()])
            .status()
            .context("running tail -f")?;
        std::process::exit(status.code().unwrap_or(1));
    } else if cfg!(target_os = "linux") {
        let status = std::process::Command::new("journalctl")
            .args(["--user", "-u", UNIT_NAME, "-f"])
            .status()
            .context("running journalctl")?;
        std::process::exit(status.code().unwrap_or(1));
    } else if cfg!(windows) {
        let diag_log = crate::diagnostic_log_path();
        let fallback_log = crate::config::Config::load()
            .map(|c| c.socket_path().with_extension("log"))
            .ok();

        let log_file = if diag_log.exists() {
            diag_log
        } else if let Some(ref fb) = fallback_log
            && fb.exists()
        {
            fb.clone()
        } else {
            anyhow::bail!("no log files found.\nIs the daemon running? Run `kache daemon start`");
        };

        eprintln!("Streaming {}", log_file.display());
        let status = std::process::Command::new("powershell")
            .args([
                "-Command",
                &format!("Get-Content -Wait -Tail 50 '{}'", log_file.display()),
            ])
            .status()
            .context("running powershell Get-Content -Wait")?;
        std::process::exit(status.code().unwrap_or(1));
    } else {
        anyhow::bail!("unsupported platform");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn a_private_xdg_override_does_not_prove_non_linux_ownership() {
        use std::ffi::OsStr;
        let home = Path::new("/home/alice");
        let normal = home.join(".config");
        assert!(!unknown_non_linux_environment(home, None));
        assert!(!unknown_non_linux_environment(
            home,
            Some(normal.as_os_str())
        ));
        assert!(unknown_non_linux_environment(
            home,
            Some(OsStr::new("/private/config"))
        ));
    }

    /// The service's own files for `login_service_instance_matches`: a
    /// default host file and a user config that pins the runtime directory,
    /// so the socket is the same on every platform.
    struct ServiceFiles {
        root: tempfile::TempDir,
        store: PathBuf,
        default_host: PathBuf,
        service_config: PathBuf,
        socket: PathBuf,
    }

    impl ServiceFiles {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let store = root.path().join("store");
            let runtime = root.path().join("runtime");
            let service_config = root.path().join("home/.config/kache/config.toml");
            std::fs::create_dir_all(service_config.parent().unwrap()).unwrap();
            std::fs::write(
                &service_config,
                format!("[cache]\nruntime_dir = {:?}\n", runtime.to_str().unwrap()),
            )
            .unwrap();
            Self {
                default_host: root.path().join("etc/kache/config.toml"),
                socket: runtime.join("daemon.sock"),
                store,
                service_config,
                root,
            }
        }

        fn build_host(&self, text: &str) -> PathBuf {
            let path = self.root.path().join("build-host.toml");
            std::fs::write(&path, text).unwrap();
            path
        }

        fn matches(&self, socket: &Path, build_host: Option<&std::ffi::OsStr>) -> bool {
            login_service_instance_matches(
                socket,
                self.store.clone(),
                self.default_host.clone(),
                build_host,
                self.service_config.clone(),
            )
            .unwrap()
        }
    }

    /// A build can point `KACHE_HOST_CONFIG` at a file that moves neither the
    /// store nor the runtime directory, such as the user's own config. The
    /// socket it asks for is still the service's, so the service starts the
    /// daemon, not the build.
    #[test]
    fn a_host_override_that_keeps_the_instance_leaves_it_to_the_login_service() {
        let files = ServiceFiles::new();
        let host = files.build_host("[cache]\nlocal_max_size = \"1GiB\"\n");
        assert!(files.matches(&files.socket, None));
        assert!(files.matches(&files.socket, Some(std::ffi::OsStr::new(""))));
        assert!(files.matches(&files.socket, Some(host.as_os_str())));
        // The user config itself as the host file, the same instance again.
        assert!(files.matches(&files.socket, Some(files.service_config.as_os_str())));
    }

    /// A host file that moves the runtime directory names another instance
    /// if the service never sees it, and the service's if it does. Kache
    /// cannot tell which, so the build starts its daemon itself.
    #[test]
    fn a_host_override_that_moves_the_instance_is_not_the_login_services() {
        let files = ServiceFiles::new();
        let moved = files.root.path().join("moved");
        let host = files.build_host(&format!(
            "[cache]\nruntime_dir = {:?}\n",
            moved.to_str().unwrap()
        ));
        // The user config sets its own runtime directory over either host
        // file, so the instance is the service's whichever one it reads.
        assert!(files.matches(&files.socket, Some(host.as_os_str())));
        // Without one in the user config, the host file decides.
        let runtime = files.socket.parent().unwrap().to_str().unwrap();
        std::fs::create_dir_all(files.default_host.parent().unwrap()).unwrap();
        std::fs::write(
            &files.default_host,
            format!("[cache]\nruntime_dir = {runtime:?}\n"),
        )
        .unwrap();
        std::fs::write(&files.service_config, "").unwrap();
        assert!(files.matches(&files.socket, None));
        assert!(!files.matches(&files.socket, Some(std::ffi::OsStr::new(""))));
        assert!(!files.matches(&files.socket, Some(host.as_os_str())));
        assert!(!files.matches(&moved.join("daemon.sock"), Some(host.as_os_str())));
    }

    #[test]
    fn a_host_override_kache_cannot_read_from_the_service_is_not_the_login_services() {
        let files = ServiceFiles::new();
        let relative = std::ffi::OsStr::new("kache/host.toml");
        assert!(!files.matches(&files.socket, Some(relative)));
        let malformed = files.build_host("malformed = [");
        assert!(!files.matches(&files.socket, Some(malformed.as_os_str())));
        let missing = files.root.path().join("missing.toml");
        assert!(files.matches(&files.socket, Some(missing.as_os_str())));
    }

    #[test]
    fn another_requested_socket_is_not_the_login_services() {
        let files = ServiceFiles::new();
        let other = files.root.path().join("other/daemon.sock");
        assert!(!files.matches(&other, None));
    }

    fn write_service_file(path: &Path, exe: &Path) {
        if cfg!(target_os = "macos") {
            let content = format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
    <key>ProgramArguments</key>
    <array>
        <string>{}</string>
        <string>daemon</string>
        <string>run</string>
    </array>
</dict>
</plist>"#,
                exe.display()
            );
            fs::write(path, content).unwrap();
        } else if cfg!(target_os = "linux") {
            fs::write(path, format!("ExecStart={} daemon run\n", exe.display())).unwrap();
        }
    }

    #[test]
    fn a_startup_failure_is_looked_for_where_the_starter_sent_stderr() {
        let runtime_log = PathBuf::from("/run/kache/daemon.log");
        assert_eq!(
            startup_log_for(false, runtime_log.clone()),
            StartupLog::File(runtime_log.clone())
        );
        let managed = startup_log_for(true, runtime_log.clone());
        if cfg!(target_os = "macos") {
            assert_eq!(managed, StartupLog::File(log_dir().join("err.log")));
        } else if cfg!(windows) {
            assert_eq!(managed, StartupLog::Discarded);
        } else {
            assert_eq!(managed, StartupLog::Journal);
        }
        assert_eq!(
            StartupLog::File(runtime_log.clone()).to_string(),
            runtime_log.display().to_string()
        );
        assert_eq!(
            StartupLog::Journal.to_string(),
            "journalctl --user -u kache.service"
        );
        assert!(
            StartupLog::Discarded
                .to_string()
                .contains("kache daemon run")
        );
    }

    #[cfg(unix)]
    #[test]
    fn task_scheduler_start_distinguishes_absent_started_and_failed() {
        use std::os::unix::process::ExitStatusExt;
        let output = |success| std::process::Output {
            status: std::process::ExitStatus::from_raw(if success { 0 } else { 256 }),
            stdout: Vec::new(),
            stderr: b"scheduler refused".to_vec(),
        };
        assert!(
            !start_scheduled_task(output(false), || panic!("missing task must not start")).unwrap()
        );
        assert!(start_scheduled_task(output(true), || Ok(output(true))).unwrap());
        let error = start_scheduled_task(output(true), || Ok(output(false))).unwrap_err();
        assert!(error.to_string().contains("scheduler refused"));
        assert!(
            start_scheduled_task(output(true), || Err(anyhow::anyhow!("manager unavailable")))
                .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_launchd_job_that_is_not_loaded_is_bootstrapped_instead() {
        use std::os::unix::process::ExitStatusExt;
        let output = |code: i32, stderr: &str| std::process::Output {
            status: std::process::ExitStatus::from_raw(code << 8),
            stdout: Vec::new(),
            stderr: stderr.as_bytes().to_vec(),
        };
        // What launchctl returned for an unknown label on macOS 26.
        assert_eq!(LAUNCHCTL_NO_SUCH_SERVICE, 113);
        let target = "gui/501/ninja.kunobi.kache";

        // A loaded job starts through kickstart alone.
        assert!(
            start_launchd_job(
                target,
                || Ok(output(0, "")),
                || panic!("a loaded job is not bootstrapped")
            )
            .unwrap()
        );

        // An unknown job is loaded, which starts it.
        let bootstrapped = std::cell::Cell::new(false);
        assert!(
            start_launchd_job(
                target,
                || Ok(output(LAUNCHCTL_NO_SUCH_SERVICE, "Could not find service")),
                || {
                    bootstrapped.set(true);
                    Ok(output(0, ""))
                }
            )
            .unwrap()
        );
        assert!(bootstrapped.get());

        // Any other kickstart failure is reported as is.
        let error = start_launchd_job(
            target,
            || Ok(output(LAUNCHCTL_NO_SUCH_SERVICE - 1, "refused")),
            || panic!("only a missing job is bootstrapped"),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("kickstart") && error.contains("refused"),
            "{error}"
        );

        // A bootstrap that fails says both what was wrong and what failed.
        let error = start_launchd_job(
            target,
            || Ok(output(LAUNCHCTL_NO_SUCH_SERVICE, "")),
            || Ok(output(5, "Input/output error")),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("not loaded") && error.contains("Input/output error"),
            "{error}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_relative_store_cannot_identify_the_login_service() {
        let relative = Path::new(".");
        let guessed = kache_config::config::unix_ipc::shared_store_socket(relative)
            .ok()
            .flatten()
            .unwrap_or_else(|| crate::config::default_daemon_socket(relative, relative, None));
        assert!(!configured_instance_matches(&guessed, relative.to_owned(), []).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn login_service_matches_the_shared_store_endpoint() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = tempfile::tempdir().unwrap();
        let store = fixture.path().join("shared");
        std::fs::create_dir(&store).unwrap();
        std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o770)).unwrap();
        let socket = kache_config::config::unix_ipc::shared_store_socket(&store);
        let store_socket = crate::config::default_daemon_socket(&store, &store, None);
        if let Ok(Some(socket)) = socket {
            assert!(configured_instance_matches(&socket, store.clone(), []).unwrap());
        }
        let blocked = fixture.path().join("file");
        std::fs::write(&blocked, "").unwrap();
        assert!(
            !configured_instance_matches(Path::new("/dev/null/d.sock"), blocked.join("store"), [])
                .unwrap()
        );
        assert!(!configured_instance_matches(&store_socket, store.clone(), []).unwrap());
        let file = fixture.path().join("explicit.toml");
        std::fs::write(
            &file,
            format!("[cache]\nruntime_dir = {:?}\n", store.to_str().unwrap()),
        )
        .unwrap();
        assert!(configured_instance_matches(&store_socket, store, [file]).unwrap());
    }

    #[test]
    fn login_service_configuration_distinguishes_missing_from_unreadable() {
        let root = tempfile::tempdir().unwrap();
        let store = root.path().join("cache");
        let file = root.path().join("config.toml");
        assert!(
            configured_instance_matches(
                &crate::config::default_daemon_socket(&store, &store, None),
                store.clone(),
                [file.clone()]
            )
            .unwrap()
        );
        std::fs::create_dir(&file).unwrap();
        let error = configured_instance_matches(
            &crate::config::default_daemon_socket(&store, &store, None),
            store,
            [file],
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("reading login service configuration")
        );
    }

    /// A private build file must not be mistaken for an independently selected
    /// service file. The manager's HOME defaults are explicit fixture inputs.
    #[test]
    fn a_private_xdg_config_is_not_the_login_services() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let private = root.path().join("rig");
        let private_runtime = private.join("runtime");
        let private_config = private.join("xdg/kache/config.toml");
        std::fs::create_dir_all(private_config.parent().unwrap()).unwrap();
        std::fs::write(
            &private_config,
            format!(
                "[cache]\nruntime_dir = {:?}\n",
                private_runtime.to_str().unwrap()
            ),
        )
        .unwrap();
        let socket = private_runtime.join("daemon.sock");

        let service_config = home.join(".config/kache/config.toml");
        let service_store = home.join("service-store");
        assert!(
            !configured_instance_matches(&socket, service_store.clone(), [service_config]).unwrap(),
            "the private instance is not the service's"
        );
        // The mistake this replaces: the private file read as the service's.
        assert!(
            configured_instance_matches(&socket, service_store.clone(), [private_config]).unwrap()
        );
        // The user's own instance stays the service's.
        assert!(
            configured_instance_matches(
                &crate::config::default_daemon_socket(&service_store, &service_store, None),
                service_store,
                [home.join(".config/kache/config.toml")]
            )
            .unwrap()
        );
    }

    #[test]
    fn login_service_configuration_does_not_claim_another_cache_instance() {
        let root = tempfile::tempdir().unwrap();
        let store = root.path().join("cache");
        let configured = root.path().join("runtime");
        let file = root.path().join("config.toml");
        let text = format!(
            "[cache]\nruntime_dir = {:?}\n",
            configured.to_str().unwrap()
        );
        std::fs::write(&file, text).unwrap();
        assert!(
            configured_instance_matches(
                &crate::config::default_daemon_socket(&store, &store, None),
                store.clone(),
                []
            )
            .unwrap()
        );
        assert!(
            !configured_instance_matches(&configured.join("daemon.sock"), store.clone(), [])
                .unwrap()
        );
        assert!(
            configured_instance_matches(
                &configured.join("daemon.sock"),
                store.clone(),
                [file.clone()]
            )
            .unwrap()
        );
        assert!(
            !configured_instance_matches(
                &crate::config::default_daemon_socket(&store, &store, None),
                store.clone(),
                [file.clone()]
            )
            .unwrap()
        );
        std::fs::write(&file, "malformed = [").unwrap();
        assert!(
            configured_instance_matches(
                &crate::config::default_daemon_socket(&store, &store, None),
                store,
                [file]
            )
            .is_err()
        );
    }

    #[cfg(unix)]
    #[test]
    fn manager_command_deadline_bounds_wait_and_caps_diagnostics() {
        use std::{
            process::Command,
            time::{Duration, Instant},
        };
        let error = command_output_until(
            Command::new("sh").args(["-c", "exec sleep 30"]),
            Instant::now() + Duration::from_millis(100),
        )
        .unwrap_err();
        assert!(error.to_string().contains("timed out"));
        let output = command_output_until(
            Command::new("sh").args(["-c", "head -c 20000 /dev/zero >&2; exit 3"]),
            Instant::now() + Duration::from_secs(5),
        )
        .unwrap();
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(output.stderr.len(), 16_384);
        assert!(output.stdout.is_empty());
        assert!(
            command_output_until(Command::new("sh").arg("-c"), Instant::now())
                .unwrap_err()
                .to_string()
                .contains("expired")
        );
    }

    #[test]
    fn test_plist_path() {
        let p = plist_path();
        assert!(p.to_string_lossy().contains("LaunchAgents"));
        assert!(p.to_string_lossy().contains(PLIST_NAME));
    }

    #[test]
    fn test_unit_path() {
        let p = unit_path();
        assert!(p.to_string_lossy().contains("systemd/user"));
        assert!(p.to_string_lossy().contains(UNIT_NAME));
    }

    #[test]
    fn test_service_file_path_returns_some() {
        // On macOS or Linux, should return Some
        let result = service_file_path();
        if cfg!(target_os = "macos") || cfg!(target_os = "linux") {
            assert!(result.is_some());
        }
    }

    #[test]
    fn test_log_dir() {
        let d = log_dir();
        assert!(d.to_string_lossy().contains("Logs/kache"));
    }

    #[test]
    fn test_parse_exe_from_plist() {
        let dir = tempfile::tempdir().unwrap();
        let plist_file = dir.path().join("test.plist");

        let content = r#"<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>ninja.kunobi.kache</string>
    <key>ProgramArguments</key>
    <array>
        <string>/usr/local/bin/kache</string>
        <string>daemon</string>
        <string>run</string>
    </array>
</dict>
</plist>"#;
        fs::write(&plist_file, content).unwrap();

        if cfg!(target_os = "macos") {
            let exe = parse_exe_from_service_file(&plist_file);
            assert_eq!(exe, Some(PathBuf::from("/usr/local/bin/kache")));
        }
    }

    #[test]
    fn test_parse_exe_from_systemd_unit() {
        let dir = tempfile::tempdir().unwrap();
        let unit_file = dir.path().join("kache.service");

        let content = r#"[Unit]
Description=kache build cache daemon

[Service]
Type=simple
ExecStart=/home/user/.cargo/bin/kache daemon run
Restart=on-failure

[Install]
WantedBy=default.target
"#;
        fs::write(&unit_file, content).unwrap();

        if cfg!(target_os = "linux") {
            let exe = parse_exe_from_service_file(&unit_file);
            assert_eq!(exe, Some(PathBuf::from("/home/user/.cargo/bin/kache")));
        }
    }

    #[test]
    fn test_parse_exe_from_nonexistent_file() {
        let result = parse_exe_from_service_file(std::path::Path::new("/nonexistent/path"));
        assert!(result.is_none());
    }

    #[test]
    fn test_parse_exe_from_empty_file() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("empty");
        fs::write(&file, "").unwrap();

        let result = parse_exe_from_service_file(&file);
        assert!(result.is_none());
    }

    #[test]
    fn test_service_exe_problem_accepts_current_exe() {
        if !(cfg!(target_os = "macos") || cfg!(target_os = "linux")) {
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let service_file = dir.path().join("service");
        let current = std::env::current_exe().unwrap();
        write_service_file(&service_file, &current);

        assert_eq!(service_exe_problem(&service_file), None);
    }

    #[test]
    fn test_service_exe_problem_detects_a_removed_exe() {
        if !(cfg!(target_os = "macos") || cfg!(target_os = "linux")) {
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let service_file = dir.path().join("service");
        let stale = dir.path().join("old-kache");
        write_service_file(&service_file, &stale);

        assert_eq!(
            service_exe_problem(&service_file),
            Some(ServiceExeProblem::Missing { recorded: stale })
        );
    }

    #[cfg(unix)]
    #[test]
    fn recorded_exe_problems_are_told_apart() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let current = dir.path().join("kache");
        fs::write(&current, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&current, fs::Permissions::from_mode(0o755)).unwrap();
        let link = dir.path().join("opt-kache");
        std::os::unix::fs::symlink(&current, &link).unwrap();
        let hardlink = dir.path().join("hardlinked-kache");
        fs::hard_link(&current, &hardlink).unwrap();
        let other = dir.path().join("other-kache");
        fs::copy(&current, &other).unwrap();
        let plain = dir.path().join("plain-kache");
        fs::write(&plain, "").unwrap();
        let real = kache_shims::RealFs;
        let id = kache_shims::Fs::identity(&real, &current);
        let check = |recorded: &Path| recorded_exe_problem(recorded, &current, id, None, &real);

        assert_eq!(check(&current), None);
        assert_eq!(check(&link), None);
        assert_eq!(check(&hardlink), None);
        assert_eq!(
            check(&other),
            Some(ServiceExeProblem::OtherBinary {
                recorded: other.clone(),
                current: current.clone()
            })
        );
        assert_eq!(
            check(&plain),
            Some(ServiceExeProblem::NotExecutable {
                recorded: plain.clone()
            })
        );
        let gone = dir.path().join("gone");
        assert_eq!(
            check(&gone),
            Some(ServiceExeProblem::Missing {
                recorded: gone.clone()
            })
        );
        // Without the running binary's identity there is nothing to compare
        // against, which is not the same as healthy.
        assert_eq!(
            recorded_exe_problem(&current, &gone, None, None, &real),
            Some(ServiceExeProblem::Unverifiable {
                recorded: current.clone(),
                current: gone.clone()
            })
        );
    }

    #[cfg(unix)]
    #[test]
    fn services_accept_the_paired_frontend_but_not_another_installation() {
        use kache_shims::Fs;
        let dir = tempfile::tempdir().unwrap();
        let engine = dir.path().join("kache-engine");
        let frontend = dir.path().join("kache");
        let other = dir.path().join("other-kache");
        for path in [&engine, &frontend, &other] {
            kache_fs::testutil::write_executable(path, "#!/bin/sh\nexit 0\n");
        }
        let fs = kache_shims::RealFs;
        let engine_id = fs.identity(&engine);
        let frontend_id = fs.identity(&frontend);
        let check = |recorded| recorded_exe_problem(recorded, &engine, engine_id, frontend_id, &fs);
        assert_eq!(check(&frontend), None);
        assert_eq!(check(&engine), None);
        assert_eq!(
            check(&other),
            Some(ServiceExeProblem::OtherBinary {
                recorded: other,
                current: engine.clone(),
            })
        );
        assert!(matches!(
            recorded_exe_problem(&frontend, &engine, None, frontend_id, &fs),
            Some(ServiceExeProblem::Unverifiable { .. })
        ));
    }

    #[test]
    fn service_exe_problems_name_the_recorded_path() {
        let recorded = PathBuf::from("/nix/store/abc-kache/bin/kache");
        assert_eq!(
            ServiceExeProblem::Missing {
                recorded: recorded.clone()
            }
            .detail(),
            "the service runs /nix/store/abc-kache/bin/kache, which no longer exists"
        );
        assert_eq!(
            ServiceExeProblem::NotExecutable {
                recorded: recorded.clone()
            }
            .detail(),
            "the service runs /nix/store/abc-kache/bin/kache, which is not executable"
        );
        assert_eq!(
            ServiceExeProblem::OtherBinary {
                recorded,
                current: "/usr/bin/kache".into()
            }
            .detail(),
            "the service runs /nix/store/abc-kache/bin/kache, a different file from this kache (/usr/bin/kache)"
        );
        assert_eq!(
            ServiceExeProblem::Unverifiable {
                recorded: "/usr/bin/kache".into(),
                current: "/usr/bin/kache (deleted)".into()
            }
            .detail(),
            "the service runs /usr/bin/kache, which cannot be compared with this kache (/usr/bin/kache (deleted)): its file cannot be read"
        );
    }

    #[test]
    fn install_reports_the_recorded_path_and_warns_when_it_is_versioned() {
        let mut selection = kache_shims::Selection {
            path: "/opt/homebrew/opt/kache/bin/kache".into(),
            kind: kache_shims::Kind::Homebrew,
            stability: kache_shims::Stability::InstallerManaged,
            reason: "Homebrew's opt link for kache, which each upgrade repoints".into(),
        };
        assert_eq!(
            selection_lines(&selection),
            ["Recording /opt/homebrew/opt/kache/bin/kache (Homebrew, installer-managed)."]
        );
        selection.stability = kache_shims::Stability::Versioned;
        let lines = selection_lines(&selection);
        assert_eq!(lines.len(), 2);
        assert!(
            lines[1].contains("Rerun `kache daemon install`"),
            "{lines:?}"
        );
        selection.stability = kache_shims::Stability::Unverified;
        let lines = selection_lines(&selection);
        assert_eq!(lines.len(), 2);
        assert!(lines[1].starts_with("warning: "), "{lines:?}");
        assert!(
            lines[1].contains("may run as a user who cannot reach"),
            "{lines:?}"
        );
    }

    #[test]
    fn test_label_constant() {
        assert_eq!(LABEL, "ninja.kunobi.kache");
    }

    #[test]
    fn test_plist_name_constant() {
        assert_eq!(PLIST_NAME, "ninja.kunobi.kache.plist");
    }

    #[test]
    fn test_unit_name_constant() {
        assert_eq!(UNIT_NAME, "kache.service");
    }

    #[test]
    fn launchd_restarts_only_its_own_config_reload() {
        assert!(finish_launchd_reload(true, Some("ninja.kunobi.kache")).is_err());
        assert!(finish_launchd_reload(false, Some(LABEL)).is_ok());
        assert!(finish_launchd_reload(true, None).is_ok());
        assert!(finish_launchd_reload(true, Some("another.job")).is_ok());
    }

    #[test]
    fn test_launchd_plist_content_includes_exe_and_logs() {
        let content = launchd_plist_content(
            std::path::Path::new("/opt/kache/bin/kache"),
            std::path::Path::new("/var/log/kache/out.log"),
            std::path::Path::new("/var/log/kache/err.log"),
        );
        assert!(content.contains(&format!("<string>{LABEL}</string>")));
        assert!(content.contains("/opt/kache/bin/kache"));
        assert!(content.contains("<string>daemon</string>"));
        assert!(content.contains("<string>run</string>"));
        assert!(content.contains("AssociatedBundleIdentifiers"));
        assert!(content.contains(&format!("<string>{MACOS_BUNDLE_IDENTIFIER}</string>")));
        assert!(content.contains("/var/log/kache/out.log"));
        assert!(content.contains("/var/log/kache/err.log"));
        assert!(content.contains("RunAtLoad"));
    }

    #[test]
    fn test_embedded_macos_info_plist_matches_launchd_identity() {
        let info = include_str!("../assets/macos/Info.plist");
        assert!(info.contains(&format!("<string>{MACOS_BUNDLE_IDENTIFIER}</string>")));
        assert!(info.contains("NSLocalNetworkUsageDescription"));
        assert!(info.contains("build-cache servers configured on your local network"));
    }

    #[test]
    fn test_systemd_unit_content_runs_daemon() {
        let content = systemd_unit_content(std::path::Path::new("/opt/kache/bin/kache"));
        assert!(content.contains("ExecStart=/opt/kache/bin/kache daemon run"));
        assert!(content.contains("Restart=on-failure"));
        assert!(content.contains("WantedBy=default.target"));
        assert!(content.contains("KACHE_LOG=kache=info"));
    }

    #[test]
    fn test_format_service_line_all_states() {
        // Installed, no legacy -> one green line.
        let installed = term::rows(&format_service_line(
            Some(Path::new("/x/kache.plist")),
            false,
            true,
        ));
        assert_eq!(installed, ["  Service   installed   /x/kache.plist"]);

        // Installed + legacy -> adds the migration note.
        let legacy = term::rows(&format_service_line(
            Some(Path::new("/x/old.plist")),
            true,
            true,
        ));
        assert_eq!(legacy.len(), 2);
        assert!(legacy[1].contains("legacy label"));
        assert!(legacy[1].ends_with(&format!("to migrate to {LABEL}")));

        // Not installed but supported -> not-installed with a setup hint.
        let not = term::rows(&format_service_line(None, false, true));
        assert_eq!(
            not,
            ["  Service   not installed   run `kache daemon install` to set up"]
        );

        // Unsupported platform -> single line.
        let unsup = term::rows(&format_service_line(None, false, false));
        assert_eq!(unsup, ["  Service   unsupported platform"]);
    }

    #[test]
    fn the_daemon_row_names_its_state_and_release_once() {
        for (daemon, expected) in [
            ("", "running   version unknown; automatic upgrade disabled"),
            ("1.2.3+build.2", "running   v1.2.3+build.2"),
            (
                "1.2.2",
                "running   v1.2.2; upgrade to v1.2.3+build.1 available",
            ),
            ("1.3.0", "running   v1.3.0; newer than the CLI, kept"),
        ] {
            let lines = term::rows(&[daemon_row(true, Some(daemon), "1.2.3+build.1")]);
            assert_eq!(lines, [format!("  Daemon   {expected}")]);
        }
        assert_eq!(
            term::rows(&[daemon_row(true, None, "1.2.3")]),
            ["  Daemon   running"]
        );
        assert_eq!(
            term::rows(&[daemon_row(false, Some("1.2.3"), "1.2.3")]),
            ["  Daemon   not running   start it with `kache daemon start`"]
        );
    }

    #[test]
    fn test_format_config_status_requires_a_daemon_report() {
        assert_eq!(
            term::rows(&[format_config_status(Some("/daemon/config.toml")).unwrap()]),
            ["  Config   /daemon/config.toml   loaded by the daemon"]
        );
        assert!(format_config_status(None).is_none());
    }

    #[test]
    fn a_startup_log_file_is_shown_like_other_paths() {
        let path = PathBuf::from("/var/run/kache/daemon.log");
        assert_eq!(
            StartupLog::File(path.clone()).human(),
            term::home_path(&path)
        );
        assert_eq!(StartupLog::Journal.human(), StartupLog::Journal.to_string());
    }

    #[test]
    fn test_task_scheduler_xml_content_runs_daemon_via_conhost() {
        // Forward-slash exe path is backslash-normalized; the daemon runs under
        // conhost --headless, restarts on failure, and triggers at logon.
        let content = task_scheduler_xml_content(
            std::path::Path::new("C:/Program Files/kache/kache.exe"),
            "alice",
        );
        assert!(content.contains(r#"--headless "C:\Program Files\kache\kache.exe" daemon run"#));
        assert!(content.contains("<Command>conhost.exe</Command>"));
        assert!(content.contains("<UserId>alice</UserId>"));
        assert!(content.contains("<LogonTrigger>"));
        assert!(content.contains("<RestartOnFailure>"));
        assert!(content.contains(r#"encoding="UTF-16""#));
    }
}
