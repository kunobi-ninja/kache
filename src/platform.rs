//! Cross-platform helpers for process management and signal handling.
//!
//! The daemon needs to:
//!   - probe whether a recorded PID is still alive (recovery from crashes)
//!   - politely ask another process to exit, then force-kill if it didn't
//!   - wait for an OS-level shutdown signal to flush state and exit cleanly
//!
//! On Unix these all map to libc primitives (kill(2), signal(2)).
//! On Windows they map to OpenProcess/TerminateProcess and the Windows
//! console-control events surfaced by tokio::signal::windows.

static FRONTEND_IMAGE: std::sync::OnceLock<kache_shims::FrontendImage> = std::sync::OnceLock::new();

pub(crate) fn process_context() -> kache_protocol::ProcessContext {
    kache_protocol::ProcessContext {
        pid: std::process::id(),
        #[cfg(unix)]
        // SAFETY: geteuid has no preconditions.
        effective_uid: Some(unsafe { libc::geteuid() }),
        #[cfg(not(unix))]
        effective_uid: None,
        open_file_limits: open_file_limits(),
    }
}

fn open_file_limits() -> Option<kache_protocol::OpenFileLimits> {
    #[cfg(unix)]
    {
        let mut limits = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: limits is a valid output slot.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) } != 0 {
            return None;
        }
        Some(kache_protocol::OpenFileLimits {
            soft: finite_file_limit(limits.rlim_cur),
            hard: finite_file_limit(limits.rlim_max),
        })
    }
    #[cfg(not(unix))]
    None
}

#[cfg(unix)]
#[allow(
    clippy::unnecessary_cast,
    reason = "rlim_t is u64 on Linux and macOS, i64 on FreeBSD"
)]
fn finite_file_limit(limit: libc::rlim_t) -> Option<u64> {
    (limit != libc::RLIM_INFINITY).then_some(limit as u64)
}

pub(crate) fn set_frontend_image(image: kache_shims::FrontendImage) -> anyhow::Result<()> {
    FRONTEND_IMAGE
        .set(image)
        .map_err(|_| anyhow::anyhow!("frontend image already initialized"))
}

pub(crate) fn frontend_executable() -> std::io::Result<std::path::PathBuf> {
    FRONTEND_IMAGE
        .get()
        .map(|image| Ok(image.path.clone()))
        .unwrap_or_else(|| std::env::current_exe().map(|path| kache_shims::frontend_for(&path)))
}

pub(crate) fn frontend_selection() -> Result<kache_shims::Selection, kache_shims::Error> {
    let env = kache_shims::Env::from_process().map_err(kache_shims::Error::CurrentExe)?;
    kache_shims::select_frontend(&env, FRONTEND_IMAGE.get(), &kache_shims::RealFs)
}

/// Release the build directory after daemon configuration has been resolved.
#[cfg(windows)]
pub(crate) fn release_daemon_working_directory(
    runtime: &std::path::Path,
) -> std::io::Result<std::path::PathBuf> {
    let manifest = std::env::current_dir()?.join("Cargo.lock");
    std::fs::create_dir_all(runtime)?;
    std::env::set_current_dir(runtime)?;
    Ok(manifest)
}

/// Opt the daemon out of execution-speed throttling. A daemon started by a
/// login task can serve many builds whose cache lookups wait on this process.
/// Windows still controls core placement and clock speed.
#[cfg(windows)]
#[mutants::skip] // Windows API adapter; the Windows test below reads the state it sets.
pub(crate) fn disable_execution_speed_throttling() -> std::io::Result<()> {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, PROCESS_POWER_THROTTLING_CURRENT_VERSION,
        PROCESS_POWER_THROTTLING_EXECUTION_SPEED, PROCESS_POWER_THROTTLING_STATE,
        ProcessPowerThrottling, SetProcessInformation,
    };
    // Execution speed in the control mask and not in the state mask turns
    // throttling off. Leaving it out of both lets Windows decide.
    let state = PROCESS_POWER_THROTTLING_STATE {
        Version: PROCESS_POWER_THROTTLING_CURRENT_VERSION,
        ControlMask: PROCESS_POWER_THROTTLING_EXECUTION_SPEED,
        StateMask: 0,
    };
    // SAFETY: the pseudo handle of this process needs no closing, and `state`
    // is a valid PROCESS_POWER_THROTTLING_STATE that outlives the call.
    let set = unsafe {
        SetProcessInformation(
            GetCurrentProcess(),
            ProcessPowerThrottling,
            (&raw const state).cast(),
            std::mem::size_of::<PROCESS_POWER_THROTTLING_STATE>() as u32,
        )
    };
    if set == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn host_spawn(
    command: &mut std::process::Command,
) -> std::io::Result<std::process::Child> {
    #[cfg(unix)]
    let _admission = kache_ipc::descriptors::spawn_guard();
    command.spawn()
}

/// Run a host utility independently of compiler cancellation and jobserver
/// state. Descriptor admission is excluded only while creating the process.
#[cfg(all(unix, test))]
pub(crate) fn host_output(
    command: &mut std::process::Command,
) -> std::io::Result<std::process::Output> {
    use std::process::Stdio;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = host_spawn(command)?;
    child.wait_with_output()
}

pub(crate) async fn host_output_async(
    command: &mut tokio::process::Command,
) -> std::io::Result<std::process::Output> {
    use std::process::Stdio;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let child = {
        #[cfg(unix)]
        let _admission = kache_ipc::descriptors::spawn_guard();
        command.spawn()?
    };
    child.wait_with_output().await
}

/// Is `pid` safe to hand to `kill(2)` as a single-process target?
///
/// `kill(2)` overloads the pid argument with broadcast modes, and a bogus or
/// sentinel PID that lands in one of them takes down far more than the
/// intended process:
///
///   - `pid == 0`: every process in the *caller's* process group
///   - `pid == -1`: every process the caller has permission to signal, i.e.
///     the user's entire login session
///   - `pid < -1`: the process group `-pid`
///   - `pid == 1`: init/launchd, and negating it yields the `-1` broadcast
///
/// Note that `u32::MAX` casts to `-1`, so a "definitely dead, made-up PID"
/// fixture is exactly the value that wipes the session. Reject anything that
/// is not an ordinary positive PID.
#[cfg(unix)]
fn is_single_process_pid(pid: u32) -> bool {
    pid > 1 && i32::try_from(pid).is_ok()
}

/// Refuse a PID that `kill(2)` would treat as a broadcast selector.
///
/// Production logs and carries on — a corrupt pidfile must not take the daemon
/// down. Tests panic instead: a fixture that reaches here is the exact bug this
/// module exists to prevent, and silently no-oping would let it pass green.
#[cfg(unix)]
fn refuse_unsafe_pid(pid: u32, what: &str) {
    tracing::error!(pid, action = what, "refusing to signal a non-process PID");

    #[cfg(test)]
    panic!(
        "test passed PID {pid} to {what}; kill(2) reads that as a broadcast \
         selector (0 = our process group, -1 = every process the user owns). \
         Use a real spawned child, not a sentinel PID."
    );
}

/// Parent of `pid`, or None when that cannot be established — no usable `ps`,
/// or the process is already gone.
#[cfg(all(unix, test))]
fn parent_pid(pid: u32) -> Option<u32> {
    let out =
        host_output(std::process::Command::new("ps").args(["-o", "ppid=", "-p", &pid.to_string()]))
            .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u32>()
        .ok()
}

/// Test-only blast radius limit: a unit test may only signal processes it
/// actually spawned.
///
/// The pid guard above rejects the broadcast selectors, but it cannot tell a
/// legitimate target from someone else's PID — and a test that signals a PID
/// it does not own has no correct outcome, only luck. This walks the target's
/// parent chain and refuses anything the test process does not sit above, so
/// a bad fixture fails the test instead of reaching across the machine.
///
/// Compiled only under `cfg(test)`, so production keeps the bare `kill(2)`.
///
/// Fails only on *positive* evidence of non-descent — a chain walked all the
/// way to init without meeting us. Where the chain cannot be resolved at all
/// there is nothing to conclude: the Nix build sandbox ships no `ps`, and
/// treating that silence as "not yours" failed legitimate tests signalling
/// their own children. The value guard above still rejects the broadcast
/// selectors there, which is the catastrophic class; this one is the finer
/// limit and correctly declines to judge without evidence.
#[cfg(all(unix, test))]
fn assert_test_owns_process(pid: u32, what: &str) -> bool {
    let me = std::process::id();
    let mut cursor = pid;

    // Depth-limited: a cycle in the reported parent chain must not hang.
    for _ in 0..64 {
        if cursor == me {
            return true;
        }
        if cursor <= 1 {
            // Reached init having never met ourselves: the target really is
            // somebody else's.
            break;
        }
        let Some(parent) = parent_pid(cursor) else {
            // No usable `ps`, or the process exited mid-walk. Either way we
            // cannot show the target is foreign, so do not claim it is.
            return true;
        };
        cursor = parent;
    }

    panic!(
        "test tried to {what} PID {pid}, which is not a descendant of the test \
         process ({me}). Tests may only signal processes they spawned; a PID \
         from a fixture, a config file, or a `pgrep` sweep belongs to the \
         developer's machine. (A child orphaned before this check — its \
         intermediate parent exited, so init reparented it — also lands here; \
         keep the process you intend to signal a live descendant.)"
    );
}

/// Kill the Unix process group owned by a compiler invocation.
#[cfg(unix)]
pub fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        // `-pid` is the group selector, so pid 1 would negate into the `-1`
        // "signal everything" broadcast and pid 0 into the caller's own group.
        if !is_single_process_pid(pid) {
            refuse_unsafe_pid(pid, "kill_process_group");
            return;
        }
        #[cfg(test)]
        assert_test_owns_process(pid, "SIGKILL the process group of");
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
}

/// Current effective UID. Returns `libc::getuid()` on Unix. On Windows
/// there is no equivalent — UIDs are part of macOS launchctl target
/// strings (`gui/{uid}/...`) and that whole code path is macOS-only, so a
/// stub returning 0 keeps the rest of `service.rs` compilable.
#[cfg(unix)]
pub fn current_uid() -> u32 {
    unsafe { libc::getuid() }
}

#[cfg(not(unix))]
pub fn current_uid() -> u32 {
    0
}

/// Raise the soft open-file limit as far as the hard limit allows. launchd
/// starts agents with a soft limit of 256, as does a stock macOS shell, and a
/// daemon serving a parallel build holds a socket and store files per request
/// (#1361). Returns the old and new soft limit when it changed.
#[cfg(unix)]
pub fn raise_open_file_limit() -> std::io::Result<Option<(libc::rlim_t, libc::rlim_t)>> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid output slot for getrlimit.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // macOS rejects a soft limit above `kern.maxfilesperproc`, and launchd's
    // hard limit is unlimited.
    #[cfg(target_os = "macos")]
    let cap = Some(macos_max_files_per_proc());
    #[cfg(not(target_os = "macos"))]
    let cap = None;
    let Some(target) = open_file_target(limit.rlim_cur, limit.rlim_max, cap) else {
        return Ok(None);
    };
    let before = limit.rlim_cur;
    limit.rlim_cur = target;
    // SAFETY: `limit` is a valid, initialized rlimit.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(Some((before, target)))
}

/// How many malloc arenas the daemon lets glibc keep.
///
/// glibc gives each thread an arena of its own on its first allocation, up
/// to eight per core (1,536 on a 192-thread machine), and keeps what a
/// thread frees for that arena. The daemon runs hundreds of threads, and a
/// sweep's ranking or a housekeeping pass leaves its peak in whichever
/// arena its thread had: a daemon on a 192-thread build host grew from 5.3
/// to 10.9 GB (RSS and swap) in 2.5 hours, in about 1,100 arena heaps. A
/// private daemon serving 30 rounds of builds grew to 3.2 GB holding 43 MB,
/// still growing; with eight arenas it stayed at 0.63 GB from round 20 on.
/// Each thread keeps a cache in front of the arenas (tcache), so a few
/// arenas cost little contention.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub const DAEMON_MALLOC_ARENAS: libc::c_int = 8;

/// Cap glibc's malloc arenas at [`DAEMON_MALLOC_ARENAS`] when the
/// environment leaves the arena limit to Kache.
/// Returns the cap set. Arenas already made stay.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn limit_malloc_arenas() -> Option<libc::c_int> {
    if std::env::var_os("MALLOC_ARENA_MAX").is_some()
        || std::env::var_os("GLIBC_TUNABLES").is_some_and(|tunables| {
            tunables
                .as_encoded_bytes()
                .split(|&byte| byte == b':')
                .any(|entry| entry.starts_with(b"glibc.malloc.arena_max="))
        })
    {
        return None;
    }
    cap_malloc_arenas(DAEMON_MALLOC_ARENAS).then_some(DAEMON_MALLOC_ARENAS)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn cap_malloc_arenas(arenas: libc::c_int) -> bool {
    // SAFETY: mallopt only changes glibc's allocator tuning.
    unsafe { libc::mallopt(libc::M_ARENA_MAX, arenas) == 1 }
}

/// Give the heap's free pages back to the system. glibc returns only the
/// top of each arena on its own; after a sweep freed hundreds of megabytes
/// in the middle of one, those pages stayed resident until reused.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn release_free_heap() {
    // SAFETY: malloc_trim takes the arenas' own locks; 0 keeps no padding.
    unsafe {
        libc::malloc_trim(0);
    }
}

/// This process's resident memory in bytes, from `/proc/self/statm`.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn resident_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf only reads a system constant.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(page).ok().map(|page| pages * page)
}

/// When the daemon gives its free heap back, and why ([`HeapTrim`]).
///
/// Growth: once its resident memory has grown [`HeapTrimGate::GROWTH`] past
/// the lowest it has been since the last trim. Sweeps and the builds'
/// requests leave freed memory in glibc's arenas, which only a trim returns:
/// a busy daemon went from 0.5 to 1.4 GB in the 15 minutes after a sweep,
/// and a trim took it from 2.2 GB to 0.5 GB. Memory that is in use stays,
/// and the next trim waits for as much growth again, so a daemon that really
/// holds more trims no more often.
///
/// Quiet: once the builds have stopped, when it holds
/// [`HeapTrimGate::QUIET_GROWTH`] more than it did at rest (after its last
/// quiet trim, or the least since). A burst's last growth trim runs while
/// the burst's memory is still in use, and what the burst frees after it
/// stays resident until the daemon grows a whole [`HeapTrimGate::GROWTH`]
/// again: four cold builds left a daemon at 0.88 GB for fifteen minutes,
/// half a gigabyte above what a trim leaves. One trim at rest gives it
/// back, and the next waits for another burst, so the daemon's own upkeep
/// without builds is left to the growth rule.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[derive(Debug, Default)]
pub struct HeapTrimGate {
    floor: Option<u64>,
    rest: Option<u64>,
    quiet_trimmed: Option<u64>,
}

/// Why [`HeapTrimGate`] trims.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeapTrim {
    /// The heap grew past its floor.
    Growth,
    /// No build is running, and the heap holds more than at rest. `since`
    /// names the quiet spell: the time of the last build request.
    Quiet { since: u64 },
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
impl HeapTrim {
    pub fn as_str(self) -> &'static str {
        match self {
            HeapTrim::Growth => "growth",
            HeapTrim::Quiet { .. } => "quiet",
        }
    }
}

/// One heap trim [`HeapTrimGate::trim_if_due`] ran: why, the resident bytes
/// before and after, and how long it took.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[derive(Debug)]
pub struct HeapTrimRun {
    pub trim: HeapTrim,
    pub before: u64,
    pub after: u64,
    pub elapsed: std::time::Duration,
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
impl HeapTrimGate {
    pub const GROWTH: u64 = 256 << 20;
    pub const QUIET_GROWTH: u64 = 64 << 20;

    /// Whether to trim at `resident` bytes, and why. `quiet` gives the time
    /// of the last build request once the builds have stopped, and `None`
    /// while they run; it is asked only when the heap holds
    /// [`Self::QUIET_GROWTH`] more than at rest. A quiet spell trims once.
    pub fn due(&mut self, resident: u64, quiet: impl FnOnce() -> Option<u64>) -> Option<HeapTrim> {
        let floor = self.floor.map_or(resident, |floor| floor.min(resident));
        let rest = self.rest.map_or(resident, |rest| rest.min(resident));
        self.floor = Some(floor);
        self.rest = Some(rest);
        let spell = (resident >= rest.saturating_add(Self::QUIET_GROWTH))
            .then(quiet)
            .flatten()
            .filter(|&since| self.quiet_trimmed != Some(since));
        if let Some(since) = spell {
            Some(HeapTrim::Quiet { since })
        } else if resident >= floor.saturating_add(Self::GROWTH) {
            Some(HeapTrim::Growth)
        } else {
            None
        }
    }

    /// A trim for `trim` left `resident` bytes.
    pub fn trimmed(&mut self, trim: HeapTrim, resident: u64) {
        self.floor = Some(resident);
        if let HeapTrim::Quiet { since } = trim {
            self.rest = Some(resident);
            self.quiet_trimmed = Some(since);
        }
    }

    /// Read the resident memory (`resident`: [`resident_bytes`]) and trim
    /// when [`Self::due`] says so. Blocking: `malloc_trim` walks every arena.
    pub fn trim_if_due(
        &mut self,
        resident: impl Fn() -> Option<u64>,
        quiet: impl FnOnce() -> Option<u64>,
    ) -> Option<HeapTrimRun> {
        let before = resident()?;
        let trim = self.due(before, quiet)?;
        let started = std::time::Instant::now();
        release_free_heap();
        let after = resident().unwrap_or(before);
        self.trimmed(trim, after);
        Some(HeapTrimRun {
            trim,
            before,
            after,
            elapsed: started.elapsed(),
        })
    }
}

/// The soft limit to ask for: the hard limit, capped by what the kernel lets
/// one process open. `None` when that is no higher than `soft`.
#[cfg(unix)]
fn open_file_target(
    soft: libc::rlim_t,
    hard: libc::rlim_t,
    cap: Option<libc::rlim_t>,
) -> Option<libc::rlim_t> {
    let target = cap.map_or(hard, |cap| hard.min(cap));
    (target > soft).then_some(target)
}

/// `kern.maxfilesperproc`, or OPEN_MAX (the documented safe ceiling) when
/// the sysctl is unreadable.
#[cfg(target_os = "macos")]
fn macos_max_files_per_proc() -> libc::rlim_t {
    let mut value: libc::c_int = 0;
    let mut size = std::mem::size_of::<libc::c_int>();
    // SAFETY: the name is NUL-terminated and `value`/`size` describe a c_int.
    let status = unsafe {
        libc::sysctlbyname(
            c"kern.maxfilesperproc".as_ptr(),
            (&raw mut value).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if status == 0 && value > 0 {
        value as libc::rlim_t
    } else {
        10_240
    }
}

/// Resolve when the OS asks the daemon to stop. SIGTERM/SIGINT on Unix,
/// Ctrl+C / console-close on Windows.
pub async fn wait_for_shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
        let mut sigint = signal(SignalKind::interrupt()).expect("SIGINT handler");
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
    }
    #[cfg(windows)]
    {
        use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};
        let mut cc = ctrl_c().expect("ctrl_c handler");
        let mut cb = ctrl_break().expect("ctrl_break handler");
        let mut cl = ctrl_close().expect("ctrl_close handler");
        let mut cs = ctrl_shutdown().expect("ctrl_shutdown handler");
        tokio::select! {
            _ = cc.recv() => {}
            _ = cb.recv() => {}
            _ = cl.recv() => {}
            _ = cs.recv() => {}
        }
    }
}

/// Configure a process to be fully detached (in its own process group on Unix,
/// or with detached creation flags on Windows) so that pressing Ctrl-C on the parent
/// does not terminate the child.
pub fn configure_detached_process(cmd: &mut std::process::Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // CREATE_NEW_PROCESS_GROUP = 0x00000200
        // DETACHED_PROCESS = 0x00000008
        cmd.creation_flags(0x00000200 | 0x00000008);
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = cmd;
    }
}

/// Put a Unix compiler child in its own group for invocation cancellation.
#[cfg(unix)]
pub fn configure_process_group(cmd: &mut std::process::Command) {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
}

/// Set on a kache process that kache started for one of its own
/// subcommands. The value is that subcommand.
pub const SELF_SPAWN_ENV: &str = "KACHE_SELF_SPAWN";

/// A command that runs the kache binary at `exe` as `kache <subcommand>`.
///
/// Under a compiler-name shim `exe` can be the shim itself: macOS reports
/// the symlink it was started through (`.../shims/cc`), and a Windows shim
/// is a copy named `gcc.exe`. main routes on argv[0] before it parses a
/// subcommand, so the child would run as the compiler. On Unix argv[0] is
/// set to `kache`. Windows cannot set it, so [`SELF_SPAWN_ENV`] tells main
/// which subcommand to expect there, and on Unix as a second guard.
pub fn self_command(exe: &std::path::Path, subcommand: &str) -> std::process::Command {
    let mut cmd = std::process::Command::new(exe);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.arg0("kache");
    }
    cmd.arg(subcommand).env(SELF_SPAWN_ENV, subcommand);
    cmd
}

/// Whether this process is a [`self_command`] child: [`SELF_SPAWN_ENV`] is
/// set and names the subcommand in argv[1]. Both are required, so a leaked
/// variable cannot turn a compile into a CLI call.
pub fn is_self_spawn(argv: &[String], self_spawn: Option<&std::ffi::OsStr>) -> bool {
    match (argv.get(1), self_spawn) {
        (Some(subcommand), Some(expected)) => std::ffi::OsStr::new(subcommand) == expected,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    /// The arenas glibc has, read from malloc_info's XML.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn malloc_arena_count() -> usize {
        let mut buffer: *mut libc::c_char = std::ptr::null_mut();
        let mut size: libc::size_t = 0;
        // SAFETY: open_memstream owns `buffer` until fclose, which leaves it
        // NUL-terminated for us to read and free.
        let xml = unsafe {
            let stream = libc::open_memstream(&mut buffer, &mut size);
            assert!(!stream.is_null());
            assert_eq!(libc::malloc_info(0, stream), 0);
            libc::fclose(stream);
            let xml = std::ffi::CStr::from_ptr(buffer)
                .to_string_lossy()
                .into_owned();
            libc::free(buffer.cast());
            xml
        };
        xml.matches("<heap nr=").count()
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn the_heap_is_trimmed_after_growth_and_once_when_the_builds_stop() {
        use super::HeapTrim::{Growth, Quiet};
        const MIB: u64 = 1 << 20;
        let busy = || None;
        let mut gate = super::HeapTrimGate::default();
        assert_eq!(
            gate.due(500 * MIB, || Some(0)),
            None,
            "the first reading only sets the floor"
        );
        assert_eq!(gate.due(700 * MIB, busy), None);
        // A sweep's own trim lowered it: growth counts from there.
        assert_eq!(gate.due(300 * MIB, busy), None);
        assert_eq!(gate.due(555 * MIB, busy), None);
        assert_eq!(gate.due(556 * MIB, busy), Some(Growth));
        // Memory in use stays: the next trim waits for as much growth again.
        gate.trimmed(Growth, 550 * MIB);
        assert_eq!(gate.due(805 * MIB, busy), None);
        assert_eq!(gate.due(806 * MIB, busy), Some(Growth));
        gate.trimmed(Growth, 790 * MIB);
        // The builds stopped: what they freed after the last trim goes back,
        // measured from rest (300 MiB), not from that trim (790 MiB).
        assert_eq!(gate.due(870 * MIB, || Some(7)), Some(Quiet { since: 7 }));
        gate.trimmed(Quiet { since: 7 }, 320 * MIB);
        assert_eq!(
            gate.due(383 * MIB, || panic!("asked below rest + QUIET_GROWTH")),
            None
        );
        // Once per quiet spell: the daemon's own upkeep may grow meanwhile.
        assert_eq!(gate.due(500 * MIB, || Some(7)), None);
        assert_eq!(gate.due(500 * MIB, || Some(9)), Some(Quiet { since: 9 }));
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_due_trim_reports_both_readings_and_moves_the_floor() {
        use std::cell::RefCell;
        const MIB: u64 = 1 << 20;
        let mut gate = super::HeapTrimGate::default();
        assert!(gate.trim_if_due(|| None, || Some(0)).is_none());
        assert!(gate.trim_if_due(|| Some(300 * MIB), || None).is_none());
        // Popped from the end: before, then after.
        let readings = RefCell::new(vec![310 * MIB, 900 * MIB]);
        let read = || readings.borrow_mut().pop();
        let run = gate.trim_if_due(read, || None).expect("600 MiB of growth");
        assert_eq!(run.trim, super::HeapTrim::Growth);
        assert_eq!((run.before, run.after), (900 * MIB, 310 * MIB));
        assert_eq!(gate.floor, Some(310 * MIB));
        // An unreadable second reading keeps the first.
        let readings = RefCell::new(vec![700 * MIB]);
        let read = || readings.borrow_mut().pop();
        let run = gate.trim_if_due(read, || None).expect("390 MiB of growth");
        assert_eq!((run.before, run.after), (700 * MIB, 700 * MIB));
        assert_eq!(super::HeapTrim::Growth.as_str(), "growth");
        assert_eq!(super::HeapTrim::Quiet { since: 3 }.as_str(), "quiet");
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn resident_bytes_reads_this_process() {
        let resident = super::resident_bytes().unwrap();
        assert!(resident > 1 << 20, "{resident}");
    }

    /// Run the ignored test `name` of this binary in a process of its own,
    /// with only the requested allocator setting.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    fn run_fixture(name: &str, setting: Option<(&str, &str)>) {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args([
            "--exact",
            name,
            "--ignored",
            "--test-threads=1",
            "--nocapture",
        ]);
        command
            .env_remove("MALLOC_ARENA_MAX")
            .env_remove("GLIBC_TUNABLES");
        if let Some((name, value)) = setting {
            command.env(name, value);
        }
        let output = command.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// glibc fixes its arena limit the first time a thread finds more than
    /// eight arenas, and ignores `M_ARENA_MAX` after that: in a test process
    /// whose other tests' threads got there first, the cap cannot work, as it
    /// cannot in a daemon that sets it late. So the check runs in a process
    /// of its own, as the daemon sets the cap, before its threads start.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn capped_malloc_arenas_stop_many_threads_making_one_each() {
        run_fixture("platform::tests::capped_malloc_arenas_fixture", None);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn a_malloc_arena_max_from_the_environment_wins() {
        run_fixture(
            "platform::tests::capped_malloc_arenas_fixture",
            Some(("MALLOC_ARENA_MAX", "2")),
        );
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn an_arena_max_from_glibc_tunables_wins() {
        run_fixture(
            "platform::tests::capped_malloc_arenas_fixture",
            Some((
                "GLIBC_TUNABLES",
                "glibc.malloc.tcache_count=7:glibc.malloc.arena_max=2",
            )),
        );
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn unrelated_glibc_tunables_leave_the_daemons_default_limit() {
        run_fixture(
            "platform::tests::capped_malloc_arenas_fixture",
            Some(("GLIBC_TUNABLES", "glibc.malloc.tcache_count=7")),
        );
    }

    /// `free` keeps the pages of a block in the middle of the heap; the trim
    /// gives them back. In a process of its own, so no other test's
    /// allocations move its resident memory.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn releasing_the_free_heap_returns_pages_free_kept() {
        run_fixture("platform::tests::released_heap_fixture", None);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    #[ignore = "run in a process of its own by releasing_the_free_heap_returns_pages_free_kept"]
    fn released_heap_fixture() {
        const MIB: u64 = 1 << 20;
        // 128 MiB in blocks under glibc's mmap threshold, so they come from
        // the heap, written so their pages are resident.
        let blocks: Vec<Vec<u8>> = (0..2048)
            .map(|_| std::hint::black_box(vec![1u8; 64 << 10]))
            .collect();
        // Above them, so freeing them leaves a hole rather than a top to trim.
        let guard = std::hint::black_box(vec![1u8; 64 << 10]);
        drop(blocks);
        let kept = super::resident_bytes().unwrap();
        super::release_free_heap();
        let after = super::resident_bytes().unwrap();
        drop(guard);
        assert!(
            after + 64 * MIB <= kept,
            "{kept} bytes resident became {after}"
        );
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    #[ignore = "run in a process of its own by the arena tests above"]
    fn capped_malloc_arenas_fixture() {
        use std::sync::{Arc, Barrier};
        if std::env::var_os("MALLOC_ARENA_MAX").is_some()
            || std::env::var("GLIBC_TUNABLES")
                .is_ok_and(|value| value.contains("glibc.malloc.arena_max="))
        {
            // glibc applies the environment's value itself.
            assert_eq!(super::limit_malloc_arenas(), None);
            return;
        }
        assert_eq!(
            super::limit_malloc_arenas(),
            Some(super::DAEMON_MALLOC_ARENAS)
        );
        let before = malloc_arena_count();
        // A thread takes an arena of its own on its first allocation while
        // the count is under the cap: 32 threads alive at once would make 32.
        let barrier = Arc::new(Barrier::new(33));
        let threads: Vec<_> = (0..32)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let block = std::hint::black_box(vec![1u8; 4096]);
                    barrier.wait();
                    barrier.wait();
                    drop(block);
                })
            })
            .collect();
        barrier.wait();
        let during = malloc_arena_count();
        barrier.wait();
        for thread in threads {
            thread.join().unwrap();
        }
        let cap = super::DAEMON_MALLOC_ARENAS as usize;
        assert!(
            during <= before.max(cap),
            "{before} arenas became {during} with the cap at {cap}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn host_utilities_capture_bytes_without_request_cancellation() {
        let script = "read ignored; printf '\\377host-out'; printf '\\376host-err' >&2; exit 7";
        let check = |output: std::process::Output| {
            assert_eq!(output.status.code(), Some(7));
            assert_eq!(output.stdout, b"\xffhost-out");
            assert_eq!(output.stderr, b"\xfehost-err");
        };
        {
            let token = crate::invocation::process::Cancellation::default();
            token.cancel();
            let _scope = crate::invocation::process::CancellationScope::enter(Some(token));
            check(
                super::host_output(std::process::Command::new("/bin/sh").args(["-c", script]))
                    .unwrap(),
            );
        }
        check(
            super::host_output_async(tokio::process::Command::new("/bin/sh").args(["-c", script]))
                .await
                .unwrap(),
        );
    }

    #[cfg(unix)]
    #[test]
    fn host_utility_wait_does_not_hold_descriptor_admission() {
        let root = tempfile::tempdir().unwrap();
        let ready = root.path().join("ready");
        let release = root.path().join("release");
        std::thread::scope(|threads| {
            let worker = threads.spawn(|| {
                super::host_output(std::process::Command::new("/bin/sh")
                    .args(["-c", "printf ready > \"$READY\"; while [ ! -e \"$RELEASE\" ]; do sleep .01; done"])
                    .env("PATH", env!("PATH"))
                    .env("READY", &ready).env("RELEASE", &release)).unwrap()
            });
            let started = std::time::Instant::now();
            while !ready.exists() && started.elapsed() < std::time::Duration::from_secs(3) {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            let (tx, rx) = std::sync::mpsc::channel();
            threads.spawn(move || {
                let _admission = kache_ipc::descriptors::spawn_guard();
                let _ = tx.send(());
            });
            let admitted = rx.recv_timeout(std::time::Duration::from_secs(1));
            // Release before asserting so a regression cannot strand the child.
            std::fs::write(&release, b"go").unwrap();
            assert!(worker.join().unwrap().status.success());
            assert!(ready.exists());
            admitted.expect("host utility held admission while waiting for its child");
        });
    }

    /// Is a usable `ps` on PATH? Tests that assert on the parent-chain walk
    /// need to know before asserting — the Nix build sandbox has none, and
    /// there the guard deliberately allows instead of judging.
    ///
    /// Deliberately does not call `parent_pid`: this is the skip condition for
    /// tests that pin `parent_pid` itself, so routing through it would let a
    /// mutant that stubs it out downgrade those tests to silent skips.
    #[cfg(unix)]
    fn ps_available() -> bool {
        std::env::var_os("PATH")
            .is_some_and(|path| std::env::split_paths(&path).any(|dir| dir.join("ps").is_file()))
    }

    #[cfg(unix)]
    #[test]
    fn reported_process_context_preserves_finite_and_unlimited_limits() {
        assert_eq!(super::finite_file_limit(256), Some(256));
        assert_eq!(super::finite_file_limit(libc::RLIM_INFINITY), None);
        let context = super::process_context();
        assert_eq!(context.pid, std::process::id());
        assert!(context.effective_uid.is_some());
        assert!(context.open_file_limits.is_some());
    }

    /// launchd's 256/unlimited must land on the per-process cap, never on
    /// RLIM_INFINITY (which macOS rejects), and a limit that is already as
    /// high as allowed is left alone.
    #[cfg(unix)]
    #[test]
    fn open_file_target_takes_the_hard_limit_up_to_the_cap() {
        use super::open_file_target;
        assert_eq!(
            open_file_target(256, libc::RLIM_INFINITY, Some(61_440)),
            Some(61_440)
        );
        assert_eq!(open_file_target(1024, 524_288, None), Some(524_288));
        assert_eq!(open_file_target(256, 4096, Some(61_440)), Some(4096));
        assert_eq!(open_file_target(4096, 4096, None), None);
        assert_eq!(
            open_file_target(61_440, libc::RLIM_INFINITY, Some(61_440)),
            None
        );
        assert_eq!(open_file_target(8192, 524_288, Some(4096)), None);
    }

    /// Lowering the soft limit is always allowed, so setting it one below
    /// the target gives the raise something to do on any host. A soft limit
    /// already above the target (a shell's `ulimit -n`) is never lowered.
    #[cfg(unix)]
    #[test]
    fn raise_open_file_limit_restores_a_lowered_limit_once() {
        let current = || {
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            assert_eq!(
                unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) },
                0
            );
            limit
        };
        #[cfg(target_os = "macos")]
        let cap = Some(super::macos_max_files_per_proc());
        #[cfg(not(target_os = "macos"))]
        let cap = None;
        let mut limit = current();
        let target = super::open_file_target(0, limit.rlim_max, cap).unwrap();
        limit.rlim_cur = target - 1;
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        assert_eq!(
            super::raise_open_file_limit().unwrap(),
            Some((target - 1, target))
        );
        assert_eq!(current().rlim_cur, target);
        assert_eq!(super::raise_open_file_limit().unwrap(), None);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_cap_reads_kern_maxfilesperproc() {
        // The Nix build sandbox has no sysctl binary; `Test (macOS)` runs this.
        let Ok(out) = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "kern.maxfilesperproc"])
            .output()
        else {
            return;
        };
        let expected: libc::rlim_t = String::from_utf8(out.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(super::macos_max_files_per_proc(), expected);
    }

    /// The program stays the path kache was started through; only argv
    /// changes, so the child is the same binary under the name `kache`.
    #[test]
    fn self_command_names_the_subcommand_in_argv_and_the_environment() {
        let exe = std::path::Path::new("/x/shims/cc");
        let cmd = super::self_command(exe, "gc");
        assert_eq!(cmd.get_program(), exe.as_os_str());
        let args: Vec<_> = cmd.get_args().collect();
        assert_eq!(args, ["gc"]);
        let marker = cmd
            .get_envs()
            .find(|(name, _)| *name == super::SELF_SPAWN_ENV)
            .and_then(|(_, value)| value);
        assert_eq!(marker, Some(std::ffi::OsStr::new("gc")));
    }

    /// Prints this process's argv[0] when run as a child of
    /// [`self_command_runs_as_kache_on_unix`]. On stderr: with one test
    /// thread, libtest puts its own progress text on the same stdout line.
    #[cfg(unix)]
    #[test]
    #[ignore = "child fixture for self_command_runs_as_kache_on_unix"]
    fn print_argv0_fixture() {
        if std::env::var_os("KACHE_TEST_PRINT_ARGV0").is_some() {
            eprintln!("argv0={}", std::env::args().next().unwrap_or_default());
        }
    }

    /// std has no getter for argv[0], so a real child reports it. The child
    /// is this test binary: a shell can be a multi-call binary (busybox in
    /// the Nix build) that picks its applet from argv[0].
    #[cfg(unix)]
    #[test]
    fn self_command_runs_as_kache_on_unix() {
        let exe = std::env::current_exe().unwrap();
        let output = super::self_command(&exe, "--exact")
            .args([
                "platform::tests::print_argv0_fixture",
                "--ignored",
                "--nocapture",
            ])
            .env("KACHE_TEST_PRINT_ARGV0", "1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.lines().any(|line| line == "argv0=kache"),
            "argv[0] must be kache, not the path the program was started from: {stderr}"
        );
    }

    fn argv(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn self_spawn_needs_the_marker_to_name_argv1() {
        use std::ffi::OsStr;
        let gc = Some(OsStr::new("gc"));
        assert!(super::is_self_spawn(&argv(&["/x/shims/cc", "gc"]), gc));
        assert!(super::is_self_spawn(
            &argv(&["gcc.exe", "daemon", "run"]),
            Some(OsStr::new("daemon"))
        ));
        // A user compile under a leaked marker stays a compile.
        assert!(!super::is_self_spawn(&argv(&["cc", "foo.c"]), gc));
        // The subcommand without the marker is a compile of a file named gc.
        assert!(!super::is_self_spawn(&argv(&["cc", "gc"]), None));
        assert!(!super::is_self_spawn(&argv(&["cc"]), gc));
        assert!(!super::is_self_spawn(&[], gc));
    }

    #[cfg(unix)]
    #[test]
    fn broadcast_pids_are_not_single_process_targets() {
        // The kill(2) broadcast selectors. `u32::MAX` is the dangerous one:
        // it casts to -1, which signals the user's entire session.
        for pid in [0, 1, u32::MAX] {
            assert!(
                !super::is_single_process_pid(pid),
                "pid {pid} must never be signalled as a single process"
            );
        }
        assert!(super::is_single_process_pid(std::process::id()));
    }

    #[cfg(unix)]
    #[test]
    fn signalling_a_process_the_test_does_not_own_panics() {
        // Needs a working `ps`: without one the guard deliberately allows
        // rather than judging, so there is nothing to assert. The Nix build
        // sandbox has no `ps`; the mutation and Test lanes do.
        //
        // Probe for the tool directly rather than asking `parent_pid`, which
        // is part of what this test pins: gating on it would let a mutant that
        // stubs it out silently turn this test into a skip.
        if !ps_available() {
            return;
        }

        // The test runner that spawned us: a live PID, definitely not ours.
        // `assert_test_owns_process` only inspects the parent chain — it
        // never signals — so this stays harmless even if the check regresses.
        let parent = unsafe { libc::getppid() } as u32;
        let outcome =
            std::panic::catch_unwind(|| super::assert_test_owns_process(parent, "SIGTERM"));

        let panic_msg = *outcome
            .expect_err("signalling a non-descendant must fail the test")
            .downcast::<String>()
            .expect("guard panics with a message");
        assert!(
            panic_msg.contains("not a descendant of the test process"),
            "unexpected panic message: {panic_msg}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn owning_a_process_is_not_claimed_without_evidence() {
        // The complement of the test above: where the parent chain cannot be
        // resolved the guard must allow, not panic. Pin it against a PID that
        // no `ps` can answer for, which is the same shape as the missing-`ps`
        // sandbox and the reaped-child race.
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        child.kill().expect("kill child");
        child.wait().expect("reap child");

        assert!(
            super::assert_test_owns_process(pid, "probe"),
            "an unresolvable chain must not be reported as foreign"
        );
    }

    #[cfg(unix)]
    #[test]
    #[should_panic(expected = "broadcast")]
    fn a_broadcast_pid_fails_the_test_that_supplied_it() {
        // `refuse_unsafe_pid` contains no kill call at all, so exercising the
        // rejection path here is safe even if every other guard regresses.
        super::refuse_unsafe_pid(u32::MAX, "terminate_process");
    }

    // Deliberately NOT tested: calling `terminate_process(u32::MAX)` and
    // asserting a bystander process survived. That test passes by doing
    // nothing and fails by killing the developer's entire login session —
    // and this repo runs cargo-mutants, which would build exactly the
    // compromised guard that makes it fire (see kunobi-ninja/kache history
    // for the session-wipe this module now prevents). The guard is a plain
    // early return over `is_single_process_pid`, so pinning the predicate
    // above pins the behaviour without arming a live round.

    #[cfg(windows)]
    #[test]
    fn daemon_opts_out_of_execution_speed_throttling() {
        // The policy affects every thread in the process, including other tests.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "platform::tests::execution_speed_fixture",
                "--ignored",
                "--nocapture",
            ])
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(windows)]
    #[test]
    #[ignore = "process-wide power policy fixture"]
    fn execution_speed_fixture() {
        use windows_sys::Win32::System::Threading::{
            GetCurrentProcess, GetProcessInformation, PROCESS_POWER_THROTTLING_CURRENT_VERSION,
            PROCESS_POWER_THROTTLING_EXECUTION_SPEED, PROCESS_POWER_THROTTLING_STATE,
            ProcessPowerThrottling, SetProcessInformation,
        };
        let speed = PROCESS_POWER_THROTTLING_EXECUTION_SPEED;
        let size = std::mem::size_of::<PROCESS_POWER_THROTTLING_STATE>() as u32;
        let throttled = PROCESS_POWER_THROTTLING_STATE {
            Version: PROCESS_POWER_THROTTLING_CURRENT_VERSION,
            ControlMask: speed,
            StateMask: speed,
        };
        // SAFETY: the current process handle and input buffer are valid for the call.
        let set = unsafe {
            SetProcessInformation(
                GetCurrentProcess(),
                ProcessPowerThrottling,
                (&raw const throttled).cast(),
                size,
            )
        };
        assert_ne!(set, 0, "{}", std::io::Error::last_os_error());
        let read_speed = || {
            let mut state = PROCESS_POWER_THROTTLING_STATE {
                Version: PROCESS_POWER_THROTTLING_CURRENT_VERSION,
                ..Default::default()
            };
            // SAFETY: the output buffer is writable for the supplied size.
            let read = unsafe {
                GetProcessInformation(
                    GetCurrentProcess(),
                    ProcessPowerThrottling,
                    (&raw mut state).cast(),
                    size,
                )
            };
            assert_ne!(read, 0, "{}", std::io::Error::last_os_error());
            (state.ControlMask & speed, state.StateMask & speed)
        };
        assert_eq!(read_speed(), (speed, speed));
        super::disable_execution_speed_throttling().unwrap();
        assert_eq!(read_speed(), (speed, 0));
    }

    #[cfg(unix)]
    #[test]
    fn current_uid_matches_libc_getuid() {
        let expected = unsafe { libc::getuid() };
        assert_eq!(super::current_uid(), expected);
    }

    #[cfg(not(unix))]
    #[test]
    fn current_uid_is_stub_zero_off_unix() {
        assert_eq!(super::current_uid(), 0);
    }
}
