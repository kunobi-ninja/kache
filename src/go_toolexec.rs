//! `kache toolexec`: one Go toolchain step under the scheduler.
//!
//! Go runs every toolchain step through the program its `-toolexec` flag
//! names, as `<program> <tool> <args>`. A compile, assemble, vet or link step
//! waits for a slot in the machine-wide pool and then runs the tool unchanged;
//! other tools and version queries run at once. Kache never caches Go outputs,
//! so Go's own cache keys and results stay Go's.

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::process::Command;

use kache_protocol::{SchedulerDecision, SchedulerPhase};
use kache_shims::toolexec::{Invocation, Step, classify, parse, wants_help};

use crate::config::Config;
use crate::events::EventResult;
use crate::test_runner::{Disposition, exit_disposition, finish, signals};
use crate::wrapper::{EventInputs, scheduled_passthrough};

/// The pass-through reason of a paced Go step. Free text without a `kind|`
/// prefix: `not-a-compile|` would make the report count Go compiles as probes.
pub(crate) const GO_TOOL_REASON: &str =
    "Go toolchain step: scheduled only; kache does not cache Go outputs";

const HELP: &str =
    "Run one Go toolchain step under kache's scheduler (experimental; go's -toolexec hook)";

const USAGE: &str = "Usage: kache toolexec [--root=DIR] <TOOL> [ARGS]...";

/// Exit code when kache cannot run the tool.
const RUN_FAILED: i32 = 1;

/// The prefix of the launcher's own messages.
const TOOLEXEC_LABEL: &str = "kache toolexec: ";

/// Exit code for a launcher call without a tool.
const USAGE_ERROR: i32 = 2;

/// The scheduler's weight key for a step: its tool and package.
pub(crate) fn weight_key(tool: &str, import_path: Option<&str>) -> Option<String> {
    import_path.map(|path| format!("go:{tool}:{path}"))
}

/// The name an event carries: the package, else the tool.
pub(crate) fn event_name(tool: &str, import_path: Option<&str>) -> String {
    import_path.map_or_else(|| format!("go {tool}"), str::to_owned)
}

/// Run `command` in place of this process. On Unix the launcher becomes the
/// tool; elsewhere it waits for it. Returns only when the tool ended or could
/// not be run; a failure prints `label` first (a prefix such as
/// `"kache toolexec: "`).
pub(crate) fn exec_unchanged(mut command: Command, program: &OsStr, label: &str) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = command.exec();
        run_failed(label, program, &error)
    }
    #[cfg(not(unix))]
    {
        match command.status() {
            Ok(status) => status.code().unwrap_or(RUN_FAILED),
            Err(error) => run_failed(label, program, &error),
        }
    }
}

fn run_failed(label: &str, program: &OsStr, error: &dyn std::fmt::Display) -> i32 {
    eprintln!(
        "{label}cannot run {}: {error}",
        Path::new(program).display()
    );
    RUN_FAILED
}

fn unchanged_command(invocation: &Invocation<'_>) -> Command {
    let mut command = Command::new(invocation.tool);
    command.args(invocation.args);
    command
}

/// Run one toolchain step and return the exit code for Go.
pub(crate) fn run(args: &[OsString]) -> i32 {
    if wants_help(args) {
        println!("{HELP}\n\n{USAGE}");
        return 0;
    }
    let Some(invocation) = parse(args) else {
        eprintln!("kache toolexec: expected a tool to run\n\n{USAGE}");
        return USAGE_ERROR;
    };
    let active = std::env::var_os(crate::KACHE_ACTIVE_ENV);
    match classify(invocation.tool, invocation.args, active.as_deref()) {
        Step::Exec => exec_unchanged(
            unchanged_command(&invocation),
            invocation.tool,
            TOOLEXEC_LABEL,
        ),
        Step::Pace { tool, is_link } => run_paced(&invocation, tool, is_link),
    }
}

/// Wait for a slot and run the step; log a pass-through event only when it
/// waited for its permit. Any trouble loading the configuration runs the step
/// unchanged, so the scheduler never makes a step fail.
fn run_paced(invocation: &Invocation<'_>, tool: &'static str, is_link: bool) -> i32 {
    let mut env = crate::invocation::InvocationEnv::capture();
    let config = match Config::load_for(&env).and_then(|config| {
        env.validate()?;
        Ok(config)
    }) {
        Ok(config) if !config.disabled && config.scheduler => config,
        _ => {
            return exec_unchanged(
                unchanged_command(invocation),
                invocation.tool,
                TOOLEXEC_LABEL,
            );
        }
    };
    crate::init_logging(crate::LogMode::Wrapper);
    let _scopes = crate::enter_scheduler_scopes(&config, None);
    env.set(crate::KACHE_ACTIVE_ENV, "1");
    let import_path = env.var("TOOLEXEC_IMPORTPATH").ok();
    let weight_key = weight_key(tool, import_path.as_deref());
    let name = event_name(tool, import_path.as_deref());
    let root = invocation
        .root
        .map(OsStr::to_string_lossy)
        .or_else(|| env.cwd().map(|cwd| cwd.to_string_lossy()))
        .unwrap_or_default();
    let start = std::time::Instant::now();
    let run_child = || -> anyhow::Result<Disposition> {
        let mut command = env.command(invocation.tool)?;
        command.args(invocation.args);
        let mut child = command.spawn()?;
        signals::forward_to(child.id());
        let status = child.wait()?;
        Ok(exit_disposition(status.code(), signals::of(&status)))
    };
    let event = |disposition: &Disposition| {
        step_event(
            waited_for_a_permit(&crate::opcounts::scheduler_decisions()),
            &root,
            &name,
            start.elapsed().as_millis() as u64,
            disposition,
        )
    };
    match scheduled_passthrough(
        &config,
        true,
        weight_key.as_deref(),
        is_link,
        event,
        run_child,
    ) {
        Ok(disposition) => finish(disposition),
        Err(error) => run_failed(TOOLEXEC_LABEL, invocation.tool, &error),
    }
}

/// Whether a step waited for its permit: a capacity decision that queued, or
/// that saw fewer free slots than it asked for (a wait while the queue was
/// unusable). `permit_wait_ms` cannot tell, because it times the whole
/// acquire, which takes a millisecond or more on a free pool too. A Rust
/// compile counts its flight wait the same way, only once the lock was busy.
fn waited_for_a_permit(decisions: &[SchedulerDecision]) -> bool {
    decisions.iter().any(|decision| {
        decision.phase == SchedulerPhase::Capacity
            && (decision.queued_ms.is_some()
                || decision
                    .available_slots
                    .zip(decision.requested_slots)
                    .is_some_and(|(free, asked)| free < asked))
    })
}

/// The event for a finished step: one only when the step waited for a permit.
fn step_event<'a>(
    waited: bool,
    root: &'a str,
    name: &'a str,
    elapsed_ms: u64,
    disposition: &Disposition,
) -> Option<EventInputs<'a>> {
    if !waited {
        return None;
    }
    let code = match *disposition {
        Disposition::Exit(code) => code,
        Disposition::Signal { fallback, .. } => fallback,
    };
    Some(
        EventInputs::new(root, name, EventResult::Passthrough, elapsed_ms)
            .passthrough_reason(GO_TOOL_REASON.into())
            .exit_code(code),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    #[test]
    fn only_a_step_that_waited_logs_an_event() {
        let done = Disposition::Exit(5);
        assert!(step_event(false, "/w", "pkg", 3, &done).is_none());
        assert!(step_event(true, "/w", "pkg", 3, &done).is_some());
    }

    #[test]
    fn a_step_waited_only_if_it_queued_or_found_too_few_free_slots() {
        use kache_protocol::SchedulerOutcome;
        let capacity = |queued_ms, available_slots| SchedulerDecision {
            phase: SchedulerPhase::Capacity,
            outcome: SchedulerOutcome::Admitted,
            // An uncontended acquire takes milliseconds too.
            elapsed_ms: 4,
            requested_slots: Some(2),
            available_slots,
            queued_ms,
            ..Default::default()
        };
        assert!(!waited_for_a_permit(&[]));
        assert!(!waited_for_a_permit(&[capacity(None, Some(2))]));
        assert!(waited_for_a_permit(&[capacity(Some(0), Some(2))]));
        assert!(waited_for_a_permit(&[capacity(None, Some(1))]));
        let covered = SchedulerDecision {
            phase: SchedulerPhase::Capacity,
            outcome: SchedulerOutcome::LeaseCovered,
            ..Default::default()
        };
        assert!(!waited_for_a_permit(&[covered]));
        let flight = SchedulerDecision {
            phase: SchedulerPhase::Flight,
            ..capacity(Some(9), Some(0))
        };
        assert!(!waited_for_a_permit(&[flight]));
    }

    #[test]
    fn weight_keys_and_event_names_follow_the_import_path() {
        assert_eq!(
            weight_key("compile", Some("example.com/kacheprobe")).as_deref(),
            Some("go:compile:example.com/kacheprobe")
        );
        assert_eq!(weight_key("link", None), None);
        assert_eq!(
            event_name("asm", Some("example.com/kacheprobe/a")),
            "example.com/kacheprobe/a"
        );
        assert_eq!(event_name("link", None), "go link");
    }

    #[test]
    fn help_and_missing_tool_exit_codes() {
        assert_eq!(run(&os(&["--help"])), 0);
        assert_eq!(run(&os(&["-h"])), 0);
        assert_eq!(run(&[]), 2);
        assert_eq!(run(&os(&["--root=/w"])), 2);
    }
}
