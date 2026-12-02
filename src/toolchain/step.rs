//! The flow behind a step hook: one step of another tool's build, run as it
//! is or under a permit from the scheduler's pool. Architecture:
//! `src/toolchain/README.md`.

use std::ffi::{OsStr, OsString};
use std::process::Command;

use kache_shims::toolchain::{Step, StepCall, parse_step, wants_help};

use super::{PacedStep, Toolchain};
use crate::LogMode;
use crate::config::Config;
use crate::events::EventResult;
use crate::invocation::InvocationEnv;
use crate::process::{self, Disposition, cannot_run_line, exit_disposition, signals};
use crate::scheduler::step::{Scopes, waited_for_a_permit, with_keyless_permit};
use crate::wrapper::{EventInputs, log_event};

/// Exit code for a call without a tool.
const USAGE_ERROR: i32 = 2;

/// Exit code when the tool cannot run.
const RUN_FAILED: i32 = 1;

/// The scheduler's weight key for a step: its toolchain, its kind and the
/// unit it builds.
pub(crate) fn weight_key(id: &str, kind: &str, unit: &str) -> String {
    format!("{id}:{kind}:{unit}")
}

/// The pass-through reason of a paced step. Its kind keeps the report from
/// counting the step as a compile kache refused, or as a probe.
pub(crate) fn scheduled_only(display: &str) -> String {
    format!("{}|{display} step", crate::report::SCHEDULED_ONLY)
}

/// The prefix of the command's own messages.
fn label(command: &str) -> String {
    format!("kache {command}: ")
}

fn usage(command: &str) -> String {
    format!("Usage: kache {command} [--root=DIR] <TOOL> [ARGS]...")
}

/// The name an event carries: the unit, else the toolchain and the kind.
fn event_name(id: &str, kind: &str, unit: Option<String>) -> String {
    unit.unwrap_or_else(|| format!("{id} {kind}"))
}

/// Whether a step or a driver's test waits for slots under this
/// configuration.
pub(super) fn paces(config: &Config) -> bool {
    !config.disabled && config.scheduler
}

/// The step's tool and arguments in the caller's environment.
fn command(env: &InvocationEnv, call: &StepCall<'_>) -> std::io::Result<Command> {
    let mut command = env.command(call.tool)?;
    command.args(call.args);
    #[cfg(target_os = "macos")]
    kache_client::restore_dyld_env(&mut command);
    Ok(command)
}

/// Print the line for a tool that cannot run and return its exit code.
fn cannot_run(label: &str, call: &StepCall<'_>, error: &dyn std::fmt::Display) -> i32 {
    eprintln!("{}", cannot_run_line(label, call.tool, error));
    RUN_FAILED
}

/// Run the step as it is, in place of this process.
fn unchanged(env: &InvocationEnv, call: &StepCall<'_>, label: &str) -> i32 {
    match command(env, call) {
        Ok(command) => process::exec_unchanged(command, label, RUN_FAILED),
        Err(error) => cannot_run(label, call, &error),
    }
}

/// Run one step behind `step`'s hook and return the exit code for the caller.
pub(crate) fn run(toolchain: &Toolchain, step: &PacedStep, args: &[OsString]) -> i32 {
    let hook = step.hook;
    if wants_help(args) {
        println!("{}\n\n{}", step.help, usage(hook.command));
        return 0;
    }
    let label = label(hook.command);
    let Some(call) = parse_step(args) else {
        eprintln!("{label}expected a tool to run\n\n{}", usage(hook.command));
        return USAGE_ERROR;
    };
    let env = InvocationEnv::capture();
    match hook.decide(&call, env.var_os(crate::KACHE_ACTIVE_ENV).as_deref()) {
        Step::Direct => unchanged(&env, &call, &label),
        Step::Pace { kind, is_link } => paced(toolchain, step, &call, env, kind, is_link),
    }
}

/// Wait for a slot and run the step. One event is logged, and only when the
/// step waited for its permit. Any trouble loading the configuration runs the
/// step unchanged, so the scheduler never makes a step fail.
fn paced(
    toolchain: &Toolchain,
    step: &PacedStep,
    call: &StepCall<'_>,
    mut env: InvocationEnv,
    kind: &str,
    is_link: bool,
) -> i32 {
    let label = label(step.hook.command);
    let config = match Config::load_for(&env).and_then(|config| {
        env.validate()?;
        Ok(config)
    }) {
        Ok(config) if paces(&config) => config,
        _ => return unchanged(&env, call, &label),
    };
    crate::init_logging(LogMode::Wrapper);
    let _scopes = Scopes::enter(&config, None);
    env.set(crate::KACHE_ACTIVE_ENV, "1");
    let id = toolchain.names.id;
    let unit = (step.unit)(&env);
    let key = unit.as_deref().map(|unit| weight_key(id, kind, unit));
    let name = event_name(id, kind, unit);
    let root = call
        .root
        .map(OsStr::to_string_lossy)
        .or_else(|| env.cwd().map(|cwd| cwd.to_string_lossy()))
        .unwrap_or_default();
    let start = std::time::Instant::now();
    let run_child = || -> anyhow::Result<Disposition> {
        let mut child = command(&env, call)?.spawn()?;
        signals::forward_to(child.id());
        let status = child.wait()?;
        Ok(exit_disposition(status.code(), signals::of(&status)))
    };
    let lease = config.test_lease.as_deref();
    match with_keyless_permit(
        &config.cache_dir,
        true,
        key.as_deref(),
        is_link,
        lease,
        run_child,
    ) {
        Ok(disposition) => {
            let waited = waited_for_a_permit(&crate::opcounts::scheduler_decisions());
            let elapsed = start.elapsed().as_millis() as u64;
            let display = toolchain.display;
            if let Some(event) = step_event(waited, &root, &name, elapsed, display, disposition) {
                log_event(&config, event);
            }
            process::finish(disposition)
        }
        Err(error) => cannot_run(&label, call, &error),
    }
}

/// The event for a finished step: one only when the step waited for a permit.
/// A step that died of a signal logs the code its caller sees.
fn step_event<'a>(
    waited: bool,
    root: &'a str,
    name: &'a str,
    elapsed_ms: u64,
    display: &str,
    disposition: Disposition,
) -> Option<EventInputs<'a>> {
    if !waited {
        return None;
    }
    let code = match disposition {
        Disposition::Exit(code) => code,
        Disposition::Signal { fallback, .. } => fallback,
    };
    Some(
        EventInputs::new(root, name, EventResult::Passthrough, elapsed_ms)
            .passthrough_reason(scheduled_only(display))
            .exit_code(code),
    )
}

#[cfg(test)]
mod tests {
    use super::super::fake::{FAKE_PACED, TOOLCHAINS as FAKE};
    use super::*;

    fn os(args: &[&str]) -> Vec<OsString> {
        args.iter().map(OsString::from).collect()
    }

    /// The event of a step that ended as `disposition`, as the log holds it.
    fn logged(waited: bool, disposition: Disposition) -> Option<crate::events::BuildEvent> {
        let dir = tempfile::tempdir().unwrap();
        let config = crate::test_support::test_config(dir.path().to_path_buf());
        step_event(waited, "/w", "example.com/x", 3, "Fake", disposition)
            .map(|inputs| crate::wrapper::build_event_details(&config, inputs))
    }

    #[test]
    fn the_weight_key_joins_id_kind_and_unit() {
        assert_eq!(
            weight_key("fake", "compile", "example.com/x"),
            "fake:compile:example.com/x"
        );
    }

    #[test]
    fn the_reason_is_the_scheduled_only_kind() {
        assert_eq!(scheduled_only("Fake"), "scheduled-only|Fake step");
    }

    #[test]
    fn the_event_name_is_the_unit_or_the_toolchain_and_the_kind() {
        assert_eq!(
            event_name("fake", "link", Some("example.com/x".to_owned())),
            "example.com/x"
        );
        assert_eq!(event_name("fake", "link", None), "fake link");
    }

    #[test]
    fn the_label_and_the_usage_name_the_command() {
        assert_eq!(label("fake-step"), "kache fake-step: ");
        assert_eq!(
            usage("fake-step"),
            "Usage: kache fake-step [--root=DIR] <TOOL> [ARGS]..."
        );
    }

    #[test]
    fn only_an_enabled_kache_with_the_scheduler_on_paces() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::test_support::test_config(dir.path().to_path_buf());
        for (disabled, scheduler, expected) in [
            (false, true, true),
            (true, true, false),
            (false, false, false),
            (true, false, false),
        ] {
            config.disabled = disabled;
            config.scheduler = scheduler;
            assert_eq!(paces(&config), expected, "{disabled} {scheduler}");
        }
    }

    #[test]
    fn an_event_is_built_only_for_a_step_that_waited() {
        assert!(logged(false, Disposition::Exit(5)).is_none());
        let event = logged(true, Disposition::Exit(5)).expect("a step that waited");
        assert_eq!(event.result, EventResult::Passthrough);
        assert_eq!(event.passthrough_reason, "scheduled-only|Fake step");
        assert_eq!(event.crate_name, "example.com/x");
        assert_eq!(event.elapsed_ms, 3);
        assert_eq!(event.exit_code, Some(5));
    }

    #[test]
    fn a_signal_death_logs_the_fallback_code() {
        let killed = Disposition::Signal {
            signal: 9,
            fallback: 137,
        };
        let event = logged(true, killed).expect("a step that waited");
        assert_eq!(event.exit_code, Some(137));
    }

    #[test]
    fn help_and_a_missing_tool_have_their_exit_codes() {
        let run = |args: &[&str]| run(FAKE[0], &FAKE_PACED, &os(args));
        assert_eq!(run(&["--help"]), 0);
        assert_eq!(run(&["-h"]), 0);
        assert_eq!(run(&[]), 2);
        assert_eq!(run(&["--root=/w"]), 2);
    }
}
