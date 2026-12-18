//! Opt-in, monotonic wrapper intervals for Perfetto diagnostics.
//! One file per invocation avoids a shared trace lock during concurrent builds.
//! Each participating thread owns its recorder; intervals are never inferred.

use serde_json::{Value, json};
use std::cell::RefCell;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const MAX_EVENTS: usize = 4096;
static NEXT_THREAD: AtomicU64 = AtomicU64::new(1);
thread_local! {
    static ACTIVE: RefCell<Option<Recorder>> = const { RefCell::new(None) };
    static TRACE_THREAD: u64 = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
}

struct Recorder {
    thread: u64,
    directory: PathBuf,
    start: Instant,
    epoch_us: u64,
    adapter: &'static str,
    unit: String,
    events: Vec<Value>,
    dropped: usize,
}

impl Recorder {
    fn push(&mut self, event: Value) {
        if self.events.len() < MAX_EVENTS {
            self.events.push(event);
        } else {
            self.dropped += 1;
        }
    }

    fn interval(&mut self, name: &str, start_us: u64, duration_us: u64) {
        self.push(json!({
            "name": name, "cat": self.adapter, "ph": "X",
            "pid": std::process::id(), "tid": self.thread,
            "ts": self.epoch_us.saturating_add(start_us), "dur": duration_us,
        }));
    }
}

pub(crate) struct Invocation(bool);
pub(crate) struct Phase(Option<(&'static str, u64)>);

pub(crate) fn start_for(
    adapter: &'static str,
    args: &[String],
    env: &crate::invocation::InvocationEnv,
) -> Invocation {
    start_at(
        env.var_os("KACHE_PHASE_TRACE_DIR")
            .filter(|value| !value.is_empty())
            .and_then(|path| env.resolve(std::path::Path::new(&path))),
        adapter,
        args,
    )
}

fn start_at(directory: Option<PathBuf>, adapter: &'static str, args: &[String]) -> Invocation {
    let Some(directory) = directory.filter(|path| !path.as_os_str().is_empty()) else {
        return Invocation(false);
    };
    ACTIVE.with(|active| {
        let mut active = active.borrow_mut();
        if active.is_some() {
            return Invocation(false);
        }
        *active = Some(Recorder {
            thread: TRACE_THREAD.with(|thread| *thread),
            directory,
            start: Instant::now(),
            epoch_us: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |time| time.as_micros().try_into().unwrap_or(u64::MAX)),
            adapter,
            unit: args
                .windows(2)
                .find(|pair| pair[0] == "--crate-name")
                .map_or_else(|| adapter.to_string(), |pair| pair[1].clone()),
            events: Vec::new(),
            dropped: 0,
        });
        Invocation(true)
    })
}

pub(crate) fn phase(name: &'static str) -> Phase {
    Phase(ACTIVE.with(|active| {
        active
            .borrow()
            .as_ref()
            .map(|recorder| (name, micros(recorder.start.elapsed())))
    }))
}

pub(crate) fn decision(name: &'static str, outcome: &str) {
    ACTIVE.with(|active| {
        if let Some(recorder) = active.borrow_mut().as_mut() {
            let ts = recorder
                .epoch_us
                .saturating_add(micros(recorder.start.elapsed()));
            recorder.push(json!({
                "name": name, "cat": recorder.adapter, "ph": "i", "s": "t",
                "pid": std::process::id(), "tid": recorder.thread, "ts": ts,
                "args": {"outcome": outcome},
            }));
        }
    });
}

pub(crate) fn scheduler_decision(decision: &kache_protocol::SchedulerDecision) {
    ACTIVE.with(|active| {
        if let Some(recorder) = active.borrow_mut().as_mut() {
            let ts = recorder
                .epoch_us
                .saturating_add(micros(recorder.start.elapsed()));
            recorder.push(json!({
                "name": "scheduler_decision", "cat": recorder.adapter, "ph": "i", "s": "t",
                "pid": std::process::id(), "tid": recorder.thread, "ts": ts,
                "args": decision,
            }));
        }
    });
}

fn micros(duration: std::time::Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some((name, start)) = self.0 {
            ACTIVE.with(|active| {
                if let Some(recorder) = active.borrow_mut().as_mut() {
                    let duration = micros(recorder.start.elapsed()).saturating_sub(start);
                    recorder.interval(name, start, duration);
                }
            });
        }
    }
}

impl Drop for Invocation {
    fn drop(&mut self) {
        if !self.0 {
            return;
        }
        let recorder = ACTIVE.with(|active| active.borrow_mut().take());
        if let Some(mut recorder) = recorder {
            let scope = if recorder.adapter == "native-runtime-warmup" {
                "worker-thread"
            } else {
                "wrapper-thread"
            };
            let elapsed = micros(recorder.start.elapsed());
            let root = json!({
                "name": recorder.unit, "cat": recorder.adapter, "ph": "X",
                "pid": std::process::id(), "tid": recorder.thread, "ts": recorder.epoch_us,
                "dur": elapsed, "args": {"dropped_events": recorder.dropped},
            });
            recorder.events.insert(0, root);
            // Diagnostic I/O must not change compiler output or its exit status.
            let _ = (|| -> std::io::Result<()> {
                std::fs::create_dir_all(&recorder.directory)?;
                let mut file = tempfile::Builder::new()
                    .prefix("wrapper-")
                    .suffix(".trace.json")
                    .tempfile_in(&recorder.directory)?;
                write_trace(&mut file, recorder.events, scope)?;
                file.keep().map_err(|error| error.error)?;
                Ok(())
            })();
        }
    }
}

/// Write a finished trace with a single call. Serializing straight into the
/// file issues one write per JSON token, and the trace of a C++ unit holds
/// thousands of events.
fn write_trace(
    mut out: impl std::io::Write,
    events: Vec<Value>,
    scope: &str,
) -> std::io::Result<()> {
    let trace = json!({
        "traceEvents": events,
        "displayTimeUnit": "ms",
        "kache_trace": {"version": 1, "clock": "monotonic", "scope": scope},
    });
    out.write_all(&serde_json::to_vec(&trace)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_invocations_have_separate_trace_lanes() {
        let directory = tempfile::tempdir().unwrap();
        std::thread::scope(|threads| {
            for _ in 0..2 {
                let directory = directory.path();
                threads.spawn(move || {
                    let _invocation = start_at(Some(directory.to_owned()), "cc", &[]);
                    let _phase = phase("compile");
                });
            }
        });
        let mut lanes = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(directory.path()).unwrap() {
            let data: Value =
                serde_json::from_slice(&std::fs::read(entry.unwrap().path()).unwrap()).unwrap();
            for event in data["traceEvents"].as_array().unwrap() {
                assert_eq!(event["pid"], std::process::id());
                let thread = event["tid"].as_u64().unwrap();
                assert_ne!(thread, 0);
                lanes.insert(thread);
            }
        }
        assert_eq!(lanes.len(), 2);
    }

    #[test]
    fn a_trace_reaches_its_file_in_one_write() {
        struct Writes(Vec<Vec<u8>>);
        impl std::io::Write for Writes {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.push(bytes.to_vec());
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let events = (0..500)
            .map(|ts| json!({"name": "input_hash", "ph": "X", "ts": ts, "dur": 1}))
            .collect();
        let mut writes = Writes(Vec::new());
        write_trace(&mut writes, events, "wrapper-thread").unwrap();
        assert_eq!(writes.0.len(), 1);
        let data: Value = serde_json::from_slice(&writes.0[0]).unwrap();
        assert_eq!(data["traceEvents"].as_array().unwrap().len(), 500);
        assert_eq!(data["kache_trace"]["scope"], "wrapper-thread");
    }

    #[test]
    fn records_real_nested_intervals_and_decisions() {
        let directory = tempfile::tempdir().unwrap();
        {
            let _invocation = start_at(
                Some(directory.path().into()),
                "rustc",
                &["--crate-name".into(), "subject".into()],
            );
            let _key = phase("key");
            std::thread::sleep(std::time::Duration::from_millis(2));
            {
                let _child = phase("dep-info");
                decision("prediction", "not-eligible");
            }
        }
        let path = std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let data: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(data["kache_trace"]["scope"], "wrapper-thread");
        let events = data["traceEvents"].as_array().unwrap();
        assert_eq!(events[0]["name"], "subject");
        let named = |name| events.iter().find(|e| e["name"] == name).unwrap();
        let start = |e: &Value| e["ts"].as_u64().unwrap();
        let end = |e: &Value| start(e) + e["dur"].as_u64().unwrap();
        assert!(start(named("dep-info")) > start(named("key")));
        assert!(end(named("dep-info")) <= end(named("key")));
        assert!(end(named("key")) <= end(&events[0]));
        assert_eq!(named("prediction")["args"]["outcome"], "not-eligible");
    }

    #[test]
    fn disabled_and_nested_invocations_do_not_replace_the_recorder() {
        let directory = tempfile::tempdir().unwrap();
        let outer = start_at(Some(directory.path().into()), "rustc", &[]);
        drop(start_at(None, "cc", &[]));
        drop(start_at(Some(directory.path().into()), "cc", &[]));
        decision("prediction", "used");
        assert!(ACTIVE.with(|active| active.borrow().is_some()));
        drop(outer);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
        drop(start_at(None, "cc", &[]));
        assert!(ACTIVE.with(|active| active.borrow().is_none()));
    }

    #[test]
    fn bounded_trace_reports_dropped_events_without_affecting_work() {
        let directory = tempfile::tempdir().unwrap();
        let invocation = start_at(Some(directory.path().into()), "rustc", &[]);
        for _ in 0..4100 {
            decision("prediction", "used");
        }
        drop(invocation);
        let path = std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let data: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(data["traceEvents"].as_array().unwrap().len(), 4097);
        assert_eq!(data["traceEvents"][0]["args"]["dropped_events"], 4);
        let file = tempfile::NamedTempFile::new().unwrap();
        drop(start_at(Some(file.path().into()), "rustc", &[]));
    }
    #[test]
    fn phase_trace_keeps_the_original_scheduler_record() {
        let directory = tempfile::tempdir().unwrap();
        let decision = kache_protocol::SchedulerDecision {
            phase: kache_protocol::SchedulerPhase::Capacity,
            outcome: kache_protocol::SchedulerOutcome::TimeoutFallback,
            elapsed_ms: 30002,
            requested_slots: Some(4),
            available_slots: Some(0),
            ..Default::default()
        };
        {
            let _trace = start_at(Some(directory.path().into()), "rustc", &[]);
            scheduler_decision(&decision);
        }
        let path = std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let data: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let event = data["traceEvents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| event["name"] == "scheduler_decision")
            .unwrap();
        assert_eq!(event["args"], serde_json::to_value(decision).unwrap());
        assert_eq!(event["ph"], "i");
        assert_eq!(event["s"], "t");
    }
}
