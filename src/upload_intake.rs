//! Uploads the daemon's own work asks for, on their way to a durable intent.
//!
//! Writing an intent opens the store and flushes files to the disk, seconds
//! on a busy one, and the publish worker that asks for one still holds the
//! key lock of what it stored; every hand-off queued behind it holds its own.
//! So it leaves the upload here and goes on: a compile that needs one of
//! those keys waits for the store alone, never for an upload.
//!
//! The queue is in memory and bounded. Past [`UPLOAD_INTAKE_CAPACITY`] the
//! oldest request goes: an upload nobody makes costs another machine one
//! compile, where a publish worker standing still costs every build on this
//! one. Shutdown gives the queue a few seconds to become intents on disk.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::daemon::{Daemon, UploadJob};

/// Most uploads waiting for their intent: sixteen full publish queues.
pub(crate) const UPLOAD_INTAKE_CAPACITY: usize = 16 * crate::daemon_publish::PUBLISH_QUEUE_CAPACITY;

#[derive(Default)]
struct State {
    jobs: VecDeque<UploadJob>,
    /// A task is writing intents: one at a time, so each offer either finds
    /// it or starts it.
    running: bool,
    dropped: u64,
}

pub(crate) struct UploadIntake {
    state: Mutex<State>,
    capacity: usize,
    idle: tokio::sync::Notify,
}

impl UploadIntake {
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::default()),
            capacity,
            idle: tokio::sync::Notify::new(),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue `job`, dropping the oldest of a full queue. Never waits.
    pub(crate) fn offer(self: &Arc<Self>, daemon: &Arc<Daemon>, job: UploadJob) {
        // Publishing threads enter the daemon's runtime; there is none in a
        // test of a publish alone, which uploads nothing.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.push(job) {
            let (intake, daemon) = (Arc::clone(self), Arc::clone(daemon));
            runtime.spawn(async move {
                // Says so even when a job panics: the next offer starts anew.
                let _running = Running(Arc::clone(&intake));
                while let Some(job) = intake.next() {
                    let response = daemon.handle_upload(&job).await;
                    if let Some(error) = response.error {
                        tracing::debug!("upload of {} not queued: {error}", job.crate_name);
                    }
                }
            });
        }
    }

    /// Whether the caller has to start the task.
    fn push(&self, job: UploadJob) -> bool {
        let mut state = self.state();
        if state.jobs.len() >= self.capacity {
            state.jobs.pop_front();
            state.dropped += 1;
            let dropped = state.dropped;
            if dropped.is_power_of_two() {
                tracing::warn!(
                    dropped,
                    "more uploads wanted than intents written; dropping the oldest"
                );
            }
        }
        state.jobs.push_back(job);
        !std::mem::replace(&mut state.running, true)
    }

    /// The next job, or `None` and the task is done: an offer from here on
    /// starts another.
    fn next(&self) -> Option<UploadJob> {
        let mut state = self.state();
        let job = state.jobs.pop_front();
        if job.is_none() {
            state.running = false;
        }
        job
    }

    /// Wait for every queued upload's intent, up to `within`. Returns how
    /// many were left.
    pub(crate) async fn drain(&self, within: Duration) -> usize {
        let done = async {
            loop {
                let idle = self.idle.notified();
                tokio::pin!(idle);
                idle.as_mut().enable();
                if !self.state().running {
                    return;
                }
                idle.await;
            }
        };
        match tokio::time::timeout(within, done).await {
            Ok(()) => 0,
            // And the one being written.
            Err(_) => self.state().jobs.len() + 1,
        }
    }
}

struct Running(Arc<UploadIntake>);

impl Drop for Running {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.state().running = false;
        }
        self.0.idle.notify_waiters();
    }
}

#[cfg(test)]
mod tests;
