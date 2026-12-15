//! Compiler invocation capture and synchronous handoff to a running Kache daemon.

#[cfg(any(unix, windows))]
mod execution;
#[cfg(any(unix, windows))]
pub use execution::Execution;

#[cfg(any(unix, windows))]
mod stdio;
#[cfg(any(unix, windows))]
pub use stdio::Stdio;
#[cfg(unix)]
mod creation_mask;
#[cfg(unix)]
pub use creation_mask::creation_mask;
mod argv_file;
#[cfg(any(test, target_os = "macos"))]
mod dyld_env;
#[cfg(target_os = "macos")]
pub use dyld_env::restore_dyld_env;
mod frontend;
pub use frontend::{run, run_with_binary_name};

/// Internal argv envelope passed from the frontend to its companion engine.
pub const FORWARDED_ARGV_FLAG: &str = "--kache-forwarded-argv-v1";

mod entry;
pub use entry::{EngineEntry, engine_entry};

/// Set by the frontend on every engine it starts, carrying its wait for a
/// binary swap (see the `swap` module). An engine of the same release removes
/// it before any other work.
pub const SWAP_ENV: &str = "KACHE_FRONTEND_SWAP";
mod swap;

include!(concat!(env!("OUT_DIR"), "/commands.rs"));
