//! The Windows program Cargo runs in place of a build script whose run kache
//! caches. `build_script.rs` beside this file is the Unix one; both read the
//! `.kache-launch` record kache writes at install time.
//!
//! Windows has no `exec`: the launcher starts the pinned kache with the path
//! Cargo invoked in `KACHE_BUILD_SCRIPT_PATH`, waits, and exits with its
//! code. Environment names are passed on as Cargo spelled them, `DEP_*`
//! metadata included. When that kache is gone (a pruned or partially restored
//! target directory) it starts the preserved script directly: uncached is
//! always acceptable.

use std::path::Path;
use std::process::Command;

const SHIM_PATH_ENV: &str = "KACHE_BUILD_SCRIPT_PATH";
const LAUNCH_RECORD: &str = ".kache-launch";
const REAL_SUFFIX: &str = ".kache-real";

fn main() {
    let code = launch().unwrap_or_else(|message| {
        eprintln!("kache: build-script launcher {message}");
        127
    });
    std::process::exit(code)
}

fn launch() -> Result<i32, String> {
    let invoked =
        std::env::current_exe().map_err(|error| format!("cannot find itself: {error}"))?;
    launch_at(&invoked, run)
}

pub(crate) fn launch_at(
    invoked: &Path,
    mut start: impl FnMut(Command) -> Option<Result<i32, String>>,
) -> Result<i32, String> {
    let name = invoked.file_name().and_then(|name| name.to_str());
    // A launcher preserved as the real script must never start itself.
    if name.is_none_or(|name| name.ends_with(REAL_SUFFIX)) {
        return Err(
            "was started as the preserved build script; clean the affected package and rebuild"
                .into(),
        );
    }
    let directory = invoked.parent().ok_or("was not started by path")?;
    let record = std::fs::read_to_string(directory.join(LAUNCH_RECORD))
        .map_err(|_| "found no .kache-launch record")?;
    let mut fields = record.split('\0');
    let real_name = fields.next().unwrap_or_default();
    let kache_relative = fields.next().unwrap_or_default();
    let to_profile = fields.next().unwrap_or_default();
    if !real_name.ends_with(REAL_SUFFIX) || real_name.contains(['/', '\\', ':']) {
        return Err("found an invalid preserved script name".into());
    }

    if !kache_relative.is_empty()
        && !kache_relative.starts_with(['/', '\\'])
        && !kache_relative.contains(':')
        && !kache_relative.split(['/', '\\']).any(|part| part == "..")
        && !to_profile.is_empty()
        && to_profile.trim_start_matches("../").is_empty()
    {
        let mut command = Command::new(directory.join(to_profile).join(kache_relative));
        command.env(SHIM_PATH_ENV, invoked);
        if let Some(result) = start(command) {
            return result;
        }
    }
    start(Command::new(directory.join(real_name)))
        .ok_or("could not start kache or the preserved script")?
}

/// Only a failed spawn permits fallback.
fn run(mut command: Command) -> Option<Result<i32, String>> {
    let mut child = command.args(std::env::args_os().skip(1)).spawn().ok()?;
    Some(
        child
            .wait()
            .map(|status| status.code().unwrap_or(1))
            .map_err(|error| format!("could not wait for child: {error}")),
    )
}
