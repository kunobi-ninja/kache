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
    let (Some(real_name), Some(kache_relative), Some(to_profile)) =
        (fields.next(), fields.next(), fields.next())
    else {
        return Err("found an incomplete .kache-launch record".into());
    };
    if !real_name.ends_with(REAL_SUFFIX) || real_name.contains(['/', '\\']) {
        return Err("found an invalid preserved script name".into());
    }

    let kache = directory.join(to_profile).join(kache_relative);
    if !kache_relative.is_empty() && kache.is_file() {
        let mut command = Command::new(&kache);
        command.env(SHIM_PATH_ENV, &invoked);
        if let Some(code) = run(command) {
            return Ok(code);
        }
    }
    run(Command::new(directory.join(real_name)))
        .ok_or_else(|| "could not start kache or the preserved script".into())
}

/// The child's exit code, or `None` when it could not be started.
fn run(mut command: Command) -> Option<i32> {
    let status = command.args(std::env::args_os().skip(1)).status().ok()?;
    Some(status.code().unwrap_or(1))
}
