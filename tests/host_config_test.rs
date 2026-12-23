//! The self-hosted CI Macs that run this suite carry a real
//! `/etc/kache/config.toml`. A kache a test spawns must see only the config
//! the test writes, so the shared harness turns the host layer off, the
//! repository's cargo `[env]` turns it off for every child that inherits the
//! test process's environment, and a test opts back in by naming a host file
//! on its own command.

#[allow(dead_code)]
mod common;

use common::{hermetic_command, kache_binary};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, MutexGuard};

/// The tests below read or change this process's `KACHE_HOST_CONFIG`.
static ENV_LOCK: Mutex<()> = Mutex::new(());

/// Holds [`ENV_LOCK`] and puts `KACHE_HOST_CONFIG` back when dropped, so a
/// failing assertion cannot leak a changed value into the next test.
struct HostConfigEnv {
    previous: Option<OsString>,
    _lock: MutexGuard<'static, ()>,
}

impl HostConfigEnv {
    fn lock() -> Self {
        let lock = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        Self {
            previous: std::env::var_os("KACHE_HOST_CONFIG"),
            _lock: lock,
        }
    }

    fn set(&self, value: &Path) {
        // SAFETY: every test here holds ENV_LOCK while it touches the
        // variable, and nothing else in this binary reads it concurrently.
        unsafe { std::env::set_var("KACHE_HOST_CONFIG", value) };
    }
}

impl Drop for HostConfigEnv {
    fn drop(&mut self) {
        // SAFETY: as in `set`; ENV_LOCK is still held while this runs.
        unsafe {
            match self.previous.take() {
                Some(value) => std::env::set_var("KACHE_HOST_CONFIG", value),
                None => std::env::remove_var("KACHE_HOST_CONFIG"),
            }
        }
    }
}

fn write_host_file(dir: &Path) -> PathBuf {
    let path = dir.join("host.toml");
    std::fs::write(&path, "[cache]\ninput_predictions = true\n").unwrap();
    path
}

/// The detail line of `kache doctor`'s "Host config" check.
fn host_config_detail(command: Command) -> String {
    check_detail(command, "Host config").expect("doctor has a Host config check")
}

/// The detail line of the `kache doctor` check named `label`, if it ran.
fn check_detail(mut command: Command, label: &str) -> Option<String> {
    let output = command
        .args(["--json", "doctor"])
        .output()
        .expect("run kache doctor");
    // Doctor may report unrelated failing checks on a given machine; only its
    // JSON document matters here.
    let doc: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "kache --json doctor: {error}\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });
    // The machine-readable envelope flattens the body next to `command`.
    let checks = doc["checks"]
        .as_array()
        .unwrap_or_else(|| panic!("doctor lists no checks: {doc}"));
    let check = checks.iter().find(|check| check["label"] == label)?;
    let detail = check["detail"].as_str().expect("the check has a detail");
    Some(detail.to_string())
}

/// A machine-wide `KACHE_HOST_CONFIG` naming a real file stands in for the
/// default `/etc` path, which a test cannot write: a child the harness builds
/// must still see no host layer.
#[test]
fn a_harness_spawned_kache_ignores_the_host_file() {
    let env = HostConfigEnv::lock();
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let host = write_host_file(dir.path());

    env.set(&host);
    let detail = host_config_detail(hermetic_command(
        kache_binary(),
        &cache,
        Some(&cache.join("config.toml")),
    ));

    assert_eq!(detail, "off (KACHE_HOST_CONFIG is empty)");
}

/// Most integration tests build their own `Command` rather than going through
/// the harness. The cargo `[env]` in `.cargo/config.toml` turns the layer off
/// for the test process, so those children inherit it off too.
#[test]
fn a_directly_spawned_kache_inherits_the_host_layer_off() {
    let _env = HostConfigEnv::lock();
    assert_eq!(
        std::env::var("KACHE_HOST_CONFIG").as_deref(),
        Ok(""),
        "run through cargo test or nextest, which apply .cargo/config.toml [env]"
    );
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");

    let mut command = Command::new(kache_binary());
    command
        .env("KACHE_CACHE_DIR", &cache)
        .env("KACHE_CONFIG", cache.join("config.toml"));
    assert_eq!(
        host_config_detail(command),
        "off (KACHE_HOST_CONFIG is empty)"
    );
}

#[test]
fn a_test_can_opt_into_a_host_file() {
    let _env = HostConfigEnv::lock();
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let host = write_host_file(dir.path());

    let mut command = hermetic_command(kache_binary(), &cache, Some(&cache.join("config.toml")));
    command.env("KACHE_HOST_CONFIG", &host);
    let detail = host_config_detail(command);

    assert!(
        detail.starts_with(&host.display().to_string()),
        "the host file is in effect: {detail}"
    );
    assert!(detail.contains("cache.input_predictions"), "{detail}");
}

/// Under a project that inherits it, the user config sits between the project
/// file and the host file, and doctor names whichever file overrides each
/// host key.
#[test]
fn doctor_names_the_user_config_that_overrides_a_host_key_under_a_project() {
    let _env = HostConfigEnv::lock();
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let host = dir.path().join("host.toml");
    std::fs::write(
        &host,
        "[cache]\ninput_predictions = true\nrecord_sessions = true\nlocal_only = true\n",
    )
    .unwrap();
    let user = dir.path().join("xdg/kache/config.toml");
    std::fs::create_dir_all(user.parent().unwrap()).unwrap();
    std::fs::write(
        &user,
        "[cache]\nrecord_sessions = false\nlocal_only = false\n",
    )
    .unwrap();
    let project = dir.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(
        project.join(".kache.toml"),
        "inherit = true\n[cache]\nlocal_only = true\n",
    )
    .unwrap();

    let command = || {
        let mut command = hermetic_command(kache_binary(), &cache, None);
        command
            .current_dir(&project)
            .env("XDG_CONFIG_HOME", dir.path().join("xdg"))
            .env("KACHE_HOST_CONFIG", &host)
            .env_remove("KACHE_INPUT_PREDICTIONS")
            .env_remove("KACHE_RECORD_SESSIONS")
            .env_remove("KACHE_LOCAL_ONLY");
        command
    };
    // Compare with one separator: the user config path kache prints joins
    // `kache/config.toml` with a forward slash on Windows too.
    let detail = host_config_detail(command()).replace('\\', "/");
    let user = user.display().to_string().replace('\\', "/");

    assert!(
        detail.contains("cache.input_predictions,") || detail.ends_with("cache.input_predictions"),
        "only the host sets it: {detail}"
    );
    assert!(
        detail.contains(&format!("cache.record_sessions (overridden by {user})")),
        "{detail}"
    );
    assert!(
        detail.contains("cache.local_only (overridden by "),
        "{detail}"
    );
    assert!(
        !detail.contains(&format!("cache.local_only (overridden by {user})")),
        "the project file wins over the user config: {detail}"
    );

    let detail = check_detail(command(), "User config")
        .expect("the project inherits")
        .replace('\\', "/");
    assert!(detail.starts_with(&user), "{detail}");
    assert!(
        detail.contains("cache.local_only (overridden by "),
        "{detail}"
    );
    assert!(!detail.contains("cache.record_sessions ("), "{detail}");

    // A user limit on the inherited remote beats the project and the host.
    std::fs::write(
        dir.path().join("xdg/kache/config.toml"),
        "[cache]\nlocal_only = true\n[cache.remote]\ntype = \"filesystem\"\npath = \"/mnt/kache\"\n",
    )
    .unwrap();
    std::fs::write(
        project.join(".kache.toml"),
        "inherit = true\n[cache]\nlocal_only = false\n",
    )
    .unwrap();
    let detail = host_config_detail(command()).replace('\\', "/");
    assert!(
        detail.contains(&format!("cache.local_only (overridden by {user})")),
        "{detail}"
    );

    // Without `inherit`, the user config plays no part.
    std::fs::write(project.join(".kache.toml"), "[cache]\nlocal_only = true\n").unwrap();
    assert_eq!(check_detail(command(), "User config"), None);
    let detail = host_config_detail(command()).replace('\\', "/");
    assert!(!detail.contains(&user), "{detail}");
}
