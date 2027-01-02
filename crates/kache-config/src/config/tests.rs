use super::*;
// Config and compiler tests mutate process-wide env, including PATH. Share
// one lock with cache-key tests that read the same state.
use crate::testing::{TestEnvGuard, config_path_lock, set_env_for_test};
use std::ffi::OsString;

#[test]
fn demand_timeout_values_are_positive_and_have_a_finite_seconds_range() {
    for (input, expected) in [
        (0, None),
        (1, Some(1)),
        (60, Some(60)),
        (4_294_967_295, Some(4_294_967_295)),
        (4_294_967_296, None),
        (u64::MAX, None),
    ] {
        assert_eq!(checked_demand_timeout_secs(input), expected, "{input}");
    }
}

#[test]
fn demand_timeout_resolution_uses_invocation_precedence_and_rejects_invalid_values() {
    let root = tempfile::tempdir().unwrap();
    let invocation = |value: Option<&str>| {
        let vars = value
            .map(|value| vec![("KACHE_DEMAND_TIMEOUT_SECS", value)])
            .unwrap_or_default();
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let file = |value: Option<u64>, ignore_env| {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                demand_timeout_secs: value,
                ignore_env: Some(ignore_env),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    assert_eq!(
        Config::load_resolved_for(&invocation(None), file(None, false))
            .unwrap()
            .demand_timeout_secs,
        3
    );
    assert_eq!(
        Config::load_resolved_for(&invocation(None), file(Some(30), false))
            .unwrap()
            .demand_timeout_secs,
        30
    );
    assert_eq!(
        Config::load_resolved_for(&invocation(Some("60")), file(Some(30), false))
            .unwrap()
            .demand_timeout_secs,
        60
    );
    assert_eq!(
        Config::load_resolved_for(&invocation(Some("60")), file(Some(30), true))
            .unwrap()
            .demand_timeout_secs,
        30
    );
    assert_eq!(
        Config::load_resolved_for(&invocation(Some("60")), file(None, true))
            .unwrap()
            .demand_timeout_secs,
        3
    );
    for invalid in [
        "0",
        "-1",
        "4294967296",
        "18446744073709551616",
        "not-seconds",
    ] {
        assert_eq!(
            Config::load_resolved_for(&invocation(Some(invalid)), file(Some(30), false))
                .unwrap()
                .demand_timeout_secs,
            30,
            "{invalid}"
        );
        assert_eq!(
            Config::load_resolved_for(&invocation(Some(invalid)), file(None, false))
                .unwrap()
                .demand_timeout_secs,
            3,
            "{invalid}"
        );
    }
    for invalid in [0, 4_294_967_296, u64::MAX] {
        assert_eq!(
            Config::load_resolved_for(&invocation(None), file(Some(invalid), false))
                .unwrap()
                .demand_timeout_secs,
            3,
            "{invalid}"
        );
    }
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_DEMAND_TIMEOUT_SECS"));
}

#[test]
fn demand_timeout_file_values_keep_invalid_waits_bounded() {
    let root = tempfile::tempdir().unwrap();
    let invocation = InvocationEnv::from_parts(
        std::iter::empty::<(&str, &str)>(),
        Some(root.path().to_owned()),
        None,
        root.path().to_owned(),
    );
    for (value, expected) in [
        ("1", 1),
        ("60", 60),
        ("4294967295", 4_294_967_295),
        ("0", 3),
        ("4294967296", 3),
    ] {
        let file = toml::from_str::<FileConfig>(&format!(
            "[cache]\nlocal_only = true\ndemand_timeout_secs = {value}\n"
        ))
        .unwrap();
        let config = Config::load_resolved_for(&invocation, Ok(file)).unwrap();
        assert_eq!(config.demand_timeout_secs, expected, "{value}");
        assert!(
            config.local_only,
            "an invalid timeout must preserve other valid file settings"
        );
    }
    for value in ["-1", "18446744073709551616", "1.5", "true", "\"60\""] {
        let file =
            toml::from_str::<FileConfig>(&format!("[cache]\ndemand_timeout_secs = {value}\n"));
        assert!(
            file.is_err(),
            "{value} follows the normal unusable-file path"
        );
        assert_eq!(
            Config::load_resolved_for(&invocation, file.map_err(anyhow::Error::from))
                .unwrap()
                .demand_timeout_secs,
            3,
            "{value}"
        );
    }
}

#[test]
fn ignored_override_warnings_use_only_client_keys_and_never_their_values() {
    const CHILD: &str = "KACHE_TEST_IGNORED_OVERRIDE_WARNINGS_CHILD";
    let _lock = config_path_lock();
    if std::env::var_os(CHILD).is_none() {
        // Another test thread can register this shared callsite without a
        // subscriber and cache that decision. Isolate the capture from other
        // Config loads while keeping the warning and privacy assertions below.
        let stdout = tempfile::tempfile().unwrap();
        let stderr = tempfile::tempfile().unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "config::tests::ignored_override_warnings_use_only_client_keys_and_never_their_values",
                "--nocapture",
            ])
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .env_clear()
            .envs(std::env::vars_os())
            .env(CHILD, "1")
            .stdout(stdout.try_clone().unwrap())
            .stderr(stderr.try_clone().unwrap())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("isolated warning capture timed out");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        use std::io::{Read, Seek};
        let read = |mut file: std::fs::File| {
            file.rewind().unwrap();
            let mut text = String::new();
            file.read_to_string(&mut text).unwrap();
            text
        };
        let stdout = read(stdout);
        let stderr = read(stderr);
        assert!(status.success(), "{stdout}\n{stderr}");
        assert!(stdout.contains("1 passed"), "{stdout}\n{stderr}");
        return;
    }
    use std::sync::{Arc, Mutex};
    use tracing::{Event, Metadata, Subscriber, span};

    #[derive(Clone)]
    struct Warnings(Arc<Mutex<Vec<String>>>);
    impl Subscriber for Warnings {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }
        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
        fn enter(&self, _: &span::Id) {}
        fn exit(&self, _: &span::Id) {}
        fn event(&self, event: &Event<'_>) {
            struct Message(String);
            impl tracing::field::Visit for Message {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0.push_str(&format!("{value:?}"));
                    }
                }
            }
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
    }
    let root = tempfile::tempdir().unwrap();
    let invocation = |vars: Vec<(&str, &str)>| {
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let empty = invocation(Vec::new());
    let left = invocation(vec![("KACHE_CACHE_DIR", "private-client-cache")]);
    let right = invocation(vec![("KACHE_PLANNER_TOKEN", "private-planner-token")]);
    let warnings = Warnings(Arc::new(Mutex::new(Vec::new())));
    tracing::subscriber::with_default(warnings.clone(), || {
        warn_ignored_env_overrides_for(&empty);
        warn_ignored_env_overrides_for(&left);
        warn_ignored_env_overrides_for(&right);
    });
    let messages = warnings.0.lock().unwrap();
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert!(messages[0].contains("KACHE_CACHE_DIR"));
    assert!(!messages[0].contains("KACHE_PLANNER_TOKEN"));
    assert!(messages[1].contains("KACHE_PLANNER_TOKEN"));
    assert!(!messages[1].contains("KACHE_CACHE_DIR"));
    assert!(messages.iter().all(|message| !message.contains("private-")));
}

#[test]
fn invocation_boolean_policies_follow_each_clients_snapshot() {
    type Policy = fn(&InvocationEnv, &Result<FileConfig>) -> bool;
    let root = tempfile::tempdir().unwrap();
    let invocation = |vars: Vec<(&str, &str)>| {
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let policies: [(&str, &str, Policy, bool); 5] = [
        (
            "KACHE_REMOTE_READONLY",
            "remote_readonly",
            Config::remote_readonly_enabled_for,
            false,
        ),
        (
            "KACHE_MODIFIED_INPUT_GUARD",
            "modified_input_guard",
            Config::modified_input_guard_enabled_for,
            false,
        ),
        (
            "KACHE_WINDOWS_HARDLINK",
            "windows_hardlink",
            Config::windows_hardlink_enabled_for,
            false,
        ),
        (
            "KACHE_AUTO_GC",
            "auto_gc",
            Config::auto_gc_enabled_for,
            true,
        ),
        (
            "KACHE_EXPLAIN_MISS",
            "explain_miss",
            Config::explain_miss_enabled_for,
            false,
        ),
    ];
    for (name, key, policy, default) in policies {
        let absent = Ok(FileConfig::default());
        assert_eq!(policy(&invocation(vec![]), &absent), default, "{name}");
        for file_value in [false, true] {
            let file = Ok(toml::from_str(&format!("[cache]\n{key} = {file_value}\n")).unwrap());
            assert_eq!(policy(&invocation(vec![]), &file), file_value, "{name}");
            for (value, expected) in [
                ("1", true),
                ("true", true),
                ("TrUe", true),
                ("0", false),
                ("false", false),
                ("FaLsE", false),
                ("", default),
                ("no", default),
            ] {
                let client = invocation(vec![(name, value)]);
                assert_eq!(policy(&client, &file), expected, "{name}={value:?}");
                let ignored = Ok(toml::from_str(&format!(
                    "[cache]\n{key} = {file_value}\nignore_env = true\n"
                ))
                .unwrap());
                assert_eq!(
                    policy(&client, &ignored),
                    file_value,
                    "ignored {name}={value:?}"
                );
            }
        }
        std::thread::scope(|threads| {
            for value in ["1", "0"] {
                let client = invocation(vec![(name, value)]);
                let absent = &absent;
                threads.spawn(move || assert_eq!(policy(&client, absent), value == "1"));
            }
        });
    }
}

#[test]
fn global_config_path_uses_the_clients_home_and_config_override() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("client-home");
    let mut env = InvocationEnv::from_parts(
        Vec::<(OsString, OsString)>::new(),
        Some(root.path().to_owned()),
        Some(home.clone()),
        root.path().to_owned(),
    );
    assert_eq!(
        config_file_path_for(&env),
        home.join(".config/kache/config.toml")
    );
    let override_dir = root.path().join("client-config");
    env.set("XDG_CONFIG_HOME", override_dir.as_os_str());
    assert_eq!(
        config_file_path_for(&env),
        override_dir.join("kache/config.toml")
    );
}

#[test]
fn relative_volume_routing_uses_the_client_directory() {
    let root = tempfile::tempdir().unwrap();
    let client = root.path().join("client");
    let env = InvocationEnv::from_parts(
        Vec::<(OsString, OsString)>::new(),
        Some(client.clone()),
        None,
        root.path().to_owned(),
    );
    let other = InvocationEnv::from_parts(
        Vec::<(OsString, OsString)>::new(),
        Some(root.path().join("other")),
        None,
        root.path().to_owned(),
    );
    let mut config = Config::load_resolved_for(&env, Ok(FileConfig::default())).unwrap();
    let shard = root.path().join("shard");
    config.volume_stores = vec![VolumeStore {
        volume: Config::normalize_volume_root(client.to_str().unwrap()).unwrap(),
        store: shard.clone(),
        max_size: None,
    }];
    assert_eq!(
        config.volume_store_for_invocation(Path::new("target/unit.rlib"), &env),
        Some(shard.as_path())
    );
    assert_eq!(
        config.volume_store_for_invocation(Path::new("target/unit.rlib"), &other),
        None
    );
}

/// kunobi-ninja/kache#319: executables are cached by default only where a
/// restored binary keeps source-level debugging. Linux embeds DWARF; macOS
/// gets a store-time `.dSYM` cached with the entry (shipped for #319);
/// Windows `.pdb` paths still point outside the binary, so it stays off
/// pending the equivalent work. Pinned as a test because this is a
/// deliberate platform split, not an accident of the code.
#[test]
fn cache_executables_defaults_on_for_linux_and_macos() {
    assert_eq!(
        default_cache_executables(),
        cfg!(target_os = "linux") || cfg!(target_os = "macos"),
        "executables default on for Linux and macOS, off for Windows (see #319)"
    );
}

#[test]
fn trust_domain_rejects_path_components_and_separators() {
    assert_eq!(
        sanitize_trust_domain("github.kunobi-ninja"),
        Some("github.kunobi-ninja")
    );
    assert_eq!(sanitize_trust_domain("  ok_1  "), Some("ok_1"));
    for bad in [
        "",
        " ",
        ".",
        "..",
        "a/b",
        "a\\b",
        "../x",
        "x/..",
        "has space",
        "unicode-é",
    ] {
        assert_eq!(sanitize_trust_domain(bad), None, "{bad:?}");
    }
    let at_max = "a".repeat(TRUST_DOMAIN_MAX_LEN);
    assert_eq!(sanitize_trust_domain(&at_max), Some(at_max.as_str()));
    let too_long = "a".repeat(TRUST_DOMAIN_MAX_LEN + 1);
    assert_eq!(sanitize_trust_domain(&too_long), None);
}

#[test]
fn trust_domain_isolates_stores_and_fails_open() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().to_path_buf();
    let trusted = isolate_cache_dir_for_trust_domain(base.clone(), Some("trusted"));
    let public = isolate_cache_dir_for_trust_domain(base.clone(), Some("public"));
    assert_ne!(trusted, public);
    assert_eq!(trusted, base.join("trusted"));
    assert_eq!(public, base.join("public"));
    assert!(trusted.is_dir());
    assert!(public.is_dir());
    assert_eq!(
        isolate_cache_dir_for_trust_domain(base.clone(), None),
        base,
        "unset domain must not rewrite the store"
    );
    assert_eq!(
        isolate_cache_dir_for_trust_domain(base.clone(), Some("../escape")),
        base,
        "unsafe labels fail open"
    );
    assert_eq!(
        isolate_cache_dir_for_trust_domain(base.clone(), Some("   ")),
        base,
        "whitespace-only labels fail open"
    );

    let file = dir.path().join("not-a-dir");
    std::fs::write(&file, b"x").unwrap();
    assert_eq!(
        isolate_cache_dir_for_trust_domain(file.clone(), Some("trusted")),
        file,
        "an unusable parent must fail open"
    );
}

#[test]
fn cache_cc_links_env_one_and_true_enable_zero_does_not() {
    for on in ["1", "true", "TRUE"] {
        assert!(env_flag_one_or_true(on), "{on} must enable cache_cc_links");
    }
    for off in ["0", "false", "no", ""] {
        assert!(
            !env_flag_one_or_true(off),
            "{off:?} must not enable cache_cc_links"
        );
    }
}

/// Resolution order for predictions: the environment overrides the
/// file, the file is consulted when the environment is silent, and the
/// answer with neither is on. CI exports `KACHE_*` of its own, so the
/// variable is cleared explicitly rather than assumed absent.
#[test]
fn input_predictions_resolve_env_over_file_and_default_on() {
    let _lock = config_path_lock();
    let file_says = |value: Option<bool>| -> Result<FileConfig> {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                input_predictions: value,
                ..Default::default()
            }),
            ..Default::default()
        })
    };

    {
        let _env = set_env_for_test("KACHE_INPUT_PREDICTIONS", None);
        assert!(
            Config::input_predictions_enabled(&file_says(None)),
            "on unless explicitly disabled"
        );
        assert!(Config::input_predictions_enabled(
            &Ok(FileConfig::default())
        ));
        assert!(Config::input_predictions_enabled(&Err(anyhow::anyhow!(
            "no config file"
        ))));
        assert!(Config::input_predictions_enabled(&file_says(Some(true))));
        assert!(!Config::input_predictions_enabled(&file_says(Some(false))));
    }

    for on in ["1", "true", "TRUE"] {
        let _env = set_env_for_test("KACHE_INPUT_PREDICTIONS", Some(on.as_ref()));
        assert!(
            Config::input_predictions_enabled(&file_says(Some(false))),
            "{on} in the environment must override the file"
        );
    }
    for off in ["0", "false", "no", ""] {
        let _env = set_env_for_test("KACHE_INPUT_PREDICTIONS", Some(off.as_ref()));
        assert!(
            !Config::input_predictions_enabled(&file_says(Some(true))),
            "{off:?} in the environment must override the file"
        );
    }
}

/// Session recording resolves like input predictions: the environment
/// over the file, and off with neither.
#[test]
fn record_sessions_resolve_env_over_file_and_default_off() {
    let _lock = config_path_lock();
    let file_says = |value: Option<bool>| -> Result<FileConfig> {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                record_sessions: value,
                ..Default::default()
            }),
            ..Default::default()
        })
    };

    {
        let _env = set_env_for_test("KACHE_RECORD_SESSIONS", None);
        assert!(
            !Config::record_sessions_enabled(&file_says(None)),
            "off unless something asks for it"
        );
        assert!(Config::record_sessions_enabled(&file_says(Some(true))));
    }
    for on in ["1", "true", "TRUE"] {
        let _env = set_env_for_test("KACHE_RECORD_SESSIONS", Some(on.as_ref()));
        assert!(
            Config::record_sessions_enabled(&file_says(Some(false))),
            "{on} in the environment must override the file"
        );
    }
    for off in ["0", "false", ""] {
        let _env = set_env_for_test("KACHE_RECORD_SESSIONS", Some(off.as_ref()));
        assert!(
            !Config::record_sessions_enabled(&file_says(Some(true))),
            "{off:?} in the environment must override the file"
        );
    }
}

fn set_kache_config_for_test(path: &std::path::Path) -> TestEnvGuard {
    set_env_for_test("KACHE_CONFIG", Some(path.as_os_str()))
}

struct NamedEnvGuard {
    name: &'static str,
    previous: Option<OsString>,
}

impl NamedEnvGuard {
    fn set(name: &'static str, value: &str) -> Self {
        let previous = std::env::var_os(name);
        unsafe { std::env::set_var(name, value) };
        Self { name, previous }
    }

    fn remove(name: &'static str) -> Self {
        let previous = std::env::var_os(name);
        unsafe { std::env::remove_var(name) };
        Self { name, previous }
    }
}

impl Drop for NamedEnvGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous.as_ref() {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }
}

#[test]
fn test_default_cache_dir() {
    let dir = default_cache_dir();
    assert!(dir.to_string_lossy().contains("kache"));
}

#[test]
fn daemon_idle_timeout_defaults_to_disabled() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _timeout = NamedEnvGuard::remove("KACHE_DAEMON_IDLE_TIMEOUT");

    assert_eq!(Config::load().unwrap().daemon_idle_timeout_secs, 0);
}

#[test]
fn event_log_and_archive_limits_have_defaults_and_parse() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);

    assert_eq!(Config::load().unwrap().event_log_max_size, 67_108_864);

    std::fs::write(&config_path, "[cache]\nevent_log_max_size = \"8MiB\"\n").unwrap();
    assert_eq!(Config::load().unwrap().event_log_max_size, 8 * 1024 * 1024);
    let config = Config::load().unwrap();
    assert_eq!(config.event_archive_days, 8);
    assert_eq!(config.event_archive_max_size, 512 << 20);
    std::fs::write(
        &config_path,
        "[cache]\nevent_archive_days = 30\nevent_archive_max_size = \"2GiB\"\n",
    )
    .unwrap();
    let config = Config::load().unwrap();
    assert_eq!(config.event_archive_days, 30);
    assert_eq!(config.event_archive_max_size, 2 << 30);
}

#[test]
fn gc_max_age_is_opt_in_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _age_missing = NamedEnvGuard::remove("KACHE_GC_MAX_AGE_HOURS");

    assert_eq!(Config::load().unwrap().gc_max_age_hours, 0);

    std::fs::write(&config_path, "[cache]\ngc_max_age_hours = 72\n").unwrap();
    assert_eq!(Config::load().unwrap().gc_max_age_hours, 72);

    let _age_override = NamedEnvGuard::set("KACHE_GC_MAX_AGE_HOURS", "96");
    assert_eq!(Config::load().unwrap().gc_max_age_hours, 96);

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\ngc_max_age_hours = 72\n",
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().gc_max_age_hours, 72);
}

#[test]
fn target_liveness_is_opt_in_with_file_env_and_ignore_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_TARGET_LIVENESS");
    assert!(!Config::load().unwrap().target_liveness);
    std::fs::write(&config_path, "[cache]\ntarget_liveness = true\n").unwrap();
    assert!(Config::load().unwrap().target_liveness);
    for value in ["0", "false", "FALSE", "garbage"] {
        let _override = NamedEnvGuard::set("KACHE_TARGET_LIVENESS", value);
        assert!(!Config::load().unwrap().target_liveness, "{value}");
    }
    std::fs::write(&config_path, "[cache]\ntarget_liveness = false\n").unwrap();
    for value in ["1", "true", "TRUE"] {
        let _override = NamedEnvGuard::set("KACHE_TARGET_LIVENESS", value);
        assert!(Config::load().unwrap().target_liveness, "{value}");
    }
    let _override = NamedEnvGuard::set("KACHE_TARGET_LIVENESS", "1");
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\ntarget_liveness = false\n",
    )
    .unwrap();
    assert!(!Config::load().unwrap().target_liveness);
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\ntarget_liveness = true\n",
    )
    .unwrap();
    let _disabled = NamedEnvGuard::set("KACHE_TARGET_LIVENESS", "0");
    assert!(Config::load().unwrap().target_liveness);
}

#[test]
fn target_liveness_is_a_typed_file_key_alongside_unknown_keys() {
    let file: FileConfig =
        toml::from_str("[cache]\ntarget_liveness = true\nfuture_setting = 4\n").unwrap();
    assert_eq!(file.cache.as_ref().unwrap().target_liveness, Some(true));
    let roundtrip: FileConfig = toml::from_str(&toml::to_string(&file).unwrap()).unwrap();
    assert_eq!(roundtrip.cache.unwrap().target_liveness, Some(true));
    assert!(toml::from_str::<FileConfig>("[cache]\ntarget_liveness = 'yes'\n").is_err());
    assert!(ENV_FILE_KEYS.contains(&("KACHE_TARGET_LIVENESS", "cache.target_liveness")));
}

#[test]
fn gc_evict_shared_is_opt_in_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_GC_EVICT_SHARED");

    assert!(!Config::load().unwrap().gc_evict_shared);

    std::fs::write(&config_path, "[cache]\ngc_evict_shared = true\n").unwrap();
    assert!(Config::load().unwrap().gc_evict_shared);

    let _override = NamedEnvGuard::set("KACHE_GC_EVICT_SHARED", "0");
    assert!(!Config::load().unwrap().gc_evict_shared);

    drop(_override);
    let _true_override = NamedEnvGuard::set("KACHE_GC_EVICT_SHARED", "1");
    assert!(Config::load().unwrap().gc_evict_shared);

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\ngc_evict_shared = true\n",
    )
    .unwrap();
    assert!(Config::load().unwrap().gc_evict_shared);
}

#[test]
fn held_byte_budget_uses_invocation_values_without_changing_process_environment() {
    use kache_core::store_config::HeldBytesBudget;

    let root = tempfile::tempdir().unwrap();
    let invocation = |value: Option<&str>| {
        let vars = value
            .map(|value| vec![("KACHE_COUNT_HELD_IN_MAX_SIZE", value)])
            .unwrap_or_default();
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let file = |counted, ignore_env| {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                count_held_in_max_size: counted,
                ignore_env: Some(ignore_env),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    for value in ["1", "true", "TRUE", "TrUe"] {
        assert_eq!(
            Config::held_bytes_budget_for(&invocation(Some(value)), &file(Some(false), false)),
            HeldBytesBudget::Counted,
            "{value} overrides the file setting"
        );
        assert_eq!(
            Config::held_bytes_budget_for(&invocation(Some(value)), &file(Some(false), true)),
            HeldBytesBudget::LeftOut,
            "ignore_env keeps the file setting for {value}"
        );
    }
    for value in ["0", "false", "FALSE", "invalid"] {
        assert_eq!(
            Config::held_bytes_budget_for(&invocation(Some(value)), &file(Some(true), false)),
            HeldBytesBudget::LeftOut,
            "{value} overrides the file setting"
        );
        assert_eq!(
            Config::held_bytes_budget_for(&invocation(Some(value)), &file(Some(true), true)),
            HeldBytesBudget::Counted,
            "ignore_env keeps the file setting for {value}"
        );
    }
    for (setting, expected) in [
        (None, HeldBytesBudget::LeftOut),
        (Some(false), HeldBytesBudget::LeftOut),
        (Some(true), HeldBytesBudget::Counted),
    ] {
        assert_eq!(
            Config::held_bytes_budget_for(&invocation(None), &file(setting, false)),
            expected
        );
    }
}

#[test]
fn count_held_in_max_size_is_opt_in_and_obeys_env_precedence() {
    use kache_core::store_config::HeldBytesBudget;
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_COUNT_HELD_IN_MAX_SIZE");
    let budget = || Config::load().unwrap().held_bytes_budget;

    assert_eq!(budget(), HeldBytesBudget::LeftOut);
    std::fs::write(&config_path, "[cache]\ncount_held_in_max_size = true\n").unwrap();
    assert_eq!(budget(), HeldBytesBudget::Counted);
    assert_eq!(
        kache_core::store_config::Config::from(&Config::load().unwrap()).held_bytes_budget,
        HeldBytesBudget::Counted,
        "the store sweeps with the same budget"
    );

    let _override = NamedEnvGuard::set("KACHE_COUNT_HELD_IN_MAX_SIZE", "0");
    assert_eq!(budget(), HeldBytesBudget::LeftOut);
}

#[test]
fn index_auto_compact_is_on_by_default_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_INDEX_AUTO_COMPACT");

    assert!(Config::load().unwrap().index_auto_compact);

    std::fs::write(&config_path, "[cache]\nindex_auto_compact = false\n").unwrap();
    assert!(!Config::load().unwrap().index_auto_compact);

    let _override = NamedEnvGuard::set("KACHE_INDEX_AUTO_COMPACT", "1");
    assert!(Config::load().unwrap().index_auto_compact);
    drop(_override);

    std::fs::write(&config_path, "[cache]\nindex_auto_compact = true\n").unwrap();
    for off in ["0", "false", "FALSE"] {
        let _override = NamedEnvGuard::set("KACHE_INDEX_AUTO_COMPACT", off);
        assert!(!Config::load().unwrap().index_auto_compact, "{off}");
    }

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nindex_auto_compact = true\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_INDEX_AUTO_COMPACT", "0");
    assert!(Config::load().unwrap().index_auto_compact);
}

#[test]
fn index_mode_defaults_to_auto_and_obeys_invocation_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let loaded = |value: Option<&str>| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                config_path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
            ("CI".into(), "true".into()),
            ("GITHUB_ACTIONS".into(), "true".into()),
        ];
        if let Some(value) = value {
            vars.push(("KACHE_INDEX_MODE".into(), value.into()));
        }
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(dir.path().to_owned()),
            Some(dir.path().to_owned()),
            dir.path().to_owned(),
        );
        Config::load_for(&invocation).unwrap().index_mode
    };

    // Even CI starts with auto, which currently resolves to conservative.
    assert_eq!(loaded(None), IndexMode::Auto);

    for (value, expected) in [
        ("auto", IndexMode::Auto),
        ("conservative", IndexMode::Conservative),
        ("off", IndexMode::Off),
    ] {
        std::fs::write(&config_path, format!("[cache]\nindex_mode = \"{value}\"\n")).unwrap();
        assert_eq!(loaded(None), expected);
    }

    std::fs::write(&config_path, "[cache]\nindex_mode = \"off\"\n").unwrap();
    assert_eq!(loaded(Some(" Conservative ")), IndexMode::Conservative);
    assert_eq!(loaded(Some("auto")), IndexMode::Auto);
    for ignored in ["", "  ", "normal", "full"] {
        assert_eq!(loaded(Some(ignored)), IndexMode::Off, "{ignored:?}");
    }

    std::fs::write(&config_path, "[cache]\nindex_mode = \"conservative\"\n").unwrap();
    assert_eq!(loaded(Some("off")), IndexMode::Off);

    for value in ["", "  ", "normal", "fast"] {
        std::fs::write(&config_path, format!("[cache]\nindex_mode = \"{value}\"\n")).unwrap();
        assert_eq!(loaded(None), IndexMode::Auto, "{value:?}");
    }

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nindex_mode = \"conservative\"\n",
    )
    .unwrap();
    assert_eq!(loaded(Some("off")), IndexMode::Conservative);

    std::fs::write(&config_path, "[cache]\nignore_env = true\n").unwrap();
    assert_eq!(loaded(Some("off")), IndexMode::Auto);
}

#[test]
fn store_config_carries_the_index_mode() {
    let dir = tempfile::tempdir().unwrap();
    for (value, expected) in [
        ("auto", IndexMode::Auto),
        ("conservative", IndexMode::Conservative),
        ("off", IndexMode::Off),
    ] {
        let invocation = InvocationEnv::from_parts(
            vec![("KACHE_INDEX_MODE", value), ("KACHE_HOST_CONFIG", "")],
            Some(dir.path().to_owned()),
            Some(dir.path().to_owned()),
            dir.path().to_owned(),
        );
        let config = Config::load_resolved_for(&invocation, Ok(FileConfig::default())).unwrap();
        assert_eq!(
            kache_core::store_config::Config::from(&config).index_mode,
            expected
        );
    }
}

#[test]
fn target_cleanup_defaults_and_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _orphans = NamedEnvGuard::remove("KACHE_AUTO_CLEAN_ORPHANED_TARGETS");
    let _idle = NamedEnvGuard::remove("KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS");
    let _floor = NamedEnvGuard::remove("KACHE_AUTO_RECOVER_MIN_FREE_BYTES");
    let _recover_targets = NamedEnvGuard::remove("KACHE_AUTO_RECOVER_TARGETS");
    let _units = NamedEnvGuard::remove("KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS");
    // The default differs in CI, which this suite may itself run in.
    let _ci = NamedEnvGuard::remove("CI");
    let _gha = NamedEnvGuard::remove("GITHUB_ACTIONS");
    let _gitlab = NamedEnvGuard::remove("GITLAB_CI");

    let config = Config::load().unwrap();
    assert!(config.auto_clean_orphaned_targets);
    assert_eq!(config.auto_clean_idle_targets_days, 0);
    assert_eq!(
        config.auto_recover_min_free_bytes, DEFAULT_RECOVERY_FLOOR,
        "builds evict cache entries below 10 GiB free"
    );
    assert!(
        !config.auto_recover_targets,
        "removing targets to recover space is opt-in"
    );
    {
        let _in_ci = NamedEnvGuard::set("GITHUB_ACTIONS", "true");
        assert_eq!(
            Config::load().unwrap().auto_recover_min_free_bytes,
            0,
            "a CI runner's disk lasts one job"
        );
    }

    std::fs::write(
        &config_path,
        "[cache]\nauto_recover_min_free_bytes = 0\nauto_recover_targets = true\n",
    )
    .unwrap();
    let config = Config::load().unwrap();
    assert_eq!(
        config.auto_recover_min_free_bytes, 0,
        "0 turns recovery off"
    );
    assert!(config.auto_recover_targets);
    for (value, on) in [("1", true), ("TRUE", true), ("0", false), ("yes", false)] {
        let _env = NamedEnvGuard::set("KACHE_AUTO_RECOVER_TARGETS", value);
        assert_eq!(Config::load().unwrap().auto_recover_targets, on, "{value}");
    }

    std::fs::write(
        &config_path,
        "[cache]\nauto_clean_orphaned_targets = false\nauto_clean_idle_targets_days = 30\nauto_recover_min_free_bytes = 1073741824\n",
    )
    .unwrap();
    let config = Config::load().unwrap();
    assert!(!config.auto_clean_orphaned_targets);
    assert_eq!(config.auto_clean_idle_targets_days, 30);
    assert_eq!(config.auto_recover_min_free_bytes, 1 << 30);

    let _on = NamedEnvGuard::set("KACHE_AUTO_CLEAN_ORPHANED_TARGETS", "1");
    let _days = NamedEnvGuard::set("KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS", "7");
    let _floor_override = NamedEnvGuard::set("KACHE_AUTO_RECOVER_MIN_FREE_BYTES", "2147483648");
    let config = Config::load().unwrap();
    assert!(config.auto_clean_orphaned_targets);
    assert_eq!(config.auto_clean_idle_targets_days, 7);
    assert_eq!(config.auto_recover_min_free_bytes, 2 << 30);
    drop((_on, _days, _floor_override));

    std::fs::write(
        &config_path,
        "[cache]\nauto_clean_orphaned_targets = true\n",
    )
    .unwrap();
    for off in ["0", "false", "FALSE"] {
        let _override = NamedEnvGuard::set("KACHE_AUTO_CLEAN_ORPHANED_TARGETS", off);
        assert!(
            !Config::load().unwrap().auto_clean_orphaned_targets,
            "{off}"
        );
    }
    let _garbage = NamedEnvGuard::set("KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS", "soon");
    assert_eq!(Config::load().unwrap().auto_clean_idle_targets_days, 0);
    drop(_garbage);

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nauto_clean_idle_targets_days = 3\nauto_recover_min_free_bytes = 1048576\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_AUTO_CLEAN_ORPHANED_TARGETS", "0");
    let _ignored_days = NamedEnvGuard::set("KACHE_AUTO_CLEAN_IDLE_TARGETS_DAYS", "9");
    let _ignored_floor = NamedEnvGuard::set("KACHE_AUTO_RECOVER_MIN_FREE_BYTES", "5242880");
    let config = Config::load().unwrap();
    assert!(config.auto_clean_orphaned_targets);
    assert_eq!(config.auto_clean_idle_targets_days, 3);
    assert_eq!(config.auto_recover_min_free_bytes, 1 << 20);
}

#[test]
fn target_seeding_is_on_by_default_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_SEED_NEW_TARGETS");
    assert!(Config::load().unwrap().seed_new_targets);
    std::fs::write(&config_path, "[cache]\nseed_new_targets = false\n").unwrap();
    assert!(!Config::load().unwrap().seed_new_targets);
    let _on = NamedEnvGuard::set("KACHE_SEED_NEW_TARGETS", "1");
    assert!(Config::load().unwrap().seed_new_targets);
    drop(_on);
    std::fs::write(&config_path, "[cache]\nseed_new_targets = true\n").unwrap();
    for off in ["0", "false", "FALSE"] {
        let _off = NamedEnvGuard::set("KACHE_SEED_NEW_TARGETS", off);
        assert!(!Config::load().unwrap().seed_new_targets, "{off}");
    }
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nseed_new_targets = true\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_SEED_NEW_TARGETS", "0");
    assert!(Config::load().unwrap().seed_new_targets);
}

#[test]
fn hermetic_build_scripts_are_off_by_default_and_obey_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_BUILD_SCRIPT_HERMETIC");
    assert!(!Config::load().unwrap().build_script_hermetic);
    std::fs::write(&config_path, "[cache]\nbuild_script_hermetic = true\n").unwrap();
    assert!(Config::load().unwrap().build_script_hermetic);
    for (value, on) in [("0", false), ("yes", false), ("1", true), ("true", true)] {
        let _env = NamedEnvGuard::set("KACHE_BUILD_SCRIPT_HERMETIC", value);
        assert_eq!(Config::load().unwrap().build_script_hermetic, on, "{value}");
    }
    std::fs::write(&config_path, "[cache]\nbuild_script_hermetic = false\n").unwrap();
    let _on = NamedEnvGuard::set("KACHE_BUILD_SCRIPT_HERMETIC", "1");
    assert!(Config::load().unwrap().build_script_hermetic);
    drop(_on);
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nbuild_script_hermetic = true\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_BUILD_SCRIPT_HERMETIC", "0");
    assert!(Config::load().unwrap().build_script_hermetic);
}

#[test]
fn image_sharing_requires_an_explicit_digest_and_respects_ignore_env() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&path);
    let _unset = NamedEnvGuard::remove("KACHE_BUILD_SCRIPT_IMAGE");
    assert_eq!(Config::load().unwrap().build_script_image, None);
    let first = format!("sha256:{}", "a".repeat(64));
    let second = format!("sha256:{}", "0".repeat(64));
    for (ignore, expected) in [(false, &second), (true, &first)] {
        std::fs::write(
            &path,
            format!("[cache]\nignore_env={ignore}\nbuild_script_image='{first}'\n"),
        )
        .unwrap();
        let _env = NamedEnvGuard::set("KACHE_BUILD_SCRIPT_IMAGE", &second);
        assert_eq!(
            Config::load().unwrap().build_script_image.as_ref(),
            Some(expected)
        );
    }
    for bad in ["latest", "sha256:aa", &format!("sha256:{}", "F".repeat(64))] {
        std::fs::write(&path, format!("[cache]\nbuild_script_image='{bad}'\n")).unwrap();
        assert!(Config::load().is_err(), "{bad}");
    }
}

#[test]
fn unused_unit_cleanup_defaults_to_thirty_days() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS");
    assert_eq!(Config::load().unwrap().auto_clean_unused_units_days, 30);
    std::fs::write(&config_path, "[cache]\nauto_clean_unused_units_days = 0\n").unwrap();
    assert_eq!(Config::load().unwrap().auto_clean_unused_units_days, 0);
    let _env = NamedEnvGuard::set("KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS", "7");
    assert_eq!(Config::load().unwrap().auto_clean_unused_units_days, 7);
    drop(_env);
    let _garbage = NamedEnvGuard::set("KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS", "soon");
    assert_eq!(Config::load().unwrap().auto_clean_unused_units_days, 0);
    drop(_garbage);
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nauto_clean_unused_units_days = 3\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_AUTO_CLEAN_UNUSED_UNITS_DAYS", "9");
    assert_eq!(Config::load().unwrap().auto_clean_unused_units_days, 3);
}

#[test]
fn superseded_executable_cleanup_is_off_by_default() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let name = "KACHE_AUTO_CLEAN_SUPERSEDED_EXECUTABLES";
    let _missing = NamedEnvGuard::remove(name);
    assert_eq!(Config::load().unwrap().auto_clean_superseded_executables, 0);
    std::fs::write(
        &config_path,
        "[cache]\nauto_clean_superseded_executables = 2\n",
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().auto_clean_superseded_executables, 2);
    let _env = NamedEnvGuard::set(name, "3");
    assert_eq!(Config::load().unwrap().auto_clean_superseded_executables, 3);
    drop(_env);
    let _garbage = NamedEnvGuard::set(name, "many");
    assert_eq!(Config::load().unwrap().auto_clean_superseded_executables, 2);
    drop(_garbage);
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nauto_clean_superseded_executables = 1\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set(name, "9");
    assert_eq!(Config::load().unwrap().auto_clean_superseded_executables, 1);
}

#[test]
fn outdated_unit_cleanup_is_on_by_default_and_env_wins() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let name = "KACHE_AUTO_CLEAN_OUTDATED_UNITS";
    let _missing = NamedEnvGuard::remove(name);
    assert!(Config::load().unwrap().auto_clean_outdated_units);
    std::fs::write(&config_path, "[cache]\nauto_clean_outdated_units = false\n").unwrap();
    assert!(!Config::load().unwrap().auto_clean_outdated_units);
    let _env = NamedEnvGuard::set(name, "true");
    assert!(Config::load().unwrap().auto_clean_outdated_units);
    drop(_env);
    std::fs::write(&config_path, "").unwrap();
    let _off = NamedEnvGuard::set(name, "0");
    assert!(!Config::load().unwrap().auto_clean_outdated_units);
}

#[test]
fn memory_pressure_admission_is_on_by_default_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_SCHEDULER_MEMORY_PRESSURE");
    assert!(Config::load().unwrap().scheduler_memory_pressure);
    std::fs::write(&config_path, "[cache]\nscheduler_memory_pressure = false\n").unwrap();
    assert!(!Config::load().unwrap().scheduler_memory_pressure);
    let _on = NamedEnvGuard::set("KACHE_SCHEDULER_MEMORY_PRESSURE", "1");
    assert!(Config::load().unwrap().scheduler_memory_pressure);
    drop(_on);
    std::fs::write(&config_path, "[cache]\nscheduler_memory_pressure = true\n").unwrap();
    for off in ["0", "false", "FALSE"] {
        let _off = NamedEnvGuard::set("KACHE_SCHEDULER_MEMORY_PRESSURE", off);
        assert!(!Config::load().unwrap().scheduler_memory_pressure, "{off}");
    }
    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nscheduler_memory_pressure = true\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_SCHEDULER_MEMORY_PRESSURE", "0");
    assert!(Config::load().unwrap().scheduler_memory_pressure);
}

#[test]
fn test_memory_pressure_is_an_opt_in_experiment() {
    let root = tempfile::tempdir().unwrap();
    let invocation = |env: Option<&str>| {
        let vars = env
            .map(|value| vec![("KACHE_SCHEDULER_TEST_MEMORY_PRESSURE", value)])
            .unwrap_or_default();
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let resolved = |env: Option<&str>, value: Option<bool>, unstable: Option<bool>, ignore_env| {
        let file = Ok(FileConfig {
            cache: Some(CacheFileConfig {
                scheduler_test_memory_pressure: value,
                unstable,
                ignore_env: Some(ignore_env),
                ..Default::default()
            }),
            ..Default::default()
        });
        Config::load_resolved_for(&invocation(env), file)
            .unwrap()
            .scheduler_test_memory_pressure
    };
    assert!(!resolved(None, None, None, false));
    assert!(resolved(None, Some(true), None, false));
    assert!(resolved(Some("1"), None, None, false));
    assert!(resolved(Some("TRUE"), Some(false), None, false));
    for off in ["0", "false", "yes", ""] {
        assert!(!resolved(Some(off), Some(true), None, false), "{off}");
    }
    assert!(resolved(None, None, Some(true), false));
    assert!(!resolved(None, Some(false), Some(true), false));
    assert!(!resolved(Some("0"), None, Some(true), false));
    assert!(!resolved(Some("1"), None, None, true));
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_SCHEDULER_TEST_MEMORY_PRESSURE"));
    assert!(ENV_FILE_KEYS.contains(&(
        "KACHE_SCHEDULER_TEST_MEMORY_PRESSURE",
        "cache.scheduler_test_memory_pressure"
    )));
}

#[test]
fn min_store_compile_is_opt_in_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_MIN_STORE_COMPILE_MS");

    assert_eq!(Config::load().unwrap().min_store_compile_ms, 0);

    std::fs::write(&config_path, "[cache]\nmin_store_compile_ms = 750\n").unwrap();
    assert_eq!(Config::load().unwrap().min_store_compile_ms, 750);

    let _override = NamedEnvGuard::set("KACHE_MIN_STORE_COMPILE_MS", "1200");
    assert_eq!(Config::load().unwrap().min_store_compile_ms, 1200);

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nmin_store_compile_ms = 750\n",
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().min_store_compile_ms, 750);
}

#[test]
fn max_store_mb_per_compile_second_is_opt_in_and_obeys_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_MAX_STORE_MB_PER_COMPILE_SECOND");

    assert_eq!(Config::load().unwrap().max_store_mb_per_compile_second, 0);

    std::fs::write(
        &config_path,
        "[cache]\nmax_store_mb_per_compile_second = 10\n",
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().max_store_mb_per_compile_second, 10);

    let _override = NamedEnvGuard::set("KACHE_MAX_STORE_MB_PER_COMPILE_SECOND", "25");
    assert_eq!(Config::load().unwrap().max_store_mb_per_compile_second, 25);

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nmax_store_mb_per_compile_second = 10\n",
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().max_store_mb_per_compile_second, 10);
}

#[test]
fn remote_key_listing_defaults_to_on_only_for_a_filesystem_remote() {
    let filesystem = RemoteConfig {
        restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".to_string(),
        backend: RemoteBackendConfig::Filesystem(FilesystemRemoteConfig {
            root: PathBuf::from("/cache"),
            atomic_write_dir: PathBuf::from("/cache/.staging"),
        }),
    };
    let s3 = RemoteConfig {
        restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
        prefix: "artifacts".to_string(),
        backend: RemoteBackendConfig::S3(S3RemoteConfig {
            pull_request_bucket: None,
            bucket: "bucket".to_string(),
            endpoint: None,
            region: "us-east-1".to_string(),
            profile: None,
            anonymous: false,
            user_agent: None,
        }),
    };
    assert!(default_remote_key_listing(Some(&filesystem)));
    assert!(!default_remote_key_listing(Some(&s3)));
    assert!(!default_remote_key_listing(None));
}

#[test]
fn remote_key_listing_is_off_unless_the_file_or_env_turns_it_on() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);

    std::fs::write(&config_path, "[cache]\n").unwrap();
    {
        let _listing = NamedEnvGuard::remove("KACHE_REMOTE_KEY_LISTING");
        let config = Config::load().unwrap();
        assert!(!config.remote_key_listing);
        assert!(!config.prefetch_catalog_head);
    }

    std::fs::write(&config_path, "[cache]\nremote_key_listing = true\n").unwrap();
    {
        let _listing = NamedEnvGuard::remove("KACHE_REMOTE_KEY_LISTING");
        assert!(Config::load().unwrap().remote_key_listing);
    }
    {
        let _listing = NamedEnvGuard::set("KACHE_REMOTE_KEY_LISTING", "0");
        assert!(!Config::load().unwrap().remote_key_listing);
    }

    std::fs::write(
        &config_path,
        "[cache]\nremote_key_listing = false\nprefetch_catalog_head = true\n",
    )
    .unwrap();
    assert!(Config::load().unwrap().prefetch_catalog_head);
    {
        let _listing = NamedEnvGuard::set("KACHE_REMOTE_KEY_LISTING", "1");
        assert!(Config::load().unwrap().remote_key_listing);
    }
}

#[test]
fn prefetch_enabled_env_value_truth_table() {
    assert!(!prefetch_enabled_from_env("0"));
    assert!(!prefetch_enabled_from_env("false"));
    assert!(!prefetch_enabled_from_env("FALSE"));
    assert!(prefetch_enabled_from_env("1"));
    assert!(prefetch_enabled_from_env("true"));
    assert!(prefetch_enabled_from_env("yes"));
    assert!(prefetch_enabled_from_env(""));
}

#[test]
fn prefetch_controls_default_and_follow_file_then_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);

    std::fs::write(
        &config_path,
        "[cache]
",
    )
    .unwrap();
    {
        let _enabled = NamedEnvGuard::remove("KACHE_PREFETCH_ENABLED");
        let _refresh = NamedEnvGuard::remove("KACHE_REMOTE_KEY_CACHE_REFRESH_SECS");
        let config = Config::load().unwrap();
        assert!(config.prefetch_enabled);
        assert_eq!(config.remote_key_cache_refresh_secs, 60);
    }

    std::fs::write(
        &config_path,
        "[cache]
prefetch_enabled = false
remote_key_cache_refresh_secs = 900
",
    )
    .unwrap();
    {
        let _enabled = NamedEnvGuard::remove("KACHE_PREFETCH_ENABLED");
        let _refresh = NamedEnvGuard::remove("KACHE_REMOTE_KEY_CACHE_REFRESH_SECS");
        let config = Config::load().unwrap();
        assert!(!config.prefetch_enabled);
        assert_eq!(config.remote_key_cache_refresh_secs, 900);
    }

    {
        let _enabled = NamedEnvGuard::set("KACHE_PREFETCH_ENABLED", "true");
        let _refresh = NamedEnvGuard::set("KACHE_REMOTE_KEY_CACHE_REFRESH_SECS", "0");
        let config = Config::load().unwrap();
        assert!(config.prefetch_enabled);
        assert_eq!(config.remote_key_cache_refresh_secs, 0);
    }
}

#[test]
fn remote_resilience_knobs_default_and_follow_file_then_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    std::fs::write(&config_path, "[cache]\n").unwrap();
    let _config = set_kache_config_for_test(&config_path);

    {
        let _restore = NamedEnvGuard::remove("KACHE_REMOTE_RESTORE_TIMEOUT_SECS");
        let _negative = NamedEnvGuard::remove("KACHE_REMOTE_NEGATIVE_TTL_SECS");
        let config = Config::load().unwrap();
        assert_eq!(
            config.remote_restore_timeout_secs,
            DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS
        );
        assert_eq!(
            config.remote_negative_ttl_secs,
            DEFAULT_REMOTE_NEGATIVE_TTL_SECS
        );
    }

    std::fs::write(
        &config_path,
        "[cache]
remote_restore_timeout_secs = 42
remote_negative_ttl_secs = 90
",
    )
    .unwrap();
    {
        let _restore = NamedEnvGuard::remove("KACHE_REMOTE_RESTORE_TIMEOUT_SECS");
        let _negative = NamedEnvGuard::remove("KACHE_REMOTE_NEGATIVE_TTL_SECS");
        let config = Config::load().unwrap();
        assert_eq!(config.remote_restore_timeout_secs, 42);
        assert_eq!(config.remote_negative_ttl_secs, 90);
    }

    // Env wins over the file; 0 disables the daemon operation deadline and
    // the negative cache (synchronous demand still has its legacy cap).
    {
        let _restore = NamedEnvGuard::set("KACHE_REMOTE_RESTORE_TIMEOUT_SECS", "0");
        let _negative = NamedEnvGuard::set("KACHE_REMOTE_NEGATIVE_TTL_SECS", "0");
        let config = Config::load().unwrap();
        assert_eq!(config.remote_restore_timeout_secs, 0);
        assert_eq!(config.remote_negative_ttl_secs, 0);
    }

    std::fs::write(
        &config_path,
        "[cache]
ignore_env = true
remote_restore_timeout_secs = 42
remote_negative_ttl_secs = 90
",
    )
    .unwrap();
    {
        let _restore = NamedEnvGuard::set("KACHE_REMOTE_RESTORE_TIMEOUT_SECS", "7");
        let _negative = NamedEnvGuard::set("KACHE_REMOTE_NEGATIVE_TTL_SECS", "8");
        let config = Config::load().unwrap();
        assert_eq!(config.remote_restore_timeout_secs, 42);
        assert_eq!(config.remote_negative_ttl_secs, 90);
    }
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_REMOTE_RESTORE_TIMEOUT_SECS"));
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_REMOTE_NEGATIVE_TTL_SECS"));
}

#[test]
fn upload_limits_default_and_follow_file_then_env_precedence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "[cache]\n").unwrap();
    let _config = set_kache_config_for_test(&path);
    let _attempts = NamedEnvGuard::remove("KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS");
    let _memory = NamedEnvGuard::remove("KACHE_REMOTE_UPLOAD_MEMORY_BYTES");
    let _timeout = NamedEnvGuard::remove("KACHE_REMOTE_UPLOAD_TIMEOUT_SECS");
    let assert_values = |attempts, bytes, timeout| {
        let config = Config::load().unwrap();
        assert_eq!(config.remote_upload_max_attempts, attempts);
        assert_eq!(config.remote_upload_memory_bytes, bytes);
        assert_eq!(config.remote_upload_timeout_secs, timeout);
    };
    assert_values(5, 1_073_741_824, 300);
    std::fs::write(
        &path,
        "[cache]\nremote_upload_max_attempts = 7\nremote_upload_memory_bytes = \"768MiB\"\nremote_upload_timeout_secs = 90\n",
    )
    .unwrap();
    assert_values(7, 805_306_368, 90);
    {
        let _attempts = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS", "3");
        let _memory = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MEMORY_BYTES", "500MB");
        let _timeout = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_TIMEOUT_SECS", "600");
        assert_values(3, 500_000_000, 600);
    }
    for invalid in ["0", "-1", "4294967296", "many"] {
        let _attempts = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS", invalid);
        let _timeout = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_TIMEOUT_SECS", invalid);
        assert_values(7, 805_306_368, 90);
    }
    for invalid in ["0", "2047", "-1GB", "2frogs", "18446744073709551616B"] {
        let _memory = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MEMORY_BYTES", invalid);
        assert_values(7, 805_306_368, 90);
    }
    {
        let _attempts = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS", "4294967295");
        let _memory = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MEMORY_BYTES", "2048");
        let _timeout = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_TIMEOUT_SECS", "4294967295");
        assert_values(u32::MAX, 2048, 4_294_967_295);
    }
    std::fs::write(
        &path,
        "[cache]\nignore_env = true\nremote_upload_max_attempts = 7\nremote_upload_memory_bytes = 4096\nremote_upload_timeout_secs = 90\n",
    )
    .unwrap();
    {
        let _attempts = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS", "3");
        let _memory = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_MEMORY_BYTES", "2GiB");
        let _timeout = NamedEnvGuard::set("KACHE_REMOTE_UPLOAD_TIMEOUT_SECS", "600");
        assert_values(7, 4096, 90);
    }
    for name in [
        "KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS",
        "KACHE_REMOTE_UPLOAD_MEMORY_BYTES",
        "KACHE_REMOTE_UPLOAD_TIMEOUT_SECS",
    ] {
        assert!(IGNORE_ENV_GATED_VARS.contains(&name));
    }
}

#[test]
fn invalid_file_upload_limits_fall_back_without_discarding_other_valid_settings() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&path);
    let _attempts = NamedEnvGuard::remove("KACHE_REMOTE_UPLOAD_MAX_ATTEMPTS");
    let _memory = NamedEnvGuard::remove("KACHE_REMOTE_UPLOAD_MEMORY_BYTES");
    let _timeout = NamedEnvGuard::remove("KACHE_REMOTE_UPLOAD_TIMEOUT_SECS");
    for memory in ["0B", "2047B", "no-size"] {
        for timeout in [0, 4_294_967_296u64] {
            std::fs::write(
                &path,
                format!("[cache]\nremote_upload_max_attempts = 0\nremote_upload_memory_bytes = {memory:?}\nremote_upload_timeout_secs = {timeout}\ns3_concurrency = 9\n"),
            )
            .unwrap();
            let config = Config::load().unwrap();
            assert_eq!(config.remote_upload_max_attempts, 5);
            assert_eq!(config.remote_upload_memory_bytes, 1_073_741_824);
            assert_eq!(config.remote_upload_timeout_secs, 300);
            assert_eq!(config.s3_concurrency, 9);
        }
    }
    assert_eq!(checked_remote_upload_memory_bytes(0), None);
    assert_eq!(checked_remote_upload_memory_bytes(2047), None);
    assert_eq!(checked_remote_upload_memory_bytes(2048), Some(2048));
    assert_eq!(checked_remote_upload_memory_bytes(u64::MAX), Some(u64::MAX));
}

#[test]
fn ignore_env_pins_prefetch_controls_to_the_file() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        "[cache]
ignore_env = true
prefetch_enabled = false
remote_key_cache_refresh_secs = 900
",
    )
    .unwrap();
    let _config = set_kache_config_for_test(&config_path);
    let _enabled = NamedEnvGuard::set("KACHE_PREFETCH_ENABLED", "true");
    let _refresh = NamedEnvGuard::set("KACHE_REMOTE_KEY_CACHE_REFRESH_SECS", "1");

    let config = Config::load().unwrap();
    assert!(!config.prefetch_enabled);
    assert_eq!(config.remote_key_cache_refresh_secs, 900);
}

#[test]
fn remote_prefix_is_backend_neutral() {
    assert_eq!(
        normalize_remote_prefix("artifacts/team").unwrap(),
        "artifacts/team"
    );
    // Shapes the pre-OpenDAL loader accepted normalize instead of failing the
    // build. `""` is legitimate ("store at the root") and stays empty.
    for (legacy, expected) in [
        ("/artifacts", "artifacts"),
        ("artifacts/", "artifacts"),
        ("artifacts//team", "artifacts/team"),
        ("  artifacts/team  ", "artifacts/team"),
        ("/", ""),
        ("", ""),
    ] {
        assert_eq!(
            normalize_remote_prefix(legacy).unwrap(),
            expected,
            "{legacy:?} must normalize, not fail"
        );
    }
    // Traversal shapes have no defensible normalization.
    for invalid in [r"artifacts\team", r"..\escape", "artifacts/../team", ".."] {
        assert!(
            normalize_remote_prefix(invalid).is_err(),
            "{invalid:?} must be rejected"
        );
    }
}

#[test]
fn test_shellexpand() {
    let expanded = shellexpand("~/foo");
    assert!(!expanded.to_string_lossy().starts_with("~/"));
}

#[test]
fn test_parse_size() {
    assert_eq!(parse_size("50GiB"), Some(50 * 1024 * 1024 * 1024));
    assert_eq!(parse_size("1MiB"), Some(1024 * 1024));
    assert!(parse_size("invalid").is_none());
}

#[test]
fn base_dirs_validate_and_normalize_host_independent_absolute_syntax() {
    let normalized = normalize_base_dirs([
        "/var//lib/./flatpak/".to_string(),
        r"C:\Build\Root\.".to_string(),
        r"\\server\share\app".to_string(),
        "/snap".to_string(),
        r"/work/a\b/./root".to_string(),
    ])
    .unwrap();
    assert_eq!(
        normalized,
        vec![
            "//server/share/app",
            "/snap",
            "/var/lib/flatpak",
            r"/work/a\b/root",
            "C:/Build/Root",
        ]
    );
}

#[test]
fn base_dirs_reject_relative_and_parent_traversal_entries() {
    let relative = normalize_base_dirs(["build/root".to_string()]).unwrap_err();
    assert!(relative.to_string().contains("must be absolute"));

    let parent = normalize_base_dirs(["/work/../other".to_string()]).unwrap_err();
    assert!(parent.to_string().contains("must not contain `..`"));

    let windows_parent = normalize_base_dirs([r"C:\work\..\other".to_string()]).unwrap_err();
    assert!(windows_parent.to_string().contains("must not contain `..`"));

    for root in [
        "/",
        "C:/",
        r"C:\",
        "//server/share",
        "//server/share/",
        r"\\server\share",
        r"\\server\share\",
    ] {
        let error = normalize_base_dirs([root.to_string()]).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("narrower than a filesystem root")
        );
    }
    for verbatim in [r"\\?\C:\work", "//?/C:/work"] {
        let error = normalize_base_dirs([verbatim.to_string()]).unwrap_err();
        assert!(error.to_string().contains("Windows verbatim prefix"));
    }
}

#[test]
fn config_load_integrates_paths_base_dirs() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _guard = set_kache_config_for_test(&config_path);
    std::fs::write(
        &config_path,
        "[paths]\nbase_dirs = [\"/var/lib/flatpak\", \"/snap\"]\n",
    )
    .unwrap();

    assert_eq!(
        Config::load().unwrap().base_dirs,
        vec!["/snap".to_string(), "/var/lib/flatpak".to_string()]
    );

    std::fs::write(&config_path, "[paths]\nbase_dirs = [\"relative/root\"]\n").unwrap();
    assert!(Config::load().is_err());
}

#[test]
fn parse_size_checked_rejects_malformed_and_mirrors_parse_size() {
    // Values ByteSize can't parse: a typo'd unit and digit grouping. These
    // are exactly what used to silently degrade to the hardcoded default.
    for bad in ["100 gigs", "1_000", "abc", ""] {
        assert!(parse_size(bad).is_none(), "expected {bad:?} to be invalid");
        assert!(parse_size_checked(bad, "KACHE_MAX_SIZE").is_none());
    }
    // Valid values pass through unchanged.
    assert_eq!(
        parse_size_checked("2GiB", "KACHE_MAX_SIZE"),
        Some(2 * 1024 * 1024 * 1024)
    );
}

#[test]
fn disk_share_budget_floors_caps_and_rounds() {
    const GIB: u64 = 1 << 30;
    // Independent of DISK_SHARE_* so mutating `*` in those constants
    // cannot change both sides of the assertion.
    assert_eq!(disk_share_budget(None), 50 << 30);
    assert_eq!(disk_share_budget(Some(0)), 50 << 30);
    // 10GiB disk: 5% is 0.5GiB, rounds to 1GiB, then floor 5GiB.
    assert_eq!(disk_share_budget(Some(10 * GIB)), 5 << 30);
    // 200GiB disk: 5% is exactly 10GiB.
    assert_eq!(disk_share_budget(Some(200 * GIB)), 10 * GIB);
    // 256GiB disk: 5% is 12.8GiB, nearest GiB is 13GiB.
    assert_eq!(disk_share_budget(Some(256 * GIB)), 13 * GIB);
    // 4TiB disk: 5% is 204.8GiB, cap 100GiB.
    assert_eq!(disk_share_budget(Some(4 * 1024 * GIB)), 100 << 30);
    // Exactly at the cap: 2000GiB * 5% = 100GiB.
    assert_eq!(disk_share_budget(Some(2000 * GIB)), 100 << 30);
}

#[test]
fn an_explicit_disk_share_keeps_the_floor_but_not_the_cap() {
    const GIB: u64 = 1 << 30;
    // 4TiB disk: 10% is 409.6GiB, nearest GiB 410GiB, past the default cap.
    assert_eq!(
        disk_share_budget_with(Some(4 * 1024 * GIB), Some(10)),
        410 * GIB
    );
    // 200GiB disk: 2% is 4GiB, raised to the 5GiB floor.
    assert_eq!(disk_share_budget_with(Some(200 * GIB), Some(2)), 5 * GIB);
    // 200GiB disk: 20% is exactly 40GiB.
    assert_eq!(disk_share_budget_with(Some(200 * GIB), Some(20)), 40 * GIB);
    assert_eq!(disk_share_budget_with(None, Some(10)), 50 * GIB);
    assert_eq!(disk_share_budget_with(Some(0), Some(10)), 50 * GIB);
    assert_eq!(
        disk_share_budget_with(Some(4 * 1024 * GIB), None),
        disk_share_budget(Some(4 * 1024 * GIB))
    );
    // No overflow on an absurd volume.
    assert!(disk_share_budget_with(Some(u64::MAX), Some(90)) > 100 * GIB);
}

#[test]
fn a_disk_share_is_a_whole_percent_from_one_to_ninety() {
    assert_eq!(parse_max_share("10", "KACHE_MAX_SHARE"), Some(10));
    assert_eq!(parse_max_share(" 10% ", "KACHE_MAX_SHARE"), Some(10));
    assert_eq!(parse_max_share("1", "KACHE_MAX_SHARE"), Some(1));
    assert_eq!(parse_max_share("90%", "KACHE_MAX_SHARE"), Some(90));
    for bad in ["0", "91", "100%", "12.5", "-3", "ten", ""] {
        assert_eq!(parse_max_share(bad, "KACHE_MAX_SHARE"), None, "{bad:?}");
    }
}

#[test]
fn default_disk_share_note_names_the_cap_and_floor() {
    assert_eq!(
        disk_share_note(4 << 40),
        "5% of 4.0 TiB, floor 5.0 GiB, cap 100.0 GiB"
    );
}

#[test]
fn describe_max_size_names_an_explicit_share_without_a_cap() {
    const GIB: u64 = 1 << 30;
    let disk = Some(4 * 1024 * GIB);
    let derived = disk_share_budget_with(disk, Some(10));
    assert_eq!(
        describe_max_size_with(derived, disk, Some(10)),
        "410.0 GiB (10% of 4.0 TiB, floor 5.0 GiB)"
    );
    assert_eq!(
        describe_max_size_with(100 * GIB, disk, Some(10)),
        ByteSize(100 * GIB).to_string()
    );
}

#[test]
fn load_reads_the_disk_share_and_an_explicit_size_still_wins() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        "[cache]\nlocal_max_share = \"20%\"\n[cache.volumes]\n\"/mnt/biglake\" = \"/mnt/biglake/kache-store\"\n",
    )
    .unwrap();
    let cache_dir = dir.path().join("store");
    std::fs::create_dir(&cache_dir).unwrap();
    let _cfg = set_kache_config_for_test(&cfg_path);
    let _cache = set_env_for_test("KACHE_CACHE_DIR", Some(cache_dir.as_os_str()));
    let _max = set_env_for_test("KACHE_MAX_SIZE", None);
    let _share = set_env_for_test("KACHE_MAX_SHARE", None);
    let disk = kache_fs::volume::probe(&cache_dir).total_bytes;
    let loaded = Config::load().unwrap();
    assert_eq!(loaded.max_share, Some(20));
    assert_eq!(loaded.max_size, disk_share_budget_with(disk, Some(20)));
    let shard = loaded.for_volume_store(&loaded.volume_stores[0], |_| Some(200 << 30));
    assert_eq!(
        shard.max_size,
        40 << 30,
        "a shard takes the same share of its volume"
    );

    std::fs::write(&cfg_path, "[cache]\nlocal_max_share = 15\n").unwrap();
    assert_eq!(
        Config::load().unwrap().max_share,
        Some(15),
        "a bare number is a percent"
    );
    let _env = set_env_for_test("KACHE_MAX_SHARE", Some(std::ffi::OsStr::new("30")));
    assert_eq!(
        Config::load().unwrap().max_share,
        Some(30),
        "the environment wins"
    );
    let _explicit = set_env_for_test("KACHE_MAX_SIZE", Some(std::ffi::OsStr::new("2GiB")));
    assert_eq!(Config::load().unwrap().max_size, 2 << 30);
    drop(_explicit);
    let _bad = set_env_for_test("KACHE_MAX_SHARE", Some(std::ffi::OsStr::new("150")));
    assert_eq!(
        Config::load().unwrap().max_share,
        Some(15),
        "an invalid share falls back to the file"
    );
}

#[test]
fn parse_local_max_size_rejects_none_without_unbounding() {
    assert_eq!(parse_local_max_size("none", "KACHE_MAX_SIZE"), None);
    assert_eq!(parse_local_max_size("None", "[cache] local_max_size"), None);
    assert_eq!(
        parse_local_max_size("2GiB", "KACHE_MAX_SIZE"),
        Some(2 * 1024 * 1024 * 1024)
    );
}

#[test]
fn describe_max_size_names_the_disk_share_when_derived() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let disk = Some(200 * GIB);
    let derived = disk_share_budget(disk);
    let text = describe_max_size(derived, disk);
    assert_eq!(
        text,
        "10.0 GiB (5% of 200.0 GiB, floor 5.0 GiB, cap 100.0 GiB)"
    );
    assert_eq!(
        describe_max_size(2 * GIB, disk),
        ByteSize(2 * GIB).to_string()
    );
    assert!(
        describe_max_size(DISK_SHARE_FALLBACK, None).contains("disk size unknown"),
        "{}",
        describe_max_size(DISK_SHARE_FALLBACK, None)
    );
    assert!(
        describe_max_size(DISK_SHARE_FALLBACK, Some(0)).contains("disk size unknown"),
        "a zero-byte probe is unknown, not 5% of 0: {}",
        describe_max_size(DISK_SHARE_FALLBACK, Some(0))
    );
}

#[test]
fn load_uses_disk_share_budget_when_max_size_is_unset() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(&cfg_path, "[cache]\n").unwrap();
    let cache_dir = dir.path().join("store");
    std::fs::create_dir(&cache_dir).unwrap();
    let _cfg = set_kache_config_for_test(&cfg_path);
    let _cache = set_env_for_test("KACHE_CACHE_DIR", Some(cache_dir.as_os_str()));
    let _max = set_env_for_test("KACHE_MAX_SIZE", None);
    let loaded = Config::load().unwrap();
    let expected = disk_share_budget(kache_fs::volume::probe(&cache_dir).total_bytes);
    assert_eq!(loaded.max_size, expected);
}

#[test]
fn load_explicit_max_size_wins_over_disk_share() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        "[cache]\n[cache.volumes]\n\"/mnt/biglake\" = \"/mnt/biglake/kache-store\"\n",
    )
    .unwrap();
    let cache_dir = dir.path().join("store");
    std::fs::create_dir(&cache_dir).unwrap();
    let _cfg = set_kache_config_for_test(&cfg_path);
    let _cache = set_env_for_test("KACHE_CACHE_DIR", Some(cache_dir.as_os_str()));
    let _max = set_env_for_test("KACHE_MAX_SIZE", Some(std::ffi::OsStr::new("2GiB")));
    let loaded = Config::load().unwrap();
    assert_eq!(loaded.max_size, 2 * 1024 * 1024 * 1024);
    assert_eq!(
        loaded.volume_stores[0].max_size,
        Some(2 * 1024 * 1024 * 1024),
        "an explicit max size applies to each shard"
    );
}

#[test]
fn load_none_max_size_does_not_unbound_the_store() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(&cfg_path, "[cache]\nlocal_max_size = \"none\"\n").unwrap();
    let cache_dir = dir.path().join("store");
    std::fs::create_dir(&cache_dir).unwrap();
    let _cfg = set_kache_config_for_test(&cfg_path);
    let _cache = set_env_for_test("KACHE_CACHE_DIR", Some(cache_dir.as_os_str()));
    let _max = set_env_for_test("KACHE_MAX_SIZE", None);
    let loaded = Config::load().unwrap();
    let expected = disk_share_budget(kache_fs::volume::probe(&cache_dir).total_bytes);
    assert_eq!(loaded.max_size, expected);
    assert_ne!(loaded.max_size, 0);
}

#[test]
fn ignore_env_makes_file_win_over_env() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.toml");

    // Restore KACHE_KEY_SALT after the test regardless of outcome.
    struct SaltGuard(Option<OsString>);
    impl Drop for SaltGuard {
        fn drop(&mut self) {
            unsafe {
                match self.0.as_ref() {
                    Some(v) => std::env::set_var("KACHE_KEY_SALT", v),
                    None => std::env::remove_var("KACHE_KEY_SALT"),
                }
            }
        }
    }
    let _salt = SaltGuard(std::env::var_os("KACHE_KEY_SALT"));
    unsafe { std::env::set_var("KACHE_KEY_SALT", "from-env") };

    let _g = set_kache_config_for_test(&cfg);

    // ignore_env = true: the pinned file's salt wins; the stray env is
    // ignored (the exact footgun the feature defends against).
    std::fs::write(
        &cfg,
        "[cache]\nignore_env = true\nkey_salt = \"from-file\"\n",
    )
    .unwrap();
    let loaded = Config::load().unwrap();
    assert_eq!(loaded.key_salt.as_deref(), Some("from-file"));

    // Without ignore_env, default precedence holds: env wins over the file.
    std::fs::write(&cfg, "[cache]\nkey_salt = \"from-file\"\n").unwrap();
    let loaded = Config::load().unwrap();
    assert_eq!(loaded.key_salt.as_deref(), Some("from-env"));
}

#[test]
fn config_file_fingerprint_tracks_content_and_presence() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.toml");
    let _g = set_kache_config_for_test(&cfg);

    // Absent file has a stable fingerprint, distinct from any present file.
    let absent = config_file_fingerprint();
    assert_eq!(absent, config_file_fingerprint(), "absent must be stable");

    std::fs::write(
        &cfg,
        "[cache]\nignore_env = true\nlocal_max_size = \"10GiB\"\n",
    )
    .unwrap();
    let v10 = config_file_fingerprint();
    assert_ne!(absent, v10, "present must differ from absent");
    assert_eq!(
        v10,
        config_file_fingerprint(),
        "same content must be stable"
    );
    let (loaded, loaded_provenance) = Config::load_with_provenance().unwrap();
    assert_eq!(loaded.max_size, 10 * 1024 * 1024 * 1024);
    assert_eq!(loaded_provenance.path, std::path::absolute(&cfg).unwrap());
    assert_eq!(loaded_provenance.fingerprint, v10);

    // A content change moves the fingerprint (the daemon-restart trigger).
    std::fs::write(
        &cfg,
        "[cache]\nignore_env = true\nlocal_max_size = \"20GiB\"\n",
    )
    .unwrap();
    assert_ne!(v10, config_file_fingerprint(), "content change must re-key");
    assert_ne!(
        loaded_provenance.fingerprint,
        config_file_provenance_at(loaded_provenance.path.clone()).fingerprint,
        "the watcher baseline must remain the exact snapshot parsed above"
    );
    assert!(
        config_file_has_changed(&loaded_provenance),
        "the first watcher poll must notice an edit made after config load"
    );
}

#[test]
fn config_provenance_distinguishes_absent_and_unreadable_paths() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.toml");

    let (loaded, absent) = Config::load_file_config_with_provenance(missing.clone());
    assert!(loaded.is_ok(), "a missing config file means defaults");
    let expected_absent = ConfigFileProvenance::from_snapshot(
        missing.clone(),
        ConfigFileState::Absent,
        &[],
        None,
        None,
    );
    assert_eq!(absent, expected_absent);
    assert_eq!(config_file_provenance_at(missing), absent);
    assert!(!config_file_has_changed(&absent));

    // Reading a directory as a config file fails on every supported
    // platform with a non-NotFound error, so it is an unreadable snapshot
    // rather than an absent one.
    let unreadable_path = dir.path().to_path_buf();
    let (loaded, unreadable) = Config::load_file_config_with_provenance(unreadable_path.clone());
    assert!(loaded.is_err(), "an unreadable config must stay an error");
    let expected_unreadable = ConfigFileProvenance::from_snapshot(
        unreadable_path.clone(),
        ConfigFileState::Unreadable,
        &[],
        None,
        None,
    );
    assert_eq!(unreadable, expected_unreadable);
    assert_eq!(config_file_provenance_at(unreadable_path), unreadable);
    assert!(!config_file_has_changed(&unreadable));
}

/// Write a host file and, when given, a chosen file under `dir`.
fn write_host_and_chosen(
    dir: &std::path::Path,
    host: &str,
    chosen: Option<&str>,
) -> (PathBuf, PathBuf) {
    let host_path = dir.join("host.toml");
    std::fs::write(&host_path, host).unwrap();
    let chosen_path = dir.join("chosen.toml");
    if let Some(chosen) = chosen {
        std::fs::write(&chosen_path, chosen).unwrap();
    }
    (host_path, chosen_path)
}

#[test]
fn host_layer_is_off_in_unit_tests_and_when_the_variable_is_empty() {
    let _lock = config_path_lock();
    {
        let _host = set_env_for_test("KACHE_HOST_CONFIG", None);
        assert_eq!(host_config_path(), None, "unit tests never read /etc");
    }
    {
        let _host = set_env_for_test("KACHE_HOST_CONFIG", Some(std::ffi::OsStr::new("")));
        assert_eq!(host_config_path(), None, "an empty value turns it off");
    }
    let _host = set_env_for_test(
        "KACHE_HOST_CONFIG",
        Some(std::ffi::OsStr::new("/srv/kache.toml")),
    );
    assert_eq!(host_config_path(), Some(PathBuf::from("/srv/kache.toml")));
    // Outside tests, this is the default. The docs name the same path.
    assert_eq!(HOST_CONFIG_PATH, "/etc/kache/config.toml");
}

/// `/etc/kache/config.toml` has no drive on Windows, so there it would name
/// a file on the working directory's drive. Windows reads
/// `%ProgramData%\kache\config.toml` instead.
#[test]
fn the_default_host_file_is_the_platform_one() {
    let root = tempfile::tempdir().unwrap();
    let program_data = root.path().join("ProgramData");
    let invocation = InvocationEnv::from_parts(
        [("ProgramData", program_data.as_os_str())],
        Some(root.path().to_owned()),
        None,
        root.path().to_owned(),
    );
    #[cfg(not(windows))]
    {
        let etc = Some(PathBuf::from("/etc/kache/config.toml"));
        assert_eq!(default_host_config_path_for(&invocation), etc);
        assert_eq!(default_host_config_path(), etc);
    }
    #[cfg(windows)]
    {
        let host = program_data.join(r"kache\config.toml");
        std::fs::create_dir_all(host.parent().unwrap()).unwrap();
        std::fs::write(&host, "").unwrap();
        assert_eq!(default_host_config_path_for(&invocation), Some(host));
    }
}

#[test]
fn the_program_data_host_file_needs_an_absolute_program_data() {
    let root = tempfile::tempdir().unwrap();
    let with = |value: Option<&std::ffi::OsStr>| {
        program_data_host_config_path(&InvocationEnv::from_parts(
            value.map(|value| ("ProgramData", value)),
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        ))
    };
    assert_eq!(
        with(Some(root.path().as_os_str())),
        Some(root.path().join(WINDOWS_HOST_CONFIG_FILE))
    );
    assert_eq!(with(Some(std::ffi::OsStr::new("ProgramData"))), None);
    assert_eq!(with(None), None);
}

/// A Windows host owner who followed the earlier docs put the file at
/// `\etc\kache\config.toml`. It is still read while it is the only one.
#[test]
fn the_legacy_windows_host_file_is_read_only_while_it_is_the_only_one() {
    let root = tempfile::tempdir().unwrap();
    let current = root.path().join("program-data.toml");
    let legacy = root.path().join("etc.toml");
    let location = || windows_host_config_location(Some(current.clone()), Some(legacy.clone()));

    assert_eq!(location(), Some(current.clone()));
    std::fs::create_dir(&legacy).unwrap();
    assert_eq!(
        location(),
        Some(current.clone()),
        "a directory at the legacy path is no host file"
    );
    std::fs::remove_dir(&legacy).unwrap();
    std::fs::write(&legacy, "").unwrap();
    assert_eq!(location(), Some(legacy.clone()));
    std::fs::write(&current, "").unwrap();
    assert_eq!(location(), Some(current.clone()));

    // Without `ProgramData`, the path earlier releases read is all there is.
    assert_eq!(
        windows_host_config_location(None, Some(legacy.clone())),
        Some(legacy)
    );
    assert_eq!(windows_host_config_location(None, None), None);
}

/// Backward compatibility: with no host file, the chosen file resolves
/// exactly as it did before the host layer, down to the fingerprint.
#[test]
fn a_missing_host_file_changes_nothing() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let chosen = dir.path().join("chosen.toml");
    let content = "[cache]\nlocal_max_size = \"10GiB\"\n";
    std::fs::write(&chosen, content).unwrap();
    let _host = set_host_config_for_test(&dir.path().join("absent.toml"));

    let (loaded, provenance) = Config::load_file_config_with_provenance(chosen.clone());
    assert_eq!(
        loaded.unwrap().cache.unwrap().local_max_size.as_deref(),
        Some("10GiB")
    );
    assert_eq!(
        provenance,
        ConfigFileProvenance::from_snapshot(
            chosen,
            ConfigFileState::Present,
            content.as_bytes(),
            None,
            None,
        ),
        "no host file must fingerprint exactly as before"
    );
}

/// The CI shape: kache-action's `KACHE_CONFIG` file sets only the remote,
/// and the host's keys still apply alongside it.
#[test]
fn host_keys_apply_under_a_kache_config_that_does_not_set_them() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\ninput_predictions = true\nlocal_max_size = \"50GiB\"\n",
        Some("[cache.remote]\ntype = \"s3\"\nbucket = \"ci\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let cache = Config::load_file_config().unwrap().cache.unwrap();
    assert_eq!(cache.input_predictions, Some(true));
    assert_eq!(cache.local_max_size.as_deref(), Some("50GiB"));
    assert_eq!(
        cache.remote.unwrap().bucket.as_deref(),
        Some("ci"),
        "the chosen file's nested table survives the merge"
    );
}

#[test]
fn the_chosen_file_beats_the_host_key_by_key() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\ninput_predictions = true\nlocal_max_size = \"50GiB\"\n",
        Some("[cache]\nlocal_max_size = \"10GiB\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let cache = Config::load_file_config().unwrap().cache.unwrap();
    assert_eq!(cache.local_max_size.as_deref(), Some("10GiB"));
    assert_eq!(
        cache.input_predictions,
        Some(true),
        "a key the chosen file leaves unset still comes from the host"
    );
}

#[test]
fn the_environment_beats_both_files() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\ninput_predictions = true\n",
        Some("[cache]\nlocal_max_size = \"10GiB\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let file = Config::load_file_config();

    {
        let _env = set_env_for_test("KACHE_INPUT_PREDICTIONS", None);
        assert!(Config::input_predictions_enabled(&file), "host value");
    }
    let _env = set_env_for_test("KACHE_INPUT_PREDICTIONS", Some(std::ffi::OsStr::new("0")));
    assert!(
        !Config::input_predictions_enabled(&file),
        "the environment overrides the host file"
    );
}

/// A CI host turns session recording on once, in the host layer, under a
/// kache-action `KACHE_CONFIG` that only names the remote.
#[test]
fn record_sessions_comes_from_the_host_layer() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\nrecord_sessions = true\n",
        Some("[cache.remote]\ntype = \"s3\"\nbucket = \"ci\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let file = Config::load_file_config();

    {
        let _env = set_env_for_test("KACHE_RECORD_SESSIONS", None);
        assert!(Config::record_sessions_enabled(&file), "host value");
    }
    let _env = set_env_for_test("KACHE_RECORD_SESSIONS", Some(std::ffi::OsStr::new("0")));
    assert!(
        !Config::record_sessions_enabled(&file),
        "the environment overrides the host file"
    );
}

/// `local_hit_daemon` was removed before 1.0 (kunobi-ninja/kache#565).
/// A file that still sets it, in either layer, must load with every other
/// setting intact rather than fail the parse.
#[test]
fn a_removed_local_hit_daemon_key_is_ignored() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\nlocal_hit_daemon = true\nrecord_sessions = true\n",
        Some("[cache]\nlocal_hit_daemon = true\nkey_salt = \"kept\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let _env = set_env_for_test("KACHE_RECORD_SESSIONS", None);

    let file = Config::load_file_config();
    let cache = file
        .as_ref()
        .expect("a removed key must not fail the parse")
        .cache
        .as_ref()
        .unwrap();
    assert_eq!(cache.key_salt.as_deref(), Some("kept"));
    assert!(Config::record_sessions_enabled(&file), "host value");
}

/// A remote is one description: mixing a host `path` into a project's
/// `type = "s3"` would configure a remote neither file named.
#[test]
fn a_chosen_remote_replaces_the_host_remote_whole() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache.remote]\ntype = \"filesystem\"\npath = \"/mnt/kache\"\n",
        Some("[cache.remote]\ntype = \"s3\"\nbucket = \"ci\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let remote = Config::load_file_config()
        .unwrap()
        .cache
        .unwrap()
        .remote
        .unwrap();
    assert_eq!(remote._type.as_deref(), Some("s3"));
    assert_eq!(remote.bucket.as_deref(), Some("ci"));
    assert_eq!(remote.path, None, "no host remote key may leak in");
}

/// A project that lists its volume stores means exactly those; a host
/// shard on another volume must not join them.
#[test]
fn a_chosen_volume_set_replaces_the_host_volumes_whole() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache.volumes]\n\"/mnt/host\" = \"/mnt/host/kache\"\n",
        Some("[cache.volumes]\n\"/mnt/project\" = \"/mnt/project/kache\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let volumes = Config::load_file_config()
        .unwrap()
        .cache
        .unwrap()
        .volumes
        .unwrap();
    assert_eq!(
        volumes,
        HashMap::from([("/mnt/project".to_string(), "/mnt/project/kache".to_string())])
    );
}

/// A job that sets only `KACHE_PLANNER_ENDPOINT`, with no
/// `[cache.planner]` in its file, must not get the host planner's token:
/// kache would send it to the endpoint the job chose.
#[test]
fn an_environment_planner_never_gets_the_host_planner_token() {
    let _lock = config_path_lock();
    let _unset: Vec<_> = PLANNER_ENV_VARS
        .iter()
        .chain(["KACHE_LOCAL_ONLY"].iter())
        .map(|name| set_env_for_test(name, None))
        .collect();
    let host_planner = "[cache.planner]\nendpoint = \"http://host-planner\"\n\
                            token = \"host-secret\"\ntimeout_ms = 1234\n";
    let job_endpoint = std::ffi::OsStr::new("http://job-planner");

    for chosen_content in [Some("[cache]\n"), None] {
        let dir = tempfile::tempdir().unwrap();
        let (host, chosen) = write_host_and_chosen(dir.path(), host_planner, chosen_content);
        let _host = set_host_config_for_test(&host);
        let _chosen = set_kache_config_for_test(&chosen);

        let planner = Config::load_planner_config().expect("the host planner applies");
        assert_eq!(planner.token.as_deref(), Some("host-secret"));
        assert_eq!(planner.timeout_ms, 1234);

        let _endpoint = set_env_for_test("KACHE_PLANNER_ENDPOINT", Some(job_endpoint));
        let planner = Config::load_planner_config().expect("the environment's planner");
        assert_eq!(planner.endpoint, "http://job-planner");
        assert_eq!(
            planner.token, None,
            "the host token must not reach a job-chosen endpoint ({chosen_content:?})"
        );
        assert_eq!(planner.timeout_ms, DEFAULT_PLANNER_TIMEOUT_MS);
    }

    // A planner the chosen file declares keeps per-field env overrides.
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        host_planner,
        Some("[cache.planner]\nendpoint = \"http://project\"\ntoken = \"project-secret\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let _endpoint = set_env_for_test("KACHE_PLANNER_ENDPOINT", Some(job_endpoint));
    let planner = Config::load_planner_config().expect("the chosen planner");
    assert_eq!(planner.endpoint, "http://job-planner");
    assert_eq!(planner.token.as_deref(), Some("project-secret"));
}

/// A job whose remote lives only in its environment (`KACHE_S3_BUCKET`,
/// no `[cache.remote]` in its file) keeps that remote on a machine whose
/// host file declares a filesystem remote.
#[test]
fn an_environment_remote_beats_a_host_remote() {
    let _lock = config_path_lock();
    let _unset: Vec<_> = REMOTE_ENV_VARS
        .iter()
        .map(|name| set_env_for_test(name, None))
        .collect();
    for chosen_content in [Some("[cache]\nlocal_max_size = \"10GiB\"\n"), None] {
        let dir = tempfile::tempdir().unwrap();
        let host_content = format!(
            "[cache.remote]\ntype = \"filesystem\"\npath = {:?}\n",
            dir.path().join("remote")
        );
        let (host, chosen) = write_host_and_chosen(dir.path(), &host_content, chosen_content);
        let _host = set_host_config_for_test(&host);
        let _chosen = set_kache_config_for_test(&chosen);
        let backend = || {
            Config::load_remote_config(&Config::load_file_config())
                .unwrap()
                .expect("a remote is configured")
                .backend
        };

        assert!(
            matches!(backend(), RemoteBackendConfig::Filesystem(_)),
            "with no S3 environment the host remote applies ({chosen_content:?})"
        );
        let _bucket = set_env_for_test("KACHE_S3_BUCKET", Some(std::ffi::OsStr::new("ci")));
        let RemoteBackendConfig::S3(s3) = backend() else {
            panic!("the environment's S3 remote must win ({chosen_content:?})");
        };
        assert_eq!(s3.bucket, "ci");
    }
}

/// A host path that exists but cannot be read is reported, not mistaken
/// for a machine without a host file.
#[test]
fn an_unreadable_host_path_is_reported_not_treated_as_absent() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    // Reading a directory fails, and not with NotFound.
    let host = dir.path().join("host.toml");
    std::fs::create_dir(&host).unwrap();
    let chosen = dir.path().join("chosen.toml");
    std::fs::write(&chosen, "[cache]\nlocal_max_size = \"10GiB\"\n").unwrap();
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let status = host_config_status();
    assert!(
        matches!(&status, HostConfigStatus::Invalid { path, .. } if *path == host),
        "{status:?}"
    );
    assert_eq!(
        Config::load_file_config()
            .unwrap()
            .cache
            .unwrap()
            .local_max_size
            .as_deref(),
        Some("10GiB"),
        "the chosen file still loads"
    );
}

#[test]
fn a_malformed_host_file_is_ignored_and_reported() {
    let _lock = config_path_lock();
    for host_content in [
        "[cache\nthis is not toml",
        "[cache]\nlocal_max_size = true\n", // valid TOML, wrong type
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (host, chosen) = write_host_and_chosen(
            dir.path(),
            host_content,
            Some("[cache]\nlocal_max_size = \"10GiB\"\n"),
        );
        let _host = set_host_config_for_test(&host);
        let _chosen = set_kache_config_for_test(&chosen);

        let cache = Config::load_file_config()
            .expect("a bad host file must not break the chosen one")
            .cache
            .unwrap();
        assert_eq!(cache.local_max_size.as_deref(), Some("10GiB"));
        assert!(
            matches!(host_config_status(), HostConfigStatus::Invalid { .. }),
            "{host_content:?} must be reported"
        );
    }
}

#[test]
fn the_host_layer_never_contributes_workspace_declarations() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[workspace]\nextra = 1\n\n[cache]\ninput_predictions = true\n",
        None,
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let file = Config::load_file_config().unwrap();
    assert!(file.workspace.is_none());
    assert_eq!(
        file.cache.unwrap().input_predictions,
        Some(true),
        "with no chosen file, the host layer is the whole file config"
    );
}

/// A host `ignore_env = true` would switch the environment off for every
/// build on the machine, putting the host file above it.
#[test]
fn a_host_ignore_env_cannot_silence_the_environment() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\nignore_env = true\ninput_predictions = true\n",
        Some("[cache]\nlocal_max_size = \"10GiB\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let _env = set_env_for_test("KACHE_INPUT_PREDICTIONS", Some(std::ffi::OsStr::new("0")));

    let file = Config::load_file_config();
    let cache = file.as_ref().unwrap().cache.as_ref().unwrap();
    assert_eq!(cache.ignore_env, None, "the host key is dropped");
    assert_eq!(
        cache.input_predictions,
        Some(true),
        "the rest still applies"
    );
    assert!(
        !Config::input_predictions_enabled(&file),
        "the environment overrides the host file"
    );
    let HostConfigStatus::Present { keys, .. } = host_config_status() else {
        panic!("the host file must be present");
    };
    assert!(
        keys.iter().all(|entry| entry.key != "cache.ignore_env"),
        "doctor must not list a key that has no effect: {keys:?}"
    );
}

/// A running daemon restarts on a changed fingerprint, so editing the
/// host file has to change it, and removing the file restores the
/// fingerprint a host-less machine has.
#[test]
fn editing_the_host_file_changes_the_fingerprint() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let content = "[cache]\nlocal_max_size = \"10GiB\"\n";
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\ninput_predictions = true\n",
        Some(content),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);

    let (_, provenance) = Config::load_with_provenance().unwrap();
    assert!(!config_file_has_changed(&provenance));
    std::fs::write(&host, "[cache]\ninput_predictions = false\n").unwrap();
    assert!(config_file_has_changed(&provenance), "host edit");

    std::fs::remove_file(&host).unwrap();
    assert_eq!(
        config_file_provenance_at(provenance.path.clone()).fingerprint,
        ConfigFileProvenance::from_snapshot(
            provenance.path.clone(),
            ConfigFileState::Present,
            content.as_bytes(),
            None,
            None,
        )
        .fingerprint
    );
}

#[test]
fn host_status_names_what_overrides_each_key() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\ninput_predictions = true\nlocal_max_size = \"50GiB\"\nlocal_only = true\n\n\
             [cache.remote]\ntype = \"s3\"\nbucket = \"host\"\n",
        Some("[cache]\nlocal_max_size = \"10GiB\"\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let _predictions = set_env_for_test("KACHE_INPUT_PREDICTIONS", Some(std::ffi::OsStr::new("1")));
    let _local_only = set_env_for_test("KACHE_LOCAL_ONLY", None);
    let _remote: Vec<_> = REMOTE_ENV_VARS
        .iter()
        .map(|name| set_env_for_test(name, None))
        .collect();

    let HostConfigStatus::Present { keys, .. } = host_config_status() else {
        panic!("the host file must be present");
    };
    let source = |key: &str| {
        keys.iter()
            .find(|entry| entry.key == key)
            .unwrap_or_else(|| panic!("{key} missing from {keys:?}"))
            .source
            .clone()
    };
    assert_eq!(
        source("cache.input_predictions"),
        HostKeySource::Env("KACHE_INPUT_PREDICTIONS")
    );
    assert_eq!(
        source("cache.local_max_size"),
        HostKeySource::ChosenFile(normalize_config_path(chosen))
    );
    assert_eq!(source("cache.local_only"), HostKeySource::Host);
    assert_eq!(source("cache.remote"), HostKeySource::Host);
    assert_eq!(keys.len(), 4, "a replaced-whole table is listed once");
}

/// A build in `<root>/project` under a `.kache.toml` holding `project`,
/// whose user config at `<root>/home/.config/kache/config.toml` holds `user`
/// when given. `vars` adds to the build's environment.
fn project_under_user(
    root: &std::path::Path,
    project: &str,
    user: Option<&str>,
    vars: &[(&str, &str)],
) -> InvocationEnv {
    let checkout = root.join("project");
    std::fs::create_dir_all(&checkout).unwrap();
    std::fs::write(checkout.join(".kache.toml"), project).unwrap();
    let user_config = root.join("home/.config/kache/config.toml");
    std::fs::create_dir_all(user_config.parent().unwrap()).unwrap();
    if let Some(user) = user {
        std::fs::write(&user_config, user).unwrap();
    }
    InvocationEnv::from_parts(
        vars.iter().copied(),
        Some(checkout.join("src")),
        Some(root.join("home")),
        root.join("tmp"),
    )
}

/// With `inherit = true`, a repository that adds a `.kache.toml` for its
/// workspace keeps the machine's store and size limits.
#[test]
fn a_project_that_inherits_is_laid_over_the_user_config() {
    let root = tempfile::tempdir().unwrap();
    let env = project_under_user(
        root.path(),
        "inherit = true\n[cache]\nlocal_max_size = \"10GiB\"\n\n[workspace]\nguard_exclude = [\"node_modules\"]\n",
        Some(
            "[cache]\nlocal_store = \"~/machine-store\"\nlocal_max_size = \"50GiB\"\ninput_predictions = true\n",
        ),
        &[],
    );

    let file = Config::load_file_config_for(&env).unwrap();
    let cache = file.cache.unwrap();
    assert_eq!(cache.local_store.as_deref(), Some("~/machine-store"));
    assert_eq!(
        cache.local_max_size.as_deref(),
        Some("10GiB"),
        "the project wins"
    );
    assert_eq!(cache.input_predictions, Some(true));
    assert!(
        file.workspace.is_some(),
        "the project's workspace keys stay"
    );
    let config = Config::load_for(&env).unwrap();
    assert!(
        config
            .cache_dir
            .starts_with(root.path().join("home/machine-store")),
        "{}",
        config.cache_dir.display()
    );
    assert_eq!(config.max_size, 10 << 30);
}

/// Without `inherit = true`, a project file replaces the user config, down to
/// the fingerprint.
#[test]
fn a_project_file_replaces_the_user_config_by_default() {
    for project in ["", "inherit = false\n"] {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            project,
            Some(
                "[cache]\nlocal_only = true\nkey_salt = \"user\"\n\n\
                 [cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n",
            ),
            &[],
        );
        let (config, provenance) = Config::load_with_provenance_for(&env).unwrap();
        assert!(!config.local_only, "{project:?}");
        assert_eq!(config.key_salt, None, "{project:?}");
        assert!(config.remote.is_none(), "{project:?}");
        assert_eq!(
            provenance,
            ConfigFileProvenance::from_snapshot(
                resolve_config_path_for(&env).unwrap(),
                ConfigFileState::Present,
                project.as_bytes(),
                None,
                None,
            ),
            "{project:?}"
        );
        assert_eq!(inherited_config_status(&env), None, "{project:?}");
    }
}

/// `inherit` is a project's key. In the user config, the host file or a file
/// `KACHE_CONFIG` names it does nothing.
#[test]
fn inherit_has_no_effect_outside_a_discovered_project_file() {
    let root = tempfile::tempdir().unwrap();
    let user = root.path().join("home/.config/kache/config.toml");
    let host = root.path().join("host.toml");
    std::fs::create_dir_all(user.parent().unwrap()).unwrap();
    std::fs::write(&user, "inherit = true\n[cache]\nkey_salt = \"user\"\n").unwrap();
    std::fs::write(&host, "inherit = true\n[cache]\nrecord_sessions = true\n").unwrap();
    let env = |host: &std::path::Path| {
        InvocationEnv::from_parts(
            [("KACHE_HOST_CONFIG", host.as_os_str())],
            Some(root.path().join("elsewhere")),
            Some(root.path().join("home")),
            root.path().join("tmp"),
        )
    };
    for host in [root.path().join("absent.toml"), host.clone()] {
        let env = env(&host);
        assert_eq!(resolve_config_path_for(&env).unwrap(), user);
        let file = Config::load_file_config_for(&env).unwrap();
        assert_eq!(file.inherit, None);
        assert_eq!(file.cache.unwrap().key_salt.as_deref(), Some("user"));
    }

    // A host `inherit` does not opt a project in.
    let env = project_under_user(
        root.path(),
        "",
        None,
        &[("KACHE_HOST_CONFIG", host.to_str().unwrap())],
    );
    let file = Config::load_file_config_for(&env).unwrap();
    assert_eq!(file.inherit, None);
    let cache = file.cache.unwrap();
    assert_eq!(cache.record_sessions, Some(true));
    assert_eq!(cache.key_salt, None);
}

/// The environment wins over inherited keys, and a user `ignore_env` does not
/// change that. A project's own `ignore_env` pins inherited keys too.
#[test]
fn the_environment_wins_over_an_inherited_key_unless_the_project_pins_it() {
    let user = "[cache]\nignore_env = true\nkey_salt = \"user\"\n";
    for (project, expected) in [
        ("inherit = true\n", "environment"),
        ("inherit = true\n[cache]\nignore_env = true\n", "user"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            project,
            Some(user),
            &[("KACHE_KEY_SALT", "environment")],
        );
        assert_eq!(
            Config::load_for(&env).unwrap().key_salt.as_deref(),
            Some(expected),
            "{project:?}"
        );
    }
}

/// A user's `local_only` reaches a project that inherits, even one with its
/// own remote. The project can turn it off only for a remote of its own.
#[test]
fn local_only_applies_from_the_user_and_from_the_project() {
    let remote = "[cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n";
    let on = "[cache]\nlocal_only = true\n";
    let off = "[cache]\nlocal_only = false\n";
    for (project, user, local_only) in [
        (String::new(), remote.to_string(), false),
        (on.to_string(), remote.to_string(), true),
        (remote.to_string(), on.to_string(), true),
        (off.to_string(), format!("{on}{remote}"), true),
        (format!("{off}{remote}"), format!("{on}{remote}"), false),
        (format!("{on}{remote}"), format!("{off}{remote}"), true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            &format!("inherit = true\n{project}"),
            Some(&user),
            &[],
        );
        let config = Config::load_for(&env).unwrap();
        assert_eq!(config.local_only, local_only, "{project:?} over {user:?}");
        assert_eq!(
            config.remote.is_none(),
            local_only,
            "{project:?} over {user:?}"
        );
    }
}

/// A user's `remote_readonly` holds on the remote a project inherits. The
/// project can add it, and decides for a remote of its own.
#[test]
fn a_project_cannot_write_to_an_inherited_read_only_remote() {
    let remote = "[cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n";
    let on = "[cache]\nremote_readonly = true\n";
    let off = "[cache]\nremote_readonly = false\n";
    for (project, user, readonly) in [
        (off.to_string(), format!("{on}{remote}"), true),
        (on.to_string(), format!("{off}{remote}"), true),
        (off.to_string(), format!("{off}{remote}"), false),
        (format!("{off}{remote}"), format!("{on}{remote}"), false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            &format!("inherit = true\n{project}"),
            Some(&user),
            &[],
        );
        let config = Config::load_for(&env).unwrap();
        assert!(config.remote.is_some());
        assert_eq!(
            config.remote_readonly, readonly,
            "{project:?} over {user:?}"
        );
    }

    // The environment still wins over both files.
    let root = tempfile::tempdir().unwrap();
    let env = project_under_user(
        root.path(),
        "inherit = true\n",
        Some(&format!("{on}{remote}")),
        &[("KACHE_REMOTE_READONLY", "0")],
    );
    assert!(!Config::load_for(&env).unwrap().remote_readonly);
}

/// A project can remove GitHub events from the user's list for the remote it
/// inherits, but not add any.
#[test]
fn a_project_cannot_add_github_writes_to_an_inherited_remote() {
    let remote = "[cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n";
    let list = |events: &str| format!("[cache]\ngithub_writes = [{events}]\n");
    let both = "\"schedule\", \"merge_group\"";
    let schedule = "\"schedule\"";
    for (project, user, expected) in [
        (list(both), list(schedule) + remote, vec!["schedule"]),
        (list(schedule), list(both) + remote, vec!["schedule"]),
        (list(schedule), list("") + remote, vec![]),
        // Without a user list, there is no user limit to loosen.
        (list(schedule), remote.to_string(), vec!["schedule"]),
        // An unknown name turns every exception off, so it stays.
        (
            list("\"schedule\", \"typo\""),
            list(schedule) + remote,
            vec!["schedule", "typo"],
        ),
        (list(schedule), list("\"typo\"") + remote, vec!["typo"]),
        (
            list(both) + remote,
            list(schedule) + remote,
            vec!["schedule", "merge_group"],
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            &format!("inherit = true\n{project}"),
            Some(&user),
            &[],
        );
        let cache = Config::load_file_config_for(&env).unwrap().cache.unwrap();
        assert_eq!(
            cache.github_writes.unwrap(),
            expected,
            "{project:?} over {user:?}"
        );
    }
}

/// A project that turns `local_only` off for its own remote does not get the
/// planner of a user who set it.
#[test]
fn a_project_cannot_reach_the_planner_of_a_local_only_user() {
    let user = "[cache]\nlocal_only = true\n\n\
                [cache.planner]\nendpoint = \"http://user-planner\"\ntoken = \"user-secret\"\n";
    let off = "[cache]\nlocal_only = false\n";
    let own_remote = "[cache.remote]\ntype = \"s3\"\nbucket = \"project\"\n";
    let own_planner = "[cache.planner]\nendpoint = \"http://project-planner\"\n";
    let planner_of = |project: &str, user: &str| {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            &format!("inherit = true\n{project}"),
            Some(user),
            &[],
        );
        Config::load_planner_config_for(&env).map(|planner| planner.endpoint)
    };
    assert_eq!(planner_of(&format!("{off}{own_remote}"), user), None);
    assert_eq!(planner_of(off, user), None);
    assert_eq!(
        planner_of(&format!("{off}{own_planner}"), user).as_deref(),
        Some("http://project-planner")
    );
    let open_user = user.replace("local_only = true", "local_only = false");
    assert_eq!(
        planner_of(&format!("{off}{own_remote}"), &open_user).as_deref(),
        Some("http://user-planner")
    );
}

/// Doctor names the user config, not the project, for a limit that holds.
#[test]
fn status_reports_a_user_limit_the_project_tried_to_loosen() {
    let _lock = config_path_lock();
    let _unset: Vec<_> = ENV_FILE_KEYS
        .iter()
        .map(|(var, _)| set_env_for_test(var, None))
        .collect();
    let user = "[cache]\nlocal_only = true\n[cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n";
    for (remote, holds) in [
        ("", true),
        ("[cache.remote]\ntype = \"s3\"\nbucket = \"own\"\n", false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let project = format!("inherit = true\n[cache]\nlocal_only = false\n{remote}");
        let env = project_under_user(root.path(), &project, Some(user), &[]);
        let Some(HostConfigStatus::Present { keys, .. }) = inherited_config_status(&env) else {
            panic!("the project inherits a readable user config");
        };
        let local_only = keys
            .iter()
            .find(|entry| entry.key == "cache.local_only")
            .unwrap();
        assert_eq!(
            local_only.source == HostKeySource::Host,
            holds,
            "{local_only:?}"
        );
    }
}

/// A project's planner endpoint never receives the user's planner token, and
/// a project's volume set is exactly the one it lists.
#[test]
fn a_project_planner_and_volumes_replace_the_users_whole() {
    let root = tempfile::tempdir().unwrap();
    let user = "[cache.planner]\nendpoint = \"http://user-planner\"\ntoken = \"user-secret\"\n\n\
                [cache.volumes]\n\"/mnt/user\" = \"/mnt/user/kache\"\n";
    let env = project_under_user(root.path(), "inherit = true\n", Some(user), &[]);
    let planner = Config::load_planner_config_for(&env).unwrap();
    assert_eq!(planner.token.as_deref(), Some("user-secret"));

    let env = project_under_user(
        root.path(),
        "inherit = true\n[cache.planner]\nendpoint = \"http://project-planner\"\n\n\
         [cache.volumes]\n\"/mnt/project\" = \"/mnt/project/kache\"\n",
        Some(user),
        &[],
    );
    let planner = Config::load_planner_config_for(&env).unwrap();
    assert_eq!(planner.endpoint, "http://project-planner");
    assert_eq!(planner.token, None);
    let volumes = Config::load_file_config_for(&env)
        .unwrap()
        .cache
        .unwrap()
        .volumes
        .unwrap();
    assert_eq!(volumes.keys().collect::<Vec<_>>(), ["/mnt/project"]);
}

/// Doctor lists what a project inherits and which file or variable wins.
#[test]
fn inherited_status_names_what_overrides_each_key() {
    let _lock = config_path_lock();
    let _unset: Vec<_> = ENV_FILE_KEYS
        .iter()
        .map(|(var, _)| set_env_for_test(var, None))
        .collect();
    let root = tempfile::tempdir().unwrap();
    let user = root.path().join("home/.config/kache/config.toml");
    let project = "inherit = true\n[cache]\nlocal_max_size = \"10GiB\"\n";
    let env = project_under_user(root.path(), project, None, &[]);
    assert_eq!(
        inherited_config_status(&env),
        Some(HostConfigStatus::Absent { path: user.clone() })
    );

    std::fs::write(&user, "malformed = [").unwrap();
    assert!(matches!(
        inherited_config_status(&env),
        Some(HostConfigStatus::Invalid { .. })
    ));

    std::fs::write(
        &user,
        "[cache]\nignore_env = true\nlocal_max_size = \"50GiB\"\nrecord_sessions = true\n\n\
         [cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n",
    )
    .unwrap();
    let Some(HostConfigStatus::Present { path, keys }) = inherited_config_status(&env) else {
        panic!("the project inherits a readable user config");
    };
    assert_eq!(path, user);
    let project_path = resolve_config_path_for(&env).unwrap();
    let mut found: Vec<_> = keys
        .into_iter()
        .map(|entry| (entry.key, entry.source))
        .collect();
    found.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        found,
        [
            (
                "cache.local_max_size".to_string(),
                HostKeySource::ChosenFile(project_path)
            ),
            ("cache.record_sessions".to_string(), HostKeySource::Host),
            ("cache.remote".to_string(), HostKeySource::Host),
        ]
    );
}

#[test]
fn the_user_config_sits_between_the_project_file_and_the_host() {
    let root = tempfile::tempdir().unwrap();
    let host = root.path().join("host.toml");
    std::fs::write(
        &host,
        "[cache]\nrecord_sessions = true\nlocal_max_size = \"1GiB\"\ninput_predictions = false\n",
    )
    .unwrap();
    let env = project_under_user(
        root.path(),
        "inherit = true\n[cache]\ninput_predictions = false\n",
        Some("[cache]\nlocal_max_size = \"50GiB\"\ninput_predictions = true\n"),
        &[("KACHE_HOST_CONFIG", host.to_str().unwrap())],
    );

    let cache = Config::load_file_config_for(&env).unwrap().cache.unwrap();
    assert_eq!(cache.record_sessions, Some(true), "only the host sets it");
    assert_eq!(
        cache.local_max_size.as_deref(),
        Some("50GiB"),
        "user over host"
    );
    assert_eq!(cache.input_predictions, Some(false), "project over user");
}

#[test]
fn a_project_remote_replaces_the_user_remote_whole() {
    let root = tempfile::tempdir().unwrap();
    let user = "[cache.remote]\ntype = \"s3\"\nbucket = \"team\"\nregion = \"eu-west-1\"\n";
    let env = project_under_user(root.path(), "inherit = true\n", Some(user), &[]);
    let remote = Config::load_file_config_for(&env)
        .unwrap()
        .cache
        .unwrap()
        .remote
        .unwrap();
    assert_eq!(remote.bucket.as_deref(), Some("team"), "inherited whole");

    let env = project_under_user(
        root.path(),
        "inherit = true\n[cache.remote]\ntype = \"filesystem\"\npath = \"/mnt/kache\"\n",
        Some(user),
        &[],
    );
    let remote = Config::load_file_config_for(&env)
        .unwrap()
        .cache
        .unwrap()
        .remote
        .unwrap();
    assert_eq!(remote.path.as_deref(), Some("/mnt/kache"));
    assert_eq!(
        remote.bucket, None,
        "no user key leaks into the project remote"
    );
    assert_eq!(remote.region, None);
}

/// A file `KACHE_CONFIG` names is read on its own over the host layer, even
/// a `.kache.toml` that sets `inherit`. That keeps CI jobs exact.
#[test]
fn a_kache_config_file_is_read_without_the_user_config() {
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join("project/.kache.toml");
    let env = project_under_user(
        root.path(),
        "inherit = true\n[cache]\nlocal_max_size = \"10GiB\"\n",
        Some("[cache]\nlocal_store = \"~/machine-store\"\n"),
        &[("KACHE_CONFIG", project.to_str().unwrap())],
    );
    let file = Config::load_file_config_for(&env).unwrap();
    assert_eq!(file.inherit, None, "the key has no effect here");
    let cache = file.cache.unwrap();
    assert_eq!(cache.local_max_size.as_deref(), Some("10GiB"));
    assert_eq!(cache.local_store, None);
}

#[test]
fn the_user_config_lends_a_project_no_workspace_keys() {
    let root = tempfile::tempdir().unwrap();
    let env = project_under_user(
        root.path(),
        "inherit = true\n[cache]\nlocal_max_size = \"10GiB\"\n",
        Some("[cache]\nlocal_store = \"/store\"\n\n[workspace]\nguard_exclude = [\"docs\"]\n"),
        &[],
    );
    let file = Config::load_file_config_for(&env).unwrap();
    assert_eq!(file.workspace, None);
    assert_eq!(file.cache.unwrap().local_store.as_deref(), Some("/store"));
}

/// A user config that does not parse, or names a key with the wrong type,
/// is skipped with a warning, so the project still resolves its own keys.
#[test]
fn a_broken_user_config_is_skipped_under_a_project() {
    for user in ["malformed = [", "[cache]\ninput_predictions = \"yes\"\n"] {
        let root = tempfile::tempdir().unwrap();
        let env = project_under_user(
            root.path(),
            "inherit = true\n[cache]\nlocal_max_size = \"10GiB\"\n",
            Some(user),
            &[],
        );
        let cache = Config::load_file_config_for(&env).unwrap().cache.unwrap();
        assert_eq!(cache.local_max_size.as_deref(), Some("10GiB"), "{user}");
        assert_eq!(cache.input_predictions, None, "{user}");
    }
}

/// The daemon restarts when the user config its project file inherits changes,
/// as it does for the project file and the host file. Other chosen files
/// fingerprint exactly as before.
#[test]
fn editing_the_user_config_under_a_project_changes_the_fingerprint() {
    let _lock = config_path_lock();
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join("project/.kache.toml");
    let content = "inherit = true\n[cache]\nlocal_max_size = \"10GiB\"\n";
    project_under_user(root.path(), content, None, &[]);
    let xdg = root.path().join("home/.config");
    let user = xdg.join("kache/config.toml");
    let _xdg = set_env_for_test("XDG_CONFIG_HOME", Some(xdg.as_os_str()));
    let _config = set_env_for_test("KACHE_CONFIG", None);
    let without_user = ConfigFileProvenance::from_snapshot(
        project.clone(),
        ConfigFileState::Present,
        content.as_bytes(),
        None,
        None,
    );

    let (_, provenance) = Config::load_file_config_with_provenance(project.clone());
    assert_eq!(
        provenance, without_user,
        "no user config fingerprints as before"
    );
    std::fs::write(&user, "[cache]\nlocal_store = \"/store\"\n").unwrap();
    assert!(config_file_has_changed(&provenance), "user config created");

    let (loaded, provenance) = Config::load_file_config_with_provenance(project.clone());
    assert_eq!(
        loaded.unwrap().cache.unwrap().local_store.as_deref(),
        Some("/store")
    );
    assert!(!config_file_has_changed(&provenance));
    std::fs::write(&user, "[cache]\nlocal_store = \"/other\"\n").unwrap();
    assert!(config_file_has_changed(&provenance), "user config edited");

    // Named by KACHE_CONFIG, the same project file stands alone.
    let _config = set_kache_config_for_test(&project);
    let (_, provenance) = Config::load_file_config_with_provenance(project.clone());
    assert_eq!(provenance, without_user);
    std::fs::write(&user, "[cache]\nlocal_store = \"/third\"\n").unwrap();
    assert!(!config_file_has_changed(&provenance));
}

/// Doctor names the file whose value wins over each host key, now that a
/// project file and the user config can both sit above the host layer.
#[test]
fn host_keys_name_the_highest_file_that_overrides_them() {
    let _lock = config_path_lock();
    let _unset: Vec<_> = ENV_FILE_KEYS
        .iter()
        .map(|(var, _)| set_env_for_test(var, None))
        .collect();
    let host: toml::Table = toml::from_str(
        "[cache]\ninput_predictions = true\nlocal_max_size = \"1GiB\"\nlocal_only = true\n\n\
         [cache.remote]\ntype = \"s3\"\nbucket = \"host\"\n",
    )
    .unwrap();
    let project: toml::Table = toml::from_str("[cache]\ninput_predictions = false\n").unwrap();
    let user: toml::Table = toml::from_str(
        "[cache]\ninput_predictions = true\nlocal_max_size = \"50GiB\"\n\n\
         [cache.remote]\ntype = \"s3\"\nbucket = \"team\"\n",
    )
    .unwrap();
    let project_path = std::path::Path::new("/work/.kache.toml");
    let user_path = std::path::Path::new("/home/me/.config/kache/config.toml");
    let mut keys = Vec::new();
    collect_host_keys(
        &host,
        &[(Some(&project), project_path), (Some(&user), user_path)],
        &mut Vec::new(),
        false,
        &mut keys,
    );
    let source = |key: &str| {
        keys.iter()
            .find(|entry| entry.key == key)
            .unwrap_or_else(|| panic!("{key} missing from {keys:?}"))
            .source
            .clone()
    };
    assert_eq!(
        source("cache.input_predictions"),
        HostKeySource::ChosenFile(project_path.into())
    );
    assert_eq!(
        source("cache.local_max_size"),
        HostKeySource::ChosenFile(user_path.into())
    );
    assert_eq!(
        source("cache.remote"),
        HostKeySource::ChosenFile(user_path.into())
    );
    assert_eq!(source("cache.local_only"), HostKeySource::Host);
    assert_eq!(keys.len(), 4);
}

/// Doctor names the variable config resolution reads, which for many keys
/// is not `KACHE_` plus the key's name.
#[test]
fn host_status_names_the_variable_config_reads() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let (host, chosen) = write_host_and_chosen(
        dir.path(),
        "[cache]\nlocal_max_size = \"50GiB\"\nlocal_store = \"/srv/kache\"\n\
             daemon_idle_timeout_secs = 60\n\n\
             [cc]\nextra_allowlist_flags = [\"-x\"]\n\n\
             [cache.planner]\nendpoint = \"http://planner\"\n\n\
             [cache.remote]\ntype = \"s3\"\nbucket = \"host\"\n",
        Some("[cache]\n"),
    );
    let _host = set_host_config_for_test(&host);
    let _chosen = set_kache_config_for_test(&chosen);
    let expected = [
        ("cache.local_max_size", "KACHE_MAX_SIZE"),
        ("cache.local_store", "KACHE_CACHE_DIR"),
        (
            "cache.daemon_idle_timeout_secs",
            "KACHE_DAEMON_IDLE_TIMEOUT",
        ),
        ("cc.extra_allowlist_flags", "KACHE_CC_EXTRA_ALLOWLIST_FLAGS"),
        ("cache.planner", "KACHE_PLANNER_TOKEN"),
        ("cache.remote", "KACHE_S3_REGION"),
    ];
    let _unset: Vec<_> = ENV_FILE_KEYS
        .iter()
        .map(|(var, _)| set_env_for_test(var, None))
        .collect();
    let _set: Vec<_> = expected
        .iter()
        .map(|(_, var)| set_env_for_test(var, Some(std::ffi::OsStr::new("1"))))
        .collect();

    let HostConfigStatus::Present { keys, .. } = host_config_status() else {
        panic!("the host file must be present");
    };
    for (key, var) in expected {
        let entry = keys
            .iter()
            .find(|entry| entry.key == key)
            .unwrap_or_else(|| panic!("{key} missing from {keys:?}"));
        assert_eq!(entry.source, HostKeySource::Env(var), "{key}");
    }
}

/// Every `KACHE_*` variable this file reads outside its tests is either in
/// [`ENV_FILE_KEYS`] or one of the operational variables with no config
/// key, so a new variable cannot be added without doctor learning its key.
#[test]
fn every_env_var_config_reads_maps_to_a_config_key() {
    const OPERATIONAL: &[&str] = &[
        "KACHE_CONFIG",
        "KACHE_HOST_CONFIG",
        "KACHE_DISABLED",
        "KACHE_SOCKET_PATH",
        "KACHE_TRUST_DOMAIN",
    ];
    // The tests live in their own file, so config.rs is all non-test code.
    let source = include_str!("../config.rs");
    let read: std::collections::BTreeSet<&str> = source
        .match_indices("\"KACHE_")
        .map(|(start, _)| {
            let name = &source[start + 1..];
            let end = name
                .find(|c: char| !(c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'))
                .unwrap_or(name.len());
            &name[..end]
        })
        .collect();
    let mut mapped: std::collections::BTreeSet<&str> =
        ENV_FILE_KEYS.iter().map(|(var, _)| *var).collect();
    assert_eq!(
        mapped.len(),
        ENV_FILE_KEYS.len(),
        "a variable is listed twice"
    );
    for name in &read {
        assert!(
            mapped.contains(name) || OPERATIONAL.contains(name),
            "{name} is read but has no ENV_FILE_KEYS entry"
        );
    }
    for var in &mapped {
        assert!(read.contains(var), "{var} is listed but never read");
    }
    // A checkout cannot override the permission set by its CI job.
    assert!(mapped.remove("KACHE_GITHUB_WRITES"));
    let gated: std::collections::BTreeSet<&str> = IGNORE_ENV_GATED_VARS.iter().copied().collect();
    assert_eq!(
        gated, mapped,
        "ignore_env gates all other file-backed variables"
    );
    // KACHE_PULL_REQUEST_PREFIX modifies a remote but does not describe one,
    // so it must not make the host's [cache.remote] table yield to the
    // environment.
    let remote: Vec<&str> = ENV_FILE_KEYS
        .iter()
        .filter(|(var, key)| {
            key.starts_with("cache.remote.")
                && !matches!(
                    *var,
                    "KACHE_PULL_REQUEST_PREFIX" | "KACHE_PULL_REQUEST_BUCKET"
                )
        })
        .map(|(var, _)| *var)
        .collect();
    assert_eq!(remote, REMOTE_ENV_VARS);
    let planner: Vec<&str> = ENV_FILE_KEYS
        .iter()
        .filter(|(_, key)| key.starts_with("cache.planner."))
        .map(|(var, _)| *var)
        .collect();
    assert_eq!(planner, PLANNER_ENV_VARS);
}

/// Each key in [`ENV_FILE_KEYS`] is one the config file has: a value set
/// there survives parsing and writing back.
#[test]
fn every_env_file_key_is_a_config_file_key() {
    let candidates = [
        toml::Value::String("1".into()),
        toml::Value::Integer(1),
        toml::Value::Boolean(true),
        toml::Value::Array(vec![toml::Value::String("x".into())]),
    ];
    for (var, key) in ENV_FILE_KEYS {
        let path: Vec<&str> = key.split('.').collect();
        let survives = candidates.iter().any(|candidate| {
            let mut value = candidate.clone();
            for segment in path.iter().rev() {
                value = toml::Value::Table(toml::Table::from_iter([(segment.to_string(), value)]));
            }
            let Ok(file) = value.try_into::<FileConfig>() else {
                return false;
            };
            let Ok(back) = toml::Value::try_from(&file) else {
                return false;
            };
            path.iter()
                .try_fold(&back, |value, segment| value.get(*segment))
                .is_some()
        });
        assert!(survives, "{var} maps to {key}, which the config file lacks");
    }
}

#[test]
fn config_provenance_makes_an_explicit_path_absolute_without_resolving_it() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("nested")).unwrap();
    let cfg = dir.path().join("nested/../config.toml");
    std::fs::write(dir.path().join("config.toml"), "[cache]\n").unwrap();
    let _g = set_kache_config_for_test(&cfg);

    let (_, provenance) = Config::load_with_provenance().unwrap();
    assert!(provenance.path.is_absolute());
    assert_eq!(provenance.path, cfg);
}

#[test]
fn relative_config_paths_are_bound_to_the_loading_working_directory() {
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first");
    let second = dir.path().join("second");
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();

    let relative = PathBuf::from("config.toml");
    let first_path = normalize_config_path_from(relative.clone(), Some(&first));
    let second_path = normalize_config_path_from(relative, Some(&second));
    assert_eq!(first_path, first.join("config.toml"));
    assert_eq!(second_path, second.join("config.toml"));
    assert_ne!(first_path, second_path);
}

#[test]
#[cfg(unix)]
fn config_provenance_keeps_symlink_identity_and_detects_retarget() {
    use std::os::unix::fs::symlink;

    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first.toml");
    let second = dir.path().join("second.toml");
    let active = dir.path().join("active.toml");
    std::fs::write(&first, "[cache]\nlocal_max_size = \"1GiB\"\n").unwrap();
    std::fs::write(&second, "[cache]\nlocal_max_size = \"2GiB\"\n").unwrap();
    symlink(&first, &active).unwrap();
    let _g = set_kache_config_for_test(&active);

    let (_, loaded) = Config::load_with_provenance().unwrap();
    assert_eq!(
        loaded.path, active,
        "provenance must retain the symlink path"
    );
    std::fs::remove_file(&active).unwrap();
    symlink(&second, &active).unwrap();
    assert_ne!(
        loaded.fingerprint,
        config_file_provenance_at(loaded.path.clone()).fingerprint,
        "retargeting the configured symlink must trip the watcher"
    );
    assert!(config_file_has_changed(&loaded));
}

#[test]
fn normalize_volume_root_canonicalizes_roots() {
    assert_eq!(Config::normalize_volume_root(""), None);
    assert_eq!(Config::normalize_volume_root("   "), None);
    if cfg!(windows) {
        assert_eq!(Config::normalize_volume_root("D:").as_deref(), Some("D:\\"));
        assert_eq!(
            Config::normalize_volume_root("d:/").as_deref(),
            Some("D:\\")
        );
        assert_eq!(
            Config::normalize_volume_root("\\\\srv\\share").as_deref(),
            Some("\\\\SRV\\SHARE\\")
        );
    } else {
        assert_eq!(Config::normalize_volume_root("/").as_deref(), Some("/"));
        assert_eq!(
            Config::normalize_volume_root("/mnt/biglake/").as_deref(),
            Some("/mnt/biglake/")
        );
        assert_eq!(Config::normalize_volume_root("relative/dir"), None);
        assert_eq!(Config::normalize_volume_root("D:"), None);
    }
}

#[test]
fn ensure_trailing_sep_appends_only_when_missing() {
    assert_eq!(
        Config::ensure_trailing_sep("D:\\".to_string(), '\\'),
        "D:\\"
    );
    assert_eq!(Config::ensure_trailing_sep("D:".to_string(), '\\'), "D:\\");
    assert_eq!(
        Config::ensure_trailing_sep("/mnt".to_string(), '/'),
        "/mnt/"
    );
    assert_eq!(Config::ensure_trailing_sep(String::new(), '/'), "/");
}

#[test]
fn load_volume_stores_dedupes_duplicate_roots_deterministically() {
    // "/mnt/" and "/mnt" normalize alike (likewise "D:"/"d:/" on
    // Windows); the lexicographically-first store wins, stably.
    let file_config: Result<FileConfig> = Ok(FileConfig {
        cache: Some(CacheFileConfig {
            volumes: Some(
                [
                    ("/mnt/".to_string(), "b-store".to_string()),
                    ("/mnt".to_string(), "a-store".to_string()),
                    ("/other/".to_string(), "c-store".to_string()),
                ]
                .into_iter()
                .collect(),
            ),
            ..Default::default()
        }),
        ..Default::default()
    });
    let shards = Config::load_volume_stores(&file_config, None);
    let kept: Vec<(&str, &str)> = shards
        .iter()
        .map(|shard| (shard.volume.as_str(), shard.store.to_str().unwrap()))
        .collect();
    if cfg!(windows) {
        // Unix-style keys still normalize consistently there; the point
        // here is dedup mechanics, not platform roots.
        assert_eq!(kept.len(), 2);
    } else {
        assert_eq!(
            kept,
            vec![("/mnt/", "a-store"), ("/other/", "c-store"),],
            "duplicates collapse to the first store, distinct roots survive"
        );
    }
}

#[test]
fn match_volume_store_prefers_the_tightest_root() {
    let shards = |loose: &str, tight: &str| {
        vec![
            VolumeStore {
                volume: Config::normalize_volume_root(loose).unwrap(),
                store: PathBuf::from("loose-store"),
                max_size: None,
            },
            VolumeStore {
                volume: Config::normalize_volume_root(tight).unwrap(),
                store: PathBuf::from("tight-store"),
                max_size: None,
            },
        ]
    };
    #[cfg(windows)]
    {
        let shards = shards("C:\\", "C:\\work\\");
        assert_eq!(
            Config::match_volume_store(&shards, Path::new("C:\\work\\a.rlib")),
            Some(Path::new("tight-store")),
            "overlapping roots resolve to the longest match"
        );
        assert_eq!(
            Config::match_volume_store(&shards, Path::new("C:\\other\\a.rlib")),
            Some(Path::new("loose-store"))
        );
        assert_eq!(
            Config::match_volume_store(&shards, Path::new("D:\\a.rlib")),
            None
        );
    }
    #[cfg(not(windows))]
    {
        let shards = shards("/mnt/", "/mnt/biglake/");
        assert_eq!(
            Config::match_volume_store(&shards, Path::new("/mnt/biglake/work/a.rlib")),
            Some(Path::new("tight-store")),
            "overlapping roots resolve to the longest match"
        );
        assert_eq!(
            Config::match_volume_store(&shards, Path::new("/mnt/other/a.rlib")),
            Some(Path::new("loose-store"))
        );
        assert_eq!(
            Config::match_volume_store(&shards, Path::new("/home/u/a.rlib")),
            None
        );
    }
    assert!(Config::match_volume_store(&[], Path::new("x")).is_none());
}

#[test]
fn load_volume_stores_skips_invalid_entries() {
    let file_config: Result<FileConfig> = Ok(FileConfig {
        cache: Some(CacheFileConfig {
            volumes: Some(
                [
                    ("D:".to_string(), "D:/kache-store".to_string()),
                    ("".to_string(), "D:/nowhere".to_string()),
                    ("E:".to_string(), "   ".to_string()),
                ]
                .into_iter()
                .collect(),
            ),
            ..Default::default()
        }),
        ..Default::default()
    });
    let shards = Config::load_volume_stores(&file_config, None);
    if cfg!(windows) {
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0].volume, "D:\\");
    } else {
        // Unix keys must be absolute paths; drive letters never match.
        assert!(shards.is_empty());
    }
}

#[test]
fn load_volume_stores_carries_the_explicit_max_size_to_each_shard() {
    let file_config: Result<FileConfig> = Ok(FileConfig {
        cache: Some(CacheFileConfig {
            volumes: Some(
                [
                    ("/mnt/a".to_string(), "/mnt/a/store".to_string()),
                    ("/mnt/b".to_string(), "/mnt/b/store".to_string()),
                ]
                .into_iter()
                .collect(),
            ),
            ..Default::default()
        }),
        ..Default::default()
    });
    let explicit = Config::load_volume_stores(&file_config, Some(7));
    let derived = Config::load_volume_stores(&file_config, None);
    if !cfg!(windows) {
        assert_eq!(explicit.len(), 2);
    }
    assert!(explicit.iter().all(|shard| shard.max_size == Some(7)));
    assert!(derived.iter().all(|shard| shard.max_size.is_none()));
}

#[test]
fn a_shard_budget_is_the_explicit_max_size_or_its_own_disk_share() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let mut main = Config::load_resolved_for(
        &InvocationEnv::from_parts(
            Vec::<(OsString, OsString)>::new(),
            Some(dir.path().to_owned()),
            None,
            dir.path().join("tmp"),
        ),
        Ok(FileConfig::default()),
    )
    .unwrap();
    main.max_size = 50 * GIB;
    let shard_dir = dir.path().join("shard");
    let mut shard = VolumeStore {
        volume: "/mnt/vol/".into(),
        store: shard_dir.clone(),
        max_size: Some(3 * GIB),
    };

    let explicit = main.for_volume_store(&shard, |_| panic!("an explicit budget needs no probe"));
    assert_eq!(explicit.max_size, 3 * GIB);
    assert_eq!(explicit.cache_dir, shard_dir);
    assert_eq!(
        explicit.runtime_dir, main.runtime_dir,
        "runtime stays on main"
    );

    shard.max_size = None;
    let derived = main.for_volume_store(&shard, |path| {
        assert_eq!(path, shard_dir, "the shard's own filesystem is measured");
        Some(200 * GIB)
    });
    assert_eq!(derived.max_size, 10 * GIB, "5% of the shard's 200GiB");
    let unknown = main.for_volume_store(&shard, |_| None);
    assert_eq!(unknown.max_size, DISK_SHARE_FALLBACK);
    assert_eq!(main.max_size, 50 * GIB, "the main budget is untouched");
}

#[test]
fn for_store_dir_picks_the_shard_budget_only_for_a_shard() {
    let dir = tempfile::tempdir().unwrap();
    let mut main = Config::load_resolved_for(
        &InvocationEnv::from_parts(
            Vec::<(OsString, OsString)>::new(),
            Some(dir.path().to_owned()),
            None,
            dir.path().join("tmp"),
        ),
        Ok(FileConfig::default()),
    )
    .unwrap();
    main.max_size = 5000;
    let shard_dir = dir.path().join("shard");
    main.volume_stores = vec![VolumeStore {
        volume: "/mnt/vol/".into(),
        store: shard_dir.clone(),
        max_size: Some(700),
    }];

    let shard = main.for_store_dir(&shard_dir, |_| None);
    assert_eq!(
        (shard.cache_dir.as_path(), shard.max_size),
        (shard_dir.as_path(), 700)
    );
    let same = main.for_store_dir(&main.cache_dir.clone(), |_| None);
    assert_eq!(
        (same.cache_dir, same.max_size),
        (main.cache_dir.clone(), 5000)
    );
    let other = main.for_store_dir(&dir.path().join("elsewhere"), |_| None);
    assert_eq!(
        (other.cache_dir, other.max_size),
        (main.cache_dir.clone(), 5000)
    );
}

#[test]
fn volume_store_for_routes_by_toml_config() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    #[cfg(windows)]
        std::fs::write(
            &config_path,
            "[cache]\nlocal_store = \"C:/kache-test-cache\"\n[cache.volumes]\n\"D:\" = \"D:/kache-test-store\"\n",
        )
        .unwrap();
    #[cfg(not(windows))]
        std::fs::write(
            &config_path,
            "[cache]\nlocal_store = \"/tmp/kache-test-cache\"\n[cache.volumes]\n\"/mnt/biglake\" = \"/mnt/biglake/kache-test-store\"\n",
        )
        .unwrap();
    let config = Config::load().unwrap();
    assert_eq!(config.volume_stores.len(), 1);
    assert_eq!(
        config.volume_stores[0].max_size, None,
        "with no explicit max size a shard derives its own budget"
    );
    #[cfg(windows)]
    {
        assert_eq!(
            config.volume_store_for(Path::new("D:/work/a.rlib")),
            Some(Path::new("D:/kache-test-store"))
        );
        assert_eq!(config.volume_store_for(Path::new("C:/work/a.rlib")), None);
        let routed = config.routed_for_path(Path::new("D:/work/a.rlib"));
        assert_eq!(routed.cache_dir, PathBuf::from("D:/kache-test-store"));
        assert_eq!(routed.runtime_dir, config.runtime_dir);
        let unmapped = config.routed_for_path(Path::new("C:/work/a.rlib"));
        assert_eq!(unmapped.cache_dir, config.cache_dir);
    }
    #[cfg(not(windows))]
    {
        assert_eq!(
            config.volume_store_for(Path::new("/mnt/biglake/work/a.rlib")),
            Some(Path::new("/mnt/biglake/kache-test-store"))
        );
        assert_eq!(config.volume_store_for(Path::new("/home/u/a.rlib")), None);
        let routed = config.routed_for_path(Path::new("/mnt/biglake/work/a.rlib"));
        assert_eq!(
            routed.cache_dir,
            PathBuf::from("/mnt/biglake/kache-test-store")
        );
        assert_eq!(routed.runtime_dir, config.runtime_dir);
        let unmapped = config.routed_for_path(Path::new("/home/u/a.rlib"));
        assert_eq!(unmapped.cache_dir, config.cache_dir);
    }
}

#[test]
fn absolutize_volume_path_keeps_absolute_and_joins_relative() {
    #[cfg(windows)]
    let abs = Path::new(r"C:\kache-vol-abs");
    #[cfg(not(windows))]
    let abs = Path::new("/tmp/kache-vol-abs");
    assert_eq!(absolutize_volume_path(abs), abs);
    let rel = absolutize_volume_path(Path::new("kache-vol-rel"));
    assert!(rel.is_absolute(), "relative paths must join onto cwd");
    assert!(rel.ends_with("kache-vol-rel"));
    assert_ne!(rel, PathBuf::new());
}

#[test]
fn deferred_durability_is_on_unless_switched_off() {
    let _lock = config_path_lock();
    let none: Result<FileConfig> = Err(anyhow::anyhow!("no file"));
    let off: Result<FileConfig> =
        Ok(toml::from_str("[cache]\ndeferred_durability = false\n").unwrap());
    let on: Result<FileConfig> =
        Ok(toml::from_str("[cache]\ndeferred_durability = true\n").unwrap());
    // SAFETY: the process-state lock serialises environment edits.
    unsafe { std::env::remove_var("KACHE_DEFERRED_DURABILITY") };
    assert!(Config::deferred_durability_enabled(&none));
    assert!(!Config::deferred_durability_enabled(&off));
    assert!(Config::deferred_durability_enabled(&on));
    for (value, expected) in [
        ("0", false),
        ("false", false),
        ("FALSE", false),
        ("1", true),
        ("true", true),
        ("yes", true),
        ("", true),
    ] {
        unsafe { std::env::set_var("KACHE_DEFERRED_DURABILITY", value) };
        assert_eq!(
            Config::deferred_durability_enabled(&on),
            expected,
            "{value:?}"
        );
        assert_eq!(
            Config::deferred_durability_enabled(&off),
            expected,
            "{value:?} overrides the file"
        );
    }
    unsafe { std::env::remove_var("KACHE_DEFERRED_DURABILITY") };
}

#[test]
fn out_dir_alias_root_follows_invocation_file_and_ignore_env() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let load = |vars: Vec<(&str, &str)>, file: &str| {
        let invocation =
            InvocationEnv::from_parts(vars, Some(root.to_owned()), None, root.to_owned());
        Config::load_resolved_for(&invocation, toml::from_str(file).map_err(Into::into))
    };
    assert_eq!(load(vec![], "").unwrap().out_dir_alias_root, None);
    let from_file = root.join("file-alias");
    let from_env = root.join("env-alias");
    let file = format!(
        "[cache]\nout_dir_alias_root = {:?}\n",
        from_file.to_str().unwrap()
    );
    assert_eq!(
        load(vec![], &file).unwrap().out_dir_alias_root,
        Some(from_file.clone())
    );
    let vars = vec![("KACHE_OUT_DIR_ALIAS_ROOT", from_env.to_str().unwrap())];
    assert_eq!(
        load(vars.clone(), &file).unwrap().out_dir_alias_root,
        Some(from_env.clone())
    );
    let ignored = format!("{file}ignore_env = true\n");
    assert_eq!(
        load(vars, &ignored).unwrap().out_dir_alias_root,
        Some(from_file)
    );
    assert_eq!(
        load(vec![("KACHE_OUT_DIR_ALIAS_ROOT", "")], &file)
            .unwrap()
            .out_dir_alias_root,
        None
    );
    for file in ["[cache]\nout_dir_alias_root = 'relative'\n", ""] {
        let vars = if file.is_empty() {
            vec![("KACHE_OUT_DIR_ALIAS_ROOT", "relative")]
        } else {
            vec![]
        };
        assert!(
            load(vars, file)
                .unwrap_err()
                .to_string()
                .contains("out_dir_alias_root must be an absolute path")
        );
    }
}

#[test]
fn out_dir_alias_setting_is_on_unless_switched_off() {
    assert!(out_dir_alias_setting(None, None));
    assert!(out_dir_alias_setting(None, Some(true)));
    assert!(!out_dir_alias_setting(None, Some(false)));
    for (value, expected) in [
        ("0", false),
        ("false", false),
        ("FALSE", false),
        ("1", true),
        ("true", true),
        ("yes", true),
        ("", true),
    ] {
        assert_eq!(out_dir_alias_setting(Some(value), Some(false)), expected);
        assert_eq!(out_dir_alias_setting(Some(value), Some(true)), expected);
        assert_eq!(out_dir_alias_setting(Some(value), None), expected);
    }
}

/// `ignore_env` keeps the environment out of it, so the file decides.
#[test]
fn out_dir_alias_follows_the_file() {
    let file = |body: &str| -> Result<FileConfig> {
        Ok(toml::from_str(&format!("[cache]\nignore_env = true\n{body}")).unwrap())
    };
    assert!(Config::out_dir_alias_enabled(&file("")));
    assert!(Config::out_dir_alias_enabled(&file(
        "out_dir_alias = true\n"
    )));
    assert!(!Config::out_dir_alias_enabled(&file(
        "out_dir_alias = false\n"
    )));
}

#[test]
fn deferred_discovery_is_on_unless_switched_off() {
    let _lock = config_path_lock();
    let none: Result<FileConfig> = Err(anyhow::anyhow!("no file"));
    let off: Result<FileConfig> =
        Ok(toml::from_str("[cache]\ndeferred_discovery = false\n").unwrap());
    let on: Result<FileConfig> =
        Ok(toml::from_str("[cache]\ndeferred_discovery = true\n").unwrap());
    // SAFETY: the process-state lock serialises environment edits.
    unsafe { std::env::remove_var("KACHE_DEFERRED_DISCOVERY") };
    assert!(Config::deferred_discovery_enabled(&none));
    assert!(!Config::deferred_discovery_enabled(&off));
    assert!(Config::deferred_discovery_enabled(&on));
    for (value, expected) in [
        ("0", false),
        ("false", false),
        ("FALSE", false),
        ("1", true),
        ("true", true),
        ("yes", true),
        ("", true),
    ] {
        unsafe { std::env::set_var("KACHE_DEFERRED_DISCOVERY", value) };
        assert_eq!(
            Config::deferred_discovery_enabled(&on),
            expected,
            "{value:?}"
        );
        assert_eq!(
            Config::deferred_discovery_enabled(&off),
            expected,
            "{value:?} overrides the file"
        );
    }
    unsafe { std::env::remove_var("KACHE_DEFERRED_DISCOVERY") };
}

#[test]
fn daemon_publish_is_on_unless_switched_off() {
    let _lock = config_path_lock();
    let none: Result<FileConfig> = Err(anyhow::anyhow!("no file"));
    let off: Result<FileConfig> = Ok(toml::from_str("[cache]\ndaemon_publish = false\n").unwrap());
    let on: Result<FileConfig> = Ok(toml::from_str("[cache]\ndaemon_publish = true\n").unwrap());
    // SAFETY: the process-state lock serialises environment edits.
    unsafe { std::env::remove_var("KACHE_DAEMON_PUBLISH") };
    assert!(Config::daemon_publish_enabled(&none));
    assert!(!Config::daemon_publish_enabled(&off));
    assert!(Config::daemon_publish_enabled(&on));
    for (value, expected) in [
        ("0", false),
        ("false", false),
        ("FALSE", false),
        ("1", true),
        ("true", true),
        ("yes", true),
        ("", true),
    ] {
        unsafe { std::env::set_var("KACHE_DAEMON_PUBLISH", value) };
        assert_eq!(Config::daemon_publish_enabled(&on), expected, "{value:?}");
        assert_eq!(
            Config::daemon_publish_enabled(&off),
            expected,
            "{value:?} overrides the file"
        );
    }
    unsafe { std::env::remove_var("KACHE_DAEMON_PUBLISH") };
}

#[test]
fn daemon_execution_concurrency_respects_environment_file_and_automatic_mode() {
    let root = tempfile::tempdir().unwrap();
    let file = |text| Ok(toml::from_str::<FileConfig>(text).unwrap());
    let invocation = |value: Option<&str>| {
        InvocationEnv::from_parts(
            value
                .into_iter()
                .map(|value| ("KACHE_DAEMON_EXECUTION_CONCURRENCY", value))
                .chain(std::iter::once((
                    "KACHE_CACHE_DIR",
                    root.path().to_str().unwrap(),
                ))),
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    for (text, expected) in [
        ("", None),
        ("[cache]\ndaemon_execution_concurrency = 0", None),
        ("[cache]\ndaemon_execution_concurrency = 24", Some(24)),
        ("[cache]\ndaemon_execution_concurrency = 1024", Some(1024)),
    ] {
        assert_eq!(
            Config::daemon_execution_concurrency_for(&invocation(None), &file(text)).unwrap(),
            expected
        );
        assert_eq!(
            Config::load_resolved_for(&invocation(None), file(text))
                .unwrap()
                .daemon_execution_concurrency,
            expected,
        );
        for (value, expected) in [("0", None), ("1", Some(1)), ("1024", Some(1024))] {
            assert_eq!(
                Config::daemon_execution_concurrency_for(&invocation(Some(value)), &file(text))
                    .unwrap(),
                expected
            );
        }
        for value in ["", "-1", "1.5", "auto", "invalid", "18446744073709551616"] {
            assert!(
                Config::daemon_execution_concurrency_for(&invocation(Some(value)), &file(text))
                    .is_err()
            );
        }
    }
    assert_eq!(
        Config::daemon_execution_concurrency_for(
            &invocation(Some("invalid")),
            &file("[cache]\nignore_env = true\ndaemon_execution_concurrency = 64")
        )
        .unwrap(),
        Some(64)
    );
    let maximum = (usize::MAX >> 5).to_string();
    assert_eq!(
        Config::daemon_execution_concurrency_for(&invocation(Some(&maximum)), &file("")).unwrap(),
        maximum.parse::<usize>().ok()
    );
    let too_large = ((usize::MAX >> 5) + 1).to_string();
    assert!(
        Config::daemon_execution_concurrency_for(&invocation(Some(&too_large)), &file("")).is_err()
    );
    assert!(
        Config::daemon_execution_concurrency_for(
            &invocation(None),
            &file(&format!(
                "[cache]\ndaemon_execution_concurrency = {too_large}"
            ))
        )
        .is_err()
    );
    assert_eq!(
        Config::daemon_execution_concurrency_for(
            &invocation(None),
            &Err(anyhow::anyhow!("no file"))
        )
        .unwrap(),
        None
    );
}

#[test]
fn native_runtime_warmup_defaults_on_and_respects_file_env_and_ignore_env() {
    let file = |text| Ok(toml::from_str::<FileConfig>(text).unwrap());
    let invocation = |value: Option<&str>| {
        InvocationEnv::from_parts(
            value
                .into_iter()
                .map(|value| ("KACHE_NATIVE_RUNTIME_WARMUP", value)),
            None,
            None,
            std::env::temp_dir(),
        )
    };
    for (text, expected) in [
        ("", true),
        ("[cache]\nnative_runtime_warmup = false", false),
        ("[cache]\nnative_runtime_warmup = true", true),
    ] {
        assert_eq!(
            Config::native_runtime_warmup_enabled_for(&invocation(None), &file(text)),
            expected
        );
        for (value, expected) in [
            ("0", false),
            ("false", false),
            ("FALSE", false),
            ("1", true),
            ("true", true),
        ] {
            assert_eq!(
                Config::native_runtime_warmup_enabled_for(&invocation(Some(value)), &file(text)),
                expected,
                "{text:?} {value:?}"
            );
        }
    }
    assert!(Config::native_runtime_warmup_enabled_for(
        &invocation(Some("0")),
        &file("[cache]\nignore_env = true")
    ));
    assert!(!Config::native_runtime_warmup_enabled_for(
        &invocation(Some("1")),
        &file("[cache]\nignore_env = true\nnative_runtime_warmup = false")
    ));
    assert!(Config::native_runtime_warmup_enabled_for(
        &invocation(None),
        &Err(anyhow::anyhow!("no config file"))
    ));
}

#[test]
fn trusted_daemon_execution_requires_an_explicit_setting() {
    let file = |text| Ok(toml::from_str::<FileConfig>(text).unwrap());
    let invocation = |value: Option<&str>| {
        InvocationEnv::from_parts(
            value
                .into_iter()
                .map(|value| ("KACHE_TRUST_DAEMON_EXECUTION", value)),
            None,
            None,
            std::env::temp_dir(),
        )
    };
    for (text, expected) in [
        ("", false),
        ("[cache]\ntrust_daemon_execution = false", false),
        ("[cache]\ntrust_daemon_execution = true", true),
    ] {
        assert_eq!(
            Config::trust_daemon_execution_for(&invocation(None), &file(text)),
            expected
        );
        for (value, expected) in [
            ("1", true),
            ("true", true),
            ("TRUE", true),
            ("0", false),
            ("false", false),
            ("yes", false),
            ("", false),
        ] {
            assert_eq!(
                Config::trust_daemon_execution_for(&invocation(Some(value)), &file(text)),
                expected,
                "{text:?} {value:?}"
            );
        }
    }
    assert!(!Config::trust_daemon_execution_for(
        &invocation(Some("1")),
        &file("[cache]\nignore_env = true")
    ));
    assert!(Config::trust_daemon_execution_for(
        &invocation(Some("0")),
        &file("[cache]\nignore_env = true\ntrust_daemon_execution = true")
    ));
}

#[test]
fn shared_hardlink_restores_are_off_unless_switched_on() {
    let _lock = config_path_lock();
    let none: Result<FileConfig> = Err(anyhow::anyhow!("no file"));
    let off: Result<FileConfig> =
        Ok(toml::from_str("[cache]\nshared_hardlink_restores = false\n").unwrap());
    let on: Result<FileConfig> =
        Ok(toml::from_str("[cache]\nshared_hardlink_restores = true\n").unwrap());
    // SAFETY: the process-state lock serialises environment edits.
    unsafe { std::env::remove_var("KACHE_SHARED_HARDLINK_RESTORES") };
    assert!(!Config::shared_hardlink_restores_enabled(&none));
    assert!(!Config::shared_hardlink_restores_enabled(&off));
    assert!(Config::shared_hardlink_restores_enabled(&on));
    for (value, expected) in [
        ("1", true),
        ("true", true),
        ("TRUE", true),
        ("0", false),
        ("false", false),
        ("yes", false),
        ("", false),
    ] {
        unsafe { std::env::set_var("KACHE_SHARED_HARDLINK_RESTORES", value) };
        assert_eq!(
            Config::shared_hardlink_restores_enabled(&off),
            expected,
            "{value:?}"
        );
        assert_eq!(
            Config::shared_hardlink_restores_enabled(&on),
            expected,
            "{value:?} overrides the file"
        );
    }
    unsafe { std::env::remove_var("KACHE_SHARED_HARDLINK_RESTORES") };
}

#[test]
fn probe_memos_live_under_the_configured_cache_dir() {
    let dir = tempfile::tempdir().unwrap();
    let invocation = InvocationEnv::from_parts(
        [
            ("KACHE_HOST_CONFIG", ""),
            ("KACHE_CONFIG", "missing-kache.toml"),
        ],
        Some(dir.path().to_path_buf()),
        Some(dir.path().to_path_buf()),
        dir.path().to_path_buf(),
    );
    let mut overridden = invocation.clone();
    overridden.set("KACHE_CACHE_DIR", "compiler-cache");
    assert_eq!(
        probe_memo_dir_for(&overridden).unwrap(),
        dir.path().join("compiler-cache/probes")
    );
    assert_eq!(
        probe_memo_dir_for(&invocation).unwrap(),
        default_cache_dir_for(&invocation).join("probes")
    );
}

#[test]
fn process_probe_memo_dir_respects_config_and_trust_domain() {
    const CHILD: &str = "KACHE_TEST_PROCESS_PROBE_MEMO_DIR";
    if std::env::var_os(CHILD).is_some() {
        let current = std::env::current_dir().unwrap();
        assert_eq!(probe_memo_dir(), current.join("store/build/probes"));
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir(&work).unwrap();
    #[cfg(unix)]
    let work = {
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&work, &alias).unwrap();
        alias
    };
    let config = dir.path().join("kache.toml");
    std::fs::write(
        &config,
        "[cache]\nlocal_store = 'store'\nignore_env = true\n",
    )
    .unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "config::tests::process_probe_memo_dir_respects_config_and_trust_domain",
        ])
        .current_dir(work)
        .env("KACHE_CONFIG", config)
        .env("KACHE_HOST_CONFIG", "")
        .env("KACHE_TRUST_DOMAIN", "build")
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{output:?}"
    );
}

#[test]
fn test_file_config_roundtrip() {
    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            blaze: None,
            separate_check_targets: None,
            readonly_store: None,
            bypass_env: None,
            bypass_argv: None,
            bypass_crates: None,
            local_only: None,
            remote_readonly: None,
            github_writes: None,
            volumes: None,
            modified_input_guard: None,
            input_predictions: None,
            record_sessions: None,
            windows_hardlink: None,
            shared_hardlink_restores: None,
            deferred_discovery: None,
            out_dir_alias: None,
            out_dir_alias_root: None,
            deferred_durability: None,
            daemon_publish: None,
            trust_daemon_execution: None,
            native_runtime_warmup: None,
            daemon_execution_concurrency: None,
            auto_gc: None,
            index_auto_compact: None,
            index_mode: None,
            auto_clean_orphaned_targets: None,
            auto_share_target_files: None,
            auto_clean_idle_targets_days: None,
            auto_recover_min_free_bytes: None,
            restore_max_size: None,
            auto_recover_targets: None,
            scheduler_memory_pressure: None,
            scheduler_test_memory_pressure: None,
            auto_clean_unused_units_days: None,
            auto_clean_superseded_executables: None,
            auto_clean_outdated_units: None,
            local_max_share: None,
            seed_new_targets: None,
            build_script_hermetic: None,
            build_script_image: None,
            build_script_omit_cargo_source_dir_mtime: None,
            build_script_omit_checkout_mtime: None,
            build_script_out_dir_max_size: None,
            gc_evict_shared: None,
            count_held_in_max_size: None,
            storage_layout_advice: None,
            heartbeat_secs: None,
            explain_miss: None,
            ignore_env: None,
            fallback: None,
            key_salt: None,
            path_only_env_vars: None,
            incremental_crates: None,
            key_env_vars: Some(vec!["BOLTFFI_*".to_string()]),
            local_store: Some("~/my/cache".to_string()),
            runtime_dir: Some("~/my/runtime".to_string()),
            local_max_size: Some("50GiB".to_string()),
            planner: None,
            cache_executables: Some(true),
            cache_cc_links: None,
            trust_codegen_backends: None,
            target_liveness: Some(true),
            clean_incremental: Some(false),
            preserve_incremental: Some(true),
            adaptive_incremental: Some(false),
            seed_incremental: None,
            incremental_seed_from: None,
            incremental_seed_max_size: None,
            incremental_seed_store_max_size: None,
            incremental_seed_store_max_seeds: None,
            unstable: Default::default(),
            exclude: Some(vec!["vendor/problem/**".to_string()]),
            event_log_max_size: Some("10MiB".to_string()),
            event_log_keep_lines: Some(500),
            event_archive_days: None,
            event_archive_max_size: None,
            compression_level: Some(3),
            s3_concurrency: Some(8),
            prefetch_enabled: None,
            remote_key_listing: None,
            prefetch_catalog_head: None,
            remote_key_cache_refresh_secs: None,
            prefetch_max_keys: None,
            prefetch_max_bytes: None,
            prefetch_deadline_secs: None,
            min_store_compile_ms: None,
            max_store_mb_per_compile_second: None,
            gc_max_age_hours: None,
            daemon_idle_timeout_secs: None,
            s3_pool_idle_secs: None,
            remote_restore_timeout_secs: None,
            remote_upload_max_attempts: None,
            remote_upload_memory_bytes: None,
            remote_upload_timeout_secs: None,
            demand_timeout_secs: None,
            remote_negative_ttl_secs: None,
            remote: Some(RemoteFileConfig {
                _type: Some("s3".to_string()),
                bucket: Some("my-bucket".to_string()),
                endpoint: Some("https://s3.example.com".to_string()),
                region: Some("eu-west-1".to_string()),
                prefix: Some("my-prefix".to_string()),
                profile: None,
                anonymous: None,
                user_agent: None,
                path: None,
                atomic_write_dir: None,
                pull_request_prefix: None,
                pull_request_bucket: None,
                repository: None,
                insecure: None,
            }),
            scheduler: None,
            scheduler_wait_timeout_secs: None,
            scheduler_recovery: None,
        }),
    };
    let serialized = toml::to_string_pretty(&config).unwrap();
    let deserialized: FileConfig = toml::from_str(&serialized).unwrap();
    assert_eq!(
        deserialized.cache.as_ref().unwrap().local_store.as_deref(),
        Some("~/my/cache")
    );
    assert_eq!(
        deserialized.cache.as_ref().unwrap().runtime_dir.as_deref(),
        Some("~/my/runtime")
    );
    assert_eq!(
        deserialized.cache.as_ref().unwrap().exclude.as_deref(),
        Some(&["vendor/problem/**".to_string()][..])
    );
    assert_eq!(
        deserialized.cache.as_ref().unwrap().key_env_vars.as_deref(),
        Some(&["BOLTFFI_*".to_string()][..])
    );
    assert_eq!(
        deserialized.cache.as_ref().unwrap().preserve_incremental,
        Some(true)
    );
    assert_eq!(
        deserialized.cache.as_ref().unwrap().adaptive_incremental,
        Some(false)
    );
    assert_eq!(
        deserialized
            .cache
            .as_ref()
            .unwrap()
            .remote
            .as_ref()
            .unwrap()
            .bucket
            .as_deref(),
        Some("my-bucket")
    );
}

#[test]
fn test_file_config_empty_remote_omitted() {
    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            local_store: Some("~/cache".to_string()),
            remote: Some(RemoteFileConfig::default()),
            ..Default::default()
        }),
    };
    let serialized = toml::to_string_pretty(&config).unwrap();
    // Empty remote section should still serialize (just with empty table)
    // but all None fields should be omitted thanks to skip_serializing_if
    assert!(!serialized.contains("bucket"));
    assert!(!serialized.contains("endpoint"));
}

#[test]
fn test_key_salt_file_env_precedence() {
    let _guard = config_path_lock();

    // Save/clear the process-global salt env so the test is
    // deterministic, and restore it on the way out.
    let prev_salt = std::env::var_os("KACHE_KEY_SALT");
    let restore_salt = |v: &Option<OsString>| unsafe {
        match v {
            Some(val) => std::env::set_var("KACHE_KEY_SALT", val),
            None => std::env::remove_var("KACHE_KEY_SALT"),
        }
    };
    restore_salt(&None);

    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(&cfg_path, "[cache]\nkey_salt = \"from-file\"\n").unwrap();
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    // File value is picked up.
    assert_eq!(
        Config::load().unwrap().key_salt.as_deref(),
        Some("from-file")
    );

    // Env wins over the file.
    unsafe { std::env::set_var("KACHE_KEY_SALT", "from-env") };
    assert_eq!(
        Config::load().unwrap().key_salt.as_deref(),
        Some("from-env")
    );

    // A whitespace-only value is treated as unset (never silently
    // shifts the key).
    unsafe { std::env::set_var("KACHE_KEY_SALT", "   ") };
    assert_eq!(Config::load().unwrap().key_salt, None);

    restore_salt(&prev_salt);
}

#[test]
fn test_preserve_incremental_file_env_precedence() {
    let _guard = config_path_lock();

    let previous = std::env::var_os("KACHE_PRESERVE_INCREMENTAL");
    let restore = |value: &Option<OsString>| unsafe {
        match value {
            Some(value) => std::env::set_var("KACHE_PRESERVE_INCREMENTAL", value),
            None => std::env::remove_var("KACHE_PRESERVE_INCREMENTAL"),
        }
    };
    restore(&None);

    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(&cfg_path, "[cache]\n").unwrap();
    let _cfg_guard = set_kache_config_for_test(&cfg_path);
    assert!(!Config::load().unwrap().preserve_incremental);

    std::fs::write(&cfg_path, "[cache]\npreserve_incremental = true\n").unwrap();
    assert!(Config::load().unwrap().preserve_incremental);

    unsafe { std::env::set_var("KACHE_PRESERVE_INCREMENTAL", "TRUE") };
    assert!(Config::load().unwrap().preserve_incremental);

    unsafe { std::env::set_var("KACHE_PRESERVE_INCREMENTAL", "false") };
    assert!(!Config::load().unwrap().preserve_incremental);

    std::fs::write(
        &cfg_path,
        "[cache]\nignore_env = true\npreserve_incremental = true\n",
    )
    .unwrap();
    assert!(Config::load().unwrap().preserve_incremental);
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_PRESERVE_INCREMENTAL"));

    restore(&previous);
}

#[test]
fn test_adaptive_incremental_default_file_env_precedence() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    std::fs::write(&cfg_path, "[cache]\n").unwrap();
    {
        let _adaptive = NamedEnvGuard::remove("KACHE_ADAPTIVE_INCREMENTAL");
        assert!(Config::load().unwrap().adaptive_incremental);
    }

    std::fs::write(&cfg_path, "[cache]\nadaptive_incremental = false\n").unwrap();
    {
        let _adaptive = NamedEnvGuard::remove("KACHE_ADAPTIVE_INCREMENTAL");
        assert!(!Config::load().unwrap().adaptive_incremental);
    }

    {
        let _adaptive = NamedEnvGuard::set("KACHE_ADAPTIVE_INCREMENTAL", "true");
        assert!(Config::load().unwrap().adaptive_incremental);
    }

    std::fs::write(&cfg_path, "[cache]\nadaptive_incremental = true\n").unwrap();
    {
        let _adaptive = NamedEnvGuard::set("KACHE_ADAPTIVE_INCREMENTAL", "false");
        assert!(!Config::load().unwrap().adaptive_incremental);
    }

    std::fs::write(
        &cfg_path,
        "[cache]\nignore_env = true\nadaptive_incremental = false\n",
    )
    .unwrap();
    {
        let _adaptive = NamedEnvGuard::set("KACHE_ADAPTIVE_INCREMENTAL", "true");
        assert!(!Config::load().unwrap().adaptive_incremental);
        assert!(!EnvOverrides::detect().adaptive_incremental);
    }
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_ADAPTIVE_INCREMENTAL"));
}

#[test]
fn test_incremental_seed_from_is_explicit_and_respects_ignore_env() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    let _cfg_guard = set_kache_config_for_test(&cfg_path);
    std::fs::write(&cfg_path, "[cache]\n").unwrap();
    {
        let _seed = NamedEnvGuard::remove("KACHE_INCREMENTAL_SEED_FROM");
        assert!(Config::load().unwrap().incremental_seed_from.is_none());
    }
    let seed = dir.path().join("previous/target/debug");
    let _seed = NamedEnvGuard::set("KACHE_INCREMENTAL_SEED_FROM", seed.to_str().unwrap());
    assert_eq!(Config::load().unwrap().incremental_seed_from, Some(seed));
    std::fs::write(&cfg_path, "[cache]\nignore_env = true\n").unwrap();
    assert!(Config::load().unwrap().incremental_seed_from.is_none());
    std::fs::write(
        &cfg_path,
        format!(
            "[cache]\nignore_env = true\nincremental_seed_from = '{}'\n",
            dir.path().join("file/target/debug").display()
        ),
    )
    .unwrap();
    assert_eq!(
        Config::load().unwrap().incremental_seed_from,
        Some(dir.path().join("file/target/debug"))
    );
}

#[test]
fn worktree_seeding_defaults_on_and_respects_file_env_and_ignore_env() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&path);
    let _env = NamedEnvGuard::remove("KACHE_SEED_INCREMENTAL");
    std::fs::write(&path, "[cache]\n").unwrap();
    assert!(Config::load().unwrap().seed_incremental);
    std::fs::write(&path, "[cache]\nseed_incremental = false\n").unwrap();
    assert!(!Config::load().unwrap().seed_incremental);
    for value in ["1", "true", "TRUE"] {
        let _env = NamedEnvGuard::set("KACHE_SEED_INCREMENTAL", value);
        assert!(Config::load().unwrap().seed_incremental, "{value}");
    }
    std::fs::write(&path, "[cache]\nseed_incremental = true\n").unwrap();
    for value in ["0", "false", "FALSE"] {
        let _env = NamedEnvGuard::set("KACHE_SEED_INCREMENTAL", value);
        assert!(!Config::load().unwrap().seed_incremental, "{value}");
        assert_eq!(
            env_override_for(&["cache".into(), "seed_incremental".into()], false),
            Some("KACHE_SEED_INCREMENTAL")
        );
    }
    std::fs::write(
        &path,
        "[cache]\nignore_env = true\nseed_incremental = false\n",
    )
    .unwrap();
    let _env = NamedEnvGuard::set("KACHE_SEED_INCREMENTAL", "true");
    assert!(!Config::load().unwrap().seed_incremental);
    assert_eq!(
        env_override_for(&["cache".into(), "seed_incremental".into()], true),
        None
    );
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_SEED_INCREMENTAL"));
}

#[test]
fn unstable_mode_defaults_off_and_respects_file_env_and_ignore_env() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&path);
    let _env = NamedEnvGuard::remove("KACHE_UNSTABLE");
    std::fs::write(&path, "[cache]\n").unwrap();
    assert!(!Config::load().unwrap().unstable);
    std::fs::write(&path, "[cache]\nunstable = true\n").unwrap();
    assert!(Config::load().unwrap().unstable);
    for value in ["0", "false", "FALSE", "", "incremental-worktrees"] {
        let _env = NamedEnvGuard::set("KACHE_UNSTABLE", value);
        assert!(!Config::load().unwrap().unstable, "{value}");
        assert_eq!(
            env_override_for(&["cache".into(), "unstable".into()], false),
            Some("KACHE_UNSTABLE")
        );
    }
    std::fs::write(&path, "[cache]\nunstable = false\n").unwrap();
    assert!(!Config::load().unwrap().unstable);
    for value in ["1", "true", "TRUE"] {
        let _env = NamedEnvGuard::set("KACHE_UNSTABLE", value);
        assert!(Config::load().unwrap().unstable, "{value}");
    }
    std::fs::write(&path, "[cache]\nignore_env = true\nunstable = true\n").unwrap();
    let _env = NamedEnvGuard::set("KACHE_UNSTABLE", "false");
    assert!(Config::load().unwrap().unstable);
    assert_eq!(
        env_override_for(&["cache".into(), "unstable".into()], true),
        None
    );
    std::fs::write(&path, "[cache]\nignore_env = true\n").unwrap();
    let _env = NamedEnvGuard::set("KACHE_UNSTABLE", "true");
    assert!(!Config::load().unwrap().unstable);
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_UNSTABLE"));
}

#[test]
fn test_incremental_crates_default_file_env_precedence() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    std::fs::write(&cfg_path, "[cache]\n").unwrap();
    {
        let _crates = NamedEnvGuard::remove("KACHE_INCREMENTAL_CRATES");
        assert!(Config::load().unwrap().incremental_crates.is_empty());
    }

    std::fs::write(
        &cfg_path,
        "[cache]\nincremental_crates = [\"tap-lib\", \"other\"]\n",
    )
    .unwrap();
    {
        let _crates = NamedEnvGuard::remove("KACHE_INCREMENTAL_CRATES");
        // File entries get the same `-`→`_` normalization as env entries.
        assert_eq!(
            Config::load().unwrap().incremental_crates,
            vec!["other".to_string(), "tap_lib".to_string()]
        );
    }

    {
        // Env wins and REPLACES the file list entirely; comma and
        // whitespace both separate; duplicates and empties collapse.
        let _crates = NamedEnvGuard::set("KACHE_INCREMENTAL_CRATES", "tap_lib, tap-lib\tzeta  ,");
        assert_eq!(
            Config::load().unwrap().incremental_crates,
            vec!["tap_lib".to_string(), "zeta".to_string()]
        );
    }

    std::fs::write(
        &cfg_path,
        "[cache]\nignore_env = true\nincremental_crates = [\"from_file\"]\n",
    )
    .unwrap();
    {
        let _crates = NamedEnvGuard::set("KACHE_INCREMENTAL_CRATES", "from_env");
        assert_eq!(
            Config::load().unwrap().incremental_crates,
            vec!["from_file".to_string()]
        );
    }
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_INCREMENTAL_CRATES"));
}

#[test]
fn path_only_env_vars_take_the_env_list_verbatim_without_empties() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    std::fs::write(&cfg_path, "[cache]\npath_only_env_vars = [\"FROM_FILE\"]\n").unwrap();
    {
        let _vars = NamedEnvGuard::remove("KACHE_PATH_ONLY_ENV_VARS");
        assert_eq!(
            Config::load().unwrap().path_only_env_vars,
            vec!["FROM_FILE".to_string()]
        );
    }

    {
        // Env replaces the file list; comma and whitespace both separate,
        // and the separators around them produce no empty entries. Names
        // are otherwise kept verbatim: they match what rustc reports.
        let _vars = NamedEnvGuard::set(
            "KACHE_PATH_ONLY_ENV_VARS",
            ",BUILDCONFIG_RS, my_crate:OUT_DIR,",
        );
        assert_eq!(
            Config::load().unwrap().path_only_env_vars,
            vec!["BUILDCONFIG_RS".to_string(), "my_crate:OUT_DIR".to_string()]
        );
    }
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_PATH_ONLY_ENV_VARS"));
}

#[test]
fn test_incremental_crate_forced_matches_normalized_names_only() {
    let list = normalize_incremental_crates(["tap-lib".to_string()]);
    // Both spellings of the listed crate select it; other crates,
    // prefixes, and supersets do not.
    assert!(incremental_crate_forced_in(&list, "tap_lib"));
    assert!(incremental_crate_forced_in(&list, "tap-lib"));
    assert!(!incremental_crate_forced_in(&list, "tap_lib_extra"));
    assert!(!incremental_crate_forced_in(&list, "tap"));
    assert!(!incremental_crate_forced_in(&list, "other"));
    // Empty list: nothing is forced, not even the empty name.
    assert!(!incremental_crate_forced_in(&[], "tap_lib"));
    assert!(!incremental_crate_forced_in(&[], ""));
    // Normalization: trim, drop empties, `-`→`_`, sort, dedupe.
    assert_eq!(
        normalize_incremental_crates(
            [" b-crate ", "", "a_crate", "b_crate"]
                .into_iter()
                .map(str::to_string)
        ),
        vec!["a_crate".to_string(), "b_crate".to_string()]
    );
}

#[test]
fn test_cc_extra_allowlist_flags_file_env_precedence() {
    let _guard = config_path_lock();

    let prev = std::env::var_os("KACHE_CC_EXTRA_ALLOWLIST_FLAGS");
    let restore = |v: &Option<OsString>| unsafe {
        match v {
            Some(val) => std::env::set_var("KACHE_CC_EXTRA_ALLOWLIST_FLAGS", val),
            None => std::env::remove_var("KACHE_CC_EXTRA_ALLOWLIST_FLAGS"),
        }
    };
    restore(&None);

    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        "[cc]\nextra_allowlist_flags = [\"-ffunction-sections\", \"-fdata-sections\"]\n",
    )
    .unwrap();
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    // File list is picked up.
    assert_eq!(
        Config::load().unwrap().cc_extra_allowlist_flags,
        vec![
            "-ffunction-sections".to_string(),
            "-fdata-sections".to_string()
        ]
    );

    // Env (whitespace-separated) wins over the file and is normalized:
    // trimmed, empties dropped, deduped, first-seen order preserved.
    unsafe {
        std::env::set_var(
            "KACHE_CC_EXTRA_ALLOWLIST_FLAGS",
            "  -fno-rtti   -fno-rtti -fbravo ",
        )
    };
    assert_eq!(
        Config::load().unwrap().cc_extra_allowlist_flags,
        vec!["-fno-rtti".to_string(), "-fbravo".to_string()]
    );

    // An empty env value disables the feature (overrides the file).
    unsafe { std::env::set_var("KACHE_CC_EXTRA_ALLOWLIST_FLAGS", "   ") };
    assert!(Config::load().unwrap().cc_extra_allowlist_flags.is_empty());

    restore(&prev);
}

#[test]
fn test_key_env_vars_file_env_precedence() {
    let _guard = config_path_lock();

    let prev = std::env::var_os("KACHE_KEY_ENV_VARS");
    let restore = |v: &Option<OsString>| unsafe {
        match v {
            Some(val) => std::env::set_var("KACHE_KEY_ENV_VARS", val),
            None => std::env::remove_var("KACHE_KEY_ENV_VARS"),
        }
    };
    restore(&None);

    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        "[cache]\nkey_env_vars = [\"BOLTFFI_*\", \"APP_MODE\"]\n",
    )
    .unwrap();
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    // File list is picked up, sorted (order in the file must not matter —
    // the patterns are folded into the key).
    assert_eq!(
        Config::load().unwrap().key_env_vars,
        vec!["APP_MODE".to_string(), "BOLTFFI_*".to_string()]
    );

    // Env (comma/whitespace-separated) wins over the file and is normalized:
    // trimmed, empties dropped, deduped, sorted.
    unsafe { std::env::set_var("KACHE_KEY_ENV_VARS", " ZULU, ALPHA ,ALPHA,, BRAVO ") };
    assert_eq!(
        Config::load().unwrap().key_env_vars,
        vec!["ALPHA".to_string(), "BRAVO".to_string(), "ZULU".to_string()]
    );

    // An empty env value disables the feature (overrides the file).
    unsafe { std::env::set_var("KACHE_KEY_ENV_VARS", "   ") };
    assert!(Config::load().unwrap().key_env_vars.is_empty());

    restore(&prev);
}

#[test]
fn test_key_env_vars_ignore_env_makes_file_win() {
    let _guard = config_path_lock();

    let prev = std::env::var_os("KACHE_KEY_ENV_VARS");
    let restore = |v: &Option<OsString>| unsafe {
        match v {
            Some(val) => std::env::set_var("KACHE_KEY_ENV_VARS", val),
            None => std::env::remove_var("KACHE_KEY_ENV_VARS"),
        }
    };

    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(
        &cfg_path,
        "[cache]\nignore_env = true\nkey_env_vars = [\"APP_MODE\"]\n",
    )
    .unwrap();
    let _cfg_guard = set_kache_config_for_test(&cfg_path);

    // A stray machine-global export must not silently shift every key.
    unsafe { std::env::set_var("KACHE_KEY_ENV_VARS", "SOMETHING_ELSE") };
    assert_eq!(
        Config::load().unwrap().key_env_vars,
        vec!["APP_MODE".to_string()]
    );
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_KEY_ENV_VARS"));

    restore(&prev);
}

#[test]
fn test_normalize_key_env_vars_keeps_interior_star_pattern() {
    // The warning is advisory; the pattern is still carried through so a
    // config edit is never silently rewritten behind the user's back.
    assert_eq!(
        normalize_key_env_vars(["A*B".to_string(), "  ".to_string()], "test"),
        vec!["A*B".to_string()]
    );
}

#[test]
fn path_only_entries_naming_the_manifest_dir_are_reported_inert() {
    let entries: Vec<String> = [
        "CARGO_MANIFEST_DIR",
        "my_crate:CARGO_MANIFEST_DIR",
        " cargo_manifest_dir ",
        "OUT_DIR",
        "my_crate:OUT_DIR",
        "BUILDCONFIG_RS",
    ]
    .iter()
    .map(|entry| (*entry).to_string())
    .collect();
    assert_eq!(
        warn_inert_path_only_env_vars(&entries, "test"),
        vec![
            "CARGO_MANIFEST_DIR".to_string(),
            "my_crate:CARGO_MANIFEST_DIR".to_string(),
            " cargo_manifest_dir ".to_string(),
        ]
    );
    assert!(warn_inert_path_only_env_vars(&[], "test").is_empty());
}

#[test]
fn test_env_overrides_detect() {
    // Just verify it doesn't panic — actual env var presence is environment-dependent
    let overrides = EnvOverrides::detect();
    // In test environment, these are typically not set
    let _ = overrides.cache_dir;
}

#[test]
fn test_config_store_dir() {
    let config = Config {
        blaze: false,
        separate_check_targets: true,
        readonly_store: None,
        fallback: None,
        key_salt: None,
        cc_extra_allowlist_flags: Vec::new(),
        local_only: false,
        remote_readonly: false,
        pull_request_prefix: None,
        modified_input_guard: false,
        input_predictions: false,
        record_sessions: false,
        volume_stores: Vec::new(),
        windows_hardlink: false,
        shared_hardlink_restores: false,
        deferred_discovery: true,
        out_dir_alias: true,
        out_dir_alias_root: None,
        deferred_durability: false,
        daemon_publish: false,
        trust_daemon_execution: false,
        native_runtime_warmup: true,
        daemon_execution_concurrency: None,
        project_rules: ProjectRules::default(),
        auto_gc: true,
        index_auto_compact: true,
        index_mode: Default::default(),
        auto_clean_orphaned_targets: true,
        auto_share_target_files: true,
        auto_clean_idle_targets_days: 0,
        auto_recover_min_free_bytes: 0,
        restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
        auto_recover_targets: false,
        scheduler_memory_pressure: true,
        scheduler_test_memory_pressure: false,
        auto_clean_unused_units_days: 0,
        auto_clean_superseded_executables: 0,
        auto_clean_outdated_units: false,
        max_share: None,
        seed_new_targets: false,
        build_script_hermetic: false,
        build_script_image: None,
        build_script_omit_cargo_source_dir_mtime: false,
        build_script_omit_checkout_mtime: false,
        build_script_out_dir_max_size: crate::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
        gc_evict_shared: false,
        held_bytes_budget: Default::default(),
        storage_layout_advice: true,
        heartbeat_secs: 30,
        explain_miss: false,
        scheduler: true,
        scheduler_wait_timeout_secs: 1800,
        scheduler_recovery: true,
        test_lease: None,
        path_only_env_vars: Vec::new(),
        incremental_crates: Vec::new(),
        key_env_vars: Vec::new(),
        base_dirs: Vec::new(),
        cache_dir: PathBuf::from("/tmp/kache"),
        runtime_dir: PathBuf::from("/tmp/kache"),
        socket_path_override: None,
        shared_store_socket: Ok(None),
        max_size: 1024,
        remote: None,
        remote_error: None,
        disabled: false,
        cache_executables: false,
        cache_cc_links: false,
        trust_codegen_backends: false,
        target_liveness: false,
        clean_incremental: true,
        preserve_incremental: false,
        adaptive_incremental: true,
        seed_incremental: true,
        incremental_seed_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_MAX_SIZE,
        incremental_seed_store_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE,
        incremental_seed_store_max_seeds: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS,
        incremental_seed_from: None,
        unstable: Default::default(),
        event_log_max_size: 1024,
        event_log_keep_lines: 100,
        event_archive_days: 8,
        event_archive_max_size: 512 << 20,
        compression_level: 3,
        s3_concurrency: 16,
        prefetch_enabled: DEFAULT_PREFETCH_ENABLED,
        remote_key_listing: false,
        prefetch_catalog_head: false,
        remote_key_cache_refresh_secs: DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
        prefetch_max_keys: DEFAULT_PREFETCH_MAX_KEYS,
        prefetch_max_bytes: DEFAULT_PREFETCH_MAX_BYTES,
        prefetch_deadline_secs: DEFAULT_PREFETCH_DEADLINE_SECS,
        min_store_compile_ms: DEFAULT_MIN_STORE_COMPILE_MS,
        max_store_mb_per_compile_second: DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND,
        gc_max_age_hours: DEFAULT_GC_MAX_AGE_HOURS,
        daemon_idle_timeout_secs: DEFAULT_DAEMON_IDLE_TIMEOUT_SECS,
        s3_pool_idle_secs: DEFAULT_S3_POOL_IDLE_SECS,
        remote_restore_timeout_secs: DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS,
        remote_upload_max_attempts: 5,
        remote_upload_memory_bytes: 536_870_912,
        remote_upload_timeout_secs: 300,
        demand_timeout_secs: crate::config::DEFAULT_DEMAND_TIMEOUT_SECS,
        remote_negative_ttl_secs: DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
    };
    assert_eq!(config.store_dir(), PathBuf::from("/tmp/kache/store"));
    assert_eq!(
        config.upload_spool_dir(),
        PathBuf::from("/tmp/kache/upload-queue")
    );
}

#[test]
fn test_config_index_db_path() {
    let config = Config {
        blaze: false,
        separate_check_targets: true,
        readonly_store: None,
        fallback: None,
        key_salt: None,
        cc_extra_allowlist_flags: Vec::new(),
        local_only: false,
        remote_readonly: false,
        pull_request_prefix: None,
        modified_input_guard: false,
        input_predictions: false,
        record_sessions: false,
        volume_stores: Vec::new(),
        windows_hardlink: false,
        shared_hardlink_restores: false,
        deferred_discovery: true,
        out_dir_alias: true,
        out_dir_alias_root: None,
        deferred_durability: false,
        daemon_publish: false,
        trust_daemon_execution: false,
        native_runtime_warmup: true,
        daemon_execution_concurrency: None,
        project_rules: ProjectRules::default(),
        auto_gc: true,
        index_auto_compact: true,
        index_mode: Default::default(),
        auto_clean_orphaned_targets: true,
        auto_share_target_files: true,
        auto_clean_idle_targets_days: 0,
        auto_recover_min_free_bytes: 0,
        restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
        auto_recover_targets: false,
        scheduler_memory_pressure: true,
        scheduler_test_memory_pressure: false,
        auto_clean_unused_units_days: 0,
        auto_clean_superseded_executables: 0,
        auto_clean_outdated_units: false,
        max_share: None,
        seed_new_targets: false,
        build_script_hermetic: false,
        build_script_image: None,
        build_script_omit_cargo_source_dir_mtime: false,
        build_script_omit_checkout_mtime: false,
        build_script_out_dir_max_size: crate::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
        gc_evict_shared: false,
        held_bytes_budget: Default::default(),
        storage_layout_advice: true,
        heartbeat_secs: 30,
        explain_miss: false,
        scheduler: true,
        scheduler_wait_timeout_secs: 1800,
        scheduler_recovery: true,
        test_lease: None,
        path_only_env_vars: Vec::new(),
        incremental_crates: Vec::new(),
        key_env_vars: Vec::new(),
        base_dirs: Vec::new(),
        cache_dir: PathBuf::from("/tmp/kache"),
        runtime_dir: PathBuf::from("/tmp/kache"),
        socket_path_override: None,
        shared_store_socket: Ok(None),
        max_size: 1024,
        remote: None,
        remote_error: None,
        disabled: false,
        cache_executables: false,
        cache_cc_links: false,
        trust_codegen_backends: false,
        target_liveness: false,
        clean_incremental: true,
        preserve_incremental: false,
        adaptive_incremental: true,
        seed_incremental: true,
        incremental_seed_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_MAX_SIZE,
        incremental_seed_store_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE,
        incremental_seed_store_max_seeds: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS,
        incremental_seed_from: None,
        unstable: Default::default(),
        event_log_max_size: 1024,
        event_log_keep_lines: 100,
        event_archive_days: 8,
        event_archive_max_size: 512 << 20,
        compression_level: 3,
        s3_concurrency: 16,
        prefetch_enabled: DEFAULT_PREFETCH_ENABLED,
        remote_key_listing: false,
        prefetch_catalog_head: false,
        remote_key_cache_refresh_secs: DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
        prefetch_max_keys: DEFAULT_PREFETCH_MAX_KEYS,
        prefetch_max_bytes: DEFAULT_PREFETCH_MAX_BYTES,
        prefetch_deadline_secs: DEFAULT_PREFETCH_DEADLINE_SECS,
        min_store_compile_ms: DEFAULT_MIN_STORE_COMPILE_MS,
        max_store_mb_per_compile_second: DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND,
        gc_max_age_hours: DEFAULT_GC_MAX_AGE_HOURS,
        daemon_idle_timeout_secs: DEFAULT_DAEMON_IDLE_TIMEOUT_SECS,
        s3_pool_idle_secs: DEFAULT_S3_POOL_IDLE_SECS,
        remote_restore_timeout_secs: DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS,
        remote_upload_max_attempts: 5,
        remote_upload_memory_bytes: 536_870_912,
        remote_upload_timeout_secs: 300,
        demand_timeout_secs: crate::config::DEFAULT_DEMAND_TIMEOUT_SECS,
        remote_negative_ttl_secs: DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
    };
    assert_eq!(config.index_db_path(), PathBuf::from("/tmp/kache/index.db"));
}

#[test]
fn test_config_event_log_path() {
    let config = Config {
        blaze: false,
        separate_check_targets: true,
        readonly_store: None,
        fallback: None,
        key_salt: None,
        cc_extra_allowlist_flags: Vec::new(),
        local_only: false,
        remote_readonly: false,
        pull_request_prefix: None,
        modified_input_guard: false,
        input_predictions: false,
        record_sessions: false,
        volume_stores: Vec::new(),
        windows_hardlink: false,
        shared_hardlink_restores: false,
        deferred_discovery: true,
        out_dir_alias: true,
        out_dir_alias_root: None,
        deferred_durability: false,
        daemon_publish: false,
        trust_daemon_execution: false,
        native_runtime_warmup: true,
        daemon_execution_concurrency: None,
        project_rules: ProjectRules::default(),
        auto_gc: true,
        index_auto_compact: true,
        index_mode: Default::default(),
        auto_clean_orphaned_targets: true,
        auto_share_target_files: true,
        auto_clean_idle_targets_days: 0,
        auto_recover_min_free_bytes: 0,
        restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
        auto_recover_targets: false,
        scheduler_memory_pressure: true,
        scheduler_test_memory_pressure: false,
        auto_clean_unused_units_days: 0,
        auto_clean_superseded_executables: 0,
        auto_clean_outdated_units: false,
        max_share: None,
        seed_new_targets: false,
        build_script_hermetic: false,
        build_script_image: None,
        build_script_omit_cargo_source_dir_mtime: false,
        build_script_omit_checkout_mtime: false,
        build_script_out_dir_max_size: crate::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
        gc_evict_shared: false,
        held_bytes_budget: Default::default(),
        storage_layout_advice: true,
        heartbeat_secs: 30,
        explain_miss: false,
        scheduler: true,
        scheduler_wait_timeout_secs: 1800,
        scheduler_recovery: true,
        test_lease: None,
        path_only_env_vars: Vec::new(),
        incremental_crates: Vec::new(),
        key_env_vars: Vec::new(),
        base_dirs: Vec::new(),
        cache_dir: PathBuf::from("/tmp/kache"),
        runtime_dir: PathBuf::from("/tmp/kache-runtime"),
        socket_path_override: None,
        shared_store_socket: Ok(None),
        max_size: 1024,
        remote: None,
        remote_error: None,
        disabled: false,
        cache_executables: false,
        cache_cc_links: false,
        trust_codegen_backends: false,
        target_liveness: false,
        clean_incremental: true,
        preserve_incremental: false,
        adaptive_incremental: true,
        seed_incremental: true,
        incremental_seed_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_MAX_SIZE,
        incremental_seed_store_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE,
        incremental_seed_store_max_seeds: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS,
        incremental_seed_from: None,
        unstable: Default::default(),
        event_log_max_size: 1024,
        event_log_keep_lines: 100,
        event_archive_days: 8,
        event_archive_max_size: 512 << 20,
        compression_level: 3,
        s3_concurrency: 16,
        prefetch_enabled: DEFAULT_PREFETCH_ENABLED,
        remote_key_listing: false,
        prefetch_catalog_head: false,
        remote_key_cache_refresh_secs: DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
        prefetch_max_keys: DEFAULT_PREFETCH_MAX_KEYS,
        prefetch_max_bytes: DEFAULT_PREFETCH_MAX_BYTES,
        prefetch_deadline_secs: DEFAULT_PREFETCH_DEADLINE_SECS,
        min_store_compile_ms: DEFAULT_MIN_STORE_COMPILE_MS,
        max_store_mb_per_compile_second: DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND,
        gc_max_age_hours: DEFAULT_GC_MAX_AGE_HOURS,
        daemon_idle_timeout_secs: DEFAULT_DAEMON_IDLE_TIMEOUT_SECS,
        s3_pool_idle_secs: DEFAULT_S3_POOL_IDLE_SECS,
        remote_restore_timeout_secs: DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS,
        remote_upload_max_attempts: 5,
        remote_upload_memory_bytes: 536_870_912,
        remote_upload_timeout_secs: 300,
        demand_timeout_secs: crate::config::DEFAULT_DEMAND_TIMEOUT_SECS,
        remote_negative_ttl_secs: DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
    };
    assert_eq!(
        config.event_log_path(),
        PathBuf::from("/tmp/kache-runtime/events.jsonl")
    );
    assert_eq!(
        config.transfer_log_path(),
        PathBuf::from("/tmp/kache-runtime/transfers.jsonl")
    );
    assert_eq!(
        config.summary_log_path(),
        PathBuf::from("/tmp/kache-runtime/summaries.jsonl")
    );
    assert_eq!(config.store_dir(), PathBuf::from("/tmp/kache/store"));
    assert_eq!(config.index_db_path(), PathBuf::from("/tmp/kache/index.db"));
    assert_eq!(
        config.upload_spool_dir(),
        PathBuf::from("/tmp/kache/upload-queue")
    );
}

#[cfg(unix)]
#[test]
fn fresh_and_existing_daemon_endpoints_are_stable_per_scope() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("store");
    let socket = |scope| default_daemon_socket(&root, &root, scope);
    let flat = root.join("daemon.sock");
    let nested = root.join("ipc/d.sock");
    assert_eq!(socket(None), nested);
    std::fs::create_dir(&root).unwrap();
    for mode in [0o700, 0o750, 0o755] {
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(socket(None), nested);
    }
    std::fs::write(flat.with_extension("run.lock"), "").unwrap();
    // A stale legacy lock cannot force the owner to chmod a shared root.
    for mode in [0o750, 0o2700, 0o2750] {
        match std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)) {
            Ok(()) => {}
            // Some builders disallow assigning the setgid bit to directories.
            Err(error)
                if mode & 0o2000 != 0 && error.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                continue;
            }
            Err(error) => panic!("cannot set store mode {mode:o}: {error}"),
        }
        if std::fs::metadata(&root).unwrap().permissions().mode() & 0o7777 == mode {
            assert_eq!(socket(None), nested);
        }
    }
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::create_dir(root.join("ipc")).unwrap();
    let scoped = socket(Some("pr-test"));
    assert_eq!(scoped, root.join("ipc/d-pr-test.sock"));
    std::fs::write(scoped.with_extension("run.lock"), "").unwrap();
    assert_eq!(socket(None), flat);
    std::fs::write(nested.with_extension("run.lock"), "").unwrap();
    assert_eq!(socket(None), nested);
    let separate = temp.path().join("runtime");
    assert_eq!(
        default_daemon_socket(&root, &separate, None),
        separate.join("daemon.sock")
    );
}

#[test]
fn test_config_socket_path() {
    let _lock = config_path_lock();
    let _env_guard = set_env_for_test("KACHE_SOCKET_PATH", None);
    let config = Config {
        blaze: false,
        separate_check_targets: true,
        readonly_store: None,
        fallback: None,
        key_salt: None,
        cc_extra_allowlist_flags: Vec::new(),
        local_only: false,
        remote_readonly: false,
        pull_request_prefix: None,
        modified_input_guard: false,
        input_predictions: false,
        record_sessions: false,
        volume_stores: Vec::new(),
        windows_hardlink: false,
        shared_hardlink_restores: false,
        deferred_discovery: true,
        out_dir_alias: true,
        out_dir_alias_root: None,
        deferred_durability: false,
        daemon_publish: false,
        trust_daemon_execution: false,
        native_runtime_warmup: true,
        daemon_execution_concurrency: None,
        project_rules: ProjectRules::default(),
        auto_gc: true,
        index_auto_compact: true,
        index_mode: Default::default(),
        auto_clean_orphaned_targets: true,
        auto_share_target_files: true,
        auto_clean_idle_targets_days: 0,
        auto_recover_min_free_bytes: 0,
        restore_max_size: crate::config::DEFAULT_RESTORE_MAX_SIZE,
        auto_recover_targets: false,
        scheduler_memory_pressure: true,
        scheduler_test_memory_pressure: false,
        auto_clean_unused_units_days: 0,
        auto_clean_superseded_executables: 0,
        auto_clean_outdated_units: false,
        max_share: None,
        seed_new_targets: false,
        build_script_hermetic: false,
        build_script_image: None,
        build_script_omit_cargo_source_dir_mtime: false,
        build_script_omit_checkout_mtime: false,
        build_script_out_dir_max_size: crate::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
        gc_evict_shared: false,
        held_bytes_budget: Default::default(),
        storage_layout_advice: true,
        heartbeat_secs: 30,
        explain_miss: false,
        scheduler: true,
        scheduler_wait_timeout_secs: 1800,
        scheduler_recovery: true,
        test_lease: None,
        path_only_env_vars: Vec::new(),
        incremental_crates: Vec::new(),
        key_env_vars: Vec::new(),
        base_dirs: Vec::new(),
        cache_dir: PathBuf::from("/tmp/kache"),
        runtime_dir: PathBuf::from("/tmp/kache-runtime"),
        socket_path_override: None,
        shared_store_socket: Ok(None),
        max_size: 1024,
        remote: None,
        remote_error: None,
        disabled: false,
        cache_executables: false,
        cache_cc_links: false,
        trust_codegen_backends: false,
        target_liveness: false,
        clean_incremental: true,
        preserve_incremental: false,
        adaptive_incremental: true,
        seed_incremental: true,
        incremental_seed_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_MAX_SIZE,
        incremental_seed_store_max_size: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE,
        incremental_seed_store_max_seeds: crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS,
        incremental_seed_from: None,
        unstable: Default::default(),
        event_log_max_size: 1024,
        event_log_keep_lines: 100,
        event_archive_days: 8,
        event_archive_max_size: 512 << 20,
        compression_level: 3,
        s3_concurrency: 16,
        prefetch_enabled: DEFAULT_PREFETCH_ENABLED,
        remote_key_listing: false,
        prefetch_catalog_head: false,
        remote_key_cache_refresh_secs: DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
        prefetch_max_keys: DEFAULT_PREFETCH_MAX_KEYS,
        prefetch_max_bytes: DEFAULT_PREFETCH_MAX_BYTES,
        prefetch_deadline_secs: DEFAULT_PREFETCH_DEADLINE_SECS,
        min_store_compile_ms: DEFAULT_MIN_STORE_COMPILE_MS,
        max_store_mb_per_compile_second: DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND,
        gc_max_age_hours: DEFAULT_GC_MAX_AGE_HOURS,
        daemon_idle_timeout_secs: DEFAULT_DAEMON_IDLE_TIMEOUT_SECS,
        s3_pool_idle_secs: DEFAULT_S3_POOL_IDLE_SECS,
        remote_restore_timeout_secs: DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS,
        remote_upload_max_attempts: 5,
        remote_upload_memory_bytes: 536_870_912,
        remote_upload_timeout_secs: 300,
        demand_timeout_secs: crate::config::DEFAULT_DEMAND_TIMEOUT_SECS,
        remote_negative_ttl_secs: DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
    };
    assert_eq!(
        config.socket_path(),
        PathBuf::from("/tmp/kache-runtime/daemon.sock")
    );

    let socket_dir = tempfile::tempdir().unwrap();
    let socket = socket_dir.path().join("kache.sock");
    let overridden = Config {
        socket_path_override: Some(socket.clone()),
        ..config.clone()
    };
    assert_eq!(overridden.socket_path(), socket);

    let regular = socket_dir.path().join("important.txt");
    std::fs::write(&regular, b"keep me").unwrap();
    for invalid in [PathBuf::from("daemon.sock"), regular] {
        let invalid_config = Config {
            socket_path_override: Some(invalid),
            ..config.clone()
        };
        assert_eq!(
            invalid_config.socket_path(),
            PathBuf::from("/tmp/kache-runtime/daemon.sock")
        );
    }
}

#[test]
fn readonly_store_resolves_env_file_empty_and_ignore_env() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let cache_dir = dir.path().join("cache");
    let file_store = dir.path().join("file-store");
    let env_store = dir.path().join("env-store");
    let _config = set_kache_config_for_test(&config_path);
    let _cache_env = set_env_for_test("KACHE_CACHE_DIR", None);
    let _readonly_env = set_env_for_test("KACHE_READONLY_STORE", None);

    std::fs::write(
        &config_path,
        format!("[cache]\nlocal_store = {:?}\n", cache_dir.to_string_lossy()),
    )
    .unwrap();
    assert_eq!(
        Config::load().unwrap().readonly_store,
        None,
        "off by default"
    );

    std::fs::write(
        &config_path,
        format!(
            "[cache]\nlocal_store = {:?}\nreadonly_store = {:?}\n",
            cache_dir.to_string_lossy(),
            file_store.to_string_lossy()
        ),
    )
    .unwrap();
    assert_eq!(
        Config::load().unwrap().readonly_store,
        Some(file_store.clone())
    );

    unsafe { std::env::set_var("KACHE_READONLY_STORE", &env_store) };
    assert_eq!(Config::load().unwrap().readonly_store, Some(env_store));
    unsafe { std::env::set_var("KACHE_READONLY_STORE", "") };
    assert_eq!(
        Config::load().unwrap().readonly_store,
        None,
        "empty turns it off"
    );

    std::fs::write(
        &config_path,
        format!(
            "[cache]\nlocal_store = {:?}\nreadonly_store = {:?}\nignore_env = true\n",
            cache_dir.to_string_lossy(),
            file_store.to_string_lossy()
        ),
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().readonly_store, Some(file_store));
    unsafe { std::env::remove_var("KACHE_READONLY_STORE") };
}

#[test]
fn runtime_dir_resolves_env_file_default_and_ignore_env() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let cache_dir = dir.path().join("cache");
    let file_runtime = dir.path().join("file-runtime");
    let env_runtime = dir.path().join("env-runtime");
    let _config = set_kache_config_for_test(&config_path);
    let _cache_env = set_env_for_test("KACHE_CACHE_DIR", None);
    let _runtime_env = set_env_for_test("KACHE_RUNTIME_DIR", None);
    let _socket_env = set_env_for_test("KACHE_SOCKET_PATH", None);

    std::fs::write(
        &config_path,
        format!(
            "[cache]\nlocal_store = {:?}\nruntime_dir = {:?}\n",
            cache_dir.to_string_lossy(),
            file_runtime.to_string_lossy()
        ),
    )
    .unwrap();
    let from_file = Config::load().unwrap();
    assert_eq!(from_file.cache_dir, cache_dir);
    assert_eq!(from_file.runtime_dir, file_runtime);

    unsafe { std::env::set_var("KACHE_RUNTIME_DIR", &env_runtime) };
    assert_eq!(Config::load().unwrap().runtime_dir, env_runtime);

    std::fs::write(
        &config_path,
        format!(
            "[cache]\nlocal_store = {:?}\nruntime_dir = {:?}\nignore_env = true\n",
            cache_dir.to_string_lossy(),
            file_runtime.to_string_lossy()
        ),
    )
    .unwrap();
    assert_eq!(Config::load().unwrap().runtime_dir, file_runtime);

    unsafe { std::env::remove_var("KACHE_RUNTIME_DIR") };
    std::fs::write(
        &config_path,
        format!("[cache]\nlocal_store = {:?}\n", cache_dir.to_string_lossy()),
    )
    .unwrap();
    let compatible_default = Config::load().unwrap();
    assert_eq!(compatible_default.runtime_dir, compatible_default.cache_dir);
}

#[test]
fn concurrent_runtime_dirs_isolate_job_state_while_sharing_store() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let shared = dir.path().join("shared-cache");
    let runtime_a = dir.path().join("job-a");
    let runtime_b = dir.path().join("job-b");
    let _cache_env = set_env_for_test("KACHE_CACHE_DIR", None);
    let _runtime_env = set_env_for_test("KACHE_RUNTIME_DIR", None);
    let _socket_env = set_env_for_test("KACHE_SOCKET_PATH", None);
    let make = |runtime: &Path| {
        Config::load_resolved(Ok(FileConfig {
            cache: Some(CacheFileConfig {
                local_store: Some(shared.to_string_lossy().into_owned()),
                runtime_dir: Some(runtime.to_string_lossy().into_owned()),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .unwrap()
    };
    let a = make(&runtime_a);
    let b = make(&runtime_b);

    assert_eq!(a.store_dir(), b.store_dir());
    assert_eq!(a.index_db_path(), b.index_db_path());
    assert_eq!(a.upload_spool_dir(), b.upload_spool_dir());
    assert_ne!(a.socket_path(), b.socket_path());
    for extension in ["lock", "run.lock", "state.json", "log"] {
        let a_path = a.socket_path().with_extension(extension);
        let b_path = b.socket_path().with_extension(extension);
        assert_ne!(a_path, b_path);
        assert!(a_path.starts_with(&runtime_a));
        assert!(b_path.starts_with(&runtime_b));
    }
    assert_ne!(a.event_log_path(), b.event_log_path());
    assert_ne!(a.transfer_log_path(), b.transfer_log_path());
    assert_ne!(a.summary_log_path(), b.summary_log_path());

    let writers = [(a, "job-a"), (b, "job-b")].map(|(config, contents)| {
        std::thread::spawn(move || {
            std::fs::create_dir_all(&config.runtime_dir).unwrap();
            std::fs::write(config.event_log_path(), contents).unwrap();
            config
        })
    });
    let [a, b] = writers.map(|writer| writer.join().unwrap());
    assert_eq!(
        std::fs::read_to_string(a.event_log_path()).unwrap(),
        "job-a"
    );
    assert_eq!(
        std::fs::read_to_string(b.event_log_path()).unwrap(),
        "job-b"
    );
    assert!(!shared.join("events.jsonl").exists());
}

#[cfg(unix)]
#[test]
fn shared_store_relocates_only_implicit_ipc() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = tempfile::tempdir().unwrap();
    let shared = fixture.path().join("shared");
    std::fs::create_dir(&shared).unwrap();
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o770)).unwrap();
    let store = shared.join("store");
    let env = |vars: Vec<(&str, String)>| {
        InvocationEnv::from_parts(
            vars,
            Some(fixture.path().to_owned()),
            None,
            fixture.path().to_owned(),
        )
    };
    let file = |runtime| {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                local_store: Some(store.to_str().unwrap().to_owned()),
                runtime_dir: runtime,
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let config = Config::load_resolved_for(&env(vec![]), file(None)).unwrap();
    assert_eq!(config.cache_dir, store);
    assert_eq!(config.runtime_dir, store);
    assert_eq!(config.event_log_path(), store.join("events.jsonl"));
    assert_eq!(config.transfer_log_path(), store.join("transfers.jsonl"));
    assert_eq!(config.summary_log_path(), store.join("summaries.jsonl"));
    let socket = config.socket_path();
    assert!(!socket.starts_with(&store));
    assert!(!store.exists());
    let mut pr = config.clone();
    pr.pull_request_prefix = Some("pr-test".into());
    if config.available_socket_path().is_ok() {
        assert_ne!(socket, pr.socket_path());
        assert_eq!(socket.parent(), pr.socket_path().parent());
    }
    let explicit = fixture.path().join("explicit.sock");
    let config = Config::load_resolved_for(
        &env(vec![(
            "KACHE_SOCKET_PATH",
            explicit.to_str().unwrap().to_owned(),
        )]),
        file(None),
    )
    .unwrap();
    assert_eq!(config.socket_path(), explicit);
    let direct = store.join("ipc/d.sock");
    let config =
        Config::load_resolved_for(&env(vec![]), file(Some(store.to_str().unwrap().to_owned())))
            .unwrap();
    assert_eq!(config.socket_path(), direct);
    let config = Config::load_resolved_for(
        &env(vec![(
            "KACHE_RUNTIME_DIR",
            store.to_str().unwrap().to_owned(),
        )]),
        file(None),
    )
    .unwrap();
    assert_eq!(config.socket_path(), direct);
    let config = Config::load_resolved_for(
        &env(vec![("KACHE_SOCKET_PATH", "relative".into())]),
        file(None),
    )
    .unwrap();
    assert_eq!(config.socket_path(), socket);
    let blocked = fixture.path().join("file");
    std::fs::write(&blocked, "").unwrap();
    let config = Config::load_resolved_for(
        &env(vec![(
            "KACHE_CACHE_DIR",
            blocked.join("store").to_str().unwrap().to_owned(),
        )]),
        file(None),
    )
    .unwrap();
    assert!(config.available_socket_path().is_err());
    assert_eq!(config.socket_path(), Path::new("/dev/null/d.sock"));
}

#[test]
fn socket_path_override_is_validated_and_snapshotted() {
    let _lock = config_path_lock();
    let first_dir = tempfile::tempdir().unwrap();
    let second_dir = tempfile::tempdir().unwrap();
    let first = first_dir.path().join("daemon.sock");
    let second = second_dir.path().join("daemon.sock");
    let _env_guard = set_env_for_test("KACHE_SOCKET_PATH", Some(first.as_os_str()));

    let config = Config::load().unwrap();
    unsafe { std::env::set_var("KACHE_SOCKET_PATH", &second) };
    assert_eq!(config.socket_path(), first);

    for invalid in [OsString::new(), OsString::from("daemon.sock")] {
        assert_eq!(resolve_socket_path_override(Some(invalid)), None);
    }
    let root = if cfg!(windows) {
        Path::new(r"C:\")
    } else {
        Path::new("/")
    };
    assert_eq!(
        resolve_socket_path_override(Some(root.as_os_str().to_owned())),
        None
    );
    assert_eq!(
        resolve_socket_path_override(Some(first_dir.path().as_os_str().to_owned())),
        None
    );

    let regular = first_dir.path().join("important.txt");
    std::fs::write(&regular, b"keep me").unwrap();
    assert_eq!(
        resolve_socket_path_override(Some(regular.as_os_str().to_owned())),
        None
    );

    let invalid_os_path = first_dir.path().join(OsString::from("bad\0socket"));
    assert_eq!(
        resolve_socket_path_override(Some(invalid_os_path.into_os_string())),
        None
    );

    #[cfg(unix)]
    {
        let link = first_dir.path().join("linked.sock");
        std::os::unix::fs::symlink(&regular, &link).unwrap();
        assert_eq!(
            resolve_socket_path_override(Some(link.as_os_str().to_owned())),
            None
        );

        let stale = first_dir.path().join("stale.sock");
        let listener = std::os::unix::net::UnixListener::bind(&stale).unwrap();
        drop(listener);
        assert_eq!(
            resolve_socket_path_override(Some(stale.as_os_str().to_owned())),
            Some(stale)
        );
    }
}

/// #222: each rule kind fires, names itself in the reason, and an
/// invocation matching nothing stays cacheable.
#[test]
fn user_bypass_rules_match_crate_argv_and_env() {
    let argv: Vec<String> = ["rustc", "--crate-name", "app", "-Zunpretty=expanded"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let none = |_: &str| None;

    let by_crate = Config::user_bypass_reason_with(
        "mutants-runner",
        &argv,
        &["mutants-runner".to_string()],
        &[],
        &[],
        none,
    );
    assert_eq!(
        by_crate.as_deref(),
        Some("bypass rule: crate mutants-runner")
    );

    // argv rules match a substring of any single argument, so the rule
    // does not have to spell the whole `-Zunpretty=expanded`.
    let by_argv =
        Config::user_bypass_reason_with("app", &argv, &[], &["-Zunpretty".to_string()], &[], none);
    assert_eq!(
        by_argv.as_deref(),
        Some("bypass rule: argv contains -Zunpretty")
    );

    // `NAME=VALUE` demands that exact value; the motivating sqlx case.
    let sqlx = |name: &str| (name == "SQLX_OFFLINE").then(|| "false".to_string());
    let by_env = Config::user_bypass_reason_with(
        "app",
        &argv,
        &[],
        &[],
        &["SQLX_OFFLINE=false".to_string()],
        sqlx,
    );
    assert_eq!(
        by_env.as_deref(),
        Some("bypass rule: env SQLX_OFFLINE=false")
    );
    // A different value must NOT fire: this is what makes the rule usable
    // for "online builds only", rather than disabling caching outright.
    let offline = |name: &str| (name == "SQLX_OFFLINE").then(|| "true".to_string());
    assert_eq!(
        Config::user_bypass_reason_with(
            "app",
            &argv,
            &[],
            &[],
            &["SQLX_OFFLINE=false".to_string()],
            offline,
        ),
        None
    );
    // A bare NAME matches on presence alone, whatever the value.
    assert_eq!(
        Config::user_bypass_reason_with(
            "app",
            &argv,
            &[],
            &[],
            &["SQLX_OFFLINE".to_string()],
            offline,
        )
        .as_deref(),
        Some("bypass rule: env SQLX_OFFLINE")
    );

    // Crate rules are exact, not substring: a prefix must not bypass an
    // unrelated crate that merely starts the same way.
    assert_eq!(
        Config::user_bypass_reason_with(
            "mutants-runner-support",
            &argv,
            &["mutants-runner".to_string()],
            &[],
            &[],
            none,
        ),
        None
    );
    // Nothing configured: unchanged, cacheable.
    assert_eq!(
        Config::user_bypass_reason_with("app", &argv, &[], &[], &[], none),
        None
    );
}

/// Drives the real entry point, which reads the rule lists out of the
/// active config file. The matcher tests above inject their lists, so they
/// leave the loading half unproven: a `user_bypass_reason` that always
/// returned `None` would silently stop enforcing every configured rule and
/// still pass them.
#[test]
fn user_bypass_reason_reads_rules_from_the_config_file() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        "[cache]\n\
             bypass_crates = [\"mutants-runner\"]\n\
             bypass_argv = [\"-Zunpretty\"]\n\
             bypass_env = [\"SQLX_OFFLINE=false\"]\n",
    )
    .unwrap();
    let _config = set_kache_config_for_test(&config_path);
    let _offline = NamedEnvGuard::remove("SQLX_OFFLINE");

    let plain = vec!["rustc".to_string(), "src/lib.rs".to_string()];
    assert_eq!(Config::user_bypass_reason("app", &plain), None);
    assert_eq!(
        Config::user_bypass_reason("mutants-runner", &plain).as_deref(),
        Some("bypass rule: crate mutants-runner")
    );

    let unpretty = vec!["rustc".to_string(), "-Zunpretty=expanded".to_string()];
    assert_eq!(
        Config::user_bypass_reason("app", &unpretty).as_deref(),
        Some("bypass rule: argv contains -Zunpretty")
    );

    let _online = NamedEnvGuard::set("SQLX_OFFLINE", "false");
    assert_eq!(
        Config::user_bypass_reason("app", &plain).as_deref(),
        Some("bypass rule: env SQLX_OFFLINE=false")
    );
}

/// A blank entry must never become a match-everything rule. An empty argv
/// rule substring-matches every argument, so one stray blank line in a
/// config would otherwise disable the entire cache silently.
#[test]
fn blank_bypass_entries_never_match() {
    let argv = vec!["rustc".to_string(), "--crate-name".to_string()];
    assert_eq!(
        Config::user_bypass_reason_with(
            "app",
            &argv,
            &["".to_string()],
            &["".to_string()],
            &["".to_string()],
            |_| Some(String::new()),
        ),
        None
    );
}

#[test]
fn test_source_excluded_matches_relative_pattern_against_root() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("crates/problem/src/lib.rs");
    let patterns = vec!["crates/problem/**".to_string()];

    assert!(source_excluded_by_patterns(
        &patterns,
        &source,
        &[dir.path().to_path_buf()]
    ));
}

#[test]
fn test_source_excluded_matches_source_as_passed() {
    let patterns = vec!["src/*.c".to_string()];

    assert!(source_excluded_by_patterns(
        &patterns,
        Path::new("src/foo.c"),
        &[]
    ));
    assert!(!source_excluded_by_patterns(
        &patterns,
        Path::new("include/foo.h"),
        &[]
    ));
}

#[test]
fn test_exclude_expands_cargo_home_default_when_unset() {
    let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/tmp"));
    let cargo_home = home.join(".cargo").to_string_lossy().into_owned();

    let (expanded, _) = expand_env_vars_collecting("$CARGO_HOME/registry/src/**", |_| None);
    assert_eq!(expanded, format!("{cargo_home}/registry/src/**"));

    let (expanded_braced, _) =
        expand_env_vars_collecting("${CARGO_HOME}/registry/src/**", |_| None);
    assert_eq!(expanded_braced, format!("{cargo_home}/registry/src/**"));
}

#[test]
fn expand_collecting_reports_unset_vars_only_once() {
    let (expanded, unset) =
        expand_env_vars_collecting("$MISSING/$MISSING/${ALSO_MISSING}/x", |_| None);
    // Unset refs stay literal so the caller can see they matched nothing.
    assert_eq!(expanded, "$MISSING/$MISSING/${ALSO_MISSING}/x");
    // Deduplicated, in first-seen order.
    assert_eq!(
        unset,
        vec!["MISSING".to_string(), "ALSO_MISSING".to_string()]
    );
}

#[test]
fn expand_collecting_no_unset_when_resolved_or_defaulted() {
    let (expanded, unset) =
        expand_env_vars_collecting("$FOO/x", |k| (k == "FOO").then(|| "bar".to_string()));
    assert_eq!(expanded, "bar/x");
    assert!(unset.is_empty());

    // CARGO_HOME has a built-in default, so it is not reported as unset.
    let (_, unset_default) = expand_env_vars_collecting("$CARGO_HOME/x", |_| None);
    assert!(unset_default.is_empty());
}

#[test]
fn test_load_config_reads_exclude_patterns() {
    let _guard = config_path_lock();

    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(
        &config_path,
        r#"
[cache]
exclude = ["src/generated/**", "vendor/problem/**"]
"#,
    )
    .unwrap();

    assert!(Config::source_excluded(
        Path::new("src/generated/lib.rs"),
        &[]
    ));
    assert!(Config::source_excluded(
        Path::new("vendor/problem/foo.c"),
        &[]
    ));
    assert!(!Config::source_excluded(Path::new("src/main.rs"), &[]));
}

#[test]
fn test_config_file_path() {
    let path = config_file_path();
    assert!(path.to_string_lossy().contains("kache"));
    assert!(path.to_string_lossy().ends_with("config.toml"));
}

#[test]
fn test_resolve_config_path_prefers_kache_config() {
    let path = resolve_config_path_from(Some(PathBuf::from("/tmp/managed/config.toml")), None);
    assert_eq!(path, PathBuf::from("/tmp/managed/config.toml"));
}

#[test]
fn test_load_and_save_raw_file_config_use_resolved_path() {
    let _guard = config_path_lock();

    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("managed/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            local_store: Some("/tmp/managed-cache".to_string()),
            ..Default::default()
        }),
    };

    Config::save_file_config_to(&config, &resolve_config_path()).unwrap();
    assert!(config_path.exists());

    let (loaded, existed) = Config::load_raw_file_config_from(&resolve_config_path()).unwrap();
    assert!(existed);
    assert_eq!(
        loaded.cache.as_ref().and_then(|c| c.local_store.as_deref()),
        Some("/tmp/managed-cache")
    );
}

#[test]
fn test_shellexpand_no_tilde() {
    let path = shellexpand("/absolute/path");
    assert_eq!(path, PathBuf::from("/absolute/path"));
}

#[test]
fn test_shellexpand_relative() {
    let path = shellexpand("relative/path");
    assert_eq!(path, PathBuf::from("relative/path"));
}

#[test]
fn test_shellexpand_bare_tilde() {
    let path = shellexpand("~");
    if let Some(home) = dirs::home_dir() {
        assert_eq!(path, home);
    } else {
        assert_eq!(path, PathBuf::from("~"));
    }
}

/// Clear an env var for the duration of a test, restoring it on drop.
///
/// Tests that assert on *file* config must not inherit ambient `KACHE_*`
/// values: CI runs under kache-action, which exports `KACHE_S3_PREFIX` and
/// friends, and env overrides win over the file.
fn remove_env_var_for_test(key: &'static str) -> GenericEnvGuard {
    let previous = std::env::var_os(key);
    unsafe {
        std::env::remove_var(key);
    }
    GenericEnvGuard { key, previous }
}

const S3_ENV_VARS: [&str; 6] = [
    "KACHE_S3_BUCKET",
    "KACHE_S3_ENDPOINT",
    "KACHE_S3_REGION",
    "KACHE_S3_PREFIX",
    "KACHE_S3_PROFILE",
    "KACHE_S3_USER_AGENT",
];

/// Clear every `KACHE_S3_*` override, restoring them on drop.
fn isolate_s3_env() -> Vec<GenericEnvGuard> {
    S3_ENV_VARS
        .into_iter()
        .map(remove_env_var_for_test)
        .collect()
}

struct GenericEnvGuard {
    key: &'static str,
    previous: Option<OsString>,
}

impl Drop for GenericEnvGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous.as_ref() {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

fn set_env_var_for_test(key: &'static str, value: &str) -> GenericEnvGuard {
    let previous = std::env::var_os(key);
    unsafe {
        std::env::set_var(key, value);
    }
    GenericEnvGuard { key, previous }
}

#[test]
fn test_kache_cache_dir_env_expands_bare_tilde() {
    let _guard = config_path_lock();
    if let Some(home) = dirs::home_dir() {
        let _env_guard = set_env_var_for_test("KACHE_CACHE_DIR", "~");
        let config = Config::load().unwrap();
        assert_eq!(config.cache_dir, home);
    }
}

#[test]
fn test_kache_config_env_expands_bare_tilde() {
    let _guard = config_path_lock();
    if let Some(home) = dirs::home_dir() {
        let _env_guard = set_env_var_for_test("KACHE_CONFIG", "~");
        let resolved = resolve_config_path();
        assert_eq!(resolved, home);
    }
}

#[test]
fn test_parse_size_various() {
    assert_eq!(parse_size("1KiB"), Some(1024));
    assert_eq!(parse_size("10GiB"), Some(10 * 1024 * 1024 * 1024));
    assert_eq!(parse_size("0B"), Some(0));
    assert!(parse_size("").is_none());
    assert!(parse_size("abc").is_none());
}

#[test]
fn test_save_and_load_file_config() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");

    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            blaze: None,
            separate_check_targets: None,
            readonly_store: None,
            bypass_env: None,
            bypass_argv: None,
            bypass_crates: None,
            local_only: None,
            remote_readonly: None,
            github_writes: None,
            volumes: None,
            modified_input_guard: None,
            input_predictions: None,
            record_sessions: None,
            windows_hardlink: None,
            shared_hardlink_restores: None,
            deferred_discovery: None,
            out_dir_alias: None,
            out_dir_alias_root: None,
            deferred_durability: None,
            daemon_publish: None,
            trust_daemon_execution: None,
            native_runtime_warmup: None,
            daemon_execution_concurrency: None,
            auto_gc: None,
            index_auto_compact: None,
            index_mode: None,
            auto_clean_orphaned_targets: None,
            auto_share_target_files: None,
            auto_clean_idle_targets_days: None,
            auto_recover_min_free_bytes: None,
            restore_max_size: None,
            auto_recover_targets: None,
            scheduler_memory_pressure: None,
            scheduler_test_memory_pressure: None,
            auto_clean_unused_units_days: None,
            auto_clean_superseded_executables: None,
            auto_clean_outdated_units: None,
            local_max_share: None,
            seed_new_targets: None,
            build_script_hermetic: None,
            build_script_image: None,
            build_script_omit_cargo_source_dir_mtime: None,
            build_script_omit_checkout_mtime: None,
            build_script_out_dir_max_size: None,
            gc_evict_shared: None,
            count_held_in_max_size: None,
            storage_layout_advice: None,
            heartbeat_secs: None,
            explain_miss: None,
            ignore_env: None,
            fallback: None,
            key_salt: None,
            path_only_env_vars: None,
            incremental_crates: None,
            key_env_vars: None,
            local_store: Some("/tmp/my-cache".to_string()),
            runtime_dir: Some("/tmp/my-runtime".to_string()),
            local_max_size: Some("10GiB".to_string()),
            planner: None,
            cache_executables: Some(true),
            cache_cc_links: None,
            trust_codegen_backends: None,
            target_liveness: None,
            clean_incremental: None,
            preserve_incremental: None,
            adaptive_incremental: None,
            seed_incremental: None,
            incremental_seed_from: None,
            incremental_seed_max_size: None,
            incremental_seed_store_max_size: None,
            incremental_seed_store_max_seeds: None,
            unstable: Default::default(),
            exclude: None,
            event_log_max_size: None,
            event_log_keep_lines: None,
            event_archive_days: None,
            event_archive_max_size: None,
            compression_level: Some(5),
            s3_concurrency: None,
            prefetch_enabled: None,
            remote_key_listing: None,
            prefetch_catalog_head: None,
            remote_key_cache_refresh_secs: None,
            prefetch_max_keys: None,
            prefetch_max_bytes: None,
            prefetch_deadline_secs: None,
            min_store_compile_ms: None,
            max_store_mb_per_compile_second: None,
            gc_max_age_hours: None,
            daemon_idle_timeout_secs: None,
            s3_pool_idle_secs: None,
            remote_restore_timeout_secs: None,
            remote_upload_max_attempts: None,
            remote_upload_memory_bytes: None,
            remote_upload_timeout_secs: None,
            demand_timeout_secs: None,
            remote_negative_ttl_secs: None,
            remote: None,
            scheduler: None,
            scheduler_wait_timeout_secs: None,
            scheduler_recovery: None,
        }),
    };

    Config::save_file_config_to(&config, &config_path).unwrap();
    assert!(config_path.exists());

    let (loaded, existed) = Config::load_raw_file_config_from(&config_path).unwrap();
    assert!(existed);
    assert_eq!(
        loaded.cache.as_ref().unwrap().local_store.as_deref(),
        Some("/tmp/my-cache")
    );
    assert_eq!(loaded.cache.as_ref().unwrap().compression_level, Some(5));
    assert_eq!(
        loaded.cache.as_ref().unwrap().runtime_dir.as_deref(),
        Some("/tmp/my-runtime")
    );
}

#[test]
fn test_load_raw_file_config_nonexistent() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("nonexistent/config.toml");

    let (config, existed) = Config::load_raw_file_config_from(&config_path).unwrap();
    assert!(!existed);
    assert!(config.cache.is_none());
}

#[test]
fn raw_config_roundtrip_preserves_workspace_table() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.toml");
    let saved = dir.path().join("saved.toml");
    std::fs::write(
            &source,
            "[cache]\nlocal_max_size='1GiB'\n\n[[workspace.extra_inputs]]\ncrates=['macro-provider']\ninputs=['shared/value.txt']\npropagate_to_dependents=true\n",
        )
        .unwrap();

    let (config, existed) = Config::load_raw_file_config_from(&source).unwrap();
    assert!(existed);
    Config::save_file_config_to(&config, &saved).unwrap();

    let original: toml::Value = toml::from_str(&std::fs::read_to_string(source).unwrap()).unwrap();
    let roundtripped: toml::Value =
        toml::from_str(&std::fs::read_to_string(saved).unwrap()).unwrap();
    assert_eq!(roundtripped.get("workspace"), original.get("workspace"));
}

#[test]
fn raw_config_load_rejects_a_file_that_does_not_parse() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "[cache]\nlocal_max_size = = \"1GiB\"\n").unwrap();

    let error = Config::load_raw_file_config_from(&path)
        .unwrap_err()
        .to_string();
    assert!(error.contains(&path.display().to_string()), "{error}");
    assert!(error.contains("line 2"), "{error}");
    assert!(!error.contains('\n'), "one line: {error}");
}

#[test]
fn update_file_config_keeps_comments_and_unknown_keys() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let source = r#"# my kache settings
[cache]
local_max_size = "40GiB" # keep it small
retired_setting = true
exclude = ["vendor/**"]

[cache.remote]
# legacy spelling
user-agent = "old/1.0"
bucket = "b"
"#;
    std::fs::write(&path, source).unwrap();
    let (before, _) = Config::load_raw_file_config_from(&path).unwrap();
    let mut after = before.clone();
    let cache = after.cache.as_mut().unwrap();
    cache.local_max_size = Some("55GiB".into());
    cache.exclude = None;
    cache.fallback = Some("custom".into());
    cache.remote.as_mut().unwrap().user_agent = Some("new/2.0".into());

    Config::update_file_config_at(&path, &before, &after).unwrap();

    let expected = r#"# my kache settings
[cache]
local_max_size = "55GiB" # keep it small
retired_setting = true
fallback = "custom"

[cache.remote]
# legacy spelling
user-agent = "new/2.0"
bucket = "b"
"#;
    assert_eq!(std::fs::read_to_string(&path).unwrap(), expected);
}

#[test]
fn config_file_read_errors_other_than_missing_are_reported() {
    // A directory exists but cannot be read as a file.
    let dir = tempfile::tempdir().unwrap();
    let error = Config::load_raw_file_config_from(dir.path()).unwrap_err();
    assert!(error.to_string().starts_with("reading "), "{error:#}");

    let config = FileConfig::default();
    let error = Config::update_file_config_at(dir.path(), &config, &config).unwrap_err();
    assert!(error.to_string().starts_with("reading "), "{error:#}");
}

#[test]
fn update_file_config_adds_a_table_the_file_lacks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "# mine\n[cache]\nlocal_store = \"~/s\"\n").unwrap();
    let (before, _) = Config::load_raw_file_config_from(&path).unwrap();
    let mut after = before.clone();
    after.paths = Some(PathsFileConfig {
        base_dirs: Some(vec!["/src".into()]),
    });

    Config::update_file_config_at(&path, &before, &after).unwrap();

    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "# mine\n[cache]\nlocal_store = \"~/s\"\n\n[paths]\nbase_dirs = [\"/src\"]\n"
    );
}

#[test]
fn describe_toml_error_is_one_line_with_position_and_message() {
    let parse = toml::from_str::<toml::Table>("a = = 1").unwrap_err();
    assert_eq!(
        describe_toml_error(&parse),
        format!(
            "TOML parse error at line 1, column 5: {}",
            parse.message().trim()
        )
    );
    // A schema error carries no position, so the message stands alone.
    let mut table = toml::Table::new();
    table.insert("cache".into(), toml::Value::Integer(1));
    let schema = toml::Value::Table(table)
        .try_into::<FileConfig>()
        .unwrap_err();
    assert_eq!(describe_toml_error(&schema), schema.message().trim());
}

#[test]
fn update_file_config_leaves_an_unchanged_file_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let source = "# note\n[cache]\nlocal_store = '~/store'  # mine\n";
    std::fs::write(&path, source).unwrap();
    let (before, _) = Config::load_raw_file_config_from(&path).unwrap();
    let mut after = before.clone();
    after.cc = Some(CcFileConfig::default());

    Config::update_file_config_at(&path, &before, &after).unwrap();

    assert_eq!(std::fs::read_to_string(&path).unwrap(), source);
}

#[test]
fn unusable_config_file_names_the_file_and_the_error() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let _env_guard = set_kache_config_for_test(&path);
    let _host = set_env_for_test("KACHE_HOST_CONFIG", Some(std::ffi::OsStr::new("")));

    assert!(unusable_config_file().is_none(), "a missing file is fine");
    std::fs::write(&path, "[cache]\nlocal_max_size = \"1GiB\"\n").unwrap();
    assert!(unusable_config_file().is_none());

    std::fs::write(&path, "[cache\n").unwrap();
    let (reported, reason) = unusable_config_file().expect("a broken file is reported");
    assert_eq!(reported, path);
    assert!(reason.contains("line 1"), "{reason}");
}

/// #221: `[cache] local_only` must suppress BOTH the remote and the
/// planner, even when a bucket + endpoint are configured.
#[test]
fn local_only_via_file_suppresses_remote_and_planner() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            local_only: Some(true),
            remote: Some(RemoteFileConfig {
                bucket: Some("hermetic-bucket".to_string()),
                ..Default::default()
            }),
            planner: Some(PlannerFileConfig {
                endpoint: Some("https://planner.example.com".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file, &config_path).unwrap();

    let config = Config::load().unwrap();
    assert!(config.local_only, "local_only must be on");
    assert!(
        config.remote.is_none(),
        "remote must be suppressed under local-only, got {:?}",
        config.remote
    );
    assert!(
        Config::load_planner_config().is_none(),
        "planner must be suppressed under local-only"
    );
}

#[test]
fn pull_request_ci_forces_remote_readonly() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _cfg = set_kache_config_for_test(&config_path);
    let _gha = NamedEnvGuard::set("GITHUB_ACTIONS", "true");
    let _event = NamedEnvGuard::set("GITHUB_EVENT_NAME", "pull_request");
    let _ref_type = NamedEnvGuard::set("GITHUB_REF_TYPE", "branch");
    let _protected = NamedEnvGuard::set("GITHUB_REF_PROTECTED", "false");
    let _gitlab = NamedEnvGuard::remove("GITLAB_CI");
    let _explicit = NamedEnvGuard::remove("KACHE_REMOTE_READONLY");

    let config = Config::load().unwrap();
    assert!(
        config.remote_readonly,
        "untrusted GitHub Actions must suppress remote writes"
    );
}

#[test]
fn remote_readonly_zero_does_not_disable_ci_policy() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _cfg = set_kache_config_for_test(&config_path);
    let _gha = NamedEnvGuard::set("GITHUB_ACTIONS", "true");
    let _event = NamedEnvGuard::set("GITHUB_EVENT_NAME", "pull_request");
    let _ref_type = NamedEnvGuard::set("GITHUB_REF_TYPE", "branch");
    let _protected = NamedEnvGuard::set("GITHUB_REF_PROTECTED", "false");
    let _gitlab = NamedEnvGuard::remove("GITLAB_CI");
    let _explicit = NamedEnvGuard::set("KACHE_REMOTE_READONLY", "0");

    let config = Config::load().unwrap();
    assert!(
        config.remote_readonly,
        "KACHE_REMOTE_READONLY=0 must not re-enable writes on a pull request"
    );
}

#[test]
fn protected_branch_push_keeps_configured_writable() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _cfg = set_kache_config_for_test(&config_path);
    let _gha = NamedEnvGuard::set("GITHUB_ACTIONS", "true");
    let _event = NamedEnvGuard::set("GITHUB_EVENT_NAME", "push");
    let _ref_type = NamedEnvGuard::set("GITHUB_REF_TYPE", "branch");
    let _protected = NamedEnvGuard::set("GITHUB_REF_PROTECTED", "true");
    let _gitlab = NamedEnvGuard::remove("GITLAB_CI");
    let _explicit = NamedEnvGuard::remove("KACHE_REMOTE_READONLY");

    let config = Config::load().unwrap();
    assert!(
        !config.remote_readonly,
        "a protected-branch push must keep the configured write mode"
    );
}

#[test]
fn process_write_diagnostic_uses_the_event_and_selected_config() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "[cache]\ngithub_writes = []\n").unwrap();
    let _config = set_kache_config_for_test(&path);
    let _host = NamedEnvGuard::set("KACHE_HOST_CONFIG", "");
    let _github = NamedEnvGuard::set("GITHUB_ACTIONS", "true");
    let _ref_type = NamedEnvGuard::set("GITHUB_REF_TYPE", "branch");
    let _protected = NamedEnvGuard::set("GITHUB_REF_PROTECTED", "true");
    let _writes = NamedEnvGuard::remove("KACHE_GITHUB_WRITES");
    let _readonly = NamedEnvGuard::remove("KACHE_REMOTE_READONLY");
    for (event, branch) in [
        ("schedule", "protected branch"),
        ("merge_group", "queue branch"),
    ] {
        let _event = NamedEnvGuard::set("GITHUB_EVENT_NAME", event);
        let forced = crate::policy::forced_remote_readonly().expect("empty list disables writes");
        assert!(forced.reason.contains(branch), "{}", forced.reason);
    }
    std::fs::write(&path, "[cache]\ngithub_writes = ['merge_group']\n").unwrap();
    let _event = NamedEnvGuard::set("GITHUB_EVENT_NAME", "merge_group");
    assert_eq!(crate::policy::forced_remote_readonly(), None);
}

#[test]
fn protected_branch_schedule_respects_readonly_settings() {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let load_readonly = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            ("KACHE_CONFIG", config_path.to_str().unwrap()),
            ("KACHE_HOST_CONFIG", ""),
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_EVENT_NAME", "schedule"),
            ("GITHUB_REF_TYPE", "branch"),
            ("GITHUB_REF_PROTECTED", "true"),
        ];
        vars.extend_from_slice(extra);
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(dir.path().into()),
            Some(dir.path().into()),
            dir.path().into(),
        );
        Config::load_for(&invocation).unwrap().remote_readonly
    };

    let opt_in = ("KACHE_GITHUB_SCHEDULE_WRITES", "1");
    assert!(load_readonly(&[("KACHE_REMOTE_READONLY", "0")]));
    assert!(load_readonly(&[("KACHE_GITHUB_SCHEDULE_WRITES", "0")]));
    assert!(!load_readonly(&[opt_in]));
    assert!(load_readonly(&[opt_in, ("KACHE_REMOTE_READONLY", "1")]));

    std::fs::write(&config_path, "[cache]\nremote_readonly = true\n").unwrap();
    assert!(load_readonly(&[opt_in]));
}

#[test]
fn github_write_list_resolves_job_and_file_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.toml");
    let load = |event, ref_type, protected, extra: &[(&str, &str)]| {
        let mut vars = vec![
            ("KACHE_CONFIG", path.to_str().unwrap()),
            ("KACHE_HOST_CONFIG", ""),
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_EVENT_NAME", event),
            ("GITHUB_REF_TYPE", ref_type),
            ("GITHUB_REF_PROTECTED", protected),
        ];
        vars.extend_from_slice(extra);
        let context = InvocationEnv::from_parts(
            vars,
            Some(dir.path().into()),
            Some(dir.path().into()),
            dir.path().into(),
        );
        Config::load_for(&context).unwrap().remote_readonly
    };
    let both = "[cache]\ngithub_writes = ['schedule', 'merge_group']\n";
    std::fs::write(&path, both).unwrap();
    for (event, kind, protected, readonly) in [
        ("schedule", "branch", "true", false),
        ("schedule", "branch", "false", true),
        ("schedule", "tag", "true", true),
        ("merge_group", "branch", "false", false),
        ("merge_group", "tag", "true", true),
        ("workflow_dispatch", "branch", "true", true),
        ("pull_request_target", "branch", "true", true),
        ("pull_request", "branch", "true", true),
    ] {
        assert_eq!(
            load(event, kind, protected, &[]),
            readonly,
            "{event} {kind}"
        );
    }
    let key = "KACHE_GITHUB_WRITES";
    assert!(!load(
        "schedule",
        "branch",
        "true",
        &[(key, "merge_group, schedule")]
    ));
    for list in ["", "merge_group", "schedule,typo", "*,schedule"] {
        assert!(load(
            "schedule",
            "branch",
            "true",
            &[(key, list), ("KACHE_GITHUB_SCHEDULE_WRITES", "1")]
        ));
    }
    assert!(load(
        "merge_group",
        "branch",
        "false",
        &[("KACHE_REMOTE_READONLY", "1")]
    ));
    std::fs::write(&path, format!("{both}remote_readonly = true\n")).unwrap();
    assert!(load("merge_group", "branch", "false", &[]));
    std::fs::write(&path, "[cache]\ngithub_writes = []\n").unwrap();
    assert!(load(
        "schedule",
        "branch",
        "true",
        &[("KACHE_GITHUB_SCHEDULE_WRITES", "1")]
    ));
    std::fs::write(&path, "[cache]\ngithub_writes = ['schedule', 'unknown']\n").unwrap();
    assert!(load("schedule", "branch", "true", &[]));
    assert!(!load("push", "branch", "true", &[]));
}

#[test]
fn queue_checkout_cannot_grant_itself_write_permission() {
    let dir = tempfile::tempdir().unwrap();
    let checkout = dir.path().join("checkout");
    std::fs::create_dir(&checkout).unwrap();
    let project = checkout.join(".kache.toml");
    let host = dir.path().join("runner.toml");
    let allow = "[cache]\ngithub_writes = ['schedule', 'merge_group']\nignore_env = true\n";
    std::fs::write(&project, allow).unwrap();
    let load = |event, extra: &[(&str, &str)]| {
        let mut vars = vec![
            ("KACHE_HOST_CONFIG", host.to_str().unwrap()),
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_EVENT_NAME", event),
            ("GITHUB_REF_TYPE", "branch"),
            ("GITHUB_REF_PROTECTED", "true"),
        ];
        vars.extend_from_slice(extra);
        let context = InvocationEnv::from_parts(
            vars,
            Some(checkout.clone()),
            Some(dir.path().into()),
            dir.path().into(),
        );
        Config::load_for(&context).unwrap().remote_readonly
    };
    assert!(load("merge_group", &[]));
    assert!(!load("schedule", &[]));
    assert!(!load(
        "merge_group",
        &[("KACHE_GITHUB_WRITES", "merge_group")]
    ));
    std::fs::write(&host, "[cache]\ngithub_writes = ['merge_group']\n").unwrap();
    assert!(!load("merge_group", &[]));
    assert!(load("merge_group", &[("KACHE_GITHUB_WRITES", "")]));
    assert!(load("merge_group", &[("KACHE_REMOTE_READONLY", "1")]));
}

#[test]
fn local_shell_keeps_configured_writable() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _cfg = set_kache_config_for_test(&config_path);
    let _gha = NamedEnvGuard::remove("GITHUB_ACTIONS");
    let _gitlab = NamedEnvGuard::remove("GITLAB_CI");
    let _explicit = NamedEnvGuard::remove("KACHE_REMOTE_READONLY");

    let config = Config::load().unwrap();
    assert!(
        !config.remote_readonly,
        "a local shell must not be forced read-only"
    );
}

/// #221: the `KACHE_LOCAL_ONLY` env var wins over the file — `=0` forces it
/// off even when the file enables it, `=1` forces it on.
#[test]
fn local_only_env_wins_over_file() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            local_only: Some(true),
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file, &config_path).unwrap();

    let prev = std::env::var_os("KACHE_LOCAL_ONLY");
    unsafe { std::env::set_var("KACHE_LOCAL_ONLY", "0") };
    let off = Config::load().unwrap().local_only;
    unsafe { std::env::set_var("KACHE_LOCAL_ONLY", "1") };
    let on = Config::load().unwrap().local_only;
    unsafe {
        match prev {
            Some(v) => std::env::set_var("KACHE_LOCAL_ONLY", v),
            None => std::env::remove_var("KACHE_LOCAL_ONLY"),
        }
    }

    assert!(
        !off,
        "KACHE_LOCAL_ONLY=0 must force local-only OFF despite file=true"
    );
    assert!(on, "KACHE_LOCAL_ONLY=1 must force local-only ON");
}

/// #551: storage-layout advisories default ON; `[cache]
/// storage_layout_advice = false` is the explicit acknowledgement that
/// mutes them.
#[test]
fn storage_layout_advice_defaults_on_and_file_false_disables() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    assert!(
        Config::load().unwrap().storage_layout_advice,
        "advice must default ON with no config file"
    );

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            storage_layout_advice: Some(false),
            heartbeat_secs: None,
            explain_miss: None,
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file, &config_path).unwrap();
    assert!(
        !Config::load().unwrap().storage_layout_advice,
        "[cache] storage_layout_advice = false must mute the advisories"
    );
}

/// #551: `KACHE_STORAGE_LAYOUT_ADVICE` wins over the file, mirroring every
/// other `[cache]` toggle — `=0` mutes despite file=true, `=1` re-enables
/// despite file=false.
#[test]
fn storage_layout_advice_env_wins_over_file() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            storage_layout_advice: Some(false),
            heartbeat_secs: None,
            explain_miss: None,
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file, &config_path).unwrap();

    let prev = std::env::var_os("KACHE_STORAGE_LAYOUT_ADVICE");
    unsafe { std::env::set_var("KACHE_STORAGE_LAYOUT_ADVICE", "1") };
    let on = Config::load().unwrap().storage_layout_advice;
    unsafe { std::env::set_var("KACHE_STORAGE_LAYOUT_ADVICE", "0") };
    let off = Config::load().unwrap().storage_layout_advice;
    unsafe {
        match prev {
            Some(v) => std::env::set_var("KACHE_STORAGE_LAYOUT_ADVICE", v),
            None => std::env::remove_var("KACHE_STORAGE_LAYOUT_ADVICE"),
        }
    }

    assert!(
        on,
        "KACHE_STORAGE_LAYOUT_ADVICE=1 must re-enable despite file=false"
    );
    assert!(
        !off,
        "KACHE_STORAGE_LAYOUT_ADVICE=0 must mute the advisories"
    );
}

#[test]
fn scheduler_defaults_on_and_file_false_disables() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_SCHEDULER");

    assert!(
        Config::load().unwrap().scheduler,
        "scheduler must default ON with no config file"
    );

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            scheduler: Some(false),
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file, &config_path).unwrap();
    assert!(
        !Config::load().unwrap().scheduler,
        "[cache] scheduler = false must disable the miss-path scheduler"
    );
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_SCHEDULER"));
}

#[test]
fn scheduler_wait_timeout_values_allow_zero_and_a_finite_seconds_range() {
    for (input, expected) in [
        (0, Some(0)),
        (1, Some(1)),
        (1800, Some(1800)),
        (4_294_967_295, Some(4_294_967_295)),
        (4_294_967_296, None),
        (u64::MAX, None),
    ] {
        assert_eq!(
            checked_scheduler_wait_timeout_secs(input),
            expected,
            "{input}"
        );
    }
}

#[test]
fn scheduler_wait_timeout_resolution_uses_invocation_precedence_and_ignores_invalid_values() {
    let root = tempfile::tempdir().unwrap();
    let invocation = |value: Option<&str>| {
        let vars = value
            .map(|value| vec![("KACHE_SCHEDULER_WAIT_TIMEOUT_SECS", value)])
            .unwrap_or_default();
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let file = |value: Option<u64>, ignore_env| {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                scheduler_wait_timeout_secs: value,
                ignore_env: Some(ignore_env),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let resolved = |env: Option<&str>, value: Option<u64>, ignore_env| {
        Config::load_resolved_for(&invocation(env), file(value, ignore_env))
            .unwrap()
            .scheduler_wait_timeout_secs
    };
    assert_eq!(resolved(None, None, false), 1800);
    assert_eq!(resolved(None, Some(600), false), 600);
    assert_eq!(resolved(None, Some(0), false), 0);
    assert_eq!(resolved(Some("0"), Some(600), false), 0);
    assert_eq!(resolved(Some("45"), Some(600), false), 45);
    assert_eq!(resolved(Some("4294967295"), None, false), 4_294_967_295);
    assert_eq!(resolved(Some("0"), Some(600), true), 600);
    assert_eq!(resolved(Some("0"), None, true), 1800);
    for invalid in ["", " 0", "-1", "4294967296", "18446744073709551616", "none"] {
        assert_eq!(resolved(Some(invalid), Some(600), false), 600, "{invalid}");
        assert_eq!(resolved(Some(invalid), None, false), 1800, "{invalid}");
    }
    for oversized in [4_294_967_296, u64::MAX] {
        assert_eq!(resolved(None, Some(oversized), false), 1800, "{oversized}");
    }
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_SCHEDULER_WAIT_TIMEOUT_SECS"));
    assert!(ENV_FILE_KEYS.contains(&(
        "KACHE_SCHEDULER_WAIT_TIMEOUT_SECS",
        "cache.scheduler_wait_timeout_secs"
    )));
}

#[test]
fn scheduler_recovery_defaults_on_and_obeys_env_precedence() {
    let root = tempfile::tempdir().unwrap();
    let invocation = |value: Option<&str>| {
        let vars = value
            .map(|value| vec![("KACHE_SCHEDULER_RECOVERY", value)])
            .unwrap_or_default();
        InvocationEnv::from_parts(
            vars,
            Some(root.path().to_owned()),
            None,
            root.path().to_owned(),
        )
    };
    let file = |value: Option<bool>, ignore_env| {
        Ok(FileConfig {
            cache: Some(CacheFileConfig {
                scheduler_recovery: value,
                ignore_env: Some(ignore_env),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let resolved = |env: Option<&str>, value: Option<bool>, ignore_env| {
        Config::load_resolved_for(&invocation(env), file(value, ignore_env))
            .unwrap()
            .scheduler_recovery
    };
    assert!(resolved(None, None, false));
    assert!(!resolved(None, Some(false), false));
    assert!(resolved(Some("1"), Some(false), false));
    assert!(resolved(Some("true"), Some(false), false));
    for off in ["0", "false", "FALSE"] {
        assert!(!resolved(Some(off), Some(true), false), "{off}");
        assert!(!resolved(Some(off), None, false), "{off}");
    }
    assert!(resolved(Some("0"), Some(true), true));
    assert!(IGNORE_ENV_GATED_VARS.contains(&"KACHE_SCHEDULER_RECOVERY"));
    assert!(ENV_FILE_KEYS.contains(&("KACHE_SCHEDULER_RECOVERY", "cache.scheduler_recovery")));
}

#[test]
fn scheduler_wait_limit_maps_zero_to_no_limit() {
    let root = tempfile::tempdir().unwrap();
    let invocation = InvocationEnv::from_parts(
        Vec::<(&str, &str)>::new(),
        Some(root.path().to_owned()),
        None,
        root.path().to_owned(),
    );
    let limit = |secs: u64| {
        Config::load_resolved_for(
            &invocation,
            Ok(FileConfig {
                cache: Some(CacheFileConfig {
                    scheduler_wait_timeout_secs: Some(secs),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        )
        .unwrap()
        .scheduler_wait_limit()
    };
    assert_eq!(limit(0), None);
    assert_eq!(limit(1), Some(std::time::Duration::from_secs(1)));
    assert_eq!(limit(1800), Some(std::time::Duration::from_secs(1800)));
}

#[test]
fn scheduler_env_wins_over_file() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            scheduler: Some(false),
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file, &config_path).unwrap();

    let _on = NamedEnvGuard::set("KACHE_SCHEDULER", "1");
    assert!(
        Config::load().unwrap().scheduler,
        "KACHE_SCHEDULER=1 must re-enable despite file=false"
    );
    drop(_on);

    let file_on = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            scheduler: Some(true),
            ..Default::default()
        }),
    };
    Config::save_file_config_to(&file_on, &config_path).unwrap();
    let _off = NamedEnvGuard::set("KACHE_SCHEDULER", "0");
    assert!(
        !Config::load().unwrap().scheduler,
        "KACHE_SCHEDULER=0 must disable despite file=true"
    );
    drop(_off);
    let _false = NamedEnvGuard::set("KACHE_SCHEDULER", "false");
    assert!(
        !Config::load().unwrap().scheduler,
        "KACHE_SCHEDULER=false must disable the scheduler"
    );

    std::fs::write(
        &config_path,
        "[cache]\nignore_env = true\nscheduler = false\n",
    )
    .unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_SCHEDULER", "1");
    assert!(
        !Config::load().unwrap().scheduler,
        "ignore_env must keep [cache] scheduler = false"
    );
}

#[test]
fn test_lease_comes_from_the_environment_even_with_ignore_env() {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);
    let _missing = NamedEnvGuard::remove("KACHE_TEST_LEASE");
    assert_eq!(Config::load().unwrap().test_lease, None);

    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, "[cache]\nignore_env = true\n").unwrap();
    let lease = dir.path().join("scheduler/tests/1");
    let _lease = NamedEnvGuard::set("KACHE_TEST_LEASE", lease.to_str().unwrap());
    assert_eq!(
        Config::load().unwrap().test_lease,
        Some(lease),
        "the lease is operational, so ignore_env does not hide it"
    );
}

#[test]
fn test_remote_file_config_with_profile() {
    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            planner: None,
            remote: Some(RemoteFileConfig {
                _type: Some("s3".to_string()),
                bucket: Some("mybucket".to_string()),
                region: Some("eu-west-1".to_string()),
                profile: Some("ceph".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    let serialized = toml::to_string_pretty(&config).unwrap();
    assert!(serialized.contains("profile = \"ceph\""));

    let deserialized: FileConfig = toml::from_str(&serialized).unwrap();
    assert_eq!(
        deserialized
            .cache
            .unwrap()
            .remote
            .unwrap()
            .profile
            .as_deref(),
        Some("ceph")
    );
}

#[test]
fn test_load_remote_config_from_file_fields() {
    // Serialize the env-vs-file precedence: with KACHE_S3_* unset, all remote
    // fields come from the file (covers load_remote_config's file-fallback).
    let _guard = config_path_lock();
    for v in [
        "KACHE_S3_BUCKET",
        "KACHE_S3_ENDPOINT",
        "KACHE_S3_REGION",
        "KACHE_S3_PREFIX",
        "KACHE_S3_PROFILE",
        "KACHE_S3_USER_AGENT",
    ] {
        // SAFETY: serialized by config_path_lock; restored implicitly by
        // being absent (these are not set elsewhere in the test suite).
        unsafe { std::env::remove_var(v) };
    }

    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            planner: None,
            remote: Some(RemoteFileConfig {
                _type: Some("s3".to_string()),
                bucket: Some("filebucket".to_string()),
                endpoint: Some("https://s3.example.com".to_string()),
                region: Some("eu-west-2".to_string()),
                prefix: Some("myprefix".to_string()),
                profile: Some("  ceph  ".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };

    let remote = Config::load_remote_config(&Ok(file))
        .expect("valid remote config")
        .expect("remote from file");
    assert_eq!(remote.prefix, "myprefix");
    let RemoteBackendConfig::S3(s3) = remote.backend else {
        panic!("expected S3 remote");
    };
    assert_eq!(s3.bucket, "filebucket");
    assert_eq!(s3.endpoint.as_deref(), Some("https://s3.example.com"));
    assert_eq!(s3.region, "eu-west-2");
    assert_eq!(s3.profile.as_deref(), Some("ceph")); // trimmed

    // No bucket anywhere -> None.
    let empty = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            planner: None,
            remote: None,
            ..Default::default()
        }),
    };
    assert!(
        Config::load_remote_config(&Ok(empty))
            .expect("empty config is valid")
            .is_none()
    );
}

#[test]
fn filesystem_remote_loads_without_a_bucket_and_defaults_atomic_dir() {
    let _guard = config_path_lock();
    let root = tempfile::tempdir().unwrap();
    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                _type: Some("filesystem".to_string()),
                path: Some(root.path().to_string_lossy().into_owned()),
                prefix: Some("shared".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };

    let remote = Config::load_remote_config(&Ok(file))
        .expect("valid filesystem config")
        .expect("filesystem remote");
    assert_eq!(remote.prefix, "shared");
    let RemoteBackendConfig::Filesystem(fs) = remote.backend else {
        panic!("expected filesystem remote");
    };
    assert_eq!(fs.root, root.path());
    assert_eq!(fs.atomic_write_dir, root.path().join(".kache-tmp"));
}

#[test]
fn filesystem_remote_ignores_legacy_s3_environment_overrides() {
    let _guard = config_path_lock();
    let _bucket = set_env_var_for_test("KACHE_S3_BUCKET", "ambient-bucket");
    let _prefix = set_env_var_for_test("KACHE_S3_PREFIX", "ambient-prefix");
    let root = tempfile::tempdir().unwrap();
    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                _type: Some("filesystem".to_string()),
                path: Some(root.path().to_string_lossy().into_owned()),
                prefix: Some("file-prefix".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };

    let remote = Config::load_remote_config(&Ok(file))
        .expect("valid filesystem config")
        .expect("filesystem remote");
    assert_eq!(remote.prefix, "file-prefix");
    assert!(matches!(
        remote.backend,
        RemoteBackendConfig::Filesystem(FilesystemRemoteConfig { root: loaded, .. })
            if loaded == root.path()
    ));
}

#[test]
fn filesystem_remote_rejects_a_windows_drive_prefix() {
    let root = tempfile::tempdir().unwrap();
    let file = FileConfig {
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                _type: Some("filesystem".to_string()),
                path: Some(root.path().to_string_lossy().into_owned()),
                prefix: Some("C:/escape".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let error = Config::load_remote_config(&Ok(file))
        .expect_err("filesystem drive prefix must be rejected")
        .to_string();
    assert!(error.contains("cannot contain ':'"), "{error}");
}

#[test]
fn legacy_remote_without_type_still_infers_s3() {
    let _guard = config_path_lock();
    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                bucket: Some("legacy".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };

    let remote = Config::load_remote_config(&Ok(file))
        .expect("legacy config is valid")
        .expect("legacy S3 remote");
    assert!(matches!(
        remote.backend,
        RemoteBackendConfig::S3(S3RemoteConfig { bucket, .. }) if bucket == "legacy"
    ));
}

#[test]
fn explicit_s3_rejects_an_empty_bucket() {
    let _guard = config_path_lock();
    let _bucket = set_env_var_for_test("KACHE_S3_BUCKET", "");
    let file = FileConfig {
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                _type: Some("s3".to_string()),
                bucket: Some("   ".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let error = Config::load_remote_config(&Ok(file))
        .expect_err("empty S3 bucket must be rejected")
        .to_string();
    assert!(error.contains("non-empty bucket"), "{error}");
}

/// Regression: `prefix = "team/"` and `KACHE_S3_PREFIX=""` were accepted by the
/// pre-OpenDAL loader. Rejecting them made `Config::load` fail, and because
/// `run_wrapper_mode` propagates that with `?`, every compiler invocation died.
#[test]
fn legacy_noncanonical_prefixes_normalize_instead_of_failing() {
    let _guard = config_path_lock();
    let _isolated = isolate_s3_env();
    let _bucket = set_env_var_for_test("KACHE_S3_BUCKET", "legacy-bucket");

    for (configured, expected) in [("team/", "team"), ("/team", "team"), ("a//b", "a/b")] {
        let file = FileConfig {
            cache: Some(CacheFileConfig {
                remote: Some(RemoteFileConfig {
                    prefix: Some(configured.to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let remote = Config::load_remote_config(&Ok(file))
            .unwrap_or_else(|e| panic!("{configured:?} must not fail: {e:#}"))
            .expect("remote");
        assert_eq!(remote.prefix, expected, "{configured:?}");
    }
}

#[test]
fn legacy_empty_env_prefix_means_the_bucket_root() {
    let _guard = config_path_lock();
    let _isolated = isolate_s3_env();
    let _bucket = set_env_var_for_test("KACHE_S3_BUCKET", "legacy-bucket");
    let _prefix = set_env_var_for_test("KACHE_S3_PREFIX", "");

    let remote = Config::load_remote_config(&Ok(FileConfig::default()))
        .expect("empty prefix must be accepted")
        .expect("remote");
    assert_eq!(remote.prefix, "");
}

/// Regression: a present-but-empty override used to be filtered out, so the
/// job silently got the *file-configured* bucket instead of no remote.
#[test]
fn empty_env_bucket_disables_the_remote_instead_of_falling_back() {
    let _guard = config_path_lock();
    let _isolated = isolate_s3_env();
    let _bucket = set_env_var_for_test("KACHE_S3_BUCKET", "");
    let file = FileConfig {
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                bucket: Some("production-cache".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    assert!(
        Config::load_remote_config(&Ok(file))
            .expect("empty override is not an error without an explicit type")
            .is_none(),
        "an empty KACHE_S3_BUCKET must not select the file-configured bucket"
    );
}

/// The load-bearing invariant: an unusable remote must cost cache hits, never
/// the build. `Config::load` is on the rustc-wrapper path.
#[test]
fn unusable_remote_config_degrades_to_local_only() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("config.toml");
    let _g = set_kache_config_for_test(&cfg);
    let _isolated = isolate_s3_env();

    // `..` cannot be normalized, so this is a genuinely unusable remote.
    std::fs::write(
        &cfg,
        "[cache.remote]\ntype = \"s3\"\nbucket = \"b\"\nprefix = \"a/../b\"\n",
    )
    .unwrap();

    let loaded = Config::load().expect("a bad remote must not fail Config::load");
    assert!(loaded.remote.is_none(), "remote must be dropped");
    let reason = loaded
        .remote_error
        .as_deref()
        .expect("reason must be recorded");
    assert!(reason.contains("path segments"), "{reason}");
    // ...but a command that exists to use the remote still fails loudly.
    let error = loaded
        .require_remote()
        .expect_err("require_remote must fail");
    assert!(error.to_string().contains("unusable"), "{error}");
}

#[test]
fn staging_dir_inside_the_object_tree_is_rejected() {
    let root = std::path::Path::new("/tmp/kache-remote");
    let problem = filesystem_staging_problem(root, &root.join("artifacts/v3/staging"), "artifacts")
        .expect("staging inside the object tree must be rejected");
    assert!(problem.contains("inside the object tree"), "{problem}");

    // The documented default sits beside the object tree, not inside it.
    assert!(filesystem_staging_problem(root, &root.join(".kache-tmp"), "artifacts").is_none());

    // Regression: with an empty prefix the staging dir is NECESSARILY under the
    // root, so comparing against the root rather than the object tree rejected
    // the documented default and made empty-prefix filesystem remotes unusable.
    assert!(
        filesystem_staging_problem(root, &root.join(".kache-tmp"), "").is_none(),
        "the default staging dir must be accepted with an empty prefix"
    );
    assert!(filesystem_staging_problem(root, &root.join("v3/staging"), "").is_some());
}

/// A filesystem remote with an empty prefix must resolve cleanly end to end.
#[test]
fn filesystem_remote_with_an_empty_prefix_resolves() {
    let _guard = config_path_lock();
    let _isolated = isolate_s3_env();
    let dir = tempfile::tempdir().unwrap();
    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                _type: Some("filesystem".to_string()),
                path: Some(dir.path().to_string_lossy().to_string()),
                prefix: Some(String::new()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };

    let remote = Config::load_remote_config(&Ok(file))
        .expect("an empty prefix must be usable")
        .expect("remote");
    assert_eq!(remote.prefix, "");
}

#[test]
fn filesystem_remote_rejects_mixed_s3_fields() {
    let file = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            remote: Some(RemoteFileConfig {
                _type: Some("filesystem".to_string()),
                path: Some("/tmp/kache-remote".to_string()),
                bucket: Some("wrong-backend".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        }),
    };

    let error = Config::load_remote_config(&Ok(file))
        .expect_err("mixed backend fields must be rejected")
        .to_string();
    assert!(error.contains("cannot include S3"), "{error}");
}

#[test]
fn test_load_planner_config_from_file() {
    let _guard = config_path_lock();

    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            planner: Some(PlannerFileConfig {
                endpoint: Some("https://planner.example.com".to_string()),
                timeout_ms: Some(1200),
                token: Some("secret".to_string()),
            }),
            ..Default::default()
        }),
    };

    Config::save_file_config_to(&config, &config_path).unwrap();

    let loaded = Config::load_planner_config().unwrap();
    assert_eq!(loaded.endpoint, "https://planner.example.com");
    assert_eq!(loaded.timeout_ms, 1200);
    assert_eq!(loaded.token.as_deref(), Some("secret"));
}

#[test]
fn test_load_planner_config_env_overrides_file() {
    let _guard = config_path_lock();

    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    let _env_guard = set_kache_config_for_test(&config_path);

    let config = FileConfig {
        inherit: None,
        cc: None,
        paths: None,
        workspace: None,
        cache: Some(CacheFileConfig {
            planner: Some(PlannerFileConfig {
                endpoint: Some("https://planner.example.com".to_string()),
                timeout_ms: Some(1200),
                token: Some("secret".to_string()),
            }),
            ..Default::default()
        }),
    };

    Config::save_file_config_to(&config, &config_path).unwrap();

    struct ScopedVar {
        key: &'static str,
        previous: Option<OsString>,
    }

    impl ScopedVar {
        fn set(key: &'static str, value: &str) -> Self {
            let previous = std::env::var_os(key);
            unsafe {
                std::env::set_var(key, value);
            }
            Self { key, previous }
        }
    }

    impl Drop for ScopedVar {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => unsafe {
                    std::env::set_var(self.key, value);
                },
                None => unsafe {
                    std::env::remove_var(self.key);
                },
            }
        }
    }

    let _endpoint = ScopedVar::set("KACHE_PLANNER_ENDPOINT", "https://env.example.com");
    let _timeout = ScopedVar::set("KACHE_PLANNER_TIMEOUT_MS", "400");
    let _token = ScopedVar::set("KACHE_PLANNER_TOKEN", "env-token");

    let loaded = Config::load_planner_config().unwrap();
    assert_eq!(loaded.endpoint, "https://env.example.com");
    assert_eq!(loaded.timeout_ms, 400);
    assert_eq!(loaded.token.as_deref(), Some("env-token"));
}

#[test]
fn test_resolve_config_path_prefers_project_file() {
    let dir = tempfile::tempdir().unwrap();
    let project_root = dir.path().join("workspace");
    let nested_dir = project_root.join("crate/src");
    std::fs::create_dir_all(&nested_dir).unwrap();

    let project_config = project_root.join(PROJECT_CONFIG_NAME);
    std::fs::write(&project_config, "[cache]\n").unwrap();

    let resolved = resolve_config_path_from(None, Some(nested_dir));
    assert_eq!(resolved, project_config);
}

#[test]
fn test_resolve_config_path_env_overrides_project_file() {
    let dir = tempfile::tempdir().unwrap();
    let project_root = dir.path().join("workspace");
    std::fs::create_dir_all(&project_root).unwrap();

    let project_config = project_root.join(PROJECT_CONFIG_NAME);
    let env_config = dir.path().join("explicit-kache.toml");
    std::fs::write(&project_config, "[cache]\n").unwrap();

    let resolved = resolve_config_path_from(Some(env_config.clone()), Some(project_root));
    assert_eq!(resolved, env_config);
}

#[test]
fn test_resolve_config_path_falls_back_to_global_when_no_project_file() {
    let dir = tempfile::tempdir().unwrap();
    let nested_dir = dir.path().join("workspace/crate");
    std::fs::create_dir_all(&nested_dir).unwrap();

    let resolved = resolve_config_path_from(None, Some(nested_dir));
    assert_eq!(resolved, config_file_path());
}

#[test]
fn test_normalize_cc_flags_trims_dedupes_and_drops_empty() {
    let input = [
        "  -O2 ".to_string(),
        "-O2".to_string(), // duplicate after trim
        String::new(),     // empty -> dropped
        "   ".to_string(), // whitespace-only -> dropped
        "-fPIC".to_string(),
        " -fPIC".to_string(), // duplicate after trim
    ];
    assert_eq!(
        normalize_cc_flags(input),
        vec!["-O2".to_string(), "-fPIC".to_string()]
    );
    assert!(normalize_cc_flags(Vec::<String>::new()).is_empty());
}

#[test]
fn s3_user_agent_loaded_from_file_and_env() {
    let _guard = config_path_lock();
    let _env_guard = isolate_s3_env();

    // 1. From TOML with `user_agent`
    let toml_underscore = r#"
            [cache.remote]
            type = "s3"
            bucket = "my-bucket"
            user_agent = "custom-agent/1.0"
        "#;
    let file_cfg: Result<FileConfig> = toml::from_str(toml_underscore).map_err(Into::into);
    let loaded = Config::load_remote_config(&file_cfg).unwrap().unwrap();
    match loaded.backend {
        RemoteBackendConfig::S3(s3) => {
            assert_eq!(s3.user_agent.as_deref(), Some("custom-agent/1.0"));
        }
        _ => panic!("expected S3 backend"),
    }

    // 2. From TOML with `user-agent` (alias)
    let toml_hyphen = r#"
            [cache.remote]
            type = "s3"
            bucket = "my-bucket"
            user-agent = "custom-agent/2.0"
        "#;
    let file_cfg: Result<FileConfig> = toml::from_str(toml_hyphen).map_err(Into::into);
    let loaded = Config::load_remote_config(&file_cfg).unwrap().unwrap();
    match loaded.backend {
        RemoteBackendConfig::S3(s3) => {
            assert_eq!(s3.user_agent.as_deref(), Some("custom-agent/2.0"));
        }
        _ => panic!("expected S3 backend"),
    }

    // 3. Environment variable KACHE_S3_USER_AGENT overrides file config (precedence)
    unsafe { std::env::set_var("KACHE_S3_USER_AGENT", "env-agent/3.0") };
    let toml_file_val = r#"
            [cache.remote]
            type = "s3"
            bucket = "my-bucket"
            user_agent = "file-agent/1.0"
        "#;
    let file_cfg: Result<FileConfig> = toml::from_str(toml_file_val).map_err(Into::into);
    let loaded = Config::load_remote_config(&file_cfg).unwrap().unwrap();
    match loaded.backend {
        RemoteBackendConfig::S3(s3) => {
            assert_eq!(
                s3.user_agent.as_deref(),
                Some("env-agent/3.0"),
                "environment variable override must take precedence over file config"
            );
        }
        _ => panic!("expected S3 backend"),
    }

    // 4. [cache] ignore_env = true suppresses environment override in favor of file
    let toml_ignore_env = r#"
            [cache]
            ignore_env = true

            [cache.remote]
            type = "s3"
            bucket = "my-bucket"
            user_agent = "file-agent/1.0"
        "#;
    let resolved_cfg =
        Config::load_resolved(toml::from_str(toml_ignore_env).map_err(Into::into)).unwrap();
    match resolved_cfg.remote.unwrap().backend {
        RemoteBackendConfig::S3(s3) => {
            assert_eq!(
                s3.user_agent.as_deref(),
                Some("file-agent/1.0"),
                "ignore_env = true must ignore KACHE_S3_USER_AGENT in favor of file config"
            );
        }
        _ => panic!("expected S3 backend"),
    }
    unsafe { std::env::remove_var("KACHE_S3_USER_AGENT") };

    // 5. Reject user_agent when type = "filesystem"
    let toml_fs = r#"
            [cache.remote]
            type = "filesystem"
            path = "/tmp/cache"
            user_agent = "invalid-for-fs"
        "#;
    let file_cfg: Result<FileConfig> = toml::from_str(toml_fs).map_err(Into::into);
    let err = Config::load_remote_config(&file_cfg).unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot include S3 bucket, endpoint, region, profile, or user_agent")
    );
}

#[test]
fn an_anonymous_remote_is_s3_only_and_takes_no_profile() {
    let _guard = config_path_lock();
    let _env = isolate_s3_env();
    let load = |toml: &str| Config::load_remote_config(&Ok(toml::from_str(toml).unwrap()));
    let anonymous = |toml: &str| load(toml).unwrap().unwrap().is_anonymous();

    assert!(anonymous("[cache.remote]\nbucket = 'b'\nanonymous = true"));
    assert!(!anonymous("[cache.remote]\nbucket = 'b'"));
    assert!(!anonymous("[cache.remote]\nbucket = 'b'\nprofile = 'p'"));
    assert!(!anonymous(
        "[cache.remote]\nbucket = 'b'\nprofile = 'p'\nanonymous = false"
    ));

    for (toml, reason) in [
        ("type = 'gcs'\nbucket = 'b'", "requires an S3 remote"),
        (
            "type = 'oci'\nrepository = 'ghcr.io/team/cache'",
            "requires an S3 remote",
        ),
        (
            "type = 'filesystem'\npath = '/cache'",
            "requires an S3 remote",
        ),
        ("path = '/cache'", "mixes S3 and filesystem fields"),
        ("bucket = 'b'\nprofile = 'p'", "cannot be combined"),
    ] {
        let error = load(&format!("[cache.remote]\nanonymous = true\n{toml}")).unwrap_err();
        assert!(error.to_string().contains(reason), "{toml}: {error:#}");
    }

    let _profile = set_env_var_for_test("KACHE_S3_PROFILE", "p");
    let error = load("[cache.remote]\nbucket = 'b'\nanonymous = true").unwrap_err();
    assert!(error.to_string().contains("KACHE_S3_PROFILE"), "{error:#}");
}

#[test]
fn an_anonymous_remote_is_read_only_even_in_jobs_that_may_write() {
    let signed = "[cache.remote]\ntype = \"s3\"\nbucket = \"b\"\nprefix = \"artifacts\"\n\
                  pull_request_prefix = \"artifacts-pr\"\n";
    let anonymous = format!("{signed}anonymous = true\n");
    for (event, protected) in [("push", "true"), ("pull_request", "false")] {
        assert!(!load_in_ci(event, protected, signed).remote_readonly);
        let config = load_in_ci(event, protected, &anonymous);
        assert!(config.require_remote().unwrap().is_anonymous(), "{event}");
        assert!(config.remote_readonly, "{event}");
        assert_eq!(config.pull_request_prefix, None, "{event}");
    }
}

fn gcs_remote(remote: RemoteFileConfig) -> Result<Option<RemoteConfig>> {
    let file = FileConfig {
        cache: Some(CacheFileConfig {
            remote: Some(remote),
            ..Default::default()
        }),
        ..Default::default()
    };
    Config::load_remote_config(&Ok(file))
}

#[test]
fn a_gcs_remote_takes_a_bucket_prefix_and_endpoint() {
    let remote = gcs_remote(RemoteFileConfig {
        _type: Some("GCS".to_string()),
        bucket: Some(" builds ".to_string()),
        endpoint: Some("http://127.0.0.1:4443".to_string()),
        ..Default::default()
    })
    .unwrap()
    .unwrap();
    assert_eq!(remote.prefix, "artifacts");
    assert_eq!(remote.describe(), "gs://builds/artifacts");
    assert_eq!(remote.backend_kind(), "gcs");
    assert_eq!(
        remote.backend,
        RemoteBackendConfig::Gcs(GcsRemoteConfig {
            bucket: "builds".to_string(),
            endpoint: Some("http://127.0.0.1:4443".to_string()),
        })
    );
}

#[test]
fn a_gcs_remote_needs_a_bucket_and_refuses_other_backends_fields() {
    let error = gcs_remote(RemoteFileConfig {
        _type: Some("gcs".to_string()),
        ..Default::default()
    })
    .unwrap_err();
    assert!(
        error.to_string().contains("requires a non-empty bucket"),
        "{error:#}"
    );
    for remote in [
        RemoteFileConfig {
            region: Some("us-east-1".to_string()),
            ..Default::default()
        },
        RemoteFileConfig {
            path: Some("/cache".to_string()),
            ..Default::default()
        },
    ] {
        let error = gcs_remote(RemoteFileConfig {
            _type: Some("gcs".to_string()),
            bucket: Some("builds".to_string()),
            ..remote
        })
        .unwrap_err();
        assert!(error.to_string().contains("do not apply"), "{error:#}");
    }
}

#[test]
fn oci_remote_config_validates_repository_and_keeps_s3_environment_out() {
    let remote = gcs_remote(RemoteFileConfig {
        _type: Some(" OCI ".to_string()),
        repository: Some(" ghcr.io/team/cache ".to_string()),
        ..Default::default()
    })
    .unwrap()
    .unwrap();
    assert_eq!(remote.backend_kind(), "oci");
    assert_eq!(remote.describe(), "oci://ghcr.io/team/cache/artifacts");
    assert_eq!(
        remote.backend,
        RemoteBackendConfig::Oci(OciRemoteConfig {
            repository: "ghcr.io/team/cache".to_string(),
            insecure: false,
        })
    );
    let remote = gcs_remote(RemoteFileConfig {
        _type: Some("oci".to_string()),
        repository: Some("localhost:5000/team/cache".to_string()),
        prefix: Some("".to_string()),
        insecure: Some(true),
        ..Default::default()
    })
    .unwrap()
    .unwrap();
    assert_eq!(remote.describe(), "oci://localhost:5000/team/cache");
    assert!(matches!(
        remote.backend,
        RemoteBackendConfig::Oci(OciRemoteConfig { insecure: true, .. })
    ));
    for repository in [
        "",
        "team/cache",
        "cache",
        "https://ghcr.io/team/cache",
        "ghcr.io/team/cache:tag",
        "ghcr.io/team/cache@sha256:1234",
        "ghcr.io/Team/cache",
        "ghcr.io",
        "ghcr.io/",
    ] {
        assert!(
            gcs_remote(RemoteFileConfig {
                _type: Some("oci".to_string()),
                repository: Some(repository.to_string()),
                ..Default::default()
            })
            .is_err(),
            "{repository:?}"
        );
    }
    assert!(
        gcs_remote(RemoteFileConfig {
            _type: Some("oci".to_string()),
            ..Default::default()
        })
        .is_err()
    );
}

#[test]
fn oci_remote_rejects_mixed_backend_fields_and_round_trips_toml() {
    for field in [
        "bucket",
        "endpoint",
        "region",
        "profile",
        "user_agent",
        "path",
        "atomic_write_dir",
    ] {
        let remote: RemoteFileConfig = toml::from_str(&format!(
            "type = \"oci\"\nrepository = \"ghcr.io/team/cache\"\n{field} = \"value\"\n"
        ))
        .unwrap();
        assert!(
            gcs_remote(remote)
                .unwrap_err()
                .to_string()
                .contains("takes repository"),
            "{field}"
        );
    }
    for backend in [None, Some("s3"), Some("gcs"), Some("filesystem")] {
        for remote in [
            RemoteFileConfig {
                repository: Some("ghcr.io/team/cache".to_string()),
                ..Default::default()
            },
            RemoteFileConfig {
                insecure: Some(false),
                ..Default::default()
            },
        ] {
            assert!(
                gcs_remote(RemoteFileConfig {
                    _type: backend.map(str::to_string),
                    ..remote
                })
                .unwrap_err()
                .to_string()
                .contains("require [cache.remote] type")
            );
        }
    }
    let file: FileConfig = toml::from_str("[cache.remote]\ntype = \"oci\"\nrepository = \"ghcr.io/team/cache\"\ninsecure = false\nprefix = \"team/artifacts\"\n").unwrap();
    let serialized = toml::to_string(&file).unwrap();
    let parsed: FileConfig = toml::from_str(&serialized).unwrap();
    assert_eq!(
        Config::load_remote_config(&Ok(file)).unwrap(),
        Config::load_remote_config(&Ok(parsed)).unwrap()
    );
}

#[test]
fn separate_buckets_must_have_distinct_plain_names() {
    for name in ["abc", "a.b", "artifacts-2", &"a".repeat(63)] {
        assert!(valid_isolated_bucket(name), "{name}");
    }
    for name in [
        "",
        "ab",
        ".abc",
        "abc.",
        "-abc",
        "abc-",
        "a..b",
        "a_b",
        "a@b",
        "aBc",
        "a/b",
        &"a".repeat(64),
    ] {
        assert!(!valid_isolated_bucket(name), "{name}");
    }
}

#[test]
fn a_pull_request_prefix_must_stay_clear_of_the_base_prefix() {
    assert_eq!(pull_request_prefix_for("artifacts", "  ").unwrap(), None);
    assert_eq!(
        pull_request_prefix_for("artifacts", "artifacts-pr")
            .unwrap()
            .as_deref(),
        Some("artifacts-pr")
    );
    for (base, configured) in [
        ("artifacts", "artifacts"),
        ("artifacts", "artifacts/pr"),
        ("shared/artifacts", "shared"),
        ("", "pr"),
    ] {
        assert!(
            pull_request_prefix_for(base, configured).is_err(),
            "{base:?} / {configured:?}"
        );
    }
}

fn load_in_ci(event: &str, protected: &str, remote_toml: &str) -> Config {
    load_in_ci_with_pr_bucket(event, protected, remote_toml, None)
}

fn load_in_ci_with_pr_bucket(
    event: &str,
    protected: &str,
    remote_toml: &str,
    bucket: Option<&str>,
) -> Config {
    let _guard = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("kache/config.toml");
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, remote_toml).unwrap();
    let _cfg = set_kache_config_for_test(&config_path);
    let _gha = NamedEnvGuard::set("GITHUB_ACTIONS", "true");
    let _event = NamedEnvGuard::set("GITHUB_EVENT_NAME", event);
    let _ref_type = NamedEnvGuard::set("GITHUB_REF_TYPE", "branch");
    let _protected = NamedEnvGuard::set("GITHUB_REF_PROTECTED", protected);
    let _gitlab = NamedEnvGuard::remove("GITLAB_CI");
    let _explicit = NamedEnvGuard::remove("KACHE_REMOTE_READONLY");
    let _prefix_env = NamedEnvGuard::remove("KACHE_PULL_REQUEST_PREFIX");
    let _pr_bucket = match bucket {
        Some(name) => NamedEnvGuard::set("KACHE_PULL_REQUEST_BUCKET", name),
        None => NamedEnvGuard::remove("KACHE_PULL_REQUEST_BUCKET"),
    };
    let _bucket = NamedEnvGuard::remove("KACHE_S3_BUCKET");
    let _s3_prefix = NamedEnvGuard::remove("KACHE_S3_PREFIX");
    Config::load().unwrap()
}

#[test]
fn a_pull_request_job_with_its_own_prefix_may_write_there() {
    let with_prefix = "[cache.remote]\ntype = \"s3\"\nbucket = \"b\"\nprefix = \"artifacts\"\n\
                       pull_request_prefix = \"artifacts-pr\"\n";
    let config = load_in_ci("pull_request", "false", with_prefix);
    assert_eq!(config.pull_request_prefix.as_deref(), Some("artifacts-pr"));
    assert!(!config.remote_readonly);

    let separate = "[cache.remote]\ntype='s3'\nbucket='base-store'\nprefix='artifacts'\npull_request_bucket='pr-store'\npull_request_prefix='artifacts'";
    let overridden =
        load_in_ci_with_pr_bucket("pull_request", "false", separate, Some("ci-bucket"));
    assert!(
        matches!(overridden.require_remote().unwrap().backend, RemoteBackendConfig::S3(ref s3) if s3.pull_request_bucket.as_deref() == Some("ci-bucket"))
    );
    let filesystem = "[cache.remote]\npath='/tmp/store'\npull_request_prefix='cache'";
    let invalid = load_in_ci_with_pr_bucket("pull_request", "false", filesystem, Some("ci-bucket"));
    assert!(invalid.require_remote().is_err());
    let pr = load_in_ci("pull_request", "false", separate);
    assert_eq!(pr.pull_request_prefix.as_deref(), Some("artifacts"));
    assert!(!pr.remote_readonly);
    assert_ne!(
        pr.pull_request_scope(),
        load_in_ci(
            "pull_request",
            "false",
            &separate.replace("pr-store", "other-pr-store")
        )
        .pull_request_scope()
    );
    let trusted = load_in_ci("push", "true", separate);
    assert!(trusted.pull_request_prefix.is_none());
    assert!(
        matches!(trusted.remote.unwrap().backend, RemoteBackendConfig::S3(s3) if s3.pull_request_bucket.is_none())
    );
    for bad in ["base-store", "BASE-STORE", "foo/../base-store"] {
        let pr = load_in_ci("pull_request", "false", &separate.replace("pr-store", bad));
        assert!(pr.require_remote().is_err(), "{bad}");
    }

    let without = "[cache.remote]\ntype = \"s3\"\nbucket = \"b\"\nprefix = \"artifacts\"\n";
    let config = load_in_ci("pull_request", "false", without);
    assert_eq!(config.pull_request_prefix, None);
    assert!(config.remote_readonly, "no prefix of its own: read-only");

    let nested = "[cache.remote]\ntype = \"s3\"\nbucket = \"b\"\nprefix = \"artifacts\"\n\
                  pull_request_prefix = \"artifacts/pr\"\n";
    let config = load_in_ci("pull_request", "false", nested);
    assert_eq!(config.pull_request_prefix, None);
    assert!(
        config.remote_readonly,
        "an unusable prefix leaves the job read-only"
    );

    let config = load_in_ci("push", "true", with_prefix);
    assert_eq!(
        config.pull_request_prefix, None,
        "a protected push never uses the pull request prefix"
    );
    assert!(!config.remote_readonly);
}

#[test]
fn a_pull_request_job_never_shares_a_daemon_or_upload_queue_with_a_trusted_job() {
    let with_prefix = "[cache.remote]\ntype = \"s3\"\nbucket = \"b\"\nprefix = \"artifacts\"\n\
                       pull_request_prefix = \"artifacts-pr/7\"\n";
    let store = tempfile::tempdir().unwrap();
    let pull_request = Config {
        cache_dir: store.path().into(),
        runtime_dir: store.path().into(),
        socket_path_override: None,
        shared_store_socket: Ok(None),
        ..load_in_ci("pull_request", "false", with_prefix)
    };
    let push = Config {
        pull_request_prefix: None,
        ..pull_request.clone()
    };
    assert_eq!(
        push.socket_path(),
        default_daemon_socket(&push.cache_dir, &push.runtime_dir, None)
    );
    assert_eq!(push.upload_spool_dir(), push.cache_dir.join("upload-queue"));

    let socket = pull_request.socket_path();
    assert_eq!(socket.parent(), push.socket_path().parent());
    assert_eq!(socket.extension().unwrap(), "sock");
    let stem = socket.file_stem().unwrap().to_str().unwrap();
    let prefix = if cfg!(unix) { "d-" } else { "daemon-" };
    let scope = stem.strip_prefix(prefix).unwrap();
    assert!(scope.starts_with("pr-") && scope.len() == 11, "{scope}");
    let queue = pull_request.upload_spool_dir();
    assert_eq!(queue.parent(), Some(pull_request.cache_dir.as_path()));
    assert_eq!(
        queue.file_name().unwrap().to_str().unwrap(),
        format!("upload-queue-{scope}")
    );

    let other = Config {
        pull_request_prefix: Some("artifacts-pr/8".into()),
        ..pull_request.clone()
    };
    assert_ne!(
        other.socket_path(),
        socket,
        "each prefix gets its own daemon"
    );
    assert_ne!(other.upload_spool_dir(), queue);
}

#[test]
fn a_scoped_socket_keeps_its_directory_and_extension() {
    assert_eq!(
        scoped_socket_path(PathBuf::from("/run/kache/daemon.sock"), Some("pr-0123abcd")),
        PathBuf::from("/run/kache/daemon-pr-0123abcd.sock")
    );
    assert_eq!(
        scoped_socket_path(PathBuf::from("/run/kache/pipe"), Some("pr-0123abcd")),
        PathBuf::from("/run/kache/pipe-pr-0123abcd")
    );
}

#[test]
fn target_file_sharing_is_on_unless_turned_off() {
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("config.toml");
    let _config = set_kache_config_for_test(&config_path);
    let _share = NamedEnvGuard::remove("KACHE_AUTO_SHARE_TARGET_FILES");
    assert!(Config::load().unwrap().auto_share_target_files);

    std::fs::write(&config_path, "[cache]\nauto_share_target_files = false\n").unwrap();
    assert!(!Config::load().unwrap().auto_share_target_files);
    let on = NamedEnvGuard::set("KACHE_AUTO_SHARE_TARGET_FILES", "1");
    assert!(Config::load().unwrap().auto_share_target_files, "env wins");
    drop(on);

    std::fs::write(&config_path, "[cache]\nauto_share_target_files = true\n").unwrap();
    for off in ["0", "false", "FALSE"] {
        let _off = NamedEnvGuard::set("KACHE_AUTO_SHARE_TARGET_FILES", off);
        assert!(!Config::load().unwrap().auto_share_target_files, "{off}");
    }

    std::fs::write(&config_path, "[cache]\nignore_env = true\n").unwrap();
    let _ignored = NamedEnvGuard::set("KACHE_AUTO_SHARE_TARGET_FILES", "0");
    assert!(Config::load().unwrap().auto_share_target_files);
}

#[test]
fn oci_pull_request_jobs_stay_readonly_even_with_a_separate_tag_prefix() {
    let remote = "[cache.remote]\ntype = \"oci\"\nrepository = \"ghcr.io/team/cache\"\nprefix = \"artifacts\"\n\
                  pull_request_prefix = \"artifacts-pr\"\n";
    for event in ["pull_request", "pull_request_target"] {
        let config = load_in_ci(event, "false", remote);
        assert!(config.remote.is_some());
        assert!(config.remote_readonly);
        assert_eq!(config.pull_request_prefix, None);
    }
    let trusted = load_in_ci("push", "true", remote);
    assert!(!trusted.remote_readonly);
    assert_eq!(trusted.pull_request_prefix, None);
}

#[test]
fn the_default_floor_is_ten_gib_and_the_user_file_never_a_project_one() {
    assert_eq!(DEFAULT_RECOVERY_FLOOR, 10 * 1024 * 1024 * 1024);
    let _lock = config_path_lock();
    let dir = tempfile::tempdir().unwrap();
    let chosen = dir.path().join("chosen.toml");
    let _set = set_env_for_test("KACHE_CONFIG", Some(chosen.as_os_str()));
    assert_eq!(user_config_path(), chosen);
    let _unset = set_env_for_test("KACHE_CONFIG", None);
    assert_eq!(user_config_path(), config_file_path());
}
#[test]
fn blaze_requires_explicit_opt_in_and_honors_the_selected_file() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let env = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        Config::load_for(&env).unwrap().blaze
    };
    std::fs::write(&path, "[cache]\nunstable=true\n").unwrap();
    assert!(!load(&[]));
    assert!(load(&[("KACHE_BLAZE", "true")]));
    std::fs::write(&path, "[cache]\nblaze=true\n").unwrap();
    assert!(load(&[]));
    assert!(!load(&[("KACHE_BLAZE", "0")]));
    std::fs::write(&path, "[cache]\nblaze=true\nignore_env=true\n").unwrap();
    assert!(load(&[("KACHE_BLAZE", "false")]));
}

#[test]
fn cargo_source_directory_time_omission_is_on_by_default_and_turns_off() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(
            extra
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        Config::load_for(&invocation)
            .unwrap()
            .build_script_omit_cargo_source_dir_mtime
    };
    assert!(load(&[]), "on by default");
    std::fs::write(
        &path,
        "[cache]\nunstable=true\nbuild_script_hermetic=true\n",
    )
    .unwrap();
    assert!(load(&[]));
    let env = "KACHE_BUILD_SCRIPT_OMIT_CARGO_SOURCE_DIR_MTIME";
    for (value, expected) in [
        ("1", true),
        ("true", true),
        ("0", false),
        ("false", false),
        ("FALSE", false),
    ] {
        assert_eq!(load(&[(env, value)]), expected, "{value}");
    }
    std::fs::write(
        &path,
        "[cache]\nbuild_script_omit_cargo_source_dir_mtime=false\n",
    )
    .unwrap();
    assert!(!load(&[]));
    assert!(load(&[(env, "1")]));
    std::fs::write(
        &path,
        "[cache]\nbuild_script_omit_cargo_source_dir_mtime=true\n",
    )
    .unwrap();
    assert!(!load(&[(env, "0")]));
    std::fs::write(
        &path,
        "[cache]\nignore_env=true\nbuild_script_omit_cargo_source_dir_mtime=false\n",
    )
    .unwrap();
    assert!(!load(&[(env, "1")]));
}

#[test]
fn checkout_time_omission_is_an_explicit_opt_in() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(
            extra
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        Config::load_for(&invocation)
            .unwrap()
            .build_script_omit_checkout_mtime
    };
    assert!(!load(&[]), "off by default");
    std::fs::write(
        &path,
        "[cache]\nunstable=true\nbuild_script_hermetic=true\n",
    )
    .unwrap();
    assert!(!load(&[]), "no other mode turns it on");
    let env = "KACHE_BUILD_SCRIPT_OMIT_CHECKOUT_MTIME";
    for (value, expected) in [
        ("1", true),
        ("true", true),
        ("0", false),
        ("false", false),
        ("yes", false),
    ] {
        assert_eq!(load(&[(env, value)]), expected, "{value}");
    }
    std::fs::write(&path, "[cache]\nbuild_script_omit_checkout_mtime=true\n").unwrap();
    assert!(load(&[]));
    assert!(!load(&[(env, "0")]));
    std::fs::write(
        &path,
        "[cache]\nignore_env=true\nbuild_script_omit_checkout_mtime=true\n",
    )
    .unwrap();
    assert!(load(&[(env, "0")]));
}

#[test]
fn build_script_output_limit_defaults_to_five_gib_and_rejects_zero() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(
            extra
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        Config::load_for(&invocation)
            .unwrap()
            .build_script_out_dir_max_size
    };
    const GIB: u64 = 1 << 30;
    let env = "KACHE_BUILD_SCRIPT_OUT_DIR_MAX_SIZE";
    assert_eq!(load(&[]), 5 * GIB);
    assert_eq!(load(&[(env, "8GiB")]), 8 * GIB);
    assert_eq!(load(&[(env, "0")]), 5 * GIB, "zero is ignored");
    assert_eq!(load(&[(env, "lots")]), 5 * GIB);
    std::fs::write(&path, "[cache]\nbuild_script_out_dir_max_size = \"2GiB\"\n").unwrap();
    assert_eq!(load(&[]), 2 * GIB);
    assert_eq!(load(&[(env, "3GiB")]), 3 * GIB, "the environment wins");
    assert_eq!(
        load(&[(env, "0")]),
        2 * GIB,
        "a zero falls back to the file"
    );
    std::fs::write(
        &path,
        "[cache]\nignore_env = true\nbuild_script_out_dir_max_size = \"2GiB\"\n",
    )
    .unwrap();
    assert_eq!(load(&[(env, "3GiB")]), 2 * GIB, "ignore_env keeps the file");
    std::fs::write(&path, "[cache]\nbuild_script_out_dir_max_size = \"lots\"\n").unwrap();
    assert_eq!(load(&[]), 5 * GIB);
    std::fs::write(&path, "[cache]\nbuild_script_out_dir_max_size = 0\n").unwrap();
    assert_eq!(load(&[]), 5 * GIB);
}

#[test]
fn incremental_seed_limit_defaults_to_one_gib_and_rejects_zero() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(
            extra
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        Config::load_for(&invocation)
            .unwrap()
            .incremental_seed_max_size
    };
    const GIB: u64 = 1 << 30;
    let env = "KACHE_INCREMENTAL_SEED_MAX_SIZE";
    assert_eq!(load(&[]), GIB);
    assert_eq!(load(&[(env, "8GiB")]), 8 * GIB);
    assert_eq!(load(&[(env, "0")]), GIB, "zero is ignored");
    assert_eq!(load(&[(env, "lots")]), GIB);
    std::fs::write(&path, "[cache]\nincremental_seed_max_size = \"2GiB\"\n").unwrap();
    assert_eq!(load(&[]), 2 * GIB);
    assert_eq!(load(&[(env, "3GiB")]), 3 * GIB, "the environment wins");
    assert_eq!(
        load(&[(env, "0")]),
        2 * GIB,
        "a zero falls back to the file"
    );
    std::fs::write(
        &path,
        "[cache]\nignore_env = true\nincremental_seed_max_size = \"2GiB\"\n",
    )
    .unwrap();
    assert_eq!(load(&[(env, "3GiB")]), 2 * GIB, "ignore_env keeps the file");
    std::fs::write(&path, "[cache]\nincremental_seed_max_size = 0\n").unwrap();
    assert_eq!(load(&[]), GIB);
}

#[test]
fn seed_store_limits_default_to_eight_gib_and_128_seeds_and_reject_zero() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(
            extra
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string())),
        );
        let invocation = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        let config = Config::load_for(&invocation).unwrap();
        (
            config.incremental_seed_store_max_size,
            config.incremental_seed_store_max_seeds,
        )
    };
    const GIB: u64 = 1_073_741_824;
    let size = "KACHE_INCREMENTAL_SEED_STORE_MAX_SIZE";
    let seeds = "KACHE_INCREMENTAL_SEED_STORE_MAX_SEEDS";
    assert_eq!(load(&[]), (8_589_934_592, 128));
    assert_eq!(
        crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE,
        8_589_934_592
    );
    assert_eq!(crate::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS, 128);
    assert_eq!(load(&[(size, "32GiB")]), (32 * GIB, 128));
    assert_eq!(load(&[(seeds, "512")]), (8 * GIB, 512));
    assert_eq!(load(&[(seeds, "1")]), (8 * GIB, 1), "one seed is allowed");
    assert_eq!(
        load(&[(size, "0"), (seeds, "0")]),
        (8 * GIB, 128),
        "zero is ignored"
    );
    for malformed in ["lots", "-1", "1.5", "4294967296", ""] {
        assert_eq!(load(&[(seeds, malformed)]), (8 * GIB, 128), "{malformed:?}");
    }
    assert_eq!(load(&[(size, "lots")]), (8 * GIB, 128));
    std::fs::write(
        &path,
        "[cache]\nincremental_seed_store_max_size = \"2GiB\"\nincremental_seed_store_max_seeds = 300\n",
    )
    .unwrap();
    assert_eq!(load(&[]), (2 * GIB, 300));
    assert_eq!(
        load(&[(size, "3GiB"), (seeds, "7")]),
        (3 * GIB, 7),
        "the environment wins"
    );
    assert_eq!(
        load(&[(size, "0"), (seeds, "0")]),
        (2 * GIB, 300),
        "a zero falls back to the file"
    );
    assert_eq!(
        load(&[(seeds, "many")]),
        (2 * GIB, 300),
        "a malformed count falls back to the file"
    );
    std::fs::write(
        &path,
        "[cache]\nignore_env = true\nincremental_seed_store_max_size = \"2GiB\"\nincremental_seed_store_max_seeds = 300\n",
    )
    .unwrap();
    assert_eq!(
        load(&[(size, "3GiB"), (seeds, "7")]),
        (2 * GIB, 300),
        "ignore_env keeps the file"
    );
    std::fs::write(
        &path,
        "[cache]\nincremental_seed_store_max_size = 0\nincremental_seed_store_max_seeds = 0\n",
    )
    .unwrap();
    assert_eq!(load(&[]), (8 * GIB, 128));
    std::fs::write(
        &path,
        "[cache]\nincremental_seed_store_max_size = 4096\nincremental_seed_store_max_seeds = 1\n",
    )
    .unwrap();
    assert_eq!(load(&[]), (4096, 1));
}

#[test]
fn check_targets_default_on_with_file_and_environment_opt_out() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(".kache.toml");
    let load = |extra: &[(&str, &str)]| {
        let mut vars = vec![
            (
                "KACHE_CONFIG".to_owned(),
                path.to_string_lossy().into_owned(),
            ),
            ("KACHE_HOST_CONFIG".into(), String::new()),
        ];
        vars.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let env = InvocationEnv::from_parts(
            vars,
            Some(root.path().into()),
            Some(root.path().into()),
            root.path().into(),
        );
        Config::load_for(&env).unwrap().separate_check_targets
    };
    std::fs::write(&path, "[cache]\n").unwrap();
    assert!(load(&[]));
    assert!(!load(&[("KACHE_SEPARATE_CHECK_TARGETS", "0")]));
    assert!(!load(&[("KACHE_SEPARATE_CHECK_TARGETS", "FaLsE")]));
    std::fs::write(&path, "[cache]\nseparate_check_targets=false\n").unwrap();
    assert!(!load(&[]));
    assert!(load(&[("KACHE_SEPARATE_CHECK_TARGETS", "1")]));
    std::fs::write(
        &path,
        "[cache]\nseparate_check_targets=false\nignore_env=true\n",
    )
    .unwrap();
    assert!(!load(&[("KACHE_SEPARATE_CHECK_TARGETS", "true")]));
    std::fs::write(&path, "[cache]\nseparate_check_targets=true\n").unwrap();
    assert!(load(&[]));
    assert!(!load(&[("KACHE_SEPARATE_CHECK_TARGETS", "false")]));
}

/// The daemon loads its config in the directory it was started from, then
/// (on Windows) moves to its runtime directory, and its watcher polls from
/// there. The host path can depend on the working directory: the default
/// `/etc/kache/config.toml` has no drive on Windows, and `KACHE_HOST_CONFIG`
/// may be relative. So the watcher must read the host file the load read. A
/// watcher that resolved the path again found another file, or none, on
/// every poll, and the daemon restarted on every poll.
#[test]
fn the_watcher_reads_the_host_file_the_load_resolved() {
    let started_in = tempfile::tempdir().unwrap();
    let chosen = started_in.path().join("chosen.toml");
    std::fs::write(&chosen, "[cache]\nlocal_max_size = \"10GiB\"\n").unwrap();
    let host = started_in.path().join("etc/kache/config.toml");
    // This test process has another working directory and its host layer
    // off, as the daemon has after it moved.
    let invocation = InvocationEnv::from_parts(
        [
            ("KACHE_CONFIG", chosen.as_os_str()),
            (
                "KACHE_HOST_CONFIG",
                std::ffi::OsStr::new("etc/kache/config.toml"),
            ),
        ],
        Some(started_in.path().to_owned()),
        Some(started_in.path().to_owned()),
        started_in.path().to_owned(),
    );

    std::fs::create_dir_all(host.parent().unwrap()).unwrap();
    std::fs::write(&host, "[cache]\ninput_predictions = true\n").unwrap();
    let (_, with_host) = Config::load_with_provenance_for(&invocation).unwrap();
    let changed = config_file_watcher_for(&with_host, &invocation);
    assert!(
        !changed(),
        "a working directory with no host file must not read as a change"
    );
    std::fs::write(&host, "[cache]\ninput_predictions = false\n").unwrap();
    assert!(changed(), "host edit");

    std::fs::remove_file(&host).unwrap();
    let (_, without_host) = Config::load_with_provenance_for(&invocation).unwrap();
    let changed = config_file_watcher_for(&without_host, &invocation);
    assert!(!changed());
    std::fs::write(&host, "[cache]\ninput_predictions = true\n").unwrap();
    assert!(
        changed(),
        "creating the host file the load looked for is a change"
    );
}

/// The watcher follows the user config the load resolved, with a relative
/// `XDG_CONFIG_HOME` and after the daemon changed directory, but only while
/// the project inherits it.
#[test]
fn the_watcher_reads_the_user_config_the_load_resolved() {
    let root = tempfile::tempdir().unwrap();
    let project = root.path().join(".kache.toml");
    let user = root.path().join("xdg/kache/config.toml");
    std::fs::create_dir_all(user.parent().unwrap()).unwrap();
    std::fs::write(&user, "[cache]\nkey_salt = \"one\"\n").unwrap();
    // This test process has another working directory, as the daemon has
    // after it moved.
    let invocation = InvocationEnv::from_parts(
        [("XDG_CONFIG_HOME", "xdg")],
        Some(root.path().to_owned()),
        Some(root.path().to_owned()),
        root.path().to_owned(),
    );
    let watch = || {
        let (config, provenance) = Config::load_with_provenance_for(&invocation).unwrap();
        (
            config.key_salt,
            config_file_watcher_for(&provenance, &invocation),
        )
    };

    std::fs::write(&project, "[cache]\n").unwrap();
    let (salt, changed) = watch();
    assert_eq!(salt, None);
    std::fs::write(&user, "[cache]\nkey_salt = \"two\"\n").unwrap();
    assert!(!changed(), "a user config the project does not inherit");
    std::fs::write(&project, "inherit = true\n[cache]\n").unwrap();
    assert!(changed(), "inherit added");

    let (salt, changed) = watch();
    assert_eq!(salt.as_deref(), Some("two"));
    assert!(!changed(), "nothing changed since the load");
    std::fs::write(&user, "[cache]\nkey_salt = \"three\"\n").unwrap();
    assert!(changed(), "inherited config edited");

    let (_, changed) = watch();
    std::fs::remove_file(&user).unwrap();
    assert!(changed(), "inherited config removed");

    let (_, changed) = watch();
    assert!(!changed());
    std::fs::write(&user, "[cache]\nkey_salt = \"four\"\n").unwrap();
    assert!(changed(), "inherited config created");

    let (_, changed) = watch();
    std::fs::write(&project, "[cache]\n").unwrap();
    assert!(changed(), "inherit removed");
}
