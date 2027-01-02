use crate::config::Config;

/// The kind of remote workload being planned.
///
/// `v3` should eventually tune remote behavior differently for cold restores,
/// background prefetch, and uploads. Today all workloads use the same pack-first
/// layout, but callers no longer decide that directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteWorkload {
    RestoreCheck,
    Prefetch,
    BackgroundUpload,
}

/// Remote object layout selected for an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteLayoutKind {
    V3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemotePlan {
    pub workload: RemoteWorkload,
    pub layout: RemoteLayoutKind,
}

impl RemotePlan {
    pub fn transfer_format(&self) -> &'static str {
        match self.layout {
            RemoteLayoutKind::V3 => "v3",
        }
    }
}

/// Chooses the remote plan for each workload.
///
/// For now this routes every workload through the same `v3` pack-first layout.
/// The goal is to keep one place where local-optimized and remote-optimized
/// behavior can diverge later without rewriting call sites again.
pub struct RemotePlanner<'a> {
    _config: &'a Config,
}

impl<'a> RemotePlanner<'a> {
    pub fn new(config: &'a Config) -> Self {
        Self { _config: config }
    }

    pub fn plan(&self, workload: RemoteWorkload) -> RemotePlan {
        RemotePlan {
            workload,
            layout: RemoteLayoutKind::V3,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{RemoteLayoutKind, RemotePlanner, RemoteWorkload};
    use crate::config::{
        Config, DEFAULT_DAEMON_IDLE_TIMEOUT_SECS, DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
        DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS, DEFAULT_S3_POOL_IDLE_SECS,
    };

    fn test_config() -> Config {
        Config {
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
            project_rules: crate::config::ProjectRules::default(),
            auto_gc: true,
            index_auto_compact: true,
            index_mode: Default::default(),
            auto_clean_orphaned_targets: false,
            auto_share_target_files: false,
            auto_clean_idle_targets_days: 0,
            auto_recover_min_free_bytes: 0,
            restore_max_size: kache_config::config::DEFAULT_RESTORE_MAX_SIZE,
            auto_recover_targets: false,
            scheduler_memory_pressure: true,
            scheduler_test_memory_pressure: false,
            auto_clean_unused_units_days: 0,
            auto_clean_superseded_executables: 0,
            auto_clean_outdated_units: false,
            max_share: None,
            target_liveness: false,
            seed_new_targets: false,
            build_script_hermetic: false,
            build_script_image: None,
            build_script_omit_cargo_source_dir_mtime: false,
            build_script_omit_checkout_mtime: false,
            build_script_out_dir_max_size:
                kache_config::config::DEFAULT_BUILD_SCRIPT_OUT_DIR_MAX_SIZE,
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
            cache_dir: PathBuf::from("/tmp/kache-test"),
            runtime_dir: PathBuf::from("/tmp/kache-test"),
            max_size: 1024,
            remote: None,
            remote_error: None,
            socket_path_override: None,
            shared_store_socket: Ok(None),
            disabled: false,
            cache_executables: false,
            cache_cc_links: false,
            trust_codegen_backends: false,
            clean_incremental: true,
            preserve_incremental: false,
            adaptive_incremental: true,
            seed_incremental: true,
            incremental_seed_from: None,
            incremental_seed_max_size: kache_config::config::DEFAULT_INCREMENTAL_SEED_MAX_SIZE,
            incremental_seed_store_max_size:
                kache_config::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SIZE,
            incremental_seed_store_max_seeds:
                kache_config::config::DEFAULT_INCREMENTAL_SEED_STORE_MAX_SEEDS,
            unstable: Default::default(),
            event_log_max_size: 1024,
            event_log_keep_lines: 100,
            event_archive_days: 8,
            event_archive_max_size: 512 << 20,
            compression_level: 3,
            s3_concurrency: 16,
            prefetch_enabled: crate::config::DEFAULT_PREFETCH_ENABLED,
            remote_key_listing: false,
            prefetch_catalog_head: false,
            remote_key_cache_refresh_secs: crate::config::DEFAULT_REMOTE_KEY_CACHE_REFRESH_SECS,
            prefetch_max_keys: crate::config::DEFAULT_PREFETCH_MAX_KEYS,
            prefetch_max_bytes: crate::config::DEFAULT_PREFETCH_MAX_BYTES,
            prefetch_deadline_secs: crate::config::DEFAULT_PREFETCH_DEADLINE_SECS,
            min_store_compile_ms: crate::config::DEFAULT_MIN_STORE_COMPILE_MS,
            max_store_mb_per_compile_second: crate::config::DEFAULT_MAX_STORE_MB_PER_COMPILE_SECOND,
            gc_max_age_hours: crate::config::DEFAULT_GC_MAX_AGE_HOURS,
            daemon_idle_timeout_secs: DEFAULT_DAEMON_IDLE_TIMEOUT_SECS,
            s3_pool_idle_secs: DEFAULT_S3_POOL_IDLE_SECS,
            remote_restore_timeout_secs: DEFAULT_REMOTE_RESTORE_TIMEOUT_SECS,
            remote_upload_max_attempts: 5,
            remote_upload_memory_bytes: 536_870_912,
            remote_upload_timeout_secs: 300,
            demand_timeout_secs: crate::config::DEFAULT_DEMAND_TIMEOUT_SECS,
            remote_negative_ttl_secs: DEFAULT_REMOTE_NEGATIVE_TTL_SECS,
        }
    }

    #[test]
    fn default_plans_use_v3_layout() {
        let config = test_config();
        let planner = RemotePlanner::new(&config);

        for workload in [
            RemoteWorkload::RestoreCheck,
            RemoteWorkload::Prefetch,
            RemoteWorkload::BackgroundUpload,
        ] {
            assert_eq!(planner.plan(workload).layout, RemoteLayoutKind::V3);
        }
    }
}
