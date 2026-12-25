use super::rustc_diagnostics::EntryKey;
use super::{
    Config, EntryMeta, EventResult, FileHashStats, HitCompletion, KeyEventRecord, RustcArgs,
    RustcCompiler, Store, clean_incremental_dir, record_input_prediction,
    restore_from_cache_with_memo_store,
};
use anyhow::{Result, bail};
use std::borrow::Cow;
use std::time::Instant;

/// Invocation state shared by every Rust cache-hit path.
pub(super) struct RustcHitContext<'a> {
    pub config: &'a Config,
    pub compiler: &'a RustcCompiler,
    pub memo_store: &'a Store,
    pub args: &'a RustcArgs,
    pub crate_name: &'a str,
    pub event_root: &'a str,
    pub start: Instant,
    pub extra_inputs: Option<&'a crate::extra_inputs::ExtraInputsSnapshot>,
}

impl RustcHitContext<'_> {
    pub(super) fn accepts_diagnostics(&self, key: &EntryKey, meta: &EntryMeta) -> bool {
        super::rustc_diagnostics::diagnostics_match(self.args, key, meta)
    }

    /// Report a hit only after all artifacts restore successfully. Prediction
    /// records belong to the store used for key computation, which can differ
    /// from the store that supplied the artifacts after a volume-shard miss.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn restore_and_finish(
        &self,
        store: &Store,
        meta: &EntryMeta,
        result: EventResult,
        key: &EntryKey,
        key_ms: u64,
        key_hash_stats: FileHashStats,
        lookup_ms: u64,
        prediction_store: Option<&Store>,
        key_outputs: &crate::cache_key::KeyOutputs,
        key_record: &KeyEventRecord,
    ) -> Result<()> {
        if !self.accepts_diagnostics(key, meta) {
            bail!("cached Rust diagnostics require their original terminal width");
        }
        let restore_start = Instant::now();
        restore_from_cache_with_memo_store(
            self.config,
            self.compiler,
            store,
            self.memo_store,
            self.args,
            meta,
            self.extra_inputs,
        )?;
        if self.args.hermetic_macro_free {
            crate::build_script::macro_deps::record(self.args);
        }
        let restore_ms = restore_start.elapsed().as_millis() as u64;
        let shown;
        let meta = match self
            .compiler
            .diagnostics_for_display(self.args, &meta.stderr)
        {
            Cow::Borrowed(_) => meta,
            Cow::Owned(stderr) => {
                shown = EntryMeta {
                    stderr,
                    ..meta.clone()
                };
                &shown
            }
        };
        let mut key_record = key_record.clone();
        key_record.note_entry_key(key, self.args);
        HitCompletion {
            event_root: self.event_root,
            crate_name: self.crate_name,
            result,
            cache_key: &key.key,
            start: self.start,
            key_ms,
            key_hash_stats,
            lookup_ms,
            restore_ms,
            key_record,
            object_output: String::new(),
            readonly_store: store.is_read_only(),
        }
        .report(self.config, meta);
        record_input_prediction(self.config, prediction_store, self.args, true, key_outputs);
        clean_incremental_dir(self.config, self.args);
        Ok(())
    }
}
