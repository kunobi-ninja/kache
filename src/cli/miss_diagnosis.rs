//! Diagnosis facts shared by terminal and JSON output.

use crate::events::BuildEvent;
use crate::miss_chain::{Chain, CheckoutComparison};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Cause {
    NotCached,
    LookupRejected,
    RepeatedSameKey,
    NeverCached,
    FirstBuildNowCached,
    KeyMismatch,
}

pub(super) struct MissDiagnosis {
    pub cause: Cause,
    pub same_key_present: bool,
    pub other_entries: usize,
    pub dependency_chain: Option<Chain>,
    pub dependency_recording_missing: bool,
    /// Set when the miss was compared with another checkout of the project,
    /// because its own build tree had no earlier build of the crate.
    pub checkout: Option<CheckoutComparison>,
    pub hints: Vec<String>,
}

impl MissDiagnosis {
    pub fn new(
        miss: &BuildEvent,
        prior_same_key_miss: bool,
        stored_entries: usize,
        same_key_present: bool,
        dependency_chain: Option<Chain>,
        explain_miss: bool,
    ) -> Self {
        let other_entries = stored_entries.saturating_sub(usize::from(same_key_present));
        let cause = if !miss.store_error.is_empty() {
            Cause::NotCached
        } else if !miss.lookup_rejection.is_empty() {
            Cause::LookupRejected
        } else if miss.schema < 15 && prior_same_key_miss {
            Cause::RepeatedSameKey
        } else if stored_entries == 0 {
            Cause::NeverCached
        } else if other_entries > 0 {
            Cause::KeyMismatch
        } else {
            Cause::FirstBuildNowCached
        };
        // `key_externs_recorded` covers a crate with no dependencies, whose
        // recorded digest map is empty and skipped on the wire.
        let dependency_recording_missing = dependency_chain.is_none()
            && !explain_miss
            && miss.key_externs.is_empty()
            && !miss.key_externs_recorded;
        Self {
            cause,
            same_key_present,
            other_entries,
            dependency_chain,
            dependency_recording_missing,
            checkout: None,
            hints: Vec::new(),
        }
    }
}

/// Suggestions from observed input differences, without exposing values or
/// recommending path normalization for variables that affect compiled output.
pub(super) fn env_hints(names: &[String]) -> Vec<String> {
    names.iter().map(|name| match name.as_str() {
        "CARGO_MANIFEST_DIR" => "CARGO_MANIFEST_DIR differs: this crate embeds its checkout path; kache keeps those builds separate".to_string(),
        "OUT_DIR" => "OUT_DIR differs: this crate reads its build-script output path; compare the generated files and their paths before changing cache-key settings".to_string(),
        _ => format!("{name} differs: use the same value in both builds if they should produce the same output"),
    }).collect()
}

/// The checkout paths that got past path mapping into the miss's own key,
/// when there are any: another checkout of the same commit computes another
/// key.
pub(super) fn path_taint_hint(
    fields: &std::collections::BTreeMap<String, Vec<String>>,
) -> Option<String> {
    (!fields.is_empty()).then(|| {
        format!(
            "its key holds a checkout path in {}, so another checkout computes another key; kache maps these roots, so the path reached the key without that mapping, for example in a cfg or environment value a build script emits; a plain `[cache] path_only_env_vars` entry maps a variable the crate reads only to locate an included file, once kache's source scan agrees",
            crate::explain::tainted_fields_words(fields)
        )
    })
}

/// The env-dep values the miss's own key keeps a checkout path in on
/// purpose, when there are any. The crate builds the path into its output,
/// so separate keys per checkout are correct and kache config cannot change
/// them.
pub(super) fn path_kept_hint(
    env_deps: &std::collections::BTreeMap<String, Vec<String>>,
) -> Option<String> {
    (!env_deps.is_empty()).then(|| {
        format!(
            "its key keeps a checkout path on purpose in {}: the crate builds its checkout path into its output, for example with env!(\"CARGO_MANIFEST_DIR\") or by using a path variable's value in its source, so each checkout gets its own key by design; any fix is in the crate, such as a path relative to the source file in include_str!, not in kache config",
            crate::explain::tainted_fields_words(env_deps)
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn miss() -> BuildEvent {
        serde_json::from_value(serde_json::json!({
            "ts": "2026-01-01T00:00:00Z", "crate_name": "example",
            "result": "miss", "elapsed_ms": 1, "size": 1,
            "cache_key": "same-key", "schema": 14
        }))
        .unwrap()
    }

    #[test]
    fn a_key_with_checkout_paths_names_its_fields_and_roots() {
        assert_eq!(path_taint_hint(&std::collections::BTreeMap::new()), None);
        let fields = std::collections::BTreeMap::from([
            (
                "args".to_string(),
                vec!["cwd".to_string(), "workspace".to_string()],
            ),
            ("env_deps".to_string(), vec!["out_dir".to_string()]),
        ]);
        assert_eq!(
            path_taint_hint(&fields).as_deref(),
            Some(
                "its key holds a checkout path in args (cwd, workspace), env_deps (out_dir), so another checkout computes another key; kache maps these roots, so the path reached the key without that mapping, for example in a cfg or environment value a build script emits; a plain `[cache] path_only_env_vars` entry maps a variable the crate reads only to locate an included file, once kache's source scan agrees"
            )
        );
    }

    #[test]
    fn a_key_that_keeps_a_checkout_path_on_purpose_points_at_the_crate() {
        assert_eq!(path_kept_hint(&std::collections::BTreeMap::new()), None);
        let env_deps = std::collections::BTreeMap::from([(
            "CARGO_MANIFEST_DIR".to_string(),
            vec!["workspace".to_string()],
        )]);
        let hint = path_kept_hint(&env_deps).unwrap();
        assert_eq!(
            hint,
            "its key keeps a checkout path on purpose in CARGO_MANIFEST_DIR (workspace): the crate builds its checkout path into its output, for example with env!(\"CARGO_MANIFEST_DIR\") or by using a path variable's value in its source, so each checkout gets its own key by design; any fix is in the crate, such as a path relative to the source file in include_str!, not in kache config"
        );
        assert!(!hint.contains("path_only_env_vars"), "{hint}");
    }

    #[test]
    fn hints_name_observed_variables_without_suggesting_unsafe_normalization() {
        let hints = env_hints(&[
            "CARGO_MANIFEST_DIR".into(),
            "OUT_DIR".into(),
            "BUILD_MODE".into(),
        ]);
        assert_eq!(
            hints,
            [
                "CARGO_MANIFEST_DIR differs: this crate embeds its checkout path; kache keeps those builds separate",
                "OUT_DIR differs: this crate reads its build-script output path; compare the generated files and their paths before changing cache-key settings",
                "BUILD_MODE differs: use the same value in both builds if they should produce the same output",
            ]
        );
        assert!(env_hints(&[]).is_empty());
    }

    #[test]
    fn cause_preserves_recorded_failures_and_legacy_uncertainty() {
        let mut event = miss();
        let cause = |event: &BuildEvent, prior, count, same| {
            MissDiagnosis::new(event, prior, count, same, None, false).cause
        };
        assert_eq!(cause(&event, false, 0, false), Cause::NeverCached);
        assert_eq!(cause(&event, false, 1, true), Cause::FirstBuildNowCached);
        assert_eq!(cause(&event, false, 1, false), Cause::KeyMismatch);
        assert_eq!(cause(&event, false, 2, true), Cause::KeyMismatch);
        assert_eq!(cause(&event, true, 0, false), Cause::RepeatedSameKey);
        assert_eq!(cause(&event, true, 2, true), Cause::RepeatedSameKey);
        event.schema = 15;
        assert_eq!(cause(&event, true, 1, true), Cause::FirstBuildNowCached);
        event.schema = 16;
        assert_eq!(cause(&event, true, 0, false), Cause::NeverCached);
        event.lookup_rejection = "invalid metadata".into();
        assert_eq!(cause(&event, true, 2, true), Cause::LookupRejected);
        event.schema = 14;
        assert_eq!(cause(&event, true, 0, false), Cause::LookupRejected);
        event.store_error = "disk full".into();
        assert_eq!(cause(&event, true, 2, true), Cause::NotCached);
        event.lookup_rejection.clear();
        assert_eq!(cause(&event, false, 0, false), Cause::NotCached);
    }

    #[test]
    fn stored_counts_exclude_only_the_matching_entry() {
        let event = miss();
        let matching = MissDiagnosis::new(&event, false, 3, true, None, false);
        assert_eq!(matching.other_entries, 2);
        assert!(matching.same_key_present);
        let different = MissDiagnosis::new(&event, false, 3, false, None, false);
        assert_eq!(different.other_entries, 3);
        assert!(!different.same_key_present);
    }

    #[test]
    fn missing_recording_hint_does_not_replace_available_evidence() {
        let mut event = miss();
        assert!(
            MissDiagnosis::new(&event, false, 0, false, None, false).dependency_recording_missing
        );
        assert!(
            !MissDiagnosis::new(&event, false, 0, false, None, true).dependency_recording_missing
        );
        event.key_externs.insert("dep".into(), "digest".into());
        assert!(
            !MissDiagnosis::new(&event, false, 0, false, None, false).dependency_recording_missing
        );
        event.key_externs.clear();
        event.key_externs_recorded = true;
        assert!(
            !MissDiagnosis::new(&event, false, 0, false, None, false).dependency_recording_missing,
            "a dependency-free crate recorded an empty digest map"
        );
        event.key_externs_recorded = false;
        let chain = Chain {
            roots: vec![],
            direct: vec![],
            truncated: Some("limit"),
            baseline_root: None,
        };
        let diagnosis = MissDiagnosis::new(&event, false, 0, false, Some(chain.clone()), false);
        assert!(!diagnosis.dependency_recording_missing);
        assert_eq!(diagnosis.dependency_chain, Some(chain));
    }
}
