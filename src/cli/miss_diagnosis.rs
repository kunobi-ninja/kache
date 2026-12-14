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
            "its key holds a checkout path in {}, so another checkout computes another key; kache maps these roots, so the path reached the key without that mapping, for example in a cfg value a build script emits, which can name a path relative to OUT_DIR or the manifest instead",
            crate::explain::tainted_fields_words(fields)
        )
    })
}

/// The env-dep values the miss's own key keeps a checkout path in, one hint
/// per reason, with what the reason means for the crate and its remedy.
pub(super) fn path_kept_hints(
    env_deps: &std::collections::BTreeMap<String, crate::events::PathKeptEnvDep>,
) -> Vec<String> {
    let mut by_reason: std::collections::BTreeMap<_, std::collections::BTreeMap<_, _>> =
        std::collections::BTreeMap::new();
    for (var, dep) in env_deps {
        by_reason
            .entry(dep.reason)
            .or_default()
            .insert(var.clone(), dep.clone());
    }
    by_reason
        .into_iter()
        .map(|(reason, deps)| {
            format!(
                "its key keeps a checkout path in {}: {}",
                crate::explain::kept_env_deps_words(&deps),
                crate::explain::kept_reason_remedy(reason)
            )
        })
        .collect()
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
            ("env_cfg".to_string(), vec!["out_dir".to_string()]),
        ]);
        let hint = path_taint_hint(&fields).unwrap();
        assert_eq!(
            hint,
            "its key holds a checkout path in args (cwd, workspace), env_cfg (out_dir), so another checkout computes another key; kache maps these roots, so the path reached the key without that mapping, for example in a cfg value a build script emits, which can name a path relative to OUT_DIR or the manifest instead"
        );
        assert!(!hint.contains("path_only_env_vars"), "{hint}");
    }

    /// Each reason gets its own hint: a value the crate builds in points at
    /// the crate, and a value kept without proof names the
    /// `path_only_env_vars` entry that maps it only if the crate uses the
    /// variable just to locate an include.
    #[test]
    fn a_key_that_keeps_a_checkout_path_gets_a_hint_per_reason() {
        use crate::events::{PathKeptEnvDep, PathKeptReason};
        assert!(path_kept_hints(&std::collections::BTreeMap::new()).is_empty());
        let dep = |reason, root: &str| PathKeptEnvDep {
            reason,
            roots: vec![root.to_string()],
        };
        let env_deps = std::collections::BTreeMap::from([
            (
                "CARGO_MANIFEST_DIR".to_string(),
                dep(PathKeptReason::ManifestDir, "workspace"),
            ),
            (
                "CARGO_BIN_EXE_app".to_string(),
                dep(PathKeptReason::NotPathOnly, "profile_dir"),
            ),
            (
                "GEN_DIR".to_string(),
                dep(PathKeptReason::NotPathOnly, "cwd"),
            ),
        ]);
        let hints = path_kept_hints(&env_deps);
        assert_eq!(hints.len(), 2, "{hints:?}");
        assert!(
            hints[0].starts_with(
                "its key keeps a checkout path in CARGO_MANIFEST_DIR (manifest_dir: workspace): kache never maps CARGO_MANIFEST_DIR (#167)."
            ),
            "{hints:?}"
        );
        assert!(hints[0].contains("Any fix is in the crate"), "{hints:?}");
        assert!(!hints[0].contains("path_only_env_vars"), "{hints:?}");
        assert!(
            hints[1].starts_with(
                "its key keeps a checkout path in CARGO_BIN_EXE_app (not_path_only: profile_dir), GEN_DIR (not_path_only: cwd): kache maps a path variable only when"
            ),
            "{hints:?}"
        );
        for part in [
            "If the crate reads the variable only to locate an included file, list it there as a plain entry",
            "env!(\"CARGO_BIN_EXE_<name>\")",
            "any fix is in the crate",
        ] {
            assert!(hints[1].contains(part), "{part}\n{hints:?}");
        }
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
