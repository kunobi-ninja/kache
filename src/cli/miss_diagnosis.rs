//! Diagnosis facts shared by terminal and JSON output.

use crate::events::BuildEvent;
use crate::miss_chain::{Chain, CheckoutComparison, CheckoutVerdict};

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
    /// The report need not guess why the key differs: something recorded says
    /// it, or this is a C or C++ compile, which a hint covers.
    pub cause_known: bool,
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
        // recorded digest map is empty and skipped on the wire. A C or C++
        // compile has no dependencies to record. Build scripts and rustdoc
        // record none, nor the key groups every rustc compile has.
        let dependency_recording_missing = dependency_chain.is_none()
            && !crate::tui_sessions::is_c_compile(miss)
            && !miss.key_fields.is_empty()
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
            cause_known: false,
            hints: Vec::new(),
        }
    }

    /// Whether the dependency walk, the other checkout or a hint so far names
    /// what differs. Ask before adding hints that only warn.
    pub fn names_a_cause(&self) -> bool {
        !self.hints.is_empty()
            || self
                .dependency_chain
                .as_ref()
                .is_some_and(Chain::has_resolved_root)
            || self.checkout.as_ref().is_some_and(|checkout| {
                matches!(
                    checkout.verdict,
                    CheckoutVerdict::OwnInputs | CheckoutVerdict::Dependencies
                )
            })
    }
}

/// What the build report says about a miss that the rest of this report does
/// not cover: the unit's own inputs, or C and C++.
pub(super) fn cause_hint(cause: &crate::tui_sessions::Cause) -> Option<String> {
    use crate::tui_sessions::Cause;
    let detail = match cause {
        Cause::OwnInputs(groups) => crate::explain::changed_inputs(groups),
        Cause::CcInputs | Cause::CcInconclusive => crate::explain::fix(cause, 0, true),
        _ => return None,
    };
    Some(format!("{}: {detail}", cause.describe()))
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

/// Says that this unit was built before under another Cargo file name, and
/// which other inputs differ.
pub(super) fn file_name_hint(renamed: &crate::miss_chain::RenamedUnit) -> String {
    let other = renamed.baseline_root.as_ref().map_or_else(
        || "an earlier build of this tree".to_string(),
        |root| format!("the build in {root}"),
    );
    let mut hint = format!(
        "Cargo's file-name hash (`-C extra-filename`) differs from {other}, but its metadata hash does not: {}",
        crate::explain::FILE_NAME_FIX
    );
    if !renamed.other_groups.is_empty() {
        hint.push_str(". Also differs: ");
        hint.push_str(&crate::tui_sessions::group_names(&renamed.other_groups));
    }
    hint
}

/// The key fields of a miss that hold a path into its checkout, if any.
pub(super) fn path_taint_hint(
    fields: &std::collections::BTreeMap<String, Vec<String>>,
) -> Option<String> {
    let named: Vec<String> = fields
        .iter()
        .map(|(field, roots)| format!("{field} ({})", roots.join(", ")))
        .collect();
    (!named.is_empty()).then(|| {
        format!(
            "This checkout's path is in these key fields, so another checkout can miss: {}. Kache already maps these directories, so `KACHE_BASE_DIR` does not help. Use a relative path in the flag or build-script output that sets it",
            named.join(", ")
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
        assert_eq!(path_taint_hint(&Default::default()), None);
        let fields = std::collections::BTreeMap::from([
            (
                "args".to_string(),
                vec!["cwd".to_string(), "workspace".to_string()],
            ),
            ("env_cfg".to_string(), vec!["out_dir".to_string()]),
        ]);
        let hint = path_taint_hint(&fields).unwrap();
        assert!(
            hint.contains("can miss: args (cwd, workspace), env_cfg (out_dir). "),
            "{hint}"
        );
    }

    /// Each source of a cause on its own ends the guessing.
    #[test]
    fn a_named_cause_is_known_and_an_unresolved_one_is_not() {
        use crate::miss_chain::{Root, RootKind};
        let known = |set: &dyn Fn(&mut MissDiagnosis)| {
            let mut diagnosis = MissDiagnosis::new(&miss(), false, 2, true, None, true);
            set(&mut diagnosis);
            diagnosis.names_a_cause()
        };
        assert!(!known(&|_| {}));
        assert!(known(&|d| d.hints.push("MODE differs".into())));
        let chain = |kind: RootKind| Chain {
            roots: vec![Root {
                crate_name: "dep".into(),
                unit: None,
                kind,
                passthroughs: vec![],
                branches: 1,
                path: vec![],
            }],
            direct: vec![],
            truncated: None,
            baseline_root: None,
        };
        assert!(known(&|d| {
            d.dependency_chain = Some(chain(RootKind::Groups(vec!["sources".into()])));
        }));
        assert!(!known(&|d| {
            d.dependency_chain = Some(chain(RootKind::NoBaseline));
        }));
        for (verdict, expected) in [
            (CheckoutVerdict::OwnInputs, true),
            (CheckoutVerdict::Dependencies, true),
            (CheckoutVerdict::PathOnly, false),
            (CheckoutVerdict::Untraced, false),
        ] {
            let checkout = CheckoutComparison {
                root: "/b".into(),
                baseline_root: "/a".into(),
                groups: vec![],
                dependencies: vec![],
                same_key: false,
                verdict,
            };
            assert_eq!(
                known(&|d| d.checkout = Some(checkout.clone())),
                expected,
                "{verdict:?}"
            );
        }
    }

    #[test]
    fn own_inputs_and_c_misses_get_the_build_report_words() {
        use crate::tui_sessions::Cause;
        assert_eq!(
            cause_hint(&Cause::OwnInputs(vec!["sources".into()])).unwrap(),
            "own inputs changed: sources: its source files changed"
        );
        for cause in [Cause::CcInputs, Cause::CcInconclusive] {
            let hint = cause_hint(&cause).unwrap();
            assert!(hint.contains("`KACHE_LOG=trace`"), "{hint}");
        }
        assert_eq!(cause_hint(&Cause::NewUnit), None);
    }

    #[test]
    fn a_renamed_unit_points_at_the_rustflags() {
        let hint = |root: Option<&str>, groups: &[&str]| {
            file_name_hint(&crate::miss_chain::RenamedUnit {
                baseline_root: root.map(str::to_string),
                other_groups: groups.iter().map(|group| group.to_string()).collect(),
            })
        };
        let plain = hint(Some("/first"), &[]);
        assert!(plain.contains("from the build in /first, but"), "{plain}");
        assert!(plain.contains("not: the rustflags or"), "{plain}");
        assert!(!plain.contains("Also differs"), "{plain}");
        let own = hint(None, &["sources"]);
        assert!(own.contains("from an earlier build of this tree"), "{own}");
        assert!(own.ends_with(". Also differs: sources"), "{own}");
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
        event.key_fields.clear();
        assert!(
            !MissDiagnosis::new(&event, false, 0, false, None, false).dependency_recording_missing,
            "build scripts and rustdoc never record dependencies"
        );
        event.key_fields.insert("args".into(), "digest".into());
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
        event.object_output = "a.o".into();
        assert!(
            !MissDiagnosis::new(&event, false, 0, false, None, false).dependency_recording_missing,
            "C and C++ compiles have no dependencies to record"
        );
        event.object_output.clear();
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
