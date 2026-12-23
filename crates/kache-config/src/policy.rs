//! Effective remote-write permission from the CI context and cache configuration.
//!
//! Configured `remote_readonly` still wins when it is on. This module only
//! *adds* read-only: untrusted CI must not publish, even if the job was given
//! a write credential. Local shells and non-CI processes are left as
//! configured so `kache sync --push` from a laptop still works.
//!
//! `KACHE_REMOTE_READONLY=0` does not turn this off. There is no override for
//! untrusted CI; drop the write credential instead.

/// Why remote writes were suppressed by CI context, if they were.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForcedReadonly {
    pub reason: String,
}

/// If this process is untrusted CI, remote writes must be suppressed.
pub fn forced_remote_readonly() -> Option<ForcedReadonly> {
    crate::config::Config::ci_readonly()
}

pub fn forced_remote_readonly_with(
    get_env: impl Fn(&str) -> Option<String>,
) -> Option<ForcedReadonly> {
    ci_readonly_with(get_env, None)
}

pub(crate) fn ci_readonly_with(
    get_env: impl Fn(&str) -> Option<String>,
    file_events: Option<&[String]>,
) -> Option<ForcedReadonly> {
    if env_truthy(get_env("GITHUB_ACTIONS")) {
        return github_forced_readonly(&get_env, file_events);
    }
    if env_truthy(get_env("GITLAB_CI")) {
        return gitlab_forced_readonly(&get_env);
    }
    None
}

fn github_forced_readonly(
    get_env: &impl Fn(&str) -> Option<String>,
    file_events: Option<&[String]>,
) -> Option<ForcedReadonly> {
    let event = display_env(get_env("GITHUB_EVENT_NAME"));
    let ref_type = display_env(get_env("GITHUB_REF_TYPE"));
    let protected = ref_type == "branch" && env_truthy(get_env("GITHUB_REF_PROTECTED"));
    if event == "push" && protected {
        return None;
    }

    let reason = if matches!(event.as_str(), "schedule" | "merge_group") {
        let enabled = match get_env("KACHE_GITHUB_WRITES") {
            Some(list) if list.trim().is_empty() => Ok(false),
            Some(list) => github_event_enabled(list.split(',').map(str::trim), &event),
            None => match file_events {
                Some(list) => github_event_enabled(list.iter().map(String::as_str), &event),
                None => {
                    Ok(event == "schedule" && env_truthy(get_env("KACHE_GITHUB_SCHEDULE_WRITES")))
                }
            },
        };
        let enabled = match enabled {
            Ok(enabled) => enabled,
            Err(reason) => return Some(ForcedReadonly { reason }),
        };
        let eligible = match event.as_str() {
            "schedule" => protected,
            _ => ref_type == "branch",
        };
        if enabled && eligible {
            if env_truthy(get_env("KACHE_REMOTE_READONLY")) {
                return Some(ForcedReadonly {
                    reason: "KACHE_REMOTE_READONLY is enabled".into(),
                });
            }
            return None;
        }
        let branch = if event == "schedule" {
            "protected branch"
        } else {
            "queue branch"
        };
        format!(
            "GitHub Actions {event} ({ref_type}) needs a {branch} and {event} in KACHE_GITHUB_WRITES or cache.github_writes"
        )
    } else {
        format!("GitHub Actions {event} ({ref_type}) is not a protected-branch push")
    };
    Some(ForcedReadonly { reason })
}

/// An event `cache.github_writes` can name.
pub(crate) fn is_github_write_event(event: &str) -> bool {
    matches!(event, "schedule" | "merge_group")
}

fn github_event_enabled<'a>(
    events: impl Iterator<Item = &'a str>,
    current: &str,
) -> Result<bool, String> {
    let mut enabled = false;
    for event in events {
        if !is_github_write_event(event) {
            return Err(format!(
                "unknown GitHub write event {event:?}; expected schedule or merge_group"
            ));
        }
        enabled |= event == current;
    }
    Ok(enabled)
}

fn gitlab_forced_readonly(get_env: &impl Fn(&str) -> Option<String>) -> Option<ForcedReadonly> {
    if is_trusted_gitlab_writer(get_env) {
        return None;
    }
    let source = display_env(get_env("CI_PIPELINE_SOURCE"));
    Some(ForcedReadonly {
        reason: format!("GitLab CI {source} is not a protected-branch push"),
    })
}

fn is_trusted_gitlab_writer(get_env: &impl Fn(&str) -> Option<String>) -> bool {
    get_env("CI_PIPELINE_SOURCE").as_deref() == Some("push")
        && get_env("CI_COMMIT_TAG").is_none_or(|value| value.is_empty())
        && get_env("CI_MERGE_REQUEST_IID").is_none_or(|value| value.is_empty())
        && env_truthy(get_env("CI_COMMIT_REF_PROTECTED"))
}

/// Whether this process is a pull request job: a GitHub `pull_request` event
/// or a GitLab merge request pipeline. `pull_request_target` is not one: it
/// runs the base branch's workflow with its secrets, so it stays read-only.
pub fn pull_request_job_with(get_env: impl Fn(&str) -> Option<String>) -> bool {
    if env_truthy(get_env("GITHUB_ACTIONS")) {
        return get_env("GITHUB_EVENT_NAME").as_deref() == Some("pull_request");
    }
    if env_truthy(get_env("GITLAB_CI")) {
        return get_env("CI_PIPELINE_SOURCE").as_deref() == Some("merge_request_event");
    }
    false
}

/// Whether this process runs in CI: GitHub Actions, GitLab CI, or any
/// system that sets the common `CI` variable.
pub fn running_in_ci_with(get_env: impl Fn(&str) -> Option<String>) -> bool {
    ["GITHUB_ACTIONS", "GITLAB_CI", "CI"]
        .into_iter()
        .any(|name| env_truthy(get_env(name)))
}

pub(crate) fn env_truthy(value: Option<String>) -> bool {
    value.is_some_and(|value| matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

fn display_env(value: Option<String>) -> String {
    match value {
        Some(value) if !value.is_empty() => value,
        _ => "unknown".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(vars: &HashMap<String, String>) -> impl Fn(&str) -> Option<String> + '_ {
        |name| vars.get(name).cloned()
    }

    fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn github(extra: &[(&str, &str)]) -> HashMap<String, String> {
        let mut vars = env(&[("GITHUB_ACTIONS", "true")]);
        vars.extend(env(extra));
        vars
    }

    fn gitlab(extra: &[(&str, &str)]) -> HashMap<String, String> {
        let mut vars = env(&[("GITLAB_CI", "true")]);
        vars.extend(env(extra));
        vars
    }

    #[test]
    fn only_pull_request_and_merge_request_jobs_are_pull_request_jobs() {
        let yes = [
            github(&[("GITHUB_EVENT_NAME", "pull_request")]),
            gitlab(&[("CI_PIPELINE_SOURCE", "merge_request_event")]),
        ];
        for vars in &yes {
            assert!(pull_request_job_with(lookup(vars)), "{vars:?}");
        }
        let no = [
            HashMap::new(),
            env(&[("GITHUB_EVENT_NAME", "pull_request")]),
            github(&[("GITHUB_EVENT_NAME", "pull_request_target")]),
            github(&[("GITHUB_EVENT_NAME", "push")]),
            gitlab(&[("CI_PIPELINE_SOURCE", "push")]),
        ];
        for vars in &no {
            assert!(!pull_request_job_with(lookup(vars)), "{vars:?}");
        }
    }

    #[test]
    fn local_shell_is_not_forced_readonly() {
        let vars = HashMap::new();
        assert_eq!(forced_remote_readonly_with(lookup(&vars)), None);
    }

    #[test]
    fn github_protected_branch_push_may_write() {
        let vars = github(&[
            ("GITHUB_EVENT_NAME", "push"),
            ("GITHUB_REF_TYPE", "branch"),
            ("GITHUB_REF_PROTECTED", "true"),
        ]);
        assert_eq!(forced_remote_readonly_with(lookup(&vars)), None);
    }

    #[test]
    fn github_pull_request_is_readonly() {
        let vars = github(&[
            ("GITHUB_EVENT_NAME", "pull_request"),
            ("GITHUB_REF_TYPE", "branch"),
            ("GITHUB_REF_PROTECTED", "false"),
        ]);
        let forced = forced_remote_readonly_with(lookup(&vars)).expect("PR is untrusted");
        assert!(forced.reason.contains("pull_request"), "{}", forced.reason);
    }

    #[test]
    fn github_unprotected_push_is_readonly() {
        let vars = github(&[
            ("GITHUB_EVENT_NAME", "push"),
            ("GITHUB_REF_TYPE", "branch"),
            ("GITHUB_REF_PROTECTED", "false"),
        ]);
        assert!(forced_remote_readonly_with(lookup(&vars)).is_some());
    }

    #[test]
    fn github_tag_push_is_readonly() {
        let vars = github(&[
            ("GITHUB_EVENT_NAME", "push"),
            ("GITHUB_REF_TYPE", "tag"),
            ("GITHUB_REF_PROTECTED", "true"),
        ]);
        let forced = forced_remote_readonly_with(lookup(&vars)).expect("tags are untrusted");
        assert!(forced.reason.contains("tag"), "{}", forced.reason);
    }

    #[test]
    fn github_schedule_write_opt_in_is_limited_to_protected_branch_schedules() {
        for (event, ref_type, protected, flag, readonly) in [
            ("schedule", "branch", "true", None, true),
            ("schedule", "branch", "true", Some("0"), true),
            ("schedule", "branch", "true", Some("1"), false),
            ("schedule", "branch", "false", Some("1"), true),
            ("schedule", "tag", "true", Some("1"), true),
            ("workflow_dispatch", "branch", "true", Some("1"), true),
            ("pull_request_target", "branch", "true", Some("1"), true),
        ] {
            let mut vars = github(&[
                ("GITHUB_EVENT_NAME", event),
                ("GITHUB_REF_TYPE", ref_type),
                ("GITHUB_REF_PROTECTED", protected),
            ]);
            if let Some(flag) = flag {
                vars.insert("KACHE_GITHUB_SCHEDULE_WRITES".into(), flag.into());
            }
            let forced = forced_remote_readonly_with(lookup(&vars));
            assert_eq!(forced.is_some(), readonly, "{vars:?}");
            if let Some(forced) = forced {
                assert_eq!(
                    forced.reason.contains("KACHE_GITHUB_WRITES"),
                    event == "schedule"
                );
            }
        }
    }

    #[test]
    fn github_merge_group_write_opt_in_is_limited_to_merge_groups() {
        for (event, flag, readonly) in [
            ("merge_group", None, true),
            ("merge_group", Some(""), true),
            ("merge_group", Some("merge_group"), false),
            ("push", None, true),
            ("push", Some("merge_group"), true),
        ] {
            let mut vars = github(&[
                ("GITHUB_EVENT_NAME", event),
                (
                    "GITHUB_REF",
                    "refs/heads/gh-readonly-queue/main/pr-7-0123abcd",
                ),
                ("GITHUB_REF_TYPE", "branch"),
                ("GITHUB_REF_PROTECTED", "false"),
            ]);
            if let Some(flag) = flag {
                vars.insert("KACHE_GITHUB_WRITES".into(), flag.into());
            }
            let forced = forced_remote_readonly_with(lookup(&vars));
            assert_eq!(forced.is_some(), readonly, "{vars:?}");
            if let Some(forced) = forced {
                assert_eq!(
                    forced.reason.contains("KACHE_GITHUB_WRITES"),
                    event == "merge_group"
                );
            }
        }
    }

    #[test]
    fn unknown_list_item_explains_why_the_job_is_read_only() {
        let vars = github(&[
            ("GITHUB_EVENT_NAME", "merge_group"),
            ("GITHUB_REF_TYPE", "branch"),
            ("KACHE_GITHUB_WRITES", "merge_group,pull_request"),
        ]);
        let forced = forced_remote_readonly_with(lookup(&vars)).unwrap();
        assert!(forced.reason.contains("unknown GitHub write event"));
        assert!(forced.reason.contains("pull_request"));
    }

    #[test]
    fn github_workflow_dispatch_is_readonly() {
        let vars = github(&[
            ("GITHUB_EVENT_NAME", "workflow_dispatch"),
            ("GITHUB_REF_TYPE", "branch"),
            ("GITHUB_REF_PROTECTED", "true"),
        ]);
        assert!(forced_remote_readonly_with(lookup(&vars)).is_some());
    }

    #[test]
    fn gitlab_protected_push_may_write() {
        let vars = gitlab(&[
            ("CI_PIPELINE_SOURCE", "push"),
            ("CI_COMMIT_REF_PROTECTED", "true"),
        ]);
        assert_eq!(forced_remote_readonly_with(lookup(&vars)), None);
    }

    #[test]
    fn gitlab_merge_request_is_readonly() {
        let vars = gitlab(&[
            ("CI_PIPELINE_SOURCE", "merge_request_event"),
            ("CI_MERGE_REQUEST_IID", "42"),
            ("CI_COMMIT_REF_PROTECTED", "false"),
        ]);
        let forced = forced_remote_readonly_with(lookup(&vars)).expect("MR is untrusted");
        assert!(
            forced.reason.contains("merge_request_event"),
            "{}",
            forced.reason
        );
    }

    #[test]
    fn gitlab_tag_pipeline_is_readonly() {
        let vars = gitlab(&[
            ("CI_PIPELINE_SOURCE", "push"),
            ("CI_COMMIT_TAG", "v1.0.0"),
            ("CI_COMMIT_REF_PROTECTED", "true"),
        ]);
        assert!(forced_remote_readonly_with(lookup(&vars)).is_some());
    }

    #[test]
    fn gitlab_unprotected_push_is_readonly() {
        let vars = gitlab(&[
            ("CI_PIPELINE_SOURCE", "push"),
            ("CI_COMMIT_REF_PROTECTED", "false"),
        ]);
        assert!(forced_remote_readonly_with(lookup(&vars)).is_some());
    }

    #[test]
    fn github_actions_truthy_spellings() {
        for value in ["1", "TRUE", "Yes"] {
            let vars = env(&[
                ("GITHUB_ACTIONS", value),
                ("GITHUB_EVENT_NAME", "pull_request"),
            ]);
            assert!(
                forced_remote_readonly_with(lookup(&vars)).is_some(),
                "GITHUB_ACTIONS={value} should be detected"
            );
        }
    }

    #[test]
    fn display_env_treats_empty_as_unknown() {
        assert_eq!(display_env(None), "unknown");
        assert_eq!(display_env(Some(String::new())), "unknown");
        assert_eq!(display_env(Some("push".into())), "push");
    }

    #[test]
    fn github_empty_event_name_reason_says_unknown() {
        let vars = github(&[("GITHUB_EVENT_NAME", "")]);
        let forced = forced_remote_readonly_with(lookup(&vars)).expect("empty event is untrusted");
        assert!(
            forced.reason.contains("Actions unknown"),
            "empty GITHUB_EVENT_NAME must render as unknown, got {}",
            forced.reason
        );
    }

    #[test]
    fn gitlab_empty_pipeline_source_reason_says_unknown() {
        let vars = gitlab(&[("CI_PIPELINE_SOURCE", "")]);
        let forced = forced_remote_readonly_with(lookup(&vars)).expect("empty source is untrusted");
        assert!(
            forced.reason.contains("CI unknown"),
            "empty CI_PIPELINE_SOURCE must render as unknown, got {}",
            forced.reason
        );
    }

    #[test]
    fn ci_is_github_gitlab_or_the_common_variable() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        assert!(!running_in_ci_with(env(&[])));
        assert!(running_in_ci_with(env(&[("GITHUB_ACTIONS", "true")])));
        assert!(running_in_ci_with(env(&[("GITLAB_CI", "true")])));
        assert!(running_in_ci_with(env(&[("CI", "true")])));
        assert!(running_in_ci_with(env(&[("CI", "1")])));
        assert!(!running_in_ci_with(env(&[("CI", "false")])));
        assert_eq!(crate::config::default_recovery_floor(true), 0);
        assert_eq!(
            crate::config::default_recovery_floor(false),
            crate::config::DEFAULT_RECOVERY_FLOOR
        );
    }
}
