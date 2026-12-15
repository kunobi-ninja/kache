//! Shared lifecycle phase names.

use serde::Deserialize;

/// One scenario lifecycle phase. Order matters for the standard fixture path:
/// `cold` populates the cache, `warm` consumes it, `noop` checks
/// incrementality, and relocated phases exercise path portability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Phase {
    Cold,
    /// Clone benchmarks only: rebuild the SAME worktree `cold` just built, with
    /// the objdir wiped and the store left warm. This is the plain
    /// "my `target/` was cleaned" case, with no path change in play — it splits
    /// restore cost away from the path-portability question the cross-clone
    /// [`Phase::Warm`] answers. Opt-in (`--warm-same-tree`), so the nightly
    /// scenarios do not pay for a third full build.
    WarmSameTree,
    Warm,
    /// Clone benchmarks only: a new machine that kept only the kache store.
    /// clone-a is checked out again at the same path, with a new Cargo home,
    /// a new home directory, an empty objdir and the store restored from the
    /// cold snapshot. Opt-in (`--fresh-runner`).
    FreshRunner,
    Pull,
    Noop,
    Relocate,
    RelocateModified,
    RelocateNoop,
}

impl Phase {
    pub fn name(self) -> &'static str {
        match self {
            Phase::Cold => "cold",
            Phase::WarmSameTree => "warm-same-tree",
            Phase::Warm => "warm",
            Phase::FreshRunner => "fresh-runner",
            Phase::Pull => "pull",
            Phase::Noop => "noop",
            Phase::Relocate => "relocate",
            Phase::RelocateModified => "relocate-modified",
            Phase::RelocateNoop => "relocate-noop",
        }
    }

    /// Should this phase run a `clean` step before `build`?
    pub(crate) fn cleans_first(self) -> bool {
        !matches!(self, Phase::Noop | Phase::RelocateNoop)
    }

    /// Does this phase check the fixture's own `[verify]` contract? The
    /// edited `relocate-modified` build checks `[modify]`'s stdout instead.
    pub(crate) fn runs_verify(self) -> bool {
        !matches!(self, Phase::RelocateModified)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_phase_name_and_flags() {
        assert_eq!(Phase::Pull.name(), "pull");
        // A pull is a from-scratch rebuild at the new ref, so kache is asked
        // about every TU (not skipped by the build system's own up-to-date check).
        assert!(Phase::Pull.cleans_first());
        // The rebuilt tree must still pass runtime verification.
        assert!(Phase::Pull.runs_verify());
    }

    #[test]
    fn warm_same_tree_phase_name_is_artifact_stable() {
        // The name is the artifact/report suffix the PR perf gate reads
        // (`report-warm-same-tree.json`) and the `[checks.assert.…]` table key.
        assert_eq!(Phase::WarmSameTree.name(), "warm-same-tree");
        assert!(Phase::WarmSameTree.cleans_first());
    }

    #[test]
    fn fresh_runner_phase_name_is_artifact_stable() {
        // The artifact suffix (`report-fresh-runner.json`) and the
        // `[checks.assert.fresh-runner]` table key.
        assert_eq!(Phase::FreshRunner.name(), "fresh-runner");
        assert!(Phase::FreshRunner.cleans_first());
    }
}
