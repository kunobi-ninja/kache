//! Where a unit's sources lie, remembered between its compiles.

use super::*;

const RECORD: &str = "source-paths";
const IN_TEMP: &str = "in-temp";
const LEAVES_CHECKOUT: &str = "leaves-checkout";

/// What the dep-info of a unit's last compile says about its sources. Kache
/// picks the remap options of the next incremental compile by it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct SourcePaths {
    /// One lies where only the temporary folder's rule maps it.
    pub(crate) in_temp: bool,
    /// One lies outside the checkout, where only a rule of the checkout's own
    /// maps it, such as a file the build script generated under a
    /// `build.build-dir` elsewhere.
    pub(crate) leaves_checkout: bool,
}

impl AdaptiveUnit {
    /// Remember where the unit's sources lie. Cargo can delete the dep-info
    /// before the next compile starts, and a compile can fail before it writes
    /// a new one. A record that cannot be written costs that compile's output
    /// its place in the store, or the unit its state, never correctness.
    pub(crate) fn record_sources(&self, paths: SourcePaths) {
        let flags = [
            (paths.in_temp, IN_TEMP),
            (paths.leaves_checkout, LEAVES_CHECKOUT),
        ];
        let record: String = flags
            .into_iter()
            .filter(|(set, _)| *set)
            .map(|(_, flag)| format!("{flag}\n"))
            .collect();
        let _ = fs::write(self.unit_dir.join(RECORD), record);
    }

    fn recorded_sources(&self) -> SourcePaths {
        let record = fs::read_to_string(self.unit_dir.join(RECORD)).unwrap_or_default();
        let has = |flag| record.lines().any(|line| line == flag);
        SourcePaths {
            in_temp: has(IN_TEMP),
            leaves_checkout: has(LEAVES_CHECKOUT),
        }
    }
}

impl Lease {
    /// Where the unit's sources lie: as `seen` in its dep-info, which is then
    /// remembered, or else as last remembered.
    pub(crate) fn source_paths(&self, seen: Option<SourcePaths>) -> SourcePaths {
        match seen {
            Some(paths) => {
                self.unit.record_sources(paths);
                paths
            }
            None => self.unit.recorded_sources(),
        }
    }
}
