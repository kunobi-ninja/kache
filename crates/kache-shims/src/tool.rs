//! The tools whose shims kache launches itself, one row each.

/// One tool kache shims: its name, the variable naming the real binary, the
/// variable counting the kache shims above a process, and whether kache links
/// it only on request (`optional`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToolShim {
    pub name: &'static str,
    pub real_env: &'static str,
    pub depth_env: &'static str,
    pub optional: bool,
}

pub const CARGO_SHIM: ToolShim = ToolShim {
    name: "cargo",
    real_env: "KACHE_REAL_CARGO",
    depth_env: "KACHE_CARGO_SHIM_DEPTH",
    optional: false,
};

pub const TOOL_SHIMS: &[ToolShim] = &[CARGO_SHIM];

/// The row for a tool's exact, case-sensitive name. Each caller extracts the
/// name from its own program path.
pub fn tool_shim(name: &str) -> Option<&'static ToolShim> {
    TOOL_SHIMS.iter().find(|shim| shim.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cargo_row_names_its_variables() {
        assert_eq!(tool_shim("cargo"), Some(&CARGO_SHIM));
        assert_eq!(CARGO_SHIM.real_env, "KACHE_REAL_CARGO");
        assert_eq!(CARGO_SHIM.depth_env, "KACHE_CARGO_SHIM_DEPTH");
        const { assert!(!CARGO_SHIM.optional) };
        for name in ["Cargo", "cargo.exe", "rustdoc", "cc", ""] {
            assert_eq!(tool_shim(name), None, "{name}");
        }
    }
}
