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

/// The experimental Go shim. Distro farms do not ship it; `kache init
/// --go-shim` links it where the user asks.
pub const GO_SHIM: ToolShim = ToolShim {
    name: "go",
    real_env: "KACHE_REAL_GO",
    depth_env: "KACHE_GO_SHIM_DEPTH",
    optional: true,
};

pub const TOOL_SHIMS: &[ToolShim] = &[CARGO_SHIM, GO_SHIM];

/// Whether `name` is a shim kache links only on request.
pub fn is_optional_tool_shim(name: &str) -> bool {
    tool_shim(name).is_some_and(|shim| shim.optional)
}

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

    #[test]
    fn the_go_row_is_optional_and_not_a_canonical_name() {
        assert_eq!(tool_shim("go"), Some(&GO_SHIM));
        assert_eq!(
            (GO_SHIM.real_env, GO_SHIM.depth_env),
            ("KACHE_REAL_GO", "KACHE_GO_SHIM_DEPTH")
        );
        assert!(
            is_optional_tool_shim("go")
                && !is_optional_tool_shim("cargo")
                && !is_optional_tool_shim("gcc-13")
        );
        assert!(!crate::farm::SHIM_NAMES.contains(&"go"));
    }
}
