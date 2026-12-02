//! Rust's row in the lexical half of the toolchain registry.

use super::{Driver, Toolchain};

pub const CARGO: Driver = Driver {
    name: "cargo",
    real_env: "KACHE_REAL_CARGO",
    depth_env: "KACHE_CARGO_SHIM_DEPTH",
    optional: false,
};

pub const TOOLCHAIN: Toolchain = Toolchain {
    id: "rust",
    drivers: &[CARGO],
    step_hooks: &[],
};

#[cfg(test)]
mod tests {
    use super::super::driver;
    use super::*;

    #[test]
    fn the_cargo_row_names_its_variables() {
        assert_eq!(driver("cargo"), Some(&CARGO));
        assert_eq!(CARGO.name, "cargo");
        assert_eq!(CARGO.real_env, "KACHE_REAL_CARGO");
        assert_eq!(CARGO.depth_env, "KACHE_CARGO_SHIM_DEPTH");
        assert_eq!(TOOLCHAIN.id, "rust");
        assert_eq!(TOOLCHAIN.drivers, [CARGO]);
        for name in ["Cargo", "cargo.exe", "rustdoc", "cc", ""] {
            assert_eq!(driver(name), None, "{name:?}");
        }
    }
}
