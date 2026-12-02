//! The lexical half of the toolchain registry: const rows and pure functions,
//! all the frontend may link. Architecture: `src/toolchain/README.md`.

mod registry;
pub mod rust;

/// A build driver kache stands in for on `PATH`. `argv[0]` is the driver's
/// name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Driver {
    /// The link name in the shim farm.
    pub name: &'static str,
    /// The variable that names the real binary.
    pub real_env: &'static str,
    /// The variable that counts the kache shims of this driver above a process.
    pub depth_env: &'static str,
}

/// The names one language's build tools bring. The engine pairs each row with
/// the code that runs behind those names.
#[derive(Debug, Clone, Copy)]
pub struct Toolchain {
    /// An open string, the same in both halves of the registry.
    pub id: &'static str,
    pub drivers: &'static [Driver],
}

/// Every registered toolchain.
pub fn toolchains() -> &'static [&'static Toolchain] {
    registry::TOOLCHAINS
}

/// Every registered driver, toolchain by toolchain.
pub fn drivers() -> impl Iterator<Item = &'static Driver> {
    toolchains().iter().flat_map(|toolchain| toolchain.drivers)
}

/// The row for a driver's exact, case-sensitive name. Each caller extracts the
/// name from its own program path.
pub fn driver(name: &str) -> Option<&'static Driver> {
    driver_in(toolchains(), name)
}

/// [`driver`] over the given list.
pub fn driver_in(list: &'static [&'static Toolchain], name: &str) -> Option<&'static Driver> {
    list.iter()
        .flat_map(|toolchain| toolchain.drivers)
        .find(|driver| driver.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAKEC: Driver = Driver {
        name: "fakec",
        real_env: "KACHE_REAL_FAKE",
        depth_env: "KACHE_FAKE_SHIM_DEPTH",
    };
    const OTHERC: Driver = Driver {
        name: "otherc",
        real_env: "KACHE_REAL_OTHER",
        depth_env: "KACHE_OTHER_SHIM_DEPTH",
    };
    static FAKE: &[&Toolchain] = &[
        &Toolchain {
            id: "fake",
            drivers: &[FAKEC],
        },
        &Toolchain {
            id: "other",
            drivers: &[OTHERC],
        },
    ];

    #[test]
    fn lookups_walk_the_list_they_are_given() {
        assert_eq!(driver_in(FAKE, "fakec"), Some(&FAKEC));
        assert_eq!(driver_in(FAKE, "otherc"), Some(&OTHERC));
        for name in ["fake", "other", "Fakec", "fakec.exe", ""] {
            assert_eq!(driver_in(FAKE, name), None, "{name:?}");
        }
        assert_eq!(driver_in(toolchains(), "fakec"), None);
        assert_eq!(driver("fakec"), None);
    }

    #[test]
    fn driver_names_are_unique_across_toolchains() {
        let mut names: Vec<&str> = drivers().map(|driver| driver.name).collect();
        names.sort_unstable();
        let twice: Vec<&str> = names
            .windows(2)
            .filter(|pair| pair[0] == pair[1])
            .map(|pair| pair[0])
            .collect();
        assert!(twice.is_empty(), "driver names registered twice: {twice:?}");
    }

    #[test]
    fn the_real_registry_has_rows_and_drivers_walks_them_all() {
        assert!(!toolchains().is_empty());
        let listed: usize = toolchains()
            .iter()
            .map(|toolchain| toolchain.drivers.len())
            .sum();
        assert!(drivers().count() >= 1);
        assert_eq!(drivers().count(), listed);
    }

    #[test]
    fn the_farm_links_every_registered_driver() {
        for driver in drivers() {
            assert!(
                crate::farm::SHIM_NAMES.contains(&driver.name),
                "{} is a registered driver and farm::SHIM_NAMES does not link it",
                driver.name
            );
        }
    }
}
