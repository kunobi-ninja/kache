//! The registered toolchains, one line each.

use super::{Toolchain, go, rust};

pub(super) const TOOLCHAINS: &[&Toolchain] = &[&rust::TOOLCHAIN, &go::TOOLCHAIN];
