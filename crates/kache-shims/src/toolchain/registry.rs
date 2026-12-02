//! The registered toolchains, one line each.

use super::{Toolchain, rust};

pub(super) const TOOLCHAINS: &[&Toolchain] = &[&rust::TOOLCHAIN];
