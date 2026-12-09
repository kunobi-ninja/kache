//! The fixed header of a thin Mach-O image, shared by the parsers that walk
//! its load commands.

use anyhow::{Result, bail};

/// Reads a 32-bit field in the image's byte order.
pub(crate) type Word = fn(&[u8]) -> u32;

/// The header size of a thin Mach-O image and how to read its fields.
pub(crate) fn layout(bytes: &[u8]) -> Result<(usize, Word)> {
    let little = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap());
    let big = |bytes: &[u8]| u32::from_be_bytes(bytes.try_into().unwrap());
    match bytes.get(..4) {
        Some([0xce, 0xfa, 0xed, 0xfe]) => Ok((28, little)),
        Some([0xcf, 0xfa, 0xed, 0xfe]) => Ok((32, little)),
        Some([0xfe, 0xed, 0xfa, 0xce]) => Ok((28, big)),
        Some([0xfe, 0xed, 0xfa, 0xcf]) => Ok((32, big)),
        _ => bail!("unsupported Mach-O header (including universal binaries)"),
    }
}
