//! The key of a dynamic library a crate depends on: a proc macro, or a crate
//! built as a `dylib`. rustc runs or links that library's code, so its bytes
//! are part of every dependent's key. Some links also write bytes that change
//! on every run whatever the code, and keyed raw, a relinked proc macro would
//! re-key every crate that uses it. Such a library is keyed instead by its
//! content minus what a relink of the same code rewrites:
//!
//! - PE (`.dll`): link.exe writes the time on every link (and the
//!   `CheckSum`, which covers it), and a new PDB GUID or, over the last
//!   link's `.pdb`, a new PDB age ([`crate::pe_pdb::link_stamps`]).
//! - Mach-O (`.dylib`): under `-C incremental` rustc names its object files
//!   with a random suffix drawn per invocation (rust-lang/rust#139453). With
//!   debug info, ld64 records those paths in the debug map (`N_OSO` stabs),
//!   and the ad-hoc code signature hashes the pages that hold them
//!   ([`macho::link_stamps`]).
//! - ELF (`.so`): two links of the same code are byte-identical, with debug
//!   info and incremental compilation too, and the GNU build ID is a hash of
//!   the content. A `.so` keeps its whole-file hash. (Only
//!   `-C split-debuginfo=unpacked` puts the per-invocation `.dwo` names into
//!   `.debug_str`, which the link merges and reorders; that layout is not
//!   parsed, so it stays keyed by every byte.)
//!
//! Only bytes a parser has located are zeroed, so a change to the code still
//! changes the key, and a file that does not parse keeps its whole-file hash.

use std::path::Path;

mod macho;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use tests::fixture_dylib;

/// Whether `path` names a library in a format with link stamps: a `.dll` or
/// a `.dylib`. Any other extern is keyed by its bytes without a second read.
pub(crate) fn may_have_link_stamps(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("dll") || ext.eq_ignore_ascii_case("dylib"))
}

/// A digest of `image` with the bytes its link rewrote zeroed in place, so
/// two links of the same code agree. `None` for anything but a well-formed
/// PE or Mach-O image, which the caller keys by its bytes as they are.
pub(crate) fn unstamped_digest(image: &mut [u8]) -> Option<String> {
    let stamps = crate::pe_pdb::link_stamps(image)
        .ok()?
        .or_else(|| macho::link_stamps(image).ok())?;
    for stamp in stamps {
        image.get_mut(stamp)?.fill(0);
    }
    let mut digest = blake3::Hasher::new();
    digest.update(b"extern-unstamped-v1\0");
    digest.update(image);
    Some(digest.finalize().to_hex().to_string())
}
