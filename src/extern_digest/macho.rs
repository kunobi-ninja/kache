//! The bytes of a Mach-O dylib that differ between two links of the same
//! code.

use crate::macho_header::layout;
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use std::ops::Range;

const MH_DYLIB: u32 = 6;
const LC_SEGMENT: u32 = 0x1;
const LC_SYMTAB: u32 = 0x2;
const LC_UUID: u32 = 0x1b;
const LC_SEGMENT_64: u32 = 0x19;
const LC_CODE_SIGNATURE: u32 = 0x1d;
/// The stab naming an object file of the debug map.
const N_OSO: u8 = 0x66;
/// The segment that holds the symbol table, the strings and the signature.
const LINKEDIT: &[u8; 16] = b"__LINKEDIT\0\0\0\0\0\0";

/// For each `N_OSO` stab, its name (the object file's path, which carries
/// rustc's per-invocation suffix under `-C incremental`) and its value (the
/// object's modification time, which rustc's `ZERO_AR_DATE` keeps zero);
/// the code signature, whose page hashes cover those names; and `LC_UUID`.
/// ld64 derives the UUID from the content without the debug map, so it
/// stays the same, but it only names the image for a debugger and another
/// linker may hash the stabs in. The stabs' lengths and every other byte
/// stay keyed.
///
/// An error for a universal binary, a file that is not a dylib, load
/// commands or a symbol table that do not hold together, a code signature
/// that does not end the image as ld64 writes it, or a symbol table, string
/// table or signature that starts inside the file range of a segment other
/// than `__LINKEDIT`, so no byte a segment maps as code or data is zeroed.
pub(super) fn link_stamps(image: &[u8]) -> Result<Vec<Range<usize>>> {
    let (header, word) = layout(image)?;
    let at = |bytes: &[u8], offset: usize| word(&bytes[offset..offset + 4]) as usize;
    // A 64-bit field, in the byte order `word` reads.
    let little = word(&[1, 0, 0, 0]) == 1;
    let wide = |bytes: &[u8], offset: usize| {
        let field = bytes[offset..offset + 8].try_into().unwrap();
        if little {
            u64::from_le_bytes(field)
        } else {
            u64::from_be_bytes(field)
        }
    };
    let fixed = bytes_at(image, 0, header)?;
    ensure!(
        at(fixed, 12) == MH_DYLIB as usize,
        "Mach-O image is not a dylib"
    );
    let commands = bytes_at(image, header, at(fixed, 20))?;
    let mut stamps = Vec::new();
    let mut symtab = None;
    let mut signature = None;
    // Where the file bytes of every segment but `__LINKEDIT` end.
    let mut mapped_end = (header + commands.len()) as u64;
    let mut offset = 0;
    for _ in 0..at(fixed, 16) {
        let length = at(bytes_at(commands, offset, 8)?, 4);
        ensure!(length >= 8, "invalid Mach-O command size");
        let command = bytes_at(commands, offset, length)?;
        match at(command, 0) as u32 {
            LC_UUID => {
                ensure!(length == 24, "invalid LC_UUID command");
                stamps.push(header + offset + 8..header + offset + 24);
            }
            LC_CODE_SIGNATURE => {
                ensure!(length == 16, "invalid LC_CODE_SIGNATURE command");
                let (data, size) = (at(command, 8), at(command, 12));
                bytes_at(image, data, size)?;
                ensure!(
                    data + size == image.len(),
                    "Mach-O code signature does not end the image"
                );
                signature = Some(data..data + size);
            }
            LC_SYMTAB => {
                ensure!(
                    length == 24 && symtab.is_none(),
                    "invalid or repeated LC_SYMTAB command"
                );
                symtab = Some([8, 12, 16, 20].map(|field| at(command, field)));
            }
            kind @ (LC_SEGMENT | LC_SEGMENT_64) => {
                // The fixed fields first, so a short command is an error
                // rather than a read past its end.
                let wide_segment = kind == LC_SEGMENT_64;
                ensure!(
                    length >= if wide_segment { 72 } else { 56 },
                    "invalid Mach-O segment command"
                );
                let (file_offset, file_size) = if wide_segment {
                    (wide(command, 40), wide(command, 48))
                } else {
                    (at(command, 32) as u64, at(command, 36) as u64)
                };
                if command[8..24] != LINKEDIT[..] && file_size > 0 {
                    let end = file_offset
                        .checked_add(file_size)
                        .context("Mach-O segment overflows")?;
                    mapped_end = mapped_end.max(end);
                }
            }
            _ => {}
        }
        offset += length;
    }
    ensure!(offset == commands.len(), "unparsed Mach-O load commands");
    let outside_segments = |start: usize| start as u64 >= mapped_end;
    let tables_end = signature.as_ref().map_or(image.len(), |sig| sig.start);
    if let Some(signature) = signature {
        ensure!(
            outside_segments(signature.start),
            "Mach-O code signature is inside a segment"
        );
        stamps.push(signature);
    }
    let Some([symbols_at, count, strings_at, strings_len]) = symtab else {
        return Ok(stamps);
    };
    ensure!(
        outside_segments(symbols_at) && outside_segments(strings_at),
        "Mach-O symbol table is inside a segment"
    );
    let entry = if header == 32 { 16 } else { 12 };
    let symbols = bytes_at(
        image,
        symbols_at,
        count
            .checked_mul(entry)
            .context("Mach-O symbol count overflows")?,
    )?;
    let strings = bytes_at(image, strings_at, strings_len)?;
    ensure!(
        symbols_at + symbols.len() <= strings_at && strings_at + strings.len() <= tables_end,
        "overlapping Mach-O link tables"
    );
    let mut object_names = BTreeMap::new();
    for (index, symbol) in symbols.chunks_exact(entry).enumerate() {
        if symbol[4] != N_OSO {
            continue;
        }
        let symbol_at = symbols_at + index * entry;
        stamps.push(symbol_at + 8..symbol_at + entry);
        let name = at(symbol, 0);
        let len = strings
            .get(name..)
            .and_then(|rest| memchr::memchr(0, rest))
            .context("N_OSO name is outside the string table or unterminated")?;
        // Mach-O strings can share suffixes. Index the whole string so
        // neither a longer symbol name nor its suffix can be masked.
        let start = memchr::memrchr(0, &strings[..name]).map_or(0, |nul| nul + 1);
        object_names.insert(start, name + len);
        stamps.push(strings_at + name..strings_at + name + len);
    }
    for symbol in symbols.chunks_exact(entry) {
        if symbol[4] == N_OSO {
            continue;
        }
        // N_INDR uses n_value as a second string index.
        ensure!(symbol[4] & 0xee != 0x0a, "indirect Mach-O symbol");
        let name = at(symbol, 0);
        if let Some((_, &end)) = object_names.range(..=name).next_back() {
            ensure!(name >= end, "Mach-O symbol aliases an object path");
        }
    }
    Ok(stamps)
}

/// `len` bytes of `bytes` at `at`, or an error naming the overrun.
fn bytes_at(bytes: &[u8], at: usize, len: usize) -> Result<&[u8]> {
    at.checked_add(len)
        .and_then(|end| bytes.get(at..end))
        .with_context(|| format!("{len} bytes at offset {at} overrun {}", bytes.len()))
}
