//! Conservative structural hashing of linked `static=` native archives.
//!
//! rustc bundles a `-l static=NAME` archive INTO its output, so kache folds the
//! archive's content into the cache key to catch an in-place rebuild — same
//! name, same path, different bytes (kunobi-ninja/kache#421). Hashing the whole
//! `.a` file catches that byte change, but is NOT portable across build directories: the
//! `cc` crate names each archive member with a hash derived from the absolute
//! build path (e.g. `cafca65b3467684e-quickjs.o` in one checkout vs
//! `4af22b2a007cb61a-quickjs.o` in another), while the object member CONTENT is
//! byte-identical. The whole-file hash therefore diverges across clones / CI
//! machines even when the linked content is identical (kunobi-ninja/kache#471),
//! cross-clone-missing the lib and everything downstream of it.
//!
//! [`portable_static_archive_identity`] hashes the archive's link-relevant content
//! for the two `ar` flavors rustc links on kache's Unix targets: GNU / SysV
//! (Linux) and BSD / Darwin (macOS, #691). It deliberately retains every
//! effective member name. Linkers can observe `archive(member)` through order
//! files, map files, diagnostics, and target-specific relocation handling, and
//! rustc preserves those names when bundling a native archive into an rlib.
//! Ignoring path-derived `cc` member prefixes would therefore permit a false
//! hit. Anything not proven safe returns `None`; the caller hashes a regular archive
//! as raw bytes or refuses a thin archive.
//!
//! ## What is hashed (GNU archives)
//! - every object's exact header name token and DATA bytes, length-framed,
//!   **in archive order**
//!   (member order can be link-significant — duplicate symbols, `--whole-archive`
//!   — so it is never sorted);
//! - the symbol-table member (`/`, `/SYM64/`) DATA **as-is**. For GNU, member
//!   names live in the `//` long-name table (fixed-width `cc` name hashes keep
//!   that table the same SIZE across clones), so member-header offsets — and
//!   thus the symbol table's bytes — are already identical across clones. Hashing
//!   it raw is therefore portable AND keeps a stale/crafted symbol table from
//!   colliding with one that links differently (it is NOT dropped);
//! - each member's date field. GNU `ar` fills a header with spaces and then
//!   prints the fields it sets. It always prints the date (and uid, gid, mode)
//!   for the `/` and `/SYM64/` symbol tables and for object members, but sets
//!   only the name and size of the `//` long-name table. Only that header may
//!   have a blank date, and blank hashes as its own token, never as `0`. A
//!   blank date anywhere else, a blank size, or any non-decimal date falls
//!   back.
//!
//! The `//` long-name table is hashed byte-for-byte, and each `/N` reference is
//! validated against it. The parser also enforces the canonical GNU layout —
//! at most one symbol table as the first member, at most one `//` table
//! immediately after — and falls back on anything else (e.g. COFF `.lib`'s two
//! `/` linker members).
//! Object payloads must be structurally valid ELF relocatable objects without
//! recognized embedded LTO/offload section names or types, or pass the same
//! fail-closed Mach-O gate as BSD members. Raw/wrapped LLVM bitcode and unknown
//! payloads use the raw-byte fallback.
//!
//! ## What is hashed (BSD / Darwin archives, #691)
//! macOS `ar` stores long member names INLINE: a `#1/N` header name puts the
//! (NUL-padded) name in the first N bytes of the member's data area, and the
//! header size INCLUDES those bytes. The path-derived `cc` name therefore
//! lives inside the member data itself. The exact stored name bytes (including
//! encoding/padding), parsed timestamp, and object DATA are all hashed.
//! - structurally valid ELF relocatable objects, through the same gate as GNU
//!   members. BSD `ar` (macOS `ar`, `llvm-ar --format=bsd`) also packs ELF
//!   objects, and some crates ship such archives prebuilt: `cortex-m` 0.7
//!   copies `bin/<target>.a` (a `#1/` name, no ranlib, one ELF object) into
//!   `OUT_DIR` and links it as `static=cortex-m`. An ELF link records no
//!   `archive(member)` path, so the content digest is as portable here as in
//!   the GNU arm;
//! - structurally valid, known Mach-O `MH_OBJECT` files without STABS
//!   or embedded compiler bitcode/LTO. DWARF (`__DWARF,__debug_*` /
//!   `__apple_*`, S_ATTR_DEBUG) is hashed like any other member bytes, so a
//!   path a compiler left in `DW_AT_comp_dir` is identity-bearing, never a
//!   false hit. Darwin's linker records `archive(member)` (and archive-member
//!   time) in `N_OSO` debug-map entries for such members. Once rustc bundles
//!   the archive into an rlib, a later cached debug link names
//!   `<rlib>(member)` under `--out-dir`, which the ld64 `-oso_prefix` kache
//!   injects there (`compiler/rustc.rs`) makes relative, as for the
//!   debug-bearing Rust objects every dev-profile rlib carries. An
//!   invocation that links the archive directly records the archive's own
//!   absolute path, which that `--out-dir` prefix does not strip, so
//!   [`ArchiveIdentity::macho_dwarf_members`] lets the caller keep the
//!   path-bound fallback there. Unsupported, malformed, STABS, bitcode, and
//!   ARM64_32 objects use the raw-byte fallback;
//! - the ranlib member (`__.SYMDEF[ SORTED]` / `__.SYMDEF_64[ SORTED]`) DATA
//!   **as-is**, tagged with its trimmed name: `_64` reads the same bytes with
//!   a different word width and ` SORTED` changes the lookup contract, so the
//!   variants must never collide (the `/` vs `/SYM64/` reasoning). Measured on
//!   rquickjs-sys across two checkouts, the ranlib payload is byte-identical
//!   (fixed-width `cc` names keep every stored offset equal), so hashing it
//!   raw is portable AND keeps a stale/crafted ranlib from colliding with one
//!   that links differently — the GNU symtab treatment, not `//`'s.
//!
//! ## What is ignored
//! UID, GID, and mode header spellings. GNU/Apple linkers do not consume them,
//! and rustc normalizes them when rebuilding an rlib. Member names, timestamps,
//! sizes, contents, order, and symbol tables remain identity-bearing.
//!
//! ## Formats without a structural digest (`None`)
//! Thin archives (`!<thin>`), Windows COFF `.lib`, GNU/BSD mixed layouts,
//! STABS-bearing Mach-O, compiler bitcode/LTO, ARM64_32, unknown object formats,
//! and anything malformed. Thin archives are made uncacheable because their
//! external member bytes are absent from the container. For a regular archive
//! an rlib-only compile keys the file name and exact bytes. Linking units
//! also key the lexical absolute path.
//!
//! A unit that links a recognized MSVC library, or a metadata-only compile
//! that names one, keys it with [`portable_coff_archive_digest`] instead, and
//! an rlib that unpacks one uses that digest for its certified loose variant:
//! the library is hashed by structure, without the directory it was built in, so
//! the same library built in another build directory keys the same.
//!
//! Explicit Windows DEFAULTLIB inputs use a separate closed-container check,
//! [`validate_closed_windows_runtime_archive`], while retaining their raw file
//! digest. That check does not change structural hashing or header-only readers.

use crate::checked_regions::checked_file_region;

const AR_MAGIC: &[u8; 8] = b"!<arch>\n";
const AR_HEADER_LEN: usize = 60;
/// Domain tags so these schemes can never collide with the path-bound fallback,
/// with each other, or with any other key input. Bump
/// the trailing version if a hashed-content definition ever changes (also bump
/// `CACHE_KEY_VERSION`).
const GNU_DOMAIN: &[u8] = b"kache.native-ar.gnu.member-identity.v2\0";
const BSD_DOMAIN: &[u8] = b"kache.native-ar.bsd.member-identity.v2\0";

/// Structural identity hash of a GNU or BSD `ar` static archive, or `None` to
/// signal the caller should use its path-bound fallback. See the module docs.
///
/// GNU is tried first because an archive with only plain short names and no
/// reserved members can parse under both arms. A BSD-parsed archive deliberately
/// NEVER hashes equal to a
/// GNU-parsed one (distinct domain + textual prefix), even for identical
/// member contents: rustc bundles the archive BYTES into its output, so the
/// format difference IS an output difference — and the two arms frame
/// different symbol-table semantics.
pub fn portable_static_archive_identity(bytes: &[u8]) -> Option<ArchiveIdentity> {
    gnu_archive_identity(bytes).or_else(|| bsd_archive_identity(bytes))
}

/// A structural archive digest, plus whether any member makes that digest
/// unsafe to share when the caller links the archive itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveIdentity {
    /// Domain-tagged digest (`gnu-ar-v2:` / `bsd-ar-v2:`).
    pub digest: String,
    /// Some Mach-O member carries DWARF. ld64 names such a member
    /// `archive-path(member)` in the `N_OSO` debug map of a binary that links
    /// the archive directly (see the module docs).
    pub macho_dwarf_members: bool,
}

#[cfg(test)]
pub fn portable_static_archive_hash(bytes: &[u8]) -> Option<String> {
    portable_static_archive_identity(bytes).map(|identity| identity.digest)
}

#[cfg(test)]
fn gnu_archive_hash(bytes: &[u8]) -> Option<String> {
    gnu_archive_identity(bytes).map(|identity| identity.digest)
}

#[cfg(test)]
fn bsd_archive_hash(bytes: &[u8]) -> Option<String> {
    bsd_archive_identity(bytes).map(|identity| identity.digest)
}

/// The GNU / SysV arm. See "What is hashed (GNU archives)" in the module docs.
fn gnu_archive_identity(bytes: &[u8]) -> Option<ArchiveIdentity> {
    // `!<thin>\n` and non-archives fail this check -> fallback.
    if bytes.len() < AR_MAGIC.len() || &bytes[..AR_MAGIC.len()] != AR_MAGIC {
        return None;
    }

    let mut hasher = blake3::Hasher::new();
    hasher.update(GNU_DOMAIN);
    let mut pos = AR_MAGIC.len();
    let mut member_index: usize = 0;
    let mut seen_symtab = false;
    let mut longnames: Option<&[u8]> = None;
    let mut object_members: u64 = 0;
    let mut macho_dwarf_members = false;

    while pos < bytes.len() {
        let header = bytes.get(pos..pos.checked_add(AR_HEADER_LEN)?)?;
        // Header terminator must be "`\n" — a strict gate against misalignment.
        if &header[58..60] != b"`\n" {
            return None;
        }
        let name = ar_name(&header[0..16])?;
        let mtime = parse_ar_timestamp(&header[16..28])?;
        let size = parse_ar_decimal(&header[48..58])?;

        let data_start = pos + AR_HEADER_LEN;
        let data_end = data_start.checked_add(size)?;
        let data = bytes.get(data_start..data_end)?;

        // BSD/macOS/Darwin64 markers -> not a GNU archive -> hand off to the
        // BSD arm (never guess within this one). `__.SYMDEF_64 SORTED`
        // (19 chars) cannot fit the 16-byte name field — such Darwin64
        // archives use the `#1/` extended-name encoding, also handed off here
        // — so it is not listed.
        if name.starts_with("#1/")
            || name == "__.SYMDEF"
            || name == "__.SYMDEF SORTED"
            || name == "__.SYMDEF_64"
        {
            return None;
        }

        let kind = classify(name);
        match mtime {
            ArTimestamp::Decimal(mtime) => {
                hasher.update(b"mtime\0");
                hasher.update(&(mtime as u64).to_le_bytes());
            }
            // GNU `ar` leaves the date blank only on the `//` long-name
            // table header. A distinct token keeps blank from hashing as 0.
            ArTimestamp::Blank if matches!(kind, Member::LongNameTable) => {
                hasher.update(b"mtime-blank\0");
            }
            ArTimestamp::Blank => return None,
        }

        match kind {
            Member::SymbolTable => {
                // A GNU symbol table is the FIRST member, and there is exactly
                // one. A symtab anywhere else — notably COFF `.lib`'s SECOND `/`
                // linker member — means this is not a plain GNU archive; fall
                // back rather than impose GNU offset semantics on it.
                if seen_symtab || member_index != 0 {
                    return None;
                }
                seen_symtab = true;
                // `/` (32-bit) and `/SYM64/` (64-bit) armaps use DIFFERENT count/
                // offset word widths, so identical bytes mean different things to
                // the linker — tag them distinctly so they can never collide
                // (codex review #471).
                let tag: &[u8] = if name == "/SYM64/" {
                    b"symtab64\0"
                } else {
                    b"symtab32\0"
                };
                hasher.update(tag);
                hasher.update(&(data.len() as u64).to_le_bytes());
                hasher.update(data);
            }
            Member::LongNameTable => {
                // The complete table plus each object's raw `/N` token commits
                // the effective member-name mapping. It appears once, right
                // after the optional symbol table.
                let allowed = usize::from(seen_symtab);
                // `member_index == allowed` also proves this is the first
                // long-name table: after one is consumed, every later member
                // index is greater than the only allowed slot.
                if member_index != allowed {
                    return None;
                }
                longnames = Some(data);
                hasher.update(b"longnames\0");
                hasher.update(&(data.len() as u64).to_le_bytes());
                hasher.update(data);
            }
            Member::Object => {
                if let Some(offset) = name.strip_prefix('/') {
                    let table = longnames?;
                    let offset = parse_ar_decimal(offset.as_bytes())?;
                    if offset != 0 && table.get(offset - 1) != Some(&b'\n') {
                        return None;
                    }
                    let entry = table.get(offset..)?;
                    let terminator = entry.windows(2).position(|bytes| bytes == b"/\n")?;
                    if terminator == 0 {
                        return None;
                    }
                } else if !name.ends_with('/') {
                    return None;
                }
                // GNU archives can carry ELF, Mach-O, raw bitcode, or arbitrary
                // payloads. A path-independent digest is safe only after the
                // member has passed a bounded object-format gate: raw/wrapped
                // bitcode uses archive-path-derived LTO identifiers, and an
                // unknown format may have equally path-sensitive semantics.
                let dwarf = if has_macho_magic(data) {
                    parse_known_no_debug_macho_object(data)?
                } else if is_known_elf_relocatable_object(data) {
                    false
                } else {
                    return None;
                };
                if dwarf {
                    macho_dwarf_members = true;
                }
                hasher.update(b"member\0");
                hasher.update(&(name.len() as u64).to_le_bytes());
                hasher.update(name.as_bytes());
                hasher.update(&(data.len() as u64).to_le_bytes());
                hasher.update(data);
                object_members += 1;
            }
        }

        // ar members are padded to an even offset with a single '\n'.
        pos = data_end.checked_add(size & 1)?;
        member_index += 1;
    }

    // Exact consumption: trailing bytes mean we misparsed -> fallback.
    if pos != bytes.len() {
        return None;
    }
    // An archive with no object members is degenerate; be conservative.
    if object_members == 0 {
        return None;
    }
    // Tagged so a portable digest can never even textually collide with the
    // plain-hex whole-file fallback (no reliance on blake3 collision resistance).
    Some(ArchiveIdentity {
        digest: format!("gnu-ar-v2:{}", hasher.finalize().to_hex()),
        macho_dwarf_members,
    })
}

/// The BSD / Darwin arm (#691). See "What is hashed (BSD / Darwin archives)"
/// in the module docs. Strictness mirrors [`gnu_archive_identity`]: any GNU
/// reserved name shape means a mixed/foreign layout -> `None`, never a guess;
/// the ranlib member may only be the first member and appear at most once
/// (where Darwin `ranlib` always writes it).
fn bsd_archive_identity(bytes: &[u8]) -> Option<ArchiveIdentity> {
    if !bytes.starts_with(AR_MAGIC) {
        return None;
    }

    let mut hasher = blake3::Hasher::new();
    hasher.update(BSD_DOMAIN);
    let mut pos = AR_MAGIC.len();
    let mut member_index: usize = 0;
    let mut seen_symdef = false;
    let mut object_members: u64 = 0;
    let mut macho_dwarf_members = false;

    while pos < bytes.len() {
        let header = bytes.get(pos..pos.checked_add(AR_HEADER_LEN)?)?;
        // Header terminator must be "`\n" — a strict gate against misalignment.
        if &header[58..60] != b"`\n" {
            return None;
        }
        let field = ar_name(&header[0..16])?;
        let mtime = parse_ar_decimal(&header[16..28])?;
        let size = parse_ar_decimal(&header[48..58])?;

        let data_start = pos + AR_HEADER_LEN;
        let data_end = data_start.checked_add(size)?;
        let data = bytes.get(data_start..data_end)?;

        // GNU reserved shapes (`/` symtab, `/SYM64/`, `//` long names, `/N`
        // name refs, `name/` short names) -> not a BSD archive -> fallback.
        if field.starts_with('/') || field.ends_with('/') {
            return None;
        }

        // `#1/N` extended name: the first N bytes of the data area are the
        // (NUL-padded) member name, and the header size INCLUDES them. Trim
        // the padding for classification only; `N` itself is folded below.
        let (name, stored_name, inline_len, name_encoding): (&str, &[u8], usize, &[u8]) =
            match field.strip_prefix("#1/") {
                Some(digits) => {
                    let n = parse_ar_decimal(digits.as_bytes())?;
                    let raw = data.get(..n)?;
                    let end = raw.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
                    let name = std::str::from_utf8(&raw[..end]).ok()?;
                    (name, raw, n, b"inline\0")
                }
                None => (field, &header[0..16], 0, b"short\0"),
            };
        let content = &data[inline_len..];

        hasher.update(b"name\0");
        hasher.update(name_encoding);
        hasher.update(&(stored_name.len() as u64).to_le_bytes());
        hasher.update(stored_name);
        hasher.update(&(mtime as u64).to_le_bytes());

        if is_bsd_symdef(name) {
            // Darwin `ranlib` writes the symbol table as the FIRST member,
            // exactly once — anything else is not a plain Darwin archive;
            // fall back (mirror the GNU symtab strictness).
            if seen_symdef || member_index != 0 {
                return None;
            }
            seen_symdef = true;
            // Tag with the trimmed variant name: `_64` reads identical bytes
            // with a different word width and ` SORTED` changes the lookup
            // contract, so no two variants may collide (the GNU symtab32/
            // symtab64 reasoning). The payload is hashed AS-IS, like the GNU
            // symtab: its stored member offsets converge across clones (the
            // fixed-width `cc` names keep every inline-name length equal —
            // measured byte-identical on rquickjs-sys across checkouts), and
            // hashing it raw keeps a stale/crafted ranlib from colliding with
            // one that links differently (it is NOT dropped, and NOT reduced
            // to its length).
            hasher.update(b"symdef\0");
            hasher.update(&(name.len() as u64).to_le_bytes());
            hasher.update(name.as_bytes());
            hasher.update(&(inline_len as u64).to_le_bytes());
            hasher.update(&(content.len() as u64).to_le_bytes());
            hasher.update(content);
        } else {
            // ld64 writes an N_OSO debug-map entry containing
            // `archive(member)` (and the member timestamp) for debug-bearing
            // Mach-O objects. The exact stored name and timestamp are
            // committed above. The record's path half is checkout-independent
            // only once rustc bundles the archive into an rlib, so DWARF
            // members are reported and the caller keeps the path-bound digest
            // for an invocation that links the archive itself (see the module
            // docs). Hashing the content is safe only after a bounded,
            // fail-closed Mach-O inspection proves this is a known MH_OBJECT
            // without STABS or bitcode. An ELF member passes the GNU arm's
            // relocatable-object gate instead; anything else falls back.
            let dwarf = if has_macho_magic(content) {
                parse_known_no_debug_macho_object(content)?
            } else if is_known_elf_relocatable_object(content) {
                false
            } else {
                return None;
            };
            if dwarf {
                macho_dwarf_members = true;
            }
            // The exact stored name was committed above; frame the object
            // content separately so no concatenation ambiguity is possible.
            hasher.update(b"member\0");
            hasher.update(&(inline_len as u64).to_le_bytes());
            hasher.update(&(content.len() as u64).to_le_bytes());
            hasher.update(content);
            object_members += 1;
        }

        // ar members are padded to an even offset with a single '\n'.
        pos = data_end.checked_add(size & 1)?;
        member_index += 1;
    }

    // Exact consumption: trailing bytes mean we misparsed -> fallback.
    if pos != bytes.len() {
        return None;
    }
    // An archive with no object members is degenerate; be conservative.
    if object_members == 0 {
        return None;
    }
    // Tagged so a portable digest can never even textually collide with the
    // whole-file fallback or the GNU scheme.
    Some(ArchiveIdentity {
        digest: format!("bsd-ar-v2:{}", hasher.finalize().to_hex()),
        macho_dwarf_members,
    })
}

/// One member of an `ar` archive, as [`members`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveMember {
    /// The member name (see [`member_names`]).
    pub name: String,
    /// The member is a COFF short import object, the stub an import library
    /// holds for one DLL export. Its data starts with [`SHORT_IMPORT_SIGNATURE`].
    pub short_import: bool,
}

/// The first four bytes of a COFF short import object: `Sig1` 0 and `Sig2`
/// 0xFFFF, little-endian.
const SHORT_IMPORT_SIGNATURE: [u8; 4] = [0x00, 0x00, 0xFF, 0xFF];

/// The closed COFF subset for explicit Windows DEFAULTLIB inputs.
/// Every indexed member must be embedded, recognized COFF, and free of linker
/// directives or external CodeView type inputs. An index may not point at an
/// unchecked nested member header. Other archive users retain their existing
/// readers and policy. BSD and GNU64 containers stay outside this subset.
pub(crate) fn validate_closed_windows_runtime_archive(bytes: &[u8]) -> Option<()> {
    visit_coff_archive(bytes, validate_closed_coff_member, |_| Some(())).map(|_| ())
}

/// Digest of an MSVC archive with both linker indexes. The only bytes omitted
/// are the twelve date bytes of each ar header. In particular, timestamps
/// inside a COFF object, symbol tables, filenames and padding remain keyed.
/// An rlib can use this digest after the bundle audit proves that it copied
/// loose objects or contains only rustc output.
pub(crate) fn loose_coff_digest(bytes: &[u8]) -> Option<blake3::Hash> {
    let mut hasher = blake3::Hasher::new();
    let mut from = 0;
    let indexes = visit_coff_archive(
        bytes,
        |object| {
            let header = object.get(..20)?;
            supported_runtime_coff_machine(u16::from_le_bytes([header[0], header[1]])).then_some(())
        },
        |start| {
            parse_ar_timestamp(&bytes[start + 16..start + 28])?;
            hasher.update(&bytes[from..start + 16]);
            from = start + 28;
            Some(())
        },
    )?;
    if indexes != 2 {
        return None;
    }
    hasher.update(&bytes[from..]);
    Some(hasher.finalize())
}

/// Domain tag of [`portable_coff_archive_digest`].
const COFF_DIR_FREE_DOMAIN: &[u8] = b"kache.native-ar.coff.dir-free.v1\0";
/// CodeView `S_OBJNAME`: the path of the object file, as the compiler wrote it.
const CV_S_OBJNAME: u16 = 0x1101;
/// CodeView `DEBUG_S_SYMBOLS` subsection.
const CV_DEBUG_S_SYMBOLS: u32 = 0xf1;
/// `CV_SIGNATURE_C13`, the first four bytes of a `.debug$S` section.
const CV_SIGNATURE_C13: [u8; 4] = [4, 0, 0, 0];
/// `IMAGE_SCN_LNK_NRELOC_OVFL`: the section's real relocation count is
/// stored in its first relocation.
const COFF_NRELOC_OVFL: u32 = 0x0100_0000;
/// `IMAGE_SYM_CLASS_STATIC`, the storage class of a section symbol.
const COFF_SYM_CLASS_STATIC: u8 = 3;

/// Digest of an MSVC library with both linker indexes that does not depend on
/// the directory it was built in (`archive_dir`).
///
/// `cc` builds each object beside the archive, and `cl`/`ml64` write the
/// object's absolute path into its `S_OBJNAME` CodeView record (older `cc`
/// also names members by that path). The directory's length then moves every
/// member, section and symbol-table offset after it. So this hashes what LINK
/// reads by structure rather than by position:
///
/// - each member's name, with `archive_dir` dropped from a name below it,
///   and its uid, gid and mode, but not its date (see [`loose_coff_digest`]);
/// - the linker indexes, with each member offset read as the member's ordinal;
/// - per object: machine, section and symbol counts, characteristics; each
///   section's name, addresses, counts, flags, contents and relocations; the
///   symbol and string tables. Not its `TimeDateStamp` (wall-clock time, or
///   under `/Brepro` a hash over the object including `S_OBJNAME`), which
///   LINK does not copy into an image, nor any file offset.
///
/// In a `.debug$S` section with an `S_OBJNAME` below `archive_dir`, the
/// directory is dropped from that path, the section is read as its CodeView
/// subsections and records, so their lengths and padding are not hashed, and
/// each relocation is placed by record rather than by offset. The `.chks64`
/// entry of such a section and the length and checksum its section symbol
/// carries are computed from those bytes and are left out too. A `.debug$S`
/// that does not parse is hashed as it is. A path anywhere else (a string in
/// `.rdata`, another debug record) and a name below another directory stay
/// keyed, so a library built from the same inputs in another build directory
/// keys the same and any other change keys differently. The short import
/// members of an import library carry no path and are hashed as they are.
pub(crate) fn portable_coff_archive_digest(
    bytes: &[u8],
    archive_dir: &[u8],
) -> Option<blake3::Hash> {
    let archive_dir = strip_verbatim_prefix(archive_dir);
    if archive_dir.is_empty() {
        return None;
    }
    let mut headers = Vec::new();
    let indexes = visit_coff_archive(
        bytes,
        |object| {
            // An import library's short import members name a symbol and
            // its DLL; no path of the build is in them.
            if object.starts_with(&SHORT_IMPORT_SIGNATURE) {
                return validate_closed_coff_member(object);
            }
            let header = object.get(..20)?;
            supported_runtime_coff_machine(u16::from_le_bytes([header[0], header[1]])).then_some(())
        },
        |start| {
            parse_ar_timestamp(&bytes[start + 16..start + 28])?;
            headers.push(start);
            Some(())
        },
    )?;
    if indexes != 2 {
        return None;
    }
    // `visit_coff_archive` admitted this layout: both indexes, an optional
    // `//` table, then the objects, each index entry naming one of them.
    let member = |start: usize| -> Option<(&str, &[u8])> {
        let data = start + AR_HEADER_LEN;
        let size = parse_ar_decimal(&bytes[start + 48..start + 58])?;
        Some((
            ar_name(&bytes[start..start + 16])?,
            bytes.get(data..data + size)?,
        ))
    };
    // The two validated linker indexes never occupy object ordinals.
    let mut objects = Vec::new();
    let mut longnames: &[u8] = &[];
    for &start in headers.iter().skip(indexes) {
        match member(start)? {
            ("//", data) => longnames = data,
            _ => objects.push(start),
        }
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(COFF_DIR_FREE_DOMAIN);
    let mut index = 0;
    for start in headers {
        let (field, data) = member(start)?;
        hasher.update(&bytes[start + 28..start + 48]);
        match field {
            "/" => {
                hasher.update(b"I");
                hash_coff_index(&mut hasher, index, data, &objects)?;
                index += 1;
            }
            "//" => {
                hasher.update(b"L");
            }
            _ => {
                let short_import = data.starts_with(&SHORT_IMPORT_SIGNATURE);
                hasher.update(if short_import { b"S" } else { b"O" });
                let name = match field.strip_prefix('/') {
                    Some(offset) => runtime_longname(longnames, offset)?,
                    None => field.strip_suffix('/').unwrap_or(field),
                };
                hash_dir_free_path(&mut hasher, name.as_bytes(), archive_dir);
                if short_import {
                    update_framed(&mut hasher, data);
                } else {
                    hash_coff_object(&mut hasher, data, archive_dir)?;
                }
            }
        }
    }
    Some(hasher.finalize())
}

/// `dir` without a Windows verbatim prefix, which the toolchain does not
/// write into the paths it records.
fn strip_verbatim_prefix(dir: &[u8]) -> &[u8] {
    dir.strip_prefix(br"\\?\").unwrap_or(dir)
}

/// The part of `path` below `dir`, comparing ASCII case and either
/// separator the way Windows resolves them; `None` unless `path` names an
/// entry below `dir`.
fn path_below<'a>(path: &'a [u8], dir: &[u8]) -> Option<&'a [u8]> {
    let fold = |byte: u8| match byte {
        b'/' => b'\\',
        other => other.to_ascii_lowercase(),
    };
    (path.len() > dir.len() + 1
        && fold(path[dir.len()]) == b'\\'
        && path.iter().zip(dir).all(|(a, b)| fold(*a) == fold(*b)))
    .then(|| &path[dir.len() + 1..])
}

/// Hash `path` with `dir` dropped when it names an entry below it, tagged so
/// a dropped directory never matches a path that was relative already.
fn hash_dir_free_path(hasher: &mut blake3::Hasher, path: &[u8], dir: &[u8]) {
    let (tag, path) = match path_below(path, dir) {
        Some(below) => (b"D", below),
        None => (b"P", path),
    };
    hasher.update(tag);
    update_framed(hasher, path);
}

fn update_framed(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

/// Hash linker index `which` (0: the big-endian first, 1: the second) with
/// each member offset replaced by the ordinal of the member it names.
fn hash_coff_index(
    hasher: &mut blake3::Hasher,
    which: usize,
    data: &[u8],
    objects: &[usize],
) -> Option<()> {
    let endian = if which == 0 {
        MachEndian::Big
    } else {
        MachEndian::Little
    };
    let count = runtime_archive_u32(data, 0, endian)?;
    let rest = 4_usize.checked_add(count.checked_mul(4)?)?;
    hasher.update(&(count as u64).to_le_bytes());
    for entry in 0..count {
        let offset = runtime_archive_u32(data, 4 + entry * 4, endian)?;
        let ordinal = objects.binary_search(&offset).ok()?;
        hasher.update(&(ordinal as u64).to_le_bytes());
    }
    update_framed(hasher, data.get(rest..)?);
    Some(())
}

/// One section of a COFF object, read through its header.
struct CoffSection<'a> {
    header: &'a [u8],
    contents: &'a [u8],
    relocations: &'a [u8],
    lines: &'a [u8],
    /// The digest of a `.debug$S` section `archive_dir` was dropped from.
    dir_free: Option<blake3::Hash>,
}

/// Hash a COFF object without its `TimeDateStamp`, its file offsets, or
/// `dir` in its `S_OBJNAME` records; see [`portable_coff_archive_digest`].
/// `None` for an object with an optional header, a relocation-count
/// overflow, or a header that points outside the object.
fn hash_coff_object(hasher: &mut blake3::Hasher, object: &[u8], dir: &[u8]) -> Option<()> {
    let le = MachEndian::Little;
    let count = usize::from(le.u16(object, 2)?);
    let symbols_at = runtime_archive_u32(object, 8, le)?;
    let symbol_count = runtime_archive_u32(object, 12, le)?;
    if le.u16(object, 16)? != 0 {
        return None;
    }
    let region = |at: usize, len: usize| -> Option<&[u8]> {
        if len == 0 {
            Some(&[])
        } else {
            object.get(at..at.checked_add(len)?)
        }
    };
    let mut sections = Vec::with_capacity(count);
    for index in 0..count {
        let header = object.get(20 + 40 * index..60 + 40 * index)?;
        let flags = le.u32(header, 36)?;
        if flags & COFF_NRELOC_OVFL != 0 {
            return None;
        }
        // A section name alone cannot establish that the linker can discard
        // the contents. Leave executable, code or writable bytes intact.
        const CODE_EXECUTE_OR_WRITE: u32 = 0xa000_0020;
        if (header[..8] == *b".debug$S" || header[..8] == *b".chks64\0")
            && flags & CODE_EXECUTE_OR_WRITE != 0
        {
            return None;
        }
        let size = runtime_archive_u32(header, 16, le)?;
        let raw_at = runtime_archive_u32(header, 20, le)?;
        let contents = if raw_at == 0 {
            &[][..]
        } else {
            region(raw_at, size)?
        };
        let relocations = region(
            runtime_archive_u32(header, 24, le)?,
            usize::from(le.u16(header, 32)?) * 10,
        )?;
        let lines = region(
            runtime_archive_u32(header, 28, le)?,
            usize::from(le.u16(header, 34)?) * 6,
        )?;
        let dir_free = (header[..8] == *b".debug$S")
            .then(|| dir_free_debug_section(contents, relocations, dir))
            .flatten();
        sections.push(CoffSection {
            header,
            contents,
            relocations,
            lines,
            dir_free,
        });
    }
    // Machine, section count, symbol count, characteristics.
    hasher.update(&object[..4]);
    hasher.update(&object[12..16]);
    hasher.update(&object[18..20]);
    for section in &sections {
        // Name, virtual size and address, relocation and line counts, flags.
        hasher.update(&section.header[..16]);
        hasher.update(&section.header[32..40]);
        if let Some(digest) = section.dir_free {
            hasher.update(b"D");
            hasher.update(digest.as_bytes());
        } else if section.header[..8] == *b".chks64\0" && section.contents.len() == 8 * count {
            hasher.update(b"C");
            let mut sums = section.contents.to_vec();
            for (entry, other) in sums.as_chunks_mut::<8>().0.iter_mut().zip(&sections) {
                if other.dir_free.is_some() {
                    entry.fill(0);
                }
            }
            update_framed(hasher, &sums);
            update_framed(hasher, section.relocations);
        } else {
            hasher.update(b"R");
            // An uninitialized section has a size but no contents.
            hasher.update(&section.header[16..20]);
            update_framed(hasher, section.contents);
            update_framed(hasher, section.relocations);
        }
        update_framed(hasher, section.lines);
    }
    if symbol_count == 0 && symbols_at == 0 {
        return Some(());
    }
    let table_end = symbols_at.checked_add(symbol_count.checked_mul(18)?)?;
    let mut table = object.get(symbols_at..table_end)?.to_vec();
    let strings = region(table_end, runtime_archive_u32(object, table_end, le)?)?;
    let mut symbol = 0;
    while symbol < symbol_count {
        let entry = &table[18 * symbol..18 * symbol + 18];
        let section = usize::try_from(i16::from_le_bytes([entry[12], entry[13]])).unwrap_or(0);
        let next = symbol.checked_add(1)?;
        let aux = usize::from(entry[17]);
        let defines_section = entry[16] == COFF_SYM_CLASS_STATIC
            && entry[8..12] == [0; 4]
            && aux > 0
            && next < symbol_count
            && section
                .checked_sub(1)
                .and_then(|index| sections.get(index))
                .is_some_and(|section| section.dir_free.is_some());
        if defines_section {
            // The section definition's length and checksum.
            let definition = 18 * next;
            table[definition..definition + 4].fill(0);
            table[definition + 8..definition + 12].fill(0);
        }
        symbol = next.checked_add(aux)?;
    }
    update_framed(hasher, &table);
    update_framed(hasher, strings);
    Some(())
}

/// The digest of a C13 `.debug$S` section with `dir` dropped from each
/// `S_OBJNAME` below it, read by subsection and record. `None` when no
/// path was dropped or the section does not parse, for the caller to hash it
/// as it is.
fn dir_free_debug_section(section: &[u8], relocations: &[u8], dir: &[u8]) -> Option<blake3::Hash> {
    let le = MachEndian::Little;
    if section.get(..4)? != CV_SIGNATURE_C13 {
        return None;
    }
    let mut hasher = blake3::Hasher::new();
    // The ranges relocations may point into, in section order. A dropped
    // path's record is not one of them.
    let mut spans = Vec::new();
    let mut dropped = false;
    let mut position = 4;
    while position < section.len() {
        let kind = le.u32(section, position)?;
        let start = position + 8;
        let end = start
            .checked_add(runtime_archive_u32(section, position + 4, le)?)
            .filter(|&end| end <= section.len())?;
        hasher.update(&kind.to_le_bytes());
        if kind == CV_DEBUG_S_SYMBOLS {
            let mut record = start;
            while record < end {
                let record_end = (record + 2)
                    .checked_add(usize::from(le.u16(section, record)?))
                    .filter(|&record_end| record_end <= end)?;
                let body = &section[record + 2..record_end];
                if let Some((name, rest)) = object_name_below(body, dir) {
                    dropped = true;
                    hasher.update(b"N");
                    hasher.update(&body[..6]);
                    update_framed(&mut hasher, name);
                    update_framed(&mut hasher, rest);
                } else {
                    hasher.update(b"S");
                    update_framed(&mut hasher, body);
                    spans.push((record, record_end));
                }
                record = record_end;
            }
            hasher.update(b"E");
        } else {
            update_framed(&mut hasher, &section[start..end]);
            spans.push((start, end));
        }
        let padded = end.next_multiple_of(4).min(section.len());
        if section[end..padded].iter().any(|&byte| byte != 0) {
            return None;
        }
        position = padded;
    }
    if !dropped {
        return None;
    }
    for relocation in relocations.as_chunks::<10>().0 {
        let offset = runtime_archive_u32(relocation, 0, le)?;
        let span = spans
            .iter()
            .position(|&(start, end)| (start..end).contains(&offset))?;
        hasher.update(&(span as u64).to_le_bytes());
        hasher.update(&((offset - spans[span].0) as u64).to_le_bytes());
        hasher.update(&relocation[4..]);
    }
    Some(hasher.finalize())
}

/// The path below `dir` of an `S_OBJNAME` record body (kind, signature,
/// NUL-terminated path), and what follows the path.
fn object_name_below<'a>(body: &'a [u8], dir: &[u8]) -> Option<(&'a [u8], &'a [u8])> {
    if MachEndian::Little.u16(body, 0)? != CV_S_OBJNAME {
        return None;
    }
    let path = body.get(6..)?;
    let end = path.iter().position(|&byte| byte == 0)?;
    Some((path_below(&path[..end], dir)?, &path[end..]))
}

fn visit_coff_archive(
    bytes: &[u8],
    validate_member: impl Fn(&[u8]) -> Option<()>,
    mut visit_header: impl FnMut(usize) -> Option<()>,
) -> Option<usize> {
    bytes.strip_prefix(AR_MAGIC)?;
    let mut pos = AR_MAGIC.len();
    let mut objects = Vec::new();
    let mut indexes: Vec<(RuntimeArchiveIndex, &[u8])> = Vec::new();
    let mut longnames = None;
    while pos < bytes.len() {
        let header = bytes.get(pos..pos.checked_add(AR_HEADER_LEN)?)?;
        if header.get(58..60)? != b"`\n" {
            return None;
        }
        let field = ar_name(&header[..16])?;
        let size = parse_ar_decimal(&header[48..58])?;
        let start = pos.checked_add(AR_HEADER_LEN)?;
        let end = start.checked_add(size)?;
        let data = bytes.get(start..end)?;
        visit_header(pos)?;
        if field == "//" {
            if longnames.is_some() || !objects.is_empty() {
                return None;
            }
            validate_runtime_longnames(data)?;
            longnames = Some(data);
        } else if field == "/" {
            if !objects.is_empty() || longnames.is_some() {
                return None;
            }
            let kind = match indexes.len() {
                0 => RuntimeArchiveIndex::Gnu32,
                1 => RuntimeArchiveIndex::CoffSecond,
                _ => return None,
            };
            indexes.push((kind, data));
        } else {
            if field.starts_with("#1/") {
                return None;
            }
            let name = if let Some(offset) = field.strip_prefix('/') {
                runtime_longname(longnames?, offset)?
            } else {
                field.strip_suffix('/').unwrap_or(field)
            };
            if name.is_empty() || is_bsd_symdef(name) {
                return None;
            }
            validate_member(data)?;
            objects.push(pos);
        }
        pos = if size & 1 == 0 {
            end
        } else {
            // Windows SDK COFF libraries use NUL padding; GNU ar uses newline.
            if !matches!(bytes.get(end), Some(0 | b'\n')) {
                return None;
            }
            end.checked_add(1)?
        };
    }
    if objects.is_empty() {
        return None;
    }
    let index_count = indexes.len();
    for (kind, data) in indexes {
        validate_runtime_archive_index(kind, data, &objects)?;
    }
    Some(index_count)
}

const MAX_RUNTIME_NAME_BYTES: usize = 256;

/// Bound each reference lookup, including GNU's two-byte `/\n` terminator.
fn runtime_archive_name(bytes: &[u8]) -> Option<&str> {
    let end = match bytes
        .iter()
        .take(MAX_RUNTIME_NAME_BYTES + 1)
        .position(|&byte| byte == 0 || byte == b'\n')
    {
        Some(end) => end,
        None if bytes.get(MAX_RUNTIME_NAME_BYTES..MAX_RUNTIME_NAME_BYTES + 2) == Some(b"/\n") => {
            return std::str::from_utf8(bytes.get(..MAX_RUNTIME_NAME_BYTES)?).ok();
        }
        None => return None,
    };
    let name = if bytes[end] == b'\n' {
        bytes.get(..end)?.strip_suffix(b"/")?
    } else {
        bytes.get(..end)?
    };
    if name.is_empty() {
        return None;
    }
    std::str::from_utf8(name).ok()
}

fn validate_runtime_longnames(bytes: &[u8]) -> Option<()> {
    let mut entries = bytes.split_inclusive(|&byte| byte == 0 || byte == b'\n');
    while let Some(entry) = entries.next() {
        // COFF librarians may pad their string table with NUL bytes, or
        // end it with a newline after the last NUL-terminated name, as the
        // prebuilt libraries in webview2-com-sys do.
        if entry == b"\0" || entry == b"\n" {
            return entries
                .all(|padding| padding == b"\0" || padding == b"\n")
                .then_some(());
        }
        runtime_archive_name(entry)?;
    }
    Some(())
}

fn runtime_longname<'a>(table: &'a [u8], offset: &str) -> Option<&'a str> {
    let offset = parse_ar_decimal(offset.as_bytes())?;
    if offset != 0 && !matches!(table.get(offset.checked_sub(1)?), Some(0 | b'\n')) {
        return None;
    }
    runtime_archive_name(table.get(offset..)?)
}

#[derive(Clone, Copy)]
enum RuntimeArchiveIndex {
    Gnu32,
    CoffSecond,
}

fn runtime_archive_u32(bytes: &[u8], offset: usize, endian: MachEndian) -> Option<usize> {
    usize::try_from(endian.u32(bytes, offset)?).ok()
}

fn runtime_index_names(mut bytes: &[u8], count: usize) -> Option<()> {
    for _ in 0..count {
        let end = bytes.iter().position(|&byte| byte == 0)?;
        if end == 0 {
            return None;
        }
        bytes = bytes.get(end.checked_add(1)?..)?;
    }
    bytes.iter().all(|&byte| byte == 0).then_some(())
}

fn validate_runtime_archive_index(
    kind: RuntimeArchiveIndex,
    bytes: &[u8],
    objects: &[usize],
) -> Option<()> {
    let indexed = |offset| objects.binary_search(&offset).ok().map(|_| ());
    match kind {
        RuntimeArchiveIndex::Gnu32 => {
            let count = runtime_archive_u32(bytes, 0, MachEndian::Big)?;
            let names = 4_usize.checked_add(count.checked_mul(4)?)?;
            bytes.get(..names)?;
            for index in 0..count {
                indexed(runtime_archive_u32(bytes, 4 + index * 4, MachEndian::Big)?)?;
            }
            runtime_index_names(bytes.get(names..)?, count)
        }
        RuntimeArchiveIndex::CoffSecond => {
            let count = runtime_archive_u32(bytes, 0, MachEndian::Little)?;
            let symbols = 4_usize.checked_add(count.checked_mul(4)?)?;
            let symbol_count = runtime_archive_u32(bytes, symbols, MachEndian::Little)?;
            let indices = symbols.checked_add(4)?;
            let names = indices.checked_add(symbol_count.checked_mul(2)?)?;
            bytes.get(..names)?;
            for index in 0..count {
                indexed(runtime_archive_u32(
                    bytes,
                    4 + index * 4,
                    MachEndian::Little,
                )?)?;
            }
            for index in 0..symbol_count {
                let member = usize::from(MachEndian::Little.u16(bytes, indices + index * 2)?);
                if member == 0 || member > count {
                    return None;
                }
            }
            runtime_index_names(bytes.get(names..)?, symbol_count)
        }
    }
}

fn supported_runtime_coff_machine(machine: u16) -> bool {
    matches!(machine, 0x014c | 0x8664 | 0x01c4 | 0xaa64)
}

fn validate_closed_coff_member(bytes: &[u8]) -> Option<()> {
    let le = MachEndian::Little;
    let header = bytes.get(..20)?;
    if header.starts_with(&SHORT_IMPORT_SIGNATURE) {
        // Version 2 uses the same signature for bigobj; never treat that
        // different header as an import object.
        if le.u16(header, 4)? != 0 || !supported_runtime_coff_machine(le.u16(header, 6)?) {
            return None;
        }
        let flags = le.u16(header, 18)?;
        if flags & !0x1f != 0 || flags & 3 > 2 || (flags >> 2) & 7 > 3 {
            return None;
        }
        let size = usize::try_from(le.u32(header, 12)?).ok()?;
        let end = 20_usize.checked_add(size)?;
        if end != bytes.len() {
            return None;
        }
        let mut strings = bytes.get(20..end)?;
        for _ in 0..2 {
            let end = strings.iter().position(|&byte| byte == 0)?;
            if end == 0 {
                return None;
            }
            strings = strings.get(end.checked_add(1)?..)?;
        }
        return strings.is_empty().then_some(());
    }
    if !supported_runtime_coff_machine(le.u16(header, 0)?)
        || le.u16(header, 16)? != 0
        || le.u16(header, 18)? & !0x030c != 0
    {
        return None;
    }
    let section_count = usize::from(le.u16(header, 2)?);
    let sections_end = 20_usize.checked_add(section_count.checked_mul(40)?)?;
    bytes.get(..sections_end)?;
    if section_count == 0 {
        return None;
    }
    let symbols = usize::try_from(le.u32(header, 8)?).ok()?;
    let symbol_count = usize::try_from(le.u32(header, 12)?).ok()?;
    let strings = if symbols == 0 {
        if symbol_count != 0 {
            return None;
        }
        None
    } else {
        if symbols < sections_end {
            return None;
        }
        let start = symbols.checked_add(symbol_count.checked_mul(18)?)?;
        let size = usize::try_from(le.u32(bytes, start)?).ok()?;
        if size < 4 {
            return None;
        }
        Some(bytes.get(start..start.checked_add(size)?)?)
    };
    for section in bytes.get(20..sections_end)?.as_chunks::<40>().0 {
        let raw_name = &section[..8];
        let end = raw_name.iter().position(|&byte| byte == 0).unwrap_or(8);
        if raw_name[end..].iter().any(|&byte| byte != 0) {
            return None;
        }
        let name = &raw_name[..end];
        let name = if let Some(offset) = name.strip_prefix(b"/") {
            let offset = parse_ar_decimal(offset)?;
            if offset < 4 {
                return None;
            }
            let name = strings?.get(offset..)?;
            let end = name
                .iter()
                .take(MAX_RUNTIME_NAME_BYTES + 1)
                .position(|&byte| byte == 0)?;
            name.get(..end)?
        } else {
            name
        };
        if name.is_empty()
            || [b".drectve", b".debug$T", b".debug$P"]
                .iter()
                .any(|unsupported| name.eq_ignore_ascii_case(*unsupported))
        {
            return None;
        }
        let flags = le.u32(section, 36)?;
        if flags & 0x0100_0000 != 0 {
            return None; // Extended relocation counts are outside this subset.
        }
        let size = u64::from(le.u32(section, 16)?);
        let offset = u64::from(le.u32(section, 20)?);
        if size != 0 && !(offset == 0 && flags & 0x80 != 0) {
            checked_file_region(bytes.len(), offset, size, sections_end)?;
        }
        validate_counted_region(
            bytes,
            le.u32(section, 24)?,
            u32::from(le.u16(section, 32)?),
            10,
            sections_end,
        )?;
        validate_counted_region(
            bytes,
            le.u32(section, 28)?,
            u32::from(le.u16(section, 34)?),
            6,
            sections_end,
        )?;
    }
    Some(())
}

/// The member names of the `ar` archive at `path`, in archive order, read
/// from the headers alone. A GNU `/N` name resolves through the `//` table and
/// loses its `/` terminator, as a short `name/` does; a BSD `#1/N` name is read
/// from the start of its member. The symbol and long-name tables keep their
/// reserved names (`/`, `//`, `__.SYMDEF`, ...). A thin archive, which names
/// files outside itself, and any malformed header are errors.
pub fn member_names(path: &std::path::Path) -> anyhow::Result<Vec<String>> {
    Ok(members(path)?
        .into_iter()
        .map(|member| member.name)
        .collect())
}

/// Whether the file at `path` starts like an `ar` archive, regular or thin.
/// A linker script that carries an archive's name does not.
pub fn has_archive_magic(path: &std::path::Path) -> anyhow::Result<bool> {
    use anyhow::Context;
    use std::io::Read;

    let mut magic = [0_u8; AR_MAGIC.len()];
    let mut file =
        std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    match file.read_exact(&mut magic) {
        Ok(()) => Ok(&magic == AR_MAGIC || &magic == b"!<thin>\n"),
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error).with_context(|| format!("reading {}", path.display())),
    }
}

/// The members of the `ar` archive at `path`, as [`member_names`] names them,
/// each read from its header and the first four bytes of its data.
pub fn members(path: &std::path::Path) -> anyhow::Result<Vec<ArchiveMember>> {
    use anyhow::Context;
    use std::io::{Read, Seek, SeekFrom};

    let malformed = || format!("malformed ar archive {}", path.display());
    let mut file =
        std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let len = file
        .metadata()
        .with_context(|| format!("reading metadata of {}", path.display()))?
        .len();
    let mut magic = [0_u8; AR_MAGIC.len()];
    file.read_exact(&mut magic).with_context(malformed)?;
    if &magic != AR_MAGIC {
        anyhow::bail!("{} is not a regular ar archive", path.display());
    }

    let mut members = Vec::new();
    let mut longnames: Option<Vec<u8>> = None;
    let mut pos = AR_MAGIC.len() as u64;
    while pos < len {
        let mut header = [0_u8; AR_HEADER_LEN];
        file.seek(SeekFrom::Start(pos)).with_context(malformed)?;
        file.read_exact(&mut header).with_context(malformed)?;
        let field = ar_name(&header[0..16])
            .filter(|_| &header[58..60] == b"`\n")
            .with_context(malformed)?;
        let size = parse_ar_decimal(&header[48..58]).with_context(malformed)? as u64;
        let data_end = (pos + AR_HEADER_LEN as u64)
            .checked_add(size)
            .filter(|end| *end <= len)
            .with_context(malformed)?;
        let mut read_data = |count: u64| -> anyhow::Result<Vec<u8>> {
            let mut data = vec![0_u8; usize::try_from(count).with_context(malformed)?];
            file.read_exact(&mut data).with_context(malformed)?;
            Ok(data)
        };
        // `consumed` counts the data bytes the name took. The tables consume
        // all of theirs, so they are never read as an import object.
        let (name, consumed) = if field == "//" {
            longnames = Some(read_data(size)?);
            (field.to_string(), size)
        } else if let Some(count) = field.strip_prefix("#1/") {
            let count = parse_ar_decimal(count.as_bytes())
                .map(|count| count as u64)
                .filter(|count| *count <= size)
                .with_context(malformed)?;
            let raw = read_data(count)?;
            let end = raw.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
            let name = String::from_utf8(raw[..end].to_vec()).with_context(malformed)?;
            (name, count)
        } else if field == "/" || field == "/SYM64/" {
            (field.to_string(), size)
        } else if let Some(offset) = field.strip_prefix('/') {
            let name = gnu_long_name(longnames.as_deref(), offset).with_context(malformed)?;
            (name, 0)
        } else {
            (field.strip_suffix('/').unwrap_or(field).to_string(), 0)
        };
        let short_import = size >= consumed + 4 && read_data(4)? == SHORT_IMPORT_SIGNATURE;
        members.push(ArchiveMember { name, short_import });
        pos = data_end + (size & 1);
    }
    Ok(members)
}

/// The `//` table entry at a GNU `/N` reference. GNU ends an entry with `/\n`,
/// a COFF `.lib` with NUL.
fn gnu_long_name(table: Option<&[u8]>, offset: &str) -> Option<String> {
    let entry = table?.get(parse_ar_decimal(offset.as_bytes())?..)?;
    let end = entry
        .iter()
        .position(|&b| b == b'\n' || b == 0)
        .unwrap_or(entry.len());
    let name = std::str::from_utf8(&entry[..end]).ok()?;
    Some(name.strip_suffix('/').unwrap_or(name).to_string())
}

// Mach-O constants used by the deliberately small, fail-closed object gate.
// This is not a general Mach-O reader: it recognizes only load commands that
// occur in ordinary clang-produced relocatable objects and rejects everything
// else so the caller keeps the whole archive bytes in the cache key.
const MH_OBJECT: u32 = 0x1;
const LC_SEGMENT: u32 = 0x1;
const LC_SYMTAB: u32 = 0x2;
const LC_DYSYMTAB: u32 = 0xb;
const LC_SEGMENT_64: u32 = 0x19;
const LC_UUID: u32 = 0x1b;
const LC_VERSION_MIN_MACOSX: u32 = 0x24;
const LC_VERSION_MIN_IPHONEOS: u32 = 0x25;
const LC_DATA_IN_CODE: u32 = 0x29;
const LC_SOURCE_VERSION: u32 = 0x2a;
const LC_LINKER_OPTION: u32 = 0x2d;
const LC_LINKER_OPTIMIZATION_HINT: u32 = 0x2e;
const LC_VERSION_MIN_TVOS: u32 = 0x2f;
const LC_VERSION_MIN_WATCHOS: u32 = 0x30;
const LC_BUILD_VERSION: u32 = 0x32;

const N_STAB: u8 = 0xe0;
const N_TYPE: u8 = 0x0e;
const N_SECT: u8 = 0x0e;
const S_ZEROFILL: u32 = 0x1;
const S_GB_ZEROFILL: u32 = 0xc;
const S_THREAD_LOCAL_ZEROFILL: u32 = 0x12;
const SECTION_TYPE: u32 = 0xff;
const S_ATTR_DEBUG: u32 = 0x0200_0000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum MachEndian {
    Little,
    Big,
}

impl MachEndian {
    fn u16(self, bytes: &[u8], offset: usize) -> Option<u16> {
        let raw: [u8; 2] = bytes.get(offset..offset.checked_add(2)?)?.try_into().ok()?;
        Some(match self {
            Self::Little => u16::from_le_bytes(raw),
            Self::Big => u16::from_be_bytes(raw),
        })
    }

    fn u32(self, bytes: &[u8], offset: usize) -> Option<u32> {
        let raw: [u8; 4] = bytes.get(offset..offset.checked_add(4)?)?.try_into().ok()?;
        Some(match self {
            Self::Little => u32::from_le_bytes(raw),
            Self::Big => u32::from_be_bytes(raw),
        })
    }

    fn u64(self, bytes: &[u8], offset: usize) -> Option<u64> {
        let raw: [u8; 8] = bytes.get(offset..offset.checked_add(8)?)?.try_into().ok()?;
        Some(match self {
            Self::Little => u64::from_le_bytes(raw),
            Self::Big => u64::from_be_bytes(raw),
        })
    }
}

#[derive(Clone, Copy)]
struct MachSymtab {
    symoff: u32,
    nsyms: u32,
    stroff: u32,
    strsize: u32,
}

/// Prove that `bytes` is a supported Mach-O relocatable object whose behavior
/// is independent of the containing archive path after name/time are hashed.
/// "no debug" is about STABS: DWARF is admitted (see the module docs), while
/// STABS, bitcode/LTO carriers, and unknown shapes are not. All arithmetic
/// and table walks are bounded by the input slice. Any doubt returns `false`,
/// selecting the caller's path-bound fallback.
#[cfg(test)]
fn is_known_no_debug_macho_object(bytes: &[u8]) -> bool {
    parse_known_no_debug_macho_object(bytes).is_some()
}

fn has_macho_magic(bytes: &[u8]) -> bool {
    let Some(magic) = bytes.get(..4) else {
        return false;
    };
    magic == b"\xce\xfa\xed\xfe"
        || magic == b"\xfe\xed\xfa\xce"
        || magic == b"\xcf\xfa\xed\xfe"
        || magic == b"\xfe\xed\xfa\xcf"
}

/// Prove that `bytes` is an ordinary ELF relocatable object, not raw/wrapped
/// bitcode or an ELF LTO carrier. The parser deliberately rejects extended
/// section counts and unknown machines rather than guessing: `None` at the
/// archive level is a safe path-bound fallback.
fn is_known_elf_relocatable_object(bytes: &[u8]) -> bool {
    parse_known_elf_relocatable_object(bytes).is_some()
}

const SHT_LLVM_OFFLOADING: u32 = 0x6fff_4c0b;
const SHT_LLVM_LTO: u32 = 0x6fff_4c0c;

fn elf_machine_shape_is_supported(machine: u16, class: u8, endian: MachEndian) -> bool {
    match machine {
        2 => class == 1 && endian == MachEndian::Big, // EM_SPARC
        3 => class == 1 && endian == MachEndian::Little, // EM_386
        8 => matches!(class, 1 | 2),                  // EM_MIPS
        20 | 40 | 42 => class == 1,                   // EM_PPC / EM_ARM / EM_SH
        21 | 50 | 183 | 247 => class == 2,            // 64-bit PPC/IA-64/AArch64/BPF
        22 => class == 2 && endian == MachEndian::Big, // EM_S390 (s390x)
        43 => class == 2 && endian == MachEndian::Big, // EM_SPARCV9
        62 | 258 => class == 2 && endian == MachEndian::Little, // x86-64/LoongArch
        243 => matches!(class, 1 | 2) && endian == MachEndian::Little, // EM_RISCV
        _ => false,
    }
}

fn elf_section_layout_is_supported(
    header_len: usize,
    section_offset: usize,
    section_count: usize,
    names_index: usize,
) -> bool {
    // `names_index != 0 && names_index < section_count` also implies a
    // non-zero section count and rejects SHN_XINDEX (u16::MAX): no u16 section
    // count can be greater than that sentinel.
    names_index != 0 && names_index < section_count && section_offset >= header_len
}

fn parse_known_elf_relocatable_object(bytes: &[u8]) -> Option<()> {
    if bytes.get(..4)? != b"\x7fELF" || bytes.get(6).copied()? != 1 {
        return None;
    }
    let endian = match bytes.get(5).copied()? {
        1 => MachEndian::Little,
        2 => MachEndian::Big,
        _ => return None,
    };
    let class = bytes.get(4).copied()?;
    if endian.u16(bytes, 16)? != 1 || endian.u32(bytes, 20)? != 1 {
        return None; // ET_REL and EV_CURRENT only
    }
    let machine = endian.u16(bytes, 18)?;
    if !elf_machine_shape_is_supported(machine, class, endian) {
        return None;
    }

    let (header_len, section_len, section_offset, section_count, names_index) = match class {
        1 => {
            if endian.u16(bytes, 40)? != 52 || endian.u16(bytes, 46)? != 40 {
                return None;
            }
            (
                52_usize,
                40_usize,
                usize::try_from(endian.u32(bytes, 32)?).ok()?,
                usize::from(endian.u16(bytes, 48)?),
                usize::from(endian.u16(bytes, 50)?),
            )
        }
        2 => {
            if endian.u16(bytes, 52)? != 64 || endian.u16(bytes, 58)? != 64 {
                return None;
            }
            (
                64_usize,
                64_usize,
                usize::try_from(endian.u64(bytes, 40)?).ok()?,
                usize::from(endian.u16(bytes, 60)?),
                usize::from(endian.u16(bytes, 62)?),
            )
        }
        _ => return None,
    };
    // Section count 0 and SHN_XINDEX use extended fields in section zero. They
    // are valid ELF but rare for compiler objects; reject rather than partially
    // interpret them in this safety gate.
    if !elf_section_layout_is_supported(header_len, section_offset, section_count, names_index) {
        return None;
    }
    let table_bytes = section_len.checked_mul(section_count)?;
    bytes.get(section_offset..section_offset.checked_add(table_bytes)?)?;

    let section = |index: usize| -> Option<&[u8]> {
        let start = section_offset.checked_add(section_len.checked_mul(index)?)?;
        bytes.get(start..start.checked_add(section_len)?)
    };
    let names_header = section(names_index)?;
    if endian.u32(names_header, 4)? != 3 {
        return None; // SHT_STRTAB
    }
    let (names_offset, names_len) = if class == 1 {
        (
            usize::try_from(endian.u32(names_header, 16)?).ok()?,
            usize::try_from(endian.u32(names_header, 20)?).ok()?,
        )
    } else {
        (
            usize::try_from(endian.u64(names_header, 24)?).ok()?,
            usize::try_from(endian.u64(names_header, 32)?).ok()?,
        )
    };
    let names = bytes.get(names_offset..names_offset.checked_add(names_len)?)?;
    if names.first() != Some(&0) {
        return None;
    }

    for index in 0..section_count {
        let header = section(index)?;
        let section_type = endian.u32(header, 4)?;
        if matches!(section_type, SHT_LLVM_OFFLOADING | SHT_LLVM_LTO) {
            return None;
        }
        let name_offset = usize::try_from(endian.u32(header, 0)?).ok()?;
        let raw_name = names.get(name_offset..)?;
        let name_end = raw_name.iter().position(|byte| *byte == 0)?;
        let name = &raw_name[..name_end];
        if name.starts_with(b".gnu.lto_")
            || name.starts_with(b".gnu.offload_lto_")
            || name == b".llvmbc"
            || name == b".llvmcmd"
            || name.starts_with(b".llvm.lto")
            || name.starts_with(b".llvm.offloading")
        {
            return None;
        }

        // All non-NOBITS sections occupy real file bytes and must be bounded.
        if section_type != 8 {
            let (offset, len) = if class == 1 {
                (
                    u64::from(endian.u32(header, 16)?),
                    u64::from(endian.u32(header, 20)?),
                )
            } else {
                (endian.u64(header, 24)?, endian.u64(header, 32)?)
            };
            let start = usize::try_from(offset).ok()?;
            let len = usize::try_from(len).ok()?;
            bytes.get(start..start.checked_add(len)?)?;
        }
    }
    Some(())
}

/// `Some(has_dwarf)` for an admitted object, where `has_dwarf` means some
/// section is clang DWARF ([`macho_section_is_dwarf`]).
fn parse_known_no_debug_macho_object(bytes: &[u8]) -> Option<bool> {
    let magic = bytes.get(..4)?;
    let (endian, is_64) = match magic {
        b"\xce\xfa\xed\xfe" => (MachEndian::Little, false),
        b"\xfe\xed\xfa\xce" => (MachEndian::Big, false),
        b"\xcf\xfa\xed\xfe" => (MachEndian::Little, true),
        b"\xfe\xed\xfa\xcf" => (MachEndian::Big, true),
        _ => return None, // fat Mach-O, LLVM bitcode, ELF, and unknown formats
    };
    let header_len = if is_64 { 32 } else { 28 };
    bytes.get(..header_len)?;

    let cpu_type = endian.u32(bytes, 4)?;
    let known_cpu = match cpu_type {
        7 | 12 | 18 => !is_64, // x86, ARM, PowerPC
        0x0100_0007 | 0x0100_000c | 0x0100_0012 => is_64,
        // ARM64_32 and every unknown CPU are intentionally path-bound. ld64
        // has ARM64_32 relocation behavior keyed by substrings of the complete
        // `archive-path(member)` name.
        _ => false,
    };
    if !known_cpu || endian.u32(bytes, 12)? != MH_OBJECT {
        return None;
    }

    let ncmds = usize::try_from(endian.u32(bytes, 16)?).ok()?;
    let sizeofcmds = usize::try_from(endian.u32(bytes, 20)?).ok()?;
    let commands_end = header_len.checked_add(sizeofcmds)?;
    bytes.get(header_len..commands_end)?;
    if !macho_command_table_is_plausible(ncmds, sizeofcmds) {
        return None;
    }

    let command_alignment = if is_64 { 8 } else { 4 };
    let mut command_offset = header_len;
    let mut section_count = 0_u32;
    let mut saw_segment = false;
    let mut has_dwarf = false;
    let mut symtab: Option<MachSymtab> = None;
    let mut dysymtab: Option<[u32; 18]> = None;

    for _ in 0..ncmds {
        let cmd = endian.u32(bytes, command_offset)?;
        let cmdsize = usize::try_from(endian.u32(bytes, command_offset + 4)?).ok()?;
        if !macho_command_size_is_valid(cmdsize, command_alignment) {
            return None;
        }
        let command_end = command_offset.checked_add(cmdsize)?;
        if command_end > commands_end {
            return None;
        }
        let command = &bytes[command_offset..command_end];

        match cmd {
            LC_SEGMENT | LC_SEGMENT_64 => {
                let segment_is_64 = macho_segment_width(cmd, is_64)?;
                let (nsects, dwarf) =
                    validate_macho_segment(bytes, command, endian, segment_is_64, commands_end)?;
                section_count = section_count.checked_add(nsects)?;
                if dwarf {
                    has_dwarf = true;
                }
                saw_segment = true;
            }
            LC_SYMTAB => {
                if symtab.is_some() {
                    return None;
                }
                let command: &[u8; 24] = command.try_into().ok()?;
                symtab = Some(MachSymtab {
                    symoff: endian.u32(command, 8)?,
                    nsyms: endian.u32(command, 12)?,
                    stroff: endian.u32(command, 16)?,
                    strsize: endian.u32(command, 20)?,
                });
            }
            LC_DYSYMTAB => {
                if dysymtab.is_some() {
                    return None;
                }
                let command: &[u8; 80] = command.try_into().ok()?;
                let mut fields = [0_u32; 18];
                for (field, raw) in fields.iter_mut().zip(command[8..].as_chunks::<4>().0) {
                    *field = endian.u32(raw, 0)?;
                }
                dysymtab = Some(fields);
            }
            LC_BUILD_VERSION => validate_build_version(command, endian)?,
            LC_VERSION_MIN_MACOSX
            | LC_VERSION_MIN_IPHONEOS
            | LC_VERSION_MIN_TVOS
            | LC_VERSION_MIN_WATCHOS => {
                let _: &[u8; 16] = command.try_into().ok()?;
            }
            LC_DATA_IN_CODE | LC_LINKER_OPTIMIZATION_HINT => {
                validate_linkedit_data(bytes, command, endian, commands_end)?;
                if cmd == LC_DATA_IN_CODE && endian.u32(command, 12)? % 8 != 0 {
                    return None;
                }
            }
            LC_LINKER_OPTION => validate_linker_option(command, endian)?,
            LC_SOURCE_VERSION => {
                let _: &[u8; 16] = command.try_into().ok()?;
            }
            LC_UUID => {
                let _: &[u8; 24] = command.try_into().ok()?;
            }
            _ => return None, // unknown semantics: preserve the whole archive
        }

        command_offset = command_end;
    }

    if !macho_commands_are_complete(command_offset, commands_end, saw_segment) {
        return None;
    }
    let symtab = symtab?;
    validate_macho_symtab(bytes, endian, is_64, commands_end, section_count, symtab)?;
    if let Some(fields) = dysymtab {
        validate_macho_dysymtab(bytes, is_64, commands_end, symtab.nsyms, &fields)?;
    }
    Some(has_dwarf)
}

fn macho_command_table_is_plausible(ncmds: usize, sizeofcmds: usize) -> bool {
    ncmds != 0
        && ncmds
            .checked_mul(8)
            .is_some_and(|minimum_size| minimum_size <= sizeofcmds)
}

fn macho_command_size_is_valid(command_size: usize, alignment: usize) -> bool {
    command_size >= 8 && command_size.is_multiple_of(alignment)
}

fn macho_segment_width(command: u32, object_is_64: bool) -> Option<bool> {
    match (command, object_is_64) {
        (LC_SEGMENT, false) => Some(false),
        (LC_SEGMENT_64, true) => Some(true),
        _ => None,
    }
}

fn macho_commands_are_complete(
    command_offset: usize,
    commands_end: usize,
    saw_segment: bool,
) -> bool {
    command_offset == commands_end && saw_segment
}

fn validate_macho_segment(
    bytes: &[u8],
    command: &[u8],
    endian: MachEndian,
    is_64: bool,
    commands_end: usize,
) -> Option<(u32, bool)> {
    let (base_size, section_size, fileoff, filesize, nsects) = if is_64 {
        (
            72_usize,
            80_usize,
            endian.u64(command, 40)?,
            endian.u64(command, 48)?,
            endian.u32(command, 64)?,
        )
    } else {
        (
            56_usize,
            68_usize,
            u64::from(endian.u32(command, 32)?),
            u64::from(endian.u32(command, 36)?),
            endian.u32(command, 48)?,
        )
    };
    let section_bytes = usize::try_from(nsects).ok()?.checked_mul(section_size)?;
    if command.len() != base_size.checked_add(section_bytes)? {
        return None;
    }

    let segment_name = macho_fixed_name(command.get(8..24)?)?;
    if !macho_segment_is_portable(segment_name) {
        return None;
    }
    let segment_range = if filesize == 0 {
        None
    } else {
        Some(checked_file_region(bytes.len(), fileoff, filesize, 0)?)
    };

    let mut has_dwarf = false;
    for index in 0..usize::try_from(nsects).ok()? {
        let start = base_size.checked_add(index.checked_mul(section_size)?)?;
        let section = command.get(start..start.checked_add(section_size)?)?;
        let section_name = macho_fixed_name(section.get(0..16)?)?;
        let section_segment = macho_fixed_name(section.get(16..32)?)?;
        let (size, offset, reloff, nreloc, flags) = if is_64 {
            (
                endian.u64(section, 40)?,
                endian.u32(section, 48)?,
                endian.u32(section, 56)?,
                endian.u32(section, 60)?,
                endian.u32(section, 64)?,
            )
        } else {
            (
                u64::from(endian.u32(section, 36)?),
                endian.u32(section, 40)?,
                endian.u32(section, 48)?,
                endian.u32(section, 52)?,
                endian.u32(section, 56)?,
            )
        };

        if !macho_section_is_portable(section_segment, section_name, flags) {
            return None;
        }
        if macho_section_is_dwarf(section_segment, section_name, flags) {
            has_dwarf = true;
        }

        let is_zerofill = is_macho_zerofill(flags);
        if !is_zerofill && size != 0 {
            let section_range =
                checked_file_region(bytes.len(), u64::from(offset), size, commands_end)?;
            if let Some((segment_start, segment_end)) = segment_range
                && !range_is_within(section_range, (segment_start, segment_end))
            {
                return None;
            }
        }
        if nreloc != 0 {
            let relocation_bytes = u64::from(nreloc).checked_mul(8)?;
            checked_file_region(
                bytes.len(),
                u64::from(reloff),
                relocation_bytes,
                commands_end,
            )?;
        }
    }
    Some((nsects, has_dwarf))
}

fn macho_segment_is_portable(name: &[u8]) -> bool {
    !is_macho_lto_segment(name)
}

/// DWARF exactly as clang emits it: a `__debug_*` or `__apple_*` section in
/// the `__DWARF` segment, flagged S_ATTR_DEBUG. ld64 reads these only to
/// write the debug map (see the module docs); the bytes are hashed like any
/// other member content. Any other spelling — a debug section in a code
/// segment, a `__DWARF` section without the flag — stays fail-closed.
fn macho_section_is_dwarf(section_segment: &[u8], section_name: &[u8], flags: u32) -> bool {
    section_segment == b"__DWARF"
        && flags & S_ATTR_DEBUG != 0
        && (section_name.starts_with(b"__debug_") || section_name.starts_with(b"__apple_"))
}

fn macho_section_is_portable(section_segment: &[u8], section_name: &[u8], flags: u32) -> bool {
    if macho_section_is_dwarf(section_segment, section_name, flags) {
        return true;
    }
    // clang marks `__LD,__compact_unwind` with S_ATTR_DEBUG so ld64 strips
    // the intermediate records after producing runtime unwind metadata. It
    // is not source-level debug data and does not cause an N_OSO entry; a
    // no-debug C/C++ object commonly contains it.
    let compact_unwind = section_segment == b"__LD" && section_name == b"__compact_unwind";
    (flags & S_ATTR_DEBUG == 0 || compact_unwind)
        && section_segment != b"__DWARF"
        && !section_name.starts_with(b"__debug_")
        && !section_name.starts_with(b"__zdebug_")
        && !is_macho_lto_segment(section_segment)
        && section_name != b"__bitcode"
        && section_name != b"__bundle"
}

fn is_macho_zerofill(flags: u32) -> bool {
    matches!(
        flags & SECTION_TYPE,
        S_ZEROFILL | S_GB_ZEROFILL | S_THREAD_LOCAL_ZEROFILL
    )
}

fn range_is_within(inner: (usize, usize), outer: (usize, usize)) -> bool {
    inner.0 >= outer.0 && inner.1 <= outer.1
}

fn is_macho_lto_segment(name: &[u8]) -> bool {
    name == b"__LLVM" || name == b"__GNU_LTO" || name == b"__GNU_OFFLD_LTO"
}

fn validate_macho_symtab(
    bytes: &[u8],
    endian: MachEndian,
    is_64: bool,
    commands_end: usize,
    section_count: u32,
    symtab: MachSymtab,
) -> Option<()> {
    let entry_size = if is_64 { 16_u64 } else { 12_u64 };
    let symbols_size = u64::from(symtab.nsyms).checked_mul(entry_size)?;
    let (symbols_start, _) = checked_file_region(
        bytes.len(),
        u64::from(symtab.symoff),
        symbols_size,
        commands_end,
    )?;
    let (strings_start, strings_end) = checked_file_region(
        bytes.len(),
        u64::from(symtab.stroff),
        u64::from(symtab.strsize),
        commands_end,
    )?;
    let strings = bytes.get(strings_start..strings_end)?;
    if strings.first() != Some(&0) {
        return None;
    }

    let entry_size = usize::try_from(entry_size).ok()?;
    for index in 0..usize::try_from(symtab.nsyms).ok()? {
        let start = symbols_start.checked_add(index.checked_mul(entry_size)?)?;
        let symbol = bytes.get(start..start.checked_add(entry_size)?)?;
        let string_index = usize::try_from(endian.u32(symbol, 0)?).ok()?;
        let symbol_type = *symbol.get(4)?;
        if symbol_type & N_STAB != 0 {
            return None;
        }
        let section = u32::from(*symbol.get(5)?);
        if !macho_symbol_section_is_valid(symbol_type, section, section_count) {
            return None;
        }
        if !macho_symbol_name_is_valid(strings, string_index) {
            return None;
        }
    }
    Some(())
}

fn macho_symbol_section_is_valid(symbol_type: u8, section: u32, section_count: u32) -> bool {
    symbol_type & N_TYPE != N_SECT || (section != 0 && section <= section_count)
}

fn macho_symbol_name_is_valid(strings: &[u8], string_index: usize) -> bool {
    string_index == 0
        || strings
            .get(string_index..)
            .is_some_and(|name| name.contains(&0))
}

fn validate_macho_dysymtab(
    bytes: &[u8],
    is_64: bool,
    commands_end: usize,
    symbol_count: u32,
    fields: &[u32; 18],
) -> Option<()> {
    for (start, count) in [
        (fields[0], fields[1]),
        (fields[2], fields[3]),
        (fields[4], fields[5]),
    ] {
        if start.checked_add(count)? > symbol_count {
            return None;
        }
    }

    validate_counted_region(bytes, fields[6], fields[7], 8, commands_end)?;
    validate_counted_region(
        bytes,
        fields[8],
        fields[9],
        if is_64 { 56 } else { 52 },
        commands_end,
    )?;
    validate_counted_region(bytes, fields[10], fields[11], 4, commands_end)?;
    validate_counted_region(bytes, fields[12], fields[13], 4, commands_end)?;
    validate_counted_region(bytes, fields[14], fields[15], 8, commands_end)?;
    validate_counted_region(bytes, fields[16], fields[17], 8, commands_end)?;
    Some(())
}

fn validate_build_version(command: &[u8], endian: MachEndian) -> Option<()> {
    let tools_size = usize::try_from(endian.u32(command, 20)?)
        .ok()?
        .checked_mul(8)?;
    if command.len() != 24_usize.checked_add(tools_size)? {
        return None;
    }
    Some(())
}

fn validate_linkedit_data(
    bytes: &[u8],
    command: &[u8],
    endian: MachEndian,
    commands_end: usize,
) -> Option<()> {
    let command: &[u8; 16] = command.try_into().ok()?;
    checked_file_region(
        bytes.len(),
        u64::from(endian.u32(command, 8)?),
        u64::from(endian.u32(command, 12)?),
        commands_end,
    )?;
    Some(())
}

fn validate_linker_option(command: &[u8], endian: MachEndian) -> Option<()> {
    let header = command.get(..12)?;
    let count = usize::try_from(endian.u32(header, 8)?).ok()?;
    let mut rest = command.get(12..)?;
    for _ in 0..count {
        let end = rest.iter().position(|&byte| byte == 0)?;
        if end == 0 {
            return None;
        }
        rest = rest.get(end + 1..)?;
    }
    if rest.iter().any(|&byte| byte != 0) {
        return None;
    }
    Some(())
}

fn validate_counted_region(
    bytes: &[u8],
    offset: u32,
    count: u32,
    entry_size: u64,
    commands_end: usize,
) -> Option<()> {
    if count == 0 {
        return Some(());
    }
    checked_file_region(
        bytes.len(),
        u64::from(offset),
        u64::from(count).checked_mul(entry_size)?,
        commands_end,
    )?;
    Some(())
}

fn macho_fixed_name(field: &[u8]) -> Option<&[u8]> {
    if field.len() != 16 {
        return None;
    }
    let end = field
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(field.len());
    if field[end..].iter().any(|&byte| byte != 0) {
        return None;
    }
    Some(&field[..end])
}

/// The Darwin ranlib (symbol-table) member names: {32, 64-bit} x {unsorted,
/// sorted}. Matched after inline-name NUL-trimming, so the `#1/N`-encoded
/// spellings land here too.
fn is_bsd_symdef(name: &str) -> bool {
    matches!(
        name,
        "__.SYMDEF" | "__.SYMDEF SORTED" | "__.SYMDEF_64" | "__.SYMDEF_64 SORTED"
    )
}

enum Member {
    SymbolTable,
    LongNameTable,
    Object,
}

/// Classify a GNU member by its (space-trimmed) name field. Only the exact
/// reserved names are special; a `/123` long-name reference or a `name/` short
/// name is an ordinary object member whose exact identity is hashed.
fn classify(name: &str) -> Member {
    match name {
        "/" | "/SYM64/" => Member::SymbolTable,
        "//" => Member::LongNameTable,
        _ => Member::Object,
    }
}

/// The raw 16-byte name field with trailing ASCII spaces removed. Invalid UTF-8
/// falls back instead of allowing two byte-distinct names to compare equally.
fn ar_name(field: &[u8]) -> Option<&str> {
    let end = field.iter().rposition(|&b| b != b' ').map_or(0, |i| i + 1);
    std::str::from_utf8(&field[..end]).ok()
}

/// A GNU member header's 12-byte date field.
enum ArTimestamp {
    Decimal(usize),
    /// Every byte is a space.
    Blank,
}

/// Parse a GNU header date: all spaces, or a decimal [`parse_ar_decimal`]
/// accepts. `None` on anything else.
fn parse_ar_timestamp(field: &[u8]) -> Option<ArTimestamp> {
    if field.iter().all(|&b| b == b' ') {
        return Some(ArTimestamp::Blank);
    }
    parse_ar_decimal(field).map(ArTimestamp::Decimal)
}

/// Parse a space-padded ASCII decimal `ar` header field. `None` on empty or any
/// non-digit byte (which forces a safe fallback rather than a misparse).
fn parse_ar_decimal(field: &[u8]) -> Option<usize> {
    let s = std::str::from_utf8(field).ok()?.trim_end();
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<usize>().ok()
}

/// A small closed COFF archive for runtime-selection/cache-key regressions.
#[cfg(test)]
pub(crate) fn closed_coff_archive_for_tests(payload: &[u8]) -> Vec<u8> {
    coff_archive_with_section_for_tests(b".text", payload)
}

#[cfg(test)]
pub(crate) fn coff_archive_with_section_for_tests(name: &[u8], payload: &[u8]) -> Vec<u8> {
    tests::raw_archive(&[("runtime.obj/", &tests::runtime_coff_object(name, payload))])
}

/// An MSVC library as `cc` builds one in `dir`: both linker indexes and one
/// object whose `S_OBJNAME` is `dir\probe.o`.
#[cfg(test)]
pub(crate) fn cc_msvc_archive_for_tests(dir: &str, code: &[u8]) -> Vec<u8> {
    tests::CcLibrary {
        code,
        ..tests::library_in(dir)
    }
    .bytes()
}

#[cfg(test)]
pub(crate) fn indexed_coff_archive_for_tests(payload: &[u8]) -> Vec<u8> {
    tests::indexed_runtime_archive(&tests::runtime_coff_object(b".debug$S", payload))
}

/// A BSD archive with one DWARF-bearing Mach-O member, for `cache_key` tests.
#[cfg(test)]
pub(crate) fn dwarf_bsd_archive_for_tests(payload: &[u8]) -> Vec<u8> {
    tests::bsd_archive(&[
        ("__.SYMDEF SORTED", 20, tests::BSD_SYMDEF),
        ("cafca65b3467684e-a.o", 20, &tests::dwarf_macho(payload)),
    ])
}

/// A GNU `ar crs` archive of one ELF object with a long member name, laid out
/// byte for byte as binutils writes it (blank `//` header fields), for
/// `cache_key` tests.
#[cfg(test)]
pub(crate) fn gnu_crs_longname_archive_for_tests(payload: &[u8]) -> Vec<u8> {
    tests::gnu_crs_longname_archive("cafca65b3467684e-probe.o", &tests::elf_object(payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    /// Build a 60-byte GNU `ar` header + data + even padding for one member.
    fn member(name: &str, data: &[u8]) -> Vec<u8> {
        assert!(name.len() <= 16);
        let mut h = Vec::new();
        h.extend_from_slice(format!("{name:<16}").as_bytes()); // name (16)
        h.extend_from_slice(b"0           "); // mtime (12)
        h.extend_from_slice(b"0     "); // uid (6)
        h.extend_from_slice(b"0     "); // gid (6)
        h.extend_from_slice(b"100644  "); // mode (8)
        h.extend_from_slice(format!("{:<10}", data.len()).as_bytes()); // size (10)
        h.extend_from_slice(b"`\n"); // terminator (2)
        assert_eq!(h.len(), AR_HEADER_LEN);
        h.extend_from_slice(data);
        if data.len() % 2 == 1 {
            h.push(b'\n'); // even-boundary padding
        }
        h
    }

    pub(super) fn raw_archive(members: &[(&str, &[u8])]) -> Vec<u8> {
        let mut a = AR_MAGIC.to_vec();
        for (n, d) in members {
            a.extend_from_slice(&member(n, d));
        }
        a
    }

    pub(super) fn runtime_coff_object(name: &[u8], payload: &[u8]) -> Vec<u8> {
        let mut object = vec![0; 60];
        object[..2].copy_from_slice(&0x8664_u16.to_le_bytes());
        object[2..4].copy_from_slice(&1_u16.to_le_bytes());
        if name.len() <= 8 {
            object[20..20 + name.len()].copy_from_slice(name);
        } else {
            object[20..22].copy_from_slice(b"/4");
            let symbols = u32::try_from(60 + payload.len()).unwrap();
            object[8..12].copy_from_slice(&symbols.to_le_bytes());
        }
        object[36..40].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        object[40..44].copy_from_slice(&60_u32.to_le_bytes());
        object[56..60].copy_from_slice(&0x6000_0020_u32.to_le_bytes());
        object.extend_from_slice(payload);
        if name.len() > 8 {
            let size = u32::try_from(4 + name.len() + 1).unwrap();
            object.extend_from_slice(&size.to_le_bytes());
            object.extend_from_slice(name);
            object.push(0);
        }
        object
    }

    fn runtime_short_import() -> Vec<u8> {
        let names = b"runtime_symbol\0ucrtbase.dll\0";
        let mut object = vec![0; 20];
        object[..4].copy_from_slice(&SHORT_IMPORT_SIGNATURE);
        object[6..8].copy_from_slice(&0x8664_u16.to_le_bytes());
        object[12..16].copy_from_slice(&u32::try_from(names.len()).unwrap().to_le_bytes());
        object[18..20].copy_from_slice(&4_u16.to_le_bytes()); // IMPORT_OBJECT_NAME
        object.extend_from_slice(names);
        object
    }

    /// Real COFF linker-index layouts, including both `/` members and a
    /// NUL-terminated long-name table. No compiler or linker is needed.
    pub(super) fn indexed_runtime_archive(object: &[u8]) -> Vec<u8> {
        let symbol = b"runtime_symbol\0";
        let mut first = 1_u32.to_be_bytes().to_vec();
        first.extend_from_slice(&0_u32.to_be_bytes());
        first.extend_from_slice(symbol);
        let mut second = 1_u32.to_le_bytes().to_vec();
        second.extend_from_slice(&0_u32.to_le_bytes());
        second.extend_from_slice(&1_u32.to_le_bytes());
        second.extend_from_slice(&1_u16.to_le_bytes());
        second.extend_from_slice(symbol);
        let names = b"long_runtime_member_name.obj\0";
        let offset = AR_MAGIC.len()
            + member("/", &first).len()
            + member("/", &second).len()
            + member("//", names).len();
        first[4..8].copy_from_slice(&u32::try_from(offset).unwrap().to_be_bytes());
        second[4..8].copy_from_slice(&u32::try_from(offset).unwrap().to_le_bytes());
        raw_archive(&[("/", &first), ("/", &second), ("//", names), ("/0", object)])
    }

    /// A COFF object as `cl` writes one for `cc`: `.text$mn` with two
    /// relocations and two line numbers, `.rdata`, a C13 `.debug$S` and a
    /// `.chks64` entry per section. The `.debug$S` holds `S_OBJNAME` (`object_name`) in its
    /// first subsection and a relocated record in its second, and its section
    /// symbol carries its length and `debug_checksum`.
    pub(super) fn cc_coff_object(library: &CcLibrary<'_>, object_name: &[u8]) -> Vec<u8> {
        fn subsection(debug: &mut Vec<u8>, records: &[(u16, &[u8])]) {
            let mut symbols = Vec::new();
            for (kind, body) in records {
                symbols.extend_from_slice(&u16::try_from(body.len() + 2).unwrap().to_le_bytes());
                symbols.extend_from_slice(&kind.to_le_bytes());
                symbols.extend_from_slice(body);
            }
            debug.extend_from_slice(&0xf1_u32.to_le_bytes());
            debug.extend_from_slice(&u32::try_from(symbols.len()).unwrap().to_le_bytes());
            debug.extend_from_slice(&symbols);
            while !debug.len().is_multiple_of(4) {
                debug.push(0);
            }
        }
        let mut name = 0_u32.to_le_bytes().to_vec();
        name.extend_from_slice(object_name);
        name.push(0);
        let mut debug = CV_SIGNATURE_C13.to_vec();
        subsection(&mut debug, &[(CV_S_OBJNAME, &name)]);
        // An `S_GPROC32_ID`-like record whose bytes 4..8 a SECREL fixes up.
        let relocated = debug.len() + 8 + 4 + 4;
        subsection(&mut debug, &[(0x1147, b"\0\0\0\0\0\0\0\0probe\0")]);
        let chks: Vec<u8> = library
            .checksums
            .iter()
            .flat_map(|c| c.to_le_bytes())
            .collect();
        let relocation = |at: usize, symbol: u32, kind: u16| {
            let mut bytes = u32::try_from(at).unwrap().to_le_bytes().to_vec();
            bytes.extend_from_slice(&symbol.to_le_bytes());
            bytes.extend_from_slice(&kind.to_le_bytes());
            bytes
        };
        let code_relocations = [relocation(1, 4, 4), relocation(2, 4, 4)].concat();
        let debug_relocation = relocation(relocated, library.debug_symbol, 0xb);
        // A function start (symbol 0), then line 7 at offset 1.
        let code_lines: Vec<u8> = [0_u16, 0, 0, 1, 0, 7]
            .iter()
            .flat_map(|half| half.to_le_bytes())
            .collect();
        // Name, contents, relocations and line numbers.
        type Section<'a> = (&'a [u8; 8], &'a [u8], &'a [u8], &'a [u8]);
        let sections: [Section<'_>; 4] = [
            (b".text$mn", library.code, &code_relocations, &code_lines),
            (b".rdata\0\0", library.rdata, &[], &[]),
            (b".debug$S", &debug, &debug_relocation, &[]),
            (b".chks64\0", &chks, &[], &[]),
        ];
        let mut headers = Vec::new();
        let mut data = Vec::new();
        let mut offset = 20 + 40 * sections.len();
        for (name, bytes, relocations, lines) in sections {
            let at = |table: &[u8], at: usize| if table.is_empty() { 0 } else { at };
            headers.extend_from_slice(name);
            headers.extend_from_slice(&[0; 8]);
            headers.extend_from_slice(&u32::try_from(bytes.len()).unwrap().to_le_bytes());
            headers.extend_from_slice(&u32::try_from(offset).unwrap().to_le_bytes());
            let relocations_at = at(relocations, offset + bytes.len());
            headers.extend_from_slice(&u32::try_from(relocations_at).unwrap().to_le_bytes());
            let lines_at = at(lines, offset + bytes.len() + relocations.len());
            headers.extend_from_slice(&u32::try_from(lines_at).unwrap().to_le_bytes());
            headers
                .extend_from_slice(&u16::try_from(relocations.len() / 10).unwrap().to_le_bytes());
            headers.extend_from_slice(&u16::try_from(lines.len() / 6).unwrap().to_le_bytes());
            headers.extend_from_slice(&0x4000_0040_u32.to_le_bytes());
            data.extend_from_slice(bytes);
            data.extend_from_slice(relocations);
            data.extend_from_slice(lines);
            offset += bytes.len() + relocations.len() + lines.len();
        }
        // Section symbols for `.text$mn` and `.debug$S` with their
        // definitions, and an external symbol in `.text$mn`.
        let symbol = |name: &[u8; 8], value: u32, section: i16, class: u8, aux: u8| {
            let mut bytes = name.to_vec();
            bytes.extend_from_slice(&value.to_le_bytes());
            bytes.extend_from_slice(&section.to_le_bytes());
            bytes.extend_from_slice(&[0, 0, class, aux]);
            bytes
        };
        let definition = |length: usize, checksum: u32| {
            let mut bytes = u32::try_from(length).unwrap().to_le_bytes().to_vec();
            bytes.extend_from_slice(&[1, 0, 0, 0]);
            bytes.extend_from_slice(&checksum.to_le_bytes());
            bytes.extend_from_slice(&[0; 6]);
            bytes
        };
        let mut table = symbol(b".text$mn", 0, 1, COFF_SYM_CLASS_STATIC, 1);
        table.extend_from_slice(&definition(library.code.len(), 0x55));
        table.extend_from_slice(&symbol(b".debug$S", 0, 3, COFF_SYM_CLASS_STATIC, 1));
        table.extend_from_slice(&definition(debug.len(), library.debug_checksum));
        table.extend_from_slice(&symbol(b"cc_symbo", 0, 1, 2, 0));
        let mut object = 0x8664_u16.to_le_bytes().to_vec();
        object.extend_from_slice(&u16::try_from(sections.len()).unwrap().to_le_bytes());
        object.extend_from_slice(&library.stamp.to_le_bytes());
        object.extend_from_slice(&u32::try_from(offset).unwrap().to_le_bytes());
        object.extend_from_slice(&5_u32.to_le_bytes());
        object.extend_from_slice(&[0; 4]);
        object.extend_from_slice(&headers);
        object.extend_from_slice(&data);
        object.extend_from_slice(&table);
        object.extend_from_slice(&4_u32.to_le_bytes());
        object
    }

    /// `indexed_runtime_archive` with the given `//` table and `objects`
    /// (member name, object). Symbol `i` of the first index is defined in
    /// object `owners[i]`; the second index has one symbol per object.
    pub(super) fn indexed_archive_with_names(
        names: &[u8],
        objects: &[(&str, &[u8])],
        owners: &[usize],
    ) -> Vec<u8> {
        let symbol = b"cc_symbol\0";
        let mut first = u32::try_from(owners.len()).unwrap().to_be_bytes().to_vec();
        first.resize(4 + 4 * owners.len(), 0);
        first.extend(owners.iter().flat_map(|_| symbol));
        let count = u32::try_from(objects.len()).unwrap();
        let mut second = count.to_le_bytes().to_vec();
        second.resize(4 + 4 * objects.len(), 0);
        second.extend_from_slice(&count.to_le_bytes());
        for ordinal in 1..=objects.len() {
            second.extend_from_slice(&u16::try_from(ordinal).unwrap().to_le_bytes());
        }
        second.extend(objects.iter().flat_map(|_| symbol));
        let mut offset = AR_MAGIC.len()
            + member("/", &first).len()
            + member("/", &second).len()
            + member("//", names).len();
        let mut offsets = Vec::new();
        for (name, object) in objects {
            offsets.push(u32::try_from(offset).unwrap());
            offset += member(name, object).len();
        }
        for (entry, &owner) in owners.iter().enumerate() {
            first[4 + 4 * entry..8 + 4 * entry].copy_from_slice(&offsets[owner].to_be_bytes());
        }
        for (entry, offset) in offsets.iter().enumerate() {
            second[4 + 4 * entry..8 + 4 * entry].copy_from_slice(&offset.to_le_bytes());
        }
        let mut members = vec![("/", &first[..]), ("/", &second[..]), ("//", names)];
        members.extend_from_slice(objects);
        raw_archive(&members)
    }

    /// What varies in one `cc` library.
    pub(super) struct CcLibrary<'a> {
        /// The directory `cc` built in, as it spells object paths.
        pub(super) dir: &'a str,
        pub(super) object: &'a str,
        /// Whether the member is named by its full path, as older `cc`
        /// versions have `lib.exe` name it, rather than by its file name.
        pub(super) full_member_name: bool,
        pub(super) code: &'a [u8],
        pub(super) rdata: &'a [u8],
        pub(super) stamp: u32,
        pub(super) checksums: [u64; 4],
        pub(super) debug_checksum: u32,
        pub(super) debug_symbol: u32,
        pub(super) date: &'a [u8; 12],
    }

    impl CcLibrary<'_> {
        pub(super) fn bytes(&self) -> Vec<u8> {
            let path = format!("{}\\{}", self.dir, self.object);
            let object = cc_coff_object(self, path.as_bytes());
            let mut names = if self.full_member_name {
                path.into_bytes()
            } else {
                self.object.as_bytes().to_vec()
            };
            names.push(0);
            let mut archive = indexed_archive_with_names(&names, &[("/0", &object)], &[0]);
            let mut pos = AR_MAGIC.len();
            while pos < archive.len() {
                archive[pos + 16..pos + 28].copy_from_slice(self.date);
                let size = parse_ar_decimal(&archive[pos + 48..pos + 58]).unwrap();
                pos += AR_HEADER_LEN + size + (size & 1);
            }
            archive
        }
    }

    const DIR_A: &str = r"C:\ab\target\debug\build\ring-1eab3f9bdc410841\out";
    /// Another build directory, of another length.
    const DIR_B: &str =
        r"C:\Users\someone\src\checkout-b\target\debug\build\ring-1eab3f9bdc410841\out";

    pub(super) fn library_in(dir: &str) -> CcLibrary<'_> {
        CcLibrary {
            dir,
            object: "e46c95d99eadae07-p256-nistz.o",
            full_member_name: true,
            code: b"\x48\x31\xc0\xc3",
            // As long as `.chks64`, which only its name sets apart.
            rdata: b"constant data, thirty-two bytes.",
            stamp: 0x1111_1111,
            checksums: [1, 2, 3, 4],
            debug_checksum: 0x77,
            debug_symbol: 4,
            date: b"1764652800  ",
        }
    }

    /// `library_in(dir)` as built in another directory at another time: the
    /// object's stamp, the `.debug$S` checksums and the member dates differ.
    fn rebuilt_in(dir: &str) -> CcLibrary<'_> {
        CcLibrary {
            stamp: 0x2222_2222,
            checksums: [1, 2, 9, 4],
            debug_checksum: 0x99,
            date: b"1764656400  ",
            ..library_in(dir)
        }
    }

    fn digest(library: &CcLibrary<'_>, dir: &str) -> Option<blake3::Hash> {
        portable_coff_archive_digest(&library.bytes(), dir.as_bytes())
    }

    #[test]
    fn coff_digest_drops_the_build_directory_whatever_its_length() {
        for full_member_name in [true, false] {
            let a = CcLibrary {
                full_member_name,
                ..library_in(DIR_A)
            };
            let b = CcLibrary {
                full_member_name,
                ..rebuilt_in(DIR_B)
            };
            assert_ne!(a.bytes().len(), b.bytes().len());
            let expected = digest(&a, DIR_A).expect("recognized");
            assert_eq!(digest(&b, DIR_B), Some(expected));
            // Windows resolves either separator, any ASCII case and a
            // verbatim prefix to the same directory.
            let respelled = DIR_B.replace('\\', "/").to_ascii_uppercase();
            assert_eq!(digest(&b, &respelled), Some(expected));
            assert_eq!(digest(&b, &format!(r"\\?\{DIR_B}")), Some(expected));
        }
        // Relative and full member names are different names.
        let relative = CcLibrary {
            full_member_name: false,
            ..library_in(DIR_A)
        };
        assert_ne!(digest(&relative, DIR_A), digest(&library_in(DIR_A), DIR_A));
    }

    #[test]
    fn coff_digest_keys_every_byte_it_does_not_drop() {
        let base = digest(&library_in(DIR_A), DIR_A).expect("recognized");
        let changed = [
            CcLibrary {
                code: b"\x48\x31\xc0\x90",
                ..library_in(DIR_A)
            },
            CcLibrary {
                object: "e46c95d99eadae07-p256-other.o",
                ..library_in(DIR_A)
            },
            // The directory in a string the code can read stays keyed.
            CcLibrary {
                rdata: DIR_A.as_bytes(),
                ..library_in(DIR_A)
            },
            // A checksum of a section no path was dropped from.
            CcLibrary {
                checksums: [9, 2, 3, 4],
                ..library_in(DIR_A)
            },
            CcLibrary {
                checksums: [1, 2, 3, 9],
                ..library_in(DIR_A)
            },
            // What the `.debug$S` relocation refers to.
            CcLibrary {
                debug_symbol: 2,
                ..library_in(DIR_A)
            },
        ];
        for library in &changed {
            assert_ne!(digest(library, DIR_A), Some(base));
        }
        let bytes = library_in(DIR_A).bytes();
        let object = bytes.windows(2).rposition(|w| w == b"`\n").unwrap() + 2;
        let end = object + parse_ar_decimal(&bytes[object - 12..object - 2]).unwrap();
        let section = object + 20;
        // `.text$mn` (4 bytes), its two relocations and two line numbers,
        // then `.rdata`, as long as `.chks64`: 8 bytes for each section.
        let relocations = section + 40 * 4 + 4;
        let lines = relocations + 2 * 10;
        let rdata = lines + 2 * 6;
        assert_eq!(&bytes[rdata..rdata + 32], library_in(DIR_A).rdata);
        let debug = section + 40 * 2;
        let debug_relocation = object
            + usize::try_from(u32::from_le_bytes(
                bytes[debug + 24..debug + 28].try_into().unwrap(),
            ))
            .unwrap();
        // The first index holds a count, an offset and `cc_symbol`; the
        // second a count, an offset, a count and an index before it.
        let first = AR_MAGIC.len() + AR_HEADER_LEN;
        let second = first + 18 + AR_HEADER_LEN;
        let edits: [(&str, usize); 19] = [
            ("member mode", object - 20),
            ("machine", object + 1),
            ("characteristics", object + 18),
            ("section name", section),
            ("virtual address", section + 12),
            ("section flags", section + 36),
            (".text$mn relocation", relocations + 4),
            ("last byte of the second relocation", relocations + 19),
            ("last byte of the second line number", lines + 11),
            // Where `.chks64` holds the `.debug$S` checksum.
            (".rdata", rdata + 2 * 8),
            // The section definition of `.text$mn`, no path dropped from it.
            ("section definition length", end - 4 - 18 * 4),
            ("section definition checksum", end - 4 - 18 * 4 + 8),
            // Where in its record the `.debug$S` relocation applies, and the
            // relocation count of that section's definition.
            (".debug$S relocation offset", debug_relocation),
            (".debug$S definition relocation count", end - 4 - 18 * 2 + 4),
            ("symbol value", end - 4 - 18 + 8),
            ("symbol name", end - 4 - 18),
            ("first index name", first + 9),
            ("second index entry", second + 12),
            ("second index name", second + 15),
        ];
        for (what, at) in edits {
            let mut edited = bytes.clone();
            edited[at] ^= 1;
            assert_ne!(
                portable_coff_archive_digest(&edited, DIR_A.as_bytes()),
                Some(base),
                "{what}"
            );
        }
        // Equal strings key equal, and each tree's own directory (a
        // `__FILE__`) keys differently.
        let a = CcLibrary {
            rdata: DIR_A.as_bytes(),
            ..library_in(DIR_A)
        };
        let b = CcLibrary {
            rdata: DIR_A.as_bytes(),
            ..rebuilt_in(DIR_B)
        };
        assert_eq!(digest(&a, DIR_A), digest(&b, DIR_B));
        let b = CcLibrary {
            rdata: DIR_B.as_bytes(),
            ..rebuilt_in(DIR_B)
        };
        assert_ne!(digest(&a, DIR_A), digest(&b, DIR_B));
    }

    #[test]
    fn coff_digest_keys_the_member_each_index_symbol_names() {
        // Two objects, named by their full paths; symbol `i` of the first
        // index is defined in object `owners[i]`.
        let library = |dir: &str, owners: &[usize]| {
            let [(first, first_path), (second, second_path)] = [
                library_in(dir),
                CcLibrary {
                    object: "e46c95d99eadae07-p256-other.o",
                    code: b"\x31\xc0\xc3\x90",
                    ..library_in(dir)
                },
            ]
            .map(|library| {
                let path = format!(r"{dir}\{}", library.object);
                (cc_coff_object(&library, path.as_bytes()), path)
            });
            let names = format!("{first_path}\0{second_path}\0");
            let second_name = format!("/{}", first_path.len() + 1);
            let archive = indexed_archive_with_names(
                names.as_bytes(),
                &[("/0", &first), (&second_name, &second)],
                owners,
            );
            portable_coff_archive_digest(&archive, dir.as_bytes()).expect("recognized")
        };
        let base = library(DIR_A, &[0, 1]);
        assert_eq!(library(DIR_B, &[0, 1]), base);
        // Only the member offset of one first-index entry differs.
        assert_ne!(library(DIR_A, &[0, 0]), base);
        assert_ne!(library(DIR_A, &[1, 1]), base);
    }

    #[test]
    fn coff_digest_leaves_out_only_a_section_definition_the_table_holds() {
        // Symbol `index` of the five, edited the same way in each build.
        let edited = |library: CcLibrary<'_>, index: usize, edit: fn(&mut [u8])| {
            let mut bytes = library.bytes();
            let object = bytes.windows(2).rposition(|w| w == b"`\n").unwrap() + 2;
            let end = object + parse_ar_decimal(&bytes[object - 12..object - 2]).unwrap();
            let symbol = end - 4 - 18 * (5 - index);
            edit(&mut bytes[symbol..symbol + 18]);
            portable_coff_archive_digest(&bytes, library.dir.as_bytes()).expect("recognized")
        };
        // The `.debug$S` section symbol without an aux count defines nothing:
        // the entry after it, its length and checksum included, stays keyed.
        let no_aux = |symbol: &mut [u8]| symbol[17] = 0;
        assert_ne!(
            edited(library_in(DIR_A), 2, no_aux),
            edited(rebuilt_in(DIR_B), 2, no_aux)
        );
        // The last symbol a `.debug$S` section symbol whose definition would
        // lie past the table: nothing past it is read.
        let last = |symbol: &mut [u8]| {
            symbol[8..12].fill(0);
            symbol[12..14].copy_from_slice(&3_i16.to_le_bytes());
            symbol[16] = COFF_SYM_CLASS_STATIC;
            symbol[17] = 1;
        };
        assert_eq!(
            edited(library_in(DIR_A), 4, last),
            edited(rebuilt_in(DIR_B), 4, last)
        );
    }

    #[test]
    fn coff_digest_keys_the_strings_of_an_object_without_symbols() {
        // No sections and no symbols, the table pointer at the string table.
        let library = |strings: &[u8], symbols_at: u32| {
            let mut object = 0x8664_u16.to_le_bytes().to_vec();
            object.extend_from_slice(&[0; 6]);
            object.extend_from_slice(&symbols_at.to_le_bytes());
            object.extend_from_slice(&[0; 8]);
            object.extend_from_slice(&u32::try_from(strings.len() + 4).unwrap().to_le_bytes());
            object.extend_from_slice(strings);
            indexed_runtime_archive(&object)
        };
        let digest = |strings: &[u8], symbols_at| {
            portable_coff_archive_digest(&library(strings, symbols_at), DIR_A.as_bytes())
                .expect("recognized")
        };
        assert_ne!(digest(b"one\0", 20), digest(b"two\0", 20));
        // Without a table pointer the bytes after the headers are not read.
        assert_eq!(digest(b"one\0", 0), digest(b"two\0", 0));
    }

    #[test]
    fn coff_digest_drops_no_other_directory() {
        let other_a = DIR_A.replace("\\out", "\\ou2");
        let other_b = DIR_B.replace("\\out", "\\ou2");
        // Built elsewhere than the archive's directory: nothing is dropped.
        assert_ne!(
            digest(&library_in(&other_a), DIR_A),
            digest(&rebuilt_in(&other_b), DIR_B)
        );
        // A longer directory with the archive's as its prefix is another one.
        let longer_a = format!("{DIR_A}2");
        let longer_b = format!("{DIR_B}2");
        assert_ne!(
            digest(&library_in(&longer_a), DIR_A),
            digest(&rebuilt_in(&longer_b), DIR_B)
        );
    }

    #[test]
    fn coff_digest_hashes_a_debug_section_it_cannot_read_as_it_is() {
        let library = library_in(DIR_A).bytes();
        let object = library.windows(2).rposition(|w| w == b"`\n").unwrap() + 2;
        let debug = object + 20 + 40 * 2;
        let at = |field: usize| {
            object
                + usize::try_from(u32::from_le_bytes(
                    library[debug + field..debug + field + 4]
                        .try_into()
                        .unwrap(),
                ))
                .unwrap()
        };
        let (contents, relocation) = (at(20), at(24));
        let payload = u32::from_le_bytes(library[contents + 8..contents + 12].try_into().unwrap());
        let payload = usize::try_from(payload).unwrap();
        assert_ne!(payload % 4, 0, "the first subsection is padded");
        // Another build directory of the same length: everything else is at
        // the same offset.
        let other = DIR_A.replace(r"\ab\", r"\cd\");
        let elsewhere = library_in(&other).bytes();
        assert_eq!(
            portable_coff_archive_digest(&library, DIR_A.as_bytes()),
            portable_coff_archive_digest(&elsewhere, other.as_bytes())
        );
        let unreadable = [
            // A relocation into the dropped path, nonzero padding, and a
            // subsection running past the section.
            (relocation, 20),
            (contents + 12 + payload, 1),
            (contents + 9, 1),
        ];
        for (offset, byte) in unreadable {
            let edit = |bytes: &[u8], dir: &str| {
                let mut edited = bytes.to_vec();
                edited[offset] = byte;
                // Still recognized, with the path keyed as it is.
                portable_coff_archive_digest(&edited, dir.as_bytes()).expect("recognized")
            };
            assert_ne!(
                edit(&library, DIR_A),
                edit(&elsewhere, &other),
                "byte {offset}"
            );
        }
    }

    /// Prebuilt libraries (webview2-com-sys copies them into its OUT_DIR)
    /// end their `//` table with a newline, and an import library holds
    /// short import members. Both are read, and keyed by content only.
    #[test]
    fn coff_digest_reads_import_libraries_and_newline_ended_name_tables() {
        let names = b"WebView2Loader.dll\0\n";
        let short = runtime_short_import();
        let import = indexed_archive_with_names(names, &[("/0", &short)], &[0]);
        let a = portable_coff_archive_digest(&import, DIR_A.as_bytes()).expect("import library");
        assert_eq!(
            Some(a),
            portable_coff_archive_digest(&import, DIR_B.as_bytes())
        );
        let mut other = runtime_short_import();
        other[20] = b'R';
        let other = indexed_archive_with_names(names, &[("/0", &other)], &[0]);
        assert_ne!(
            Some(a),
            portable_coff_archive_digest(&other, DIR_A.as_bytes())
        );

        let object = cc_coff_object(&library_in(DIR_A), b"obj/loader.obj");
        let prebuilt = indexed_archive_with_names(b"obj/loader.obj\0\n", &[("/0", &object)], &[0]);
        assert!(portable_coff_archive_digest(&prebuilt, DIR_A.as_bytes()).is_some());
        // A name after the newline is not padding.
        let tail = indexed_archive_with_names(b"obj/loader.obj\0\nx\0", &[("/0", &object)], &[0]);
        assert!(portable_coff_archive_digest(&tail, DIR_A.as_bytes()).is_none());
    }

    #[test]
    fn coff_digest_refuses_what_it_cannot_read() {
        let library = library_in(DIR_A).bytes();
        assert!(portable_coff_archive_digest(&library, b"").is_none());
        assert!(portable_coff_archive_digest(&library, br"\\?\").is_none());
        // No linker indexes, and a GNU archive.
        assert!(
            portable_coff_archive_digest(&closed_coff_archive_for_tests(b"x"), b"X:\\d").is_none()
        );
        assert!(
            portable_coff_archive_digest(&gnu_crs_longname_archive_for_tests(b"x"), b"X:\\d")
                .is_none()
        );
        let object = library.windows(2).rposition(|w| w == b"`\n").unwrap() + 2;
        let truncated = |at: usize, value: u32| {
            let mut edited = library.clone();
            edited[at..at + 4].copy_from_slice(&value.to_le_bytes());
            portable_coff_archive_digest(&edited, DIR_A.as_bytes())
        };
        // An optional header, a relocation-count overflow, and headers that
        // point past the object.
        assert!(truncated(object + 16, 1).is_none());
        let flags = object + 20 + 36;
        assert!(truncated(flags, 0x6000_0020).is_some());
        assert!(truncated(flags + 80, 0x6000_0040).is_none());
        assert!(truncated(flags + 80, 0x4000_0020).is_none());
        assert!(truncated(flags + 120, 0xc000_0040).is_none());
        assert!(truncated(object + 20 + 36, COFF_NRELOC_OVFL).is_none());
        assert!(truncated(object + 20 + 20, 0x00ff_ffff).is_none());
        assert!(truncated(object + 20 + 24, 0x00ff_ffff).is_none());
        assert!(truncated(object + 20 + 28, 0x00ff_ffff).is_none());
        assert!(truncated(object + 8, 0x00ff_ffff).is_none());
        assert!(truncated(object + 12, 0x00ff_ffff).is_none());
    }

    #[test]
    fn path_below_needs_a_separator_and_a_name() {
        assert_eq!(path_below(br"X:\d\a.o", br"X:\d"), Some(&b"a.o"[..]));
        assert_eq!(path_below(br"x:/D/a.o", br"X:\d"), Some(&b"a.o"[..]));
        assert_eq!(path_below(br"X:\d\", br"X:\d"), None);
        assert_eq!(path_below(br"X:\d", br"X:\d"), None);
        assert_eq!(path_below(br"X:\dd\a.o", br"X:\d"), None);
        assert_eq!(path_below(br"X:\e\a.o", br"X:\d"), None);
    }

    #[test]
    fn loose_coff_ignores_only_member_dates_in_a_recognized_microsoft_library() {
        let object = runtime_coff_object(b".debug$S", b"CodeView-data");
        let original = indexed_runtime_archive(&object);
        let digest = loose_coff_digest(&original).unwrap();
        let mut next = original.clone();
        let mut pos = AR_MAGIC.len();
        while pos < next.len() {
            let len = parse_ar_decimal(&next[pos + 48..pos + 58]).unwrap();
            next[pos + 16..pos + 28].copy_from_slice(b"1732133600  ");
            pos += AR_HEADER_LEN + len + (len & 1);
        }
        assert_ne!(original, next);
        assert_eq!(loose_coff_digest(&next), Some(digest));
        for needle in [
            b"CodeView-data".as_slice(),
            b"runtime_symbol",
            b"long_runtime_member_name",
        ] {
            let mut changed = next.clone();
            let pos = changed
                .windows(needle.len())
                .position(|w| w == needle)
                .unwrap();
            changed[pos] ^= 32;
            assert_ne!(loose_coff_digest(&changed), Some(digest));
        }
        next[AR_MAGIC.len() + 16] = b'x';
        assert!(loose_coff_digest(&next).is_none());
        assert!(loose_coff_digest(&raw_archive(&[("x.obj/", &object)])).is_none());
        assert!(loose_coff_digest(&indexed_runtime_archive(&[0; 32])).is_none());
        assert!(loose_coff_digest(&indexed_runtime_archive(&object[..2])).is_none());
    }

    #[test]
    fn closed_windows_runtime_archives_accept_embedded_code_data_and_imports() {
        // Ordinary import-descriptor objects have .idata contributions,
        // relocations, a symbol table and its trailing string table.
        let mut descriptor = runtime_coff_object(b".idata$2", &[0; 20]);
        descriptor[44..48].copy_from_slice(&80_u32.to_le_bytes());
        descriptor[52..54].copy_from_slice(&1_u16.to_le_bytes());
        descriptor[56..60].copy_from_slice(&0x4000_0040_u32.to_le_bytes());
        let mut relocation = [0; 10];
        relocation[8..10].copy_from_slice(&3_u16.to_le_bytes());
        descriptor.extend_from_slice(&relocation);
        descriptor[8..12].copy_from_slice(&90_u32.to_le_bytes());
        descriptor[12..16].copy_from_slice(&1_u32.to_le_bytes());
        let mut symbol = [0; 18];
        symbol[..8].copy_from_slice(b"runtime\0");
        symbol[12..14].copy_from_slice(&1_u16.to_le_bytes());
        symbol[16] = 2;
        descriptor.extend_from_slice(&symbol);
        descriptor.extend_from_slice(&4_u32.to_le_bytes());
        for object in [
            runtime_coff_object(b".text", b"code"),
            runtime_coff_object(b".data", b"data"),
            runtime_coff_object(b".data", b".drectve /DEFAULTLIB:helper.lib"),
            runtime_coff_object(b".long_data_section", b"data"),
            runtime_short_import(),
            descriptor,
        ] {
            assert!(
                validate_closed_windows_runtime_archive(&indexed_runtime_archive(&object))
                    .is_some()
            );
        }
        for machine in [0x014c_u16, 0x8664, 0x01c4, 0xaa64] {
            let mut object = runtime_coff_object(b".text", b"code");
            object[..2].copy_from_slice(&machine.to_le_bytes());
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("code.obj/", &object)]))
                    .is_some()
            );
            let mut import = runtime_short_import();
            import[6..8].copy_from_slice(&machine.to_le_bytes());
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("import.obj/", &import)]))
                    .is_some()
            );
        }
        for flags in [0_u16, 1, 2, 4, 8, 12, 14] {
            let mut import = runtime_short_import();
            import[18..20].copy_from_slice(&flags.to_le_bytes());
            assert!(
                validate_closed_windows_runtime_archive(&indexed_runtime_archive(&import))
                    .is_some(),
                "supported import type/name flags {flags}"
            );
        }
    }

    #[test]
    fn closed_windows_runtime_member_padding_accepts_coff_and_gnu_bytes() {
        let first = runtime_coff_object(b".text", b"x");
        let second = runtime_coff_object(b".data", b"yz");
        assert_eq!(first.len(), 61);
        assert_eq!(second.len(), 62);
        // A 16-byte symbol table puts these member headers at 84 and 206.
        // Both index offsets must still select their checked COFF member.
        let mut index = 2_u32.to_be_bytes().to_vec();
        index.extend_from_slice(&84_u32.to_be_bytes());
        index.extend_from_slice(&206_u32.to_be_bytes());
        index.extend_from_slice(b"a\0b\0");
        let archive = raw_archive(&[
            ("/", &index),
            ("first.obj/", &first),
            ("second.obj/", &second),
        ]);
        assert_eq!(archive.len(), 328);
        assert_eq!(archive[205], b'\n');
        assert_eq!(&archive[206..222], b"second.obj/     ");
        for padding in [0, b'\n'] {
            let mut valid = archive.clone();
            valid[205] = padding;
            assert!(
                validate_closed_windows_runtime_archive(&valid).is_some(),
                "supported member padding {padding}"
            );
            valid.push(padding);
            assert!(validate_closed_windows_runtime_archive(&valid).is_none());
        }
        for padding in [b'x', 0xff] {
            let mut bad = archive.clone();
            bad[205] = padding;
            assert!(
                validate_closed_windows_runtime_archive(&bad).is_none(),
                "unsupported member padding {padding}"
            );
        }
        let mut missing_between_members = archive;
        missing_between_members.remove(205);
        assert!(validate_closed_windows_runtime_archive(&missing_between_members).is_none());
        let mut missing_at_end = raw_archive(&[("first.obj/", &first)]);
        assert_eq!(missing_at_end.pop(), Some(b'\n'));
        assert!(validate_closed_windows_runtime_archive(&missing_at_end).is_none());
    }

    #[test]
    fn closed_windows_runtime_bss_has_no_raw_file_extent() {
        let mut bss = runtime_coff_object(b".bss", &[]);
        bss[36..40].copy_from_slice(&16_u32.to_le_bytes());
        bss[40..44].copy_from_slice(&0_u32.to_le_bytes());
        bss[56..60].copy_from_slice(&0x80_u32.to_le_bytes());
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("zero.obj/", &bss)])).is_some(),
            "BSS reserves memory without storing those bytes in the object"
        );
        let mut initialized = bss;
        initialized[20..28].copy_from_slice(b".data\0\0\0");
        initialized[56..60].copy_from_slice(&0x40_u32.to_le_bytes());
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("data.obj/", &initialized)]))
                .is_none(),
            "initialized data cannot point at file offset zero"
        );
    }

    #[test]
    fn closed_windows_runtime_indexes_check_every_member_offset() {
        let first_object = runtime_short_import();
        let mut second_object = runtime_short_import();
        second_object[20..34].copy_from_slice(b"second_symbol_");
        let names = b"runtime_symbol\0second_symbol_\0";
        let mut first = 2_u32.to_be_bytes().to_vec();
        first.extend_from_slice(&[0; 8]);
        first.extend_from_slice(names);
        first.extend_from_slice(&[0; 2]);
        let mut second = 2_u32.to_le_bytes().to_vec();
        second.extend_from_slice(&[0; 8]);
        second.extend_from_slice(&2_u32.to_le_bytes());
        second.extend_from_slice(&1_u16.to_le_bytes());
        second.extend_from_slice(&2_u16.to_le_bytes());
        second.extend_from_slice(names);
        second.extend_from_slice(&[0; 2]);
        let first_header = AR_MAGIC.len() + member("/", &first).len() + member("/", &second).len();
        let second_header = first_header + member("first.obj/", &first_object).len();
        for (index, offset) in [first_header, second_header].into_iter().enumerate() {
            let offset = u32::try_from(offset).unwrap();
            first[4 + index * 4..8 + index * 4].copy_from_slice(&offset.to_be_bytes());
            second[4 + index * 4..8 + index * 4].copy_from_slice(&offset.to_le_bytes());
        }
        let valid = raw_archive(&[
            ("/", &first),
            ("/", &second),
            ("first.obj/", &first_object),
            ("second.obj/", &second_object),
        ]);
        assert!(validate_closed_windows_runtime_archive(&valid).is_some());
        let first_data = AR_MAGIC.len() + AR_HEADER_LEN;
        let second_data = AR_MAGIC.len() + member("/", &first).len() + AR_HEADER_LEN;
        let inside_object = u32::try_from(first_header + AR_HEADER_LEN).unwrap();
        for (slot, wrong) in [
            (first_data + 8, inside_object.to_be_bytes()),
            (second_data + 8, inside_object.to_le_bytes()),
        ] {
            let mut bad_second = valid.clone();
            bad_second[slot..slot + 4].copy_from_slice(&wrong);
            assert!(
                validate_closed_windows_runtime_archive(&bad_second).is_none(),
                "each index must reject its second offset into a member body"
            );
        }
        // Two members, then the symbol count, place the two u16 references
        // at offsets 16 and 18 in the second linker's payload.
        for member in [0_u16, 3] {
            let mut bad_second_symbol = valid.clone();
            let slot = second_data + 18;
            bad_second_symbol[slot..slot + 2].copy_from_slice(&member.to_le_bytes());
            assert!(
                validate_closed_windows_runtime_archive(&bad_second_symbol).is_none(),
                "the second symbol's member index {member} is outside 1..=2"
            );
        }
        for (data, len) in [(first_data, first.len()), (second_data, second.len())] {
            let mut trailing_junk = valid.clone();
            trailing_junk[data + len - 2..data + len].copy_from_slice(b"xy");
            assert!(
                validate_closed_windows_runtime_archive(&trailing_junk).is_none(),
                "index-name padding must contain only NUL bytes"
            );
        }
    }

    #[test]
    fn closed_windows_runtime_names_end_at_the_first_record_terminator() {
        assert_eq!(
            runtime_archive_name(b"member.obj\0rest"),
            Some("member.obj")
        );
        assert_eq!(
            runtime_archive_name(b"member.obj/\nrest"),
            Some("member.obj")
        );
        for bytes in [
            b"\0".as_slice(),
            b"/\n",
            b"member.obj\n",
            b"unterminated",
            b"\xff\0",
        ] {
            assert!(runtime_archive_name(bytes).is_none(), "{bytes:?}");
        }
    }

    #[test]
    fn closed_windows_runtime_longname_tables_require_complete_names_before_padding() {
        for table in [
            b"".as_slice(),
            b"\0\0",
            b"coff.obj\0\0",
            b"gnu.obj/\n\0\0",
            b"first.obj\0second.obj/\n\0",
        ] {
            assert!(validate_runtime_longnames(table).is_some(), "{table:?}");
        }
        for table in [
            b"\0later.obj\0".as_slice(),
            b"first.obj\0\0later.obj\0",
            b"first.obj\0unterminated",
            b"first.obj/\ninvalid\n",
        ] {
            assert!(validate_runtime_longnames(table).is_none(), "{table:?}");
        }
    }

    #[test]
    fn closed_windows_runtime_zero_data_symbols_can_follow_section_headers() {
        // One 20-byte COFF header and one 40-byte section header end at 60.
        for symbol_count in [0_u32, 1] {
            let mut object = runtime_coff_object(b".data", &[]);
            object[8..12].copy_from_slice(&60_u32.to_le_bytes());
            object[12..16].copy_from_slice(&symbol_count.to_le_bytes());
            object[40..44].copy_from_slice(&0_u32.to_le_bytes());
            object[56..60].copy_from_slice(&0x40_u32.to_le_bytes());
            if symbol_count != 0 {
                let mut symbol = [0; 18];
                symbol[..8].copy_from_slice(b"empty\0\0\0");
                symbol[12..14].copy_from_slice(&1_u16.to_le_bytes());
                symbol[16] = 2; // External symbol at the start of the empty section.
                object.extend_from_slice(&symbol);
            }
            object.extend_from_slice(&4_u32.to_le_bytes()); // Empty string table.
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("empty.obj/", &object)]))
                    .is_some(),
                "a table with {symbol_count} symbols may start immediately after the headers"
            );
            object[8..12].copy_from_slice(&59_u32.to_le_bytes());
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &object)]))
                    .is_none(),
                "the symbol table must not overlap the section header"
            );
        }
        // The overlapping pointer targets the BSS flags, which form a
        // complete 128-byte string table in this padded object. Only the
        // header-overlap check rejects it; no later read is out of bounds.
        let mut overlap = runtime_coff_object(b".bss", &[]);
        overlap[8..12].copy_from_slice(&56_u32.to_le_bytes());
        overlap[36..40].copy_from_slice(&16_u32.to_le_bytes());
        overlap[40..44].copy_from_slice(&0_u32.to_le_bytes());
        overlap[56..60].copy_from_slice(&0x80_u32.to_le_bytes());
        overlap.resize(184, 0);
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &overlap)]))
                .is_none()
        );
    }

    #[test]
    fn closed_windows_runtime_longnames_are_unique_before_objects_and_allow_nul_padding() {
        let object = runtime_coff_object(b".text", b"code");
        let mut padded = b"long_runtime_member_name.obj\0".to_vec();
        padded.extend_from_slice(&[0; 4]);
        let empty_index = 0_u32.to_be_bytes();
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[
                ("/", &empty_index),
                ("//", &padded),
                ("/0", &object),
            ]))
            .is_some(),
            "a long-name table may end with all-NUL librarian padding"
        );
        for (case, members) in [
            (
                "duplicate long-name table before objects",
                vec![
                    ("//", padded.as_slice()),
                    ("//", padded.as_slice()),
                    ("/0", object.as_slice()),
                ],
            ),
            (
                "long-name table after an object",
                vec![("code.obj/", object.as_slice()), ("//", padded.as_slice())],
            ),
            (
                "unterminated nonzero long-name table",
                vec![
                    ("//", b"unterminated".as_slice()),
                    ("code.obj/", object.as_slice()),
                ],
            ),
            (
                "index after a long-name table",
                vec![
                    ("//", padded.as_slice()),
                    ("/", empty_index.as_slice()),
                    ("/0", object.as_slice()),
                ],
            ),
            (
                "index after an object",
                vec![
                    ("code.obj/", object.as_slice()),
                    ("/", empty_index.as_slice()),
                ],
            ),
        ] {
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&members)).is_none(),
                "{case}"
            );
        }
    }

    #[test]
    fn closed_windows_runtime_archives_refuse_direct_and_indirect_external_inputs() {
        for name in [b".drectve".as_slice(), b".debug$T", b".debug$P"] {
            let direct = runtime_coff_object(name, b"/DEFAULTLIB:helper.lib");
            assert!(
                validate_closed_windows_runtime_archive(&indexed_runtime_archive(&direct))
                    .is_none()
            );
            // A valid COFF string table can name the same eight-byte section
            // indirectly. Keep an unrelated long name to build that layout.
            let mut indirect = runtime_coff_object(b"long_section_name", b"external");
            let table = 60 + b"external".len();
            indirect.truncate(table);
            indirect.extend_from_slice(&13_u32.to_le_bytes());
            indirect.extend_from_slice(name);
            indirect.push(0);
            assert!(
                validate_closed_windows_runtime_archive(&indexed_runtime_archive(&indirect))
                    .is_none()
            );
        }
        let mut thin = indexed_runtime_archive(&runtime_short_import());
        thin[..8].copy_from_slice(b"!<thin>\n");
        assert!(validate_closed_windows_runtime_archive(&thin).is_none());
        for unknown in [
            b"opaque".as_slice(),
            b"BC\xc0\xdeLLVM bitcode",
            b"\0\0\xff\xff\x01\0LTCG object",
            b"\0\0\xff\xff\x02\0bigobj",
        ] {
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("unknown.obj/", unknown)]))
                    .is_none()
            );
        }
    }

    #[test]
    fn closed_windows_runtime_archive_bounds_and_import_versions_fail_closed() {
        let good = closed_coff_archive_for_tests(b"payload");
        for end in 0..good.len() {
            assert!(
                validate_closed_windows_runtime_archive(&good[..end]).is_none(),
                "truncation {end}"
            );
        }
        let import = runtime_short_import();
        for (offset, bytes) in [
            (4, 1_u16.to_le_bytes().to_vec()),
            (4, 2_u16.to_le_bytes().to_vec()),
            (6, 0xffff_u16.to_le_bytes().to_vec()),
            (12, u32::MAX.to_le_bytes().to_vec()),
            (18, 3_u16.to_le_bytes().to_vec()),
            (18, 16_u16.to_le_bytes().to_vec()),
            (18, 0x8000_u16.to_le_bytes().to_vec()),
        ] {
            let mut bad = import.clone();
            bad[offset..offset + bytes.len()].copy_from_slice(&bytes);
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &bad)]))
                    .is_none(),
                "import field {offset}"
            );
        }
        for names in [b"\0ucrtbase.dll\0".as_slice(), b"runtime_symbol\0\0"] {
            let mut bad = import[..20].to_vec();
            bad[12..16].copy_from_slice(&u32::try_from(names.len()).unwrap().to_le_bytes());
            bad.extend_from_slice(names);
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &bad)]))
                    .is_none(),
                "short imports require both nonempty names, even with a correct data size"
            );
        }
        let mut bad = import;
        *bad.last_mut().unwrap() = b'x';
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &bad)])).is_none()
        );
        let object = runtime_coff_object(b".text", b"code");
        for (offset, bytes) in [
            (0, 0xffff_u16.to_le_bytes().to_vec()),
            (2, 0_u16.to_le_bytes().to_vec()),
            (2, u16::MAX.to_le_bytes().to_vec()),
            (8, u32::MAX.to_le_bytes().to_vec()),
            (12, 1_u32.to_le_bytes().to_vec()),
            (16, 1_u16.to_le_bytes().to_vec()),
            (18, 0x2000_u16.to_le_bytes().to_vec()),
            (36, u32::MAX.to_le_bytes().to_vec()),
            (40, 1_u32.to_le_bytes().to_vec()),
            (44, u32::MAX.to_le_bytes().to_vec()),
            (52, 1_u16.to_le_bytes().to_vec()),
            (56, 0x6100_0020_u32.to_le_bytes().to_vec()),
        ] {
            let mut bad = object.clone();
            bad[offset..offset + bytes.len()].copy_from_slice(&bytes);
            if offset == 44 {
                bad[52..54].copy_from_slice(&1_u16.to_le_bytes());
            }
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &bad)]))
                    .is_none(),
                "COFF field {offset}"
            );
        }
        let valid = runtime_coff_object(b"long_section_name", b"code");
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("code.obj/", &valid)]))
                .is_some()
        );
        for offset in [b"/0", b"/3"] {
            let mut bad = valid.clone();
            bad[20..22].copy_from_slice(offset);
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("bad.obj/", &bad)]))
                    .is_none(),
                "a long section name cannot start inside the string-table length field"
            );
        }
    }

    #[test]
    fn closed_windows_runtime_indexes_cannot_hide_unvalidated_members() {
        let good = indexed_runtime_archive(&runtime_short_import());
        assert!(validate_closed_windows_runtime_archive(&good).is_some());
        // Redirect either linker index into member data instead of an actual
        // validated archive header, even if that byte offset is in bounds.
        let first_data = AR_MAGIC.len() + AR_HEADER_LEN;
        let first_size = parse_ar_decimal(&good[AR_MAGIC.len() + 48..AR_MAGIC.len() + 58]).unwrap();
        let second_header = first_data + first_size + (first_size & 1);
        let second_data = second_header + AR_HEADER_LEN;
        for symbol_start in [first_data + 8, second_data + 14] {
            let mut empty_symbol = good.clone();
            empty_symbol[symbol_start] = 0;
            assert!(validate_closed_windows_runtime_archive(&empty_symbol).is_none());
        }
        let mut unterminated_symbol = good.clone();
        unterminated_symbol[first_data + first_size - 1] = b'x';
        assert!(validate_closed_windows_runtime_archive(&unterminated_symbol).is_none());
        for (offset, wrong) in [
            (first_data + 4, 9_u32.to_be_bytes()),
            (second_data + 4, 9_u32.to_le_bytes()),
        ] {
            let mut bad = good.clone();
            bad[offset..offset + 4].copy_from_slice(&wrong);
            assert!(validate_closed_windows_runtime_archive(&bad).is_none());
        }
        for member in [0_u16, 2] {
            let mut bad_index = good.clone();
            bad_index[second_data + 12..second_data + 14].copy_from_slice(&member.to_le_bytes());
            assert!(
                validate_closed_windows_runtime_archive(&bad_index).is_none(),
                "the fixture has one member, so index {member} is outside 1..=1"
            );
        }
        for (names, reference) in [
            (b"member.obj\0".as_slice(), "/1"),
            (b"unterminated".as_slice(), "/0"),
            (b"member.obj\0".as_slice(), "/999"),
            (b"\0\0".as_slice(), "/0"),
        ] {
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[
                    ("//", names),
                    (reference, &runtime_short_import())
                ]))
                .is_none()
            );
        }
    }

    #[test]
    fn closed_windows_runtime_archives_refuse_unmodeled_index_and_name_formats() {
        let object = runtime_coff_object(b".text", b"code");
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("code.obj/", &object)]))
                .is_some()
        );
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[("__.SYMDEF", &object)]))
                .is_none(),
            "a raw BSD index name must not be treated as an ordinary COFF member"
        );
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[
                ("/SYM64/", &[0; 8]),
                ("code.obj/", &object),
            ]))
            .is_none()
        );
        assert!(
            validate_closed_windows_runtime_archive(&bsd_archive(&[(
                "long_runtime_member_name.obj",
                32,
                &object
            ),]))
            .is_none()
        );
        for name in [
            "__.SYMDEF",
            "__.SYMDEF SORTED",
            "__.SYMDEF_64",
            "__.SYMDEF_64 SORTED",
        ] {
            assert!(
                validate_closed_windows_runtime_archive(&bsd_archive(&[
                    (name, 24, &[0; 8]),
                    ("code.obj", 12, &object),
                ]))
                .is_none()
            );
        }
    }

    #[test]
    fn closed_windows_runtime_name_limits_bound_each_reference_lookup() {
        let object = runtime_coff_object(b".text", b"code");
        let expected = "n".repeat(256);
        for terminator in [b"\0".as_slice(), b"/\n"] {
            let mut at_limit = vec![b'n'; 256];
            at_limit.extend_from_slice(terminator);
            assert_eq!(runtime_archive_name(&at_limit), Some(expected.as_str()));
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[
                    ("//", &at_limit),
                    ("/0", &object),
                    ("/0", &object),
                ]))
                .is_some(),
                "both NUL and GNU names admit exactly 256 logical bytes"
            );
            let mut too_long = vec![b'n'; 257];
            too_long.extend_from_slice(terminator);
            assert!(
                validate_closed_windows_runtime_archive(&raw_archive(&[
                    ("//", &too_long),
                    ("/0", &object),
                ]))
                .is_none()
            );
        }
        let mut utf8_name = "n".repeat(254);
        utf8_name.push('é');
        assert_eq!(utf8_name.len(), 256);
        let mut utf8_gnu = utf8_name.as_bytes().to_vec();
        utf8_gnu.extend_from_slice(b"/\n");
        assert_eq!(runtime_archive_name(&utf8_gnu), Some(utf8_name.as_str()));
        assert!(
            validate_closed_windows_runtime_archive(&raw_archive(&[
                ("//", &utf8_gnu),
                ("/0", &object),
            ]))
            .is_some()
        );
        for (length, accepted) in [(256, true), (257, false), (4096, false)] {
            let name = vec![b's'; length];
            let object = runtime_coff_object(&name, b"code");
            assert_eq!(
                validate_closed_windows_runtime_archive(&raw_archive(&[("code.obj/", &object)]))
                    .is_some(),
                accepted,
                "indirect COFF section name length {length}"
            );
        }
        let mut large_names = vec![b'a'; 4096];
        large_names.push(0);
        let second = large_names.len();
        large_names.extend(std::iter::repeat_n(b'b', 4096));
        large_names.push(0);
        for offset in [0, second, 0, second] {
            assert!(runtime_longname(&large_names, &offset.to_string()).is_none());
        }
        assert!(validate_runtime_longnames(&large_names).is_none());
    }

    fn elf_object_with_section_type(
        section_name: &[u8],
        section_type: u32,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut object = vec![0_u8; 64];
        object[..4].copy_from_slice(b"\x7fELF");
        object[4] = 2; // ELFCLASS64
        object[5] = 1; // ELFDATA2LSB
        object[6] = 1; // EV_CURRENT
        object[16..18].copy_from_slice(&1_u16.to_le_bytes()); // ET_REL
        object[18..20].copy_from_slice(&62_u16.to_le_bytes()); // EM_X86_64
        object[20..24].copy_from_slice(&1_u32.to_le_bytes());
        object[52..54].copy_from_slice(&64_u16.to_le_bytes());
        object[58..60].copy_from_slice(&64_u16.to_le_bytes());
        object[60..62].copy_from_slice(&3_u16.to_le_bytes());
        object[62..64].copy_from_slice(&2_u16.to_le_bytes());

        let payload_offset = object.len();
        object.extend_from_slice(payload);
        let names_offset = object.len();
        let mut names = vec![0];
        let payload_name_offset = names.len();
        names.extend_from_slice(section_name);
        names.push(0);
        let table_name_offset = names.len();
        names.extend_from_slice(b".shstrtab\0");
        object.extend_from_slice(&names);
        while !object.len().is_multiple_of(8) {
            object.push(0);
        }
        let section_offset = object.len();
        object.resize(section_offset + 3 * 64, 0);
        object[40..48].copy_from_slice(&(section_offset as u64).to_le_bytes());

        let payload_header = section_offset + 64;
        object[payload_header..payload_header + 4]
            .copy_from_slice(&(payload_name_offset as u32).to_le_bytes());
        object[payload_header + 4..payload_header + 8].copy_from_slice(&section_type.to_le_bytes());
        object[payload_header + 24..payload_header + 32]
            .copy_from_slice(&(payload_offset as u64).to_le_bytes());
        object[payload_header + 32..payload_header + 40]
            .copy_from_slice(&(payload.len() as u64).to_le_bytes());
        object[payload_header + 48..payload_header + 56].copy_from_slice(&1_u64.to_le_bytes());

        let names_header = section_offset + 2 * 64;
        object[names_header..names_header + 4]
            .copy_from_slice(&(table_name_offset as u32).to_le_bytes());
        object[names_header + 4..names_header + 8].copy_from_slice(&3_u32.to_le_bytes());
        object[names_header + 24..names_header + 32]
            .copy_from_slice(&(names_offset as u64).to_le_bytes());
        object[names_header + 32..names_header + 40]
            .copy_from_slice(&(names.len() as u64).to_le_bytes());
        object[names_header + 48..names_header + 56].copy_from_slice(&1_u64.to_le_bytes());
        object
    }

    fn elf_object_with_section(section_name: &[u8], payload: &[u8]) -> Vec<u8> {
        elf_object_with_section_type(section_name, 1, payload)
    }

    fn elf32be_object(payload: &[u8]) -> Vec<u8> {
        let mut object = vec![0_u8; 52];
        object[..4].copy_from_slice(b"\x7fELF");
        object[4] = 1; // ELFCLASS32
        object[5] = 2; // ELFDATA2MSB
        object[6] = 1; // EV_CURRENT
        object[16..18].copy_from_slice(&1_u16.to_be_bytes()); // ET_REL
        object[18..20].copy_from_slice(&2_u16.to_be_bytes()); // EM_SPARC
        object[20..24].copy_from_slice(&1_u32.to_be_bytes());
        object[40..42].copy_from_slice(&52_u16.to_be_bytes());
        object[46..48].copy_from_slice(&40_u16.to_be_bytes());
        object[48..50].copy_from_slice(&3_u16.to_be_bytes());
        object[50..52].copy_from_slice(&2_u16.to_be_bytes());

        let payload_offset = object.len();
        object.extend_from_slice(payload);
        let names_offset = object.len();
        let names = b"\0.data\0.shstrtab\0";
        object.extend_from_slice(names);
        while !object.len().is_multiple_of(4) {
            object.push(0);
        }
        let section_offset = object.len();
        object.resize(section_offset + 3 * 40, 0);
        object[32..36].copy_from_slice(&(section_offset as u32).to_be_bytes());

        let payload_header = section_offset + 40;
        object[payload_header..payload_header + 4].copy_from_slice(&1_u32.to_be_bytes());
        object[payload_header + 4..payload_header + 8].copy_from_slice(&1_u32.to_be_bytes());
        object[payload_header + 16..payload_header + 20]
            .copy_from_slice(&(payload_offset as u32).to_be_bytes());
        object[payload_header + 20..payload_header + 24]
            .copy_from_slice(&(payload.len() as u32).to_be_bytes());
        object[payload_header + 32..payload_header + 36].copy_from_slice(&1_u32.to_be_bytes());

        let names_header = section_offset + 2 * 40;
        object[names_header..names_header + 4].copy_from_slice(&7_u32.to_be_bytes());
        object[names_header + 4..names_header + 8].copy_from_slice(&3_u32.to_be_bytes());
        object[names_header + 16..names_header + 20]
            .copy_from_slice(&(names_offset as u32).to_be_bytes());
        object[names_header + 20..names_header + 24]
            .copy_from_slice(&(names.len() as u32).to_be_bytes());
        object[names_header + 32..names_header + 36].copy_from_slice(&1_u32.to_be_bytes());
        object
    }

    pub(super) fn elf_object(payload: &[u8]) -> Vec<u8> {
        elf_object_with_section(b".data", payload)
    }

    /// GNU parser fixtures use structurally valid ELF objects by default.
    /// Tests for unknown/bitcode payloads call [`raw_archive`] explicitly.
    fn archive(members: &[(&str, &[u8])]) -> Vec<u8> {
        let mut a = AR_MAGIC.to_vec();
        for (name, data) in members {
            let wrapped;
            let data = if matches!(classify(name), Member::Object)
                && !has_macho_magic(data)
                && !is_known_elf_relocatable_object(data)
            {
                wrapped = elf_object(data);
                wrapped.as_slice()
            } else {
                data
            };
            a.extend_from_slice(&member(name, data));
        }
        a
    }

    // A realistic GNU symbol-table payload (its exact bytes don't matter to the
    // parser; only that it is stable across clones, which it is for GNU).
    const SYMTAB: &[u8] = b"\x00\x00\x00\x01\x00\x00\x00\x68foo\x00";

    /// One 60-byte header the way binutils writes it: fill with spaces, then
    /// print only the fields the writer sets. `None` leaves a field blank.
    fn binutils_header(name: &str, numeric: [Option<&str>; 4], size: usize) -> Vec<u8> {
        let mut h = vec![b' '; AR_HEADER_LEN];
        h[..name.len()].copy_from_slice(name.as_bytes());
        // date (12), uid (6), gid (6), mode (8)
        for (value, start) in numeric.into_iter().zip([16, 28, 34, 40]) {
            if let Some(value) = value {
                h[start..start + value.len()].copy_from_slice(value.as_bytes());
            }
        }
        let size = size.to_string();
        h[48..48 + size.len()].copy_from_slice(size.as_bytes());
        h[58..60].copy_from_slice(b"`\n");
        h
    }

    /// The byte layout GNU `ar crs` (deterministic mode) writes for one object
    /// whose name does not fit the 16-byte field:
    /// - `/` symbol table: date/uid/gid/mode `0`, map NUL-padded to even size;
    /// - `//` long-name table: only name and size set, the rest BLANK; the
    ///   size is rounded up to even with the `\n` pad counted inside it;
    /// - the object: `/0` reference, date/uid/gid `0`, mode `644`.
    pub(super) fn gnu_crs_longname_archive(object_name: &str, object: &[u8]) -> Vec<u8> {
        assert!(object_name.len() > 15, "must force the `//` table");
        let mut longnames = format!("{object_name}/\n").into_bytes();
        if longnames.len() % 2 == 1 {
            longnames.push(b'\n');
        }
        let symbol = b"kache_archive_probe\0";
        let mut map_len = 4 + 4 + symbol.len();
        map_len += map_len % 2;
        let object_offset =
            AR_MAGIC.len() + AR_HEADER_LEN + map_len + AR_HEADER_LEN + longnames.len();
        let mut map = Vec::with_capacity(map_len);
        map.extend_from_slice(&1_u32.to_be_bytes());
        map.extend_from_slice(&u32::try_from(object_offset).unwrap().to_be_bytes());
        map.extend_from_slice(symbol);
        map.resize(map_len, 0);

        let zero = Some("0");
        let mut a = AR_MAGIC.to_vec();
        a.extend_from_slice(&binutils_header("/", [zero, zero, zero, zero], map.len()));
        a.extend_from_slice(&map);
        a.extend_from_slice(&binutils_header("//", [None; 4], longnames.len()));
        a.extend_from_slice(&longnames);
        assert_eq!(a.len(), object_offset);
        a.extend_from_slice(&binutils_header(
            "/0",
            [zero, zero, zero, Some("644")],
            object.len(),
        ));
        a.extend_from_slice(object);
        if object.len() % 2 == 1 {
            a.push(b'\n');
        }
        a
    }

    /// Offset of the `//` header's date field in [`gnu_crs_longname_archive`].
    fn longname_header_start(archive: &[u8]) -> usize {
        let map_len = parse_ar_decimal(&archive[AR_MAGIC.len() + 48..AR_MAGIC.len() + 58]).unwrap();
        let start = AR_MAGIC.len() + AR_HEADER_LEN + map_len;
        assert_eq!(&archive[start..start + 2], b"//");
        start
    }

    #[test]
    fn gnu_crs_longname_table_with_blank_fields_hashes_structurally() {
        // GNU `ar` writes the `//` header with blank date/uid/gid/mode. Every
        // `cc` archive has that table (its member names exceed 15 bytes), so
        // rejecting blanks sent all of them to the path-bound fallback.
        let object = elf_object(b"kache blank longname payload");
        let a = gnu_crs_longname_archive("cafca65b3467684e-probe.o", &object);
        let start = longname_header_start(&a);
        assert!(
            a[start + 16..start + 48].iter().all(|&b| b == b' '),
            "fixture must carry the blank fields GNU ar writes"
        );

        let digest = gnu_archive_hash(&a).expect("GNU arm claims a real `ar crs` layout");
        assert!(digest.starts_with("gnu-ar-v2:"));
        assert_eq!(portable_static_archive_hash(&a), Some(digest.clone()));

        // The same members archived from another directory hash the same.
        let b = gnu_crs_longname_archive("cafca65b3467684e-probe.o", &object);
        assert_eq!(gnu_archive_hash(&b), Some(digest));
    }

    #[test]
    fn gnu_blank_longname_timestamp_never_collides_with_zero() {
        let object = elf_object(b"payload");
        let blank = gnu_crs_longname_archive("cafca65b3467684e-probe.o", &object);
        let start = longname_header_start(&blank);
        let mut zero = blank.clone();
        zero[start + 16] = b'0';
        let blank = gnu_archive_hash(&blank).unwrap();
        let zero = gnu_archive_hash(&zero).expect("a numeric `//` date still parses");
        assert_ne!(blank, zero, "blank and 0 timestamps are distinct states");
    }

    #[test]
    fn gnu_blank_fields_only_accepted_where_gnu_ar_writes_them() {
        let object = elf_object(b"payload");
        let good = gnu_crs_longname_archive("cafca65b3467684e-probe.o", &object);
        assert!(gnu_archive_hash(&good).is_some());

        // binutils always prints the symbol table's date.
        let mut symtab_blank = good.clone();
        symtab_blank[AR_MAGIC.len() + 16] = b' ';
        assert!(portable_static_archive_hash(&symtab_blank).is_none());

        // `/SYM64/` goes through the same arm, and the module doc names it.
        let map = b"\x00\x00\x00\x00\x00\x00\x00\x58foo\x00";
        let sym64 = archive(&[("/SYM64/", map), ("foo.o/", b"OBJ\n")]);
        assert!(gnu_archive_hash(&sym64).is_some());
        let mut sym64_blank = sym64;
        sym64_blank[AR_MAGIC.len() + 16..AR_MAGIC.len() + 28].fill(b' ');
        assert!(portable_static_archive_hash(&sym64_blank).is_none());

        // ...and every object member's date.
        let object_header = good.len() - object.len() - object.len() % 2 - AR_HEADER_LEN;
        assert_eq!(&good[object_header..object_header + 2], b"/0");
        let mut object_blank = good.clone();
        object_blank[object_header + 16] = b' ';
        assert!(portable_static_archive_hash(&object_blank).is_none());

        // Size is always set, including on `//`.
        let start = longname_header_start(&good);
        let mut size_blank = good.clone();
        size_blank[start + 48..start + 58].fill(b' ');
        assert!(portable_static_archive_hash(&size_blank).is_none());

        // A partly blank or non-decimal `//` date is not the blank state.
        for garbage in [&b" 0"[..], b"0x", b"\t", b"-1"] {
            let mut bad = good.clone();
            bad[start + 16..start + 16 + garbage.len()].copy_from_slice(garbage);
            assert!(
                portable_static_archive_hash(&bad).is_none(),
                "`//` date {garbage:?} must fail closed"
            );
        }
    }

    #[test]
    fn gnu_longname_table_has_one_canonical_slot() {
        let first = archive(&[("//", b"object.o/\n"), ("/0", b"object")]);
        assert!(gnu_archive_hash(&first).is_some());

        let after_symtab = archive(&[("/", SYMTAB), ("//", b"object.o/\n"), ("/0", b"object")]);
        assert!(gnu_archive_hash(&after_symtab).is_some());

        let misplaced = archive(&[
            ("first.o/", b"first"),
            ("//", b"second.o/\n"),
            ("/0", b"second"),
        ]);
        assert!(gnu_archive_hash(&misplaced).is_none());
    }

    #[test]
    fn bsd_magic_gate_handles_short_exact_and_wrong_prefixes() {
        assert!(bsd_archive_hash(b"").is_none());
        assert!(bsd_archive_hash(AR_MAGIC).is_none());
        assert!(bsd_archive_hash(b"!<arch>?").is_none());
    }

    #[test]
    fn macho_magic_recognizes_every_supported_width_and_endian() {
        for magic in [
            &b"\xce\xfa\xed\xfe"[..],
            &b"\xfe\xed\xfa\xce"[..],
            &b"\xcf\xfa\xed\xfe"[..],
            &b"\xfe\xed\xfa\xcf"[..],
        ] {
            assert!(has_macho_magic(magic));
        }
        for other in [&b""[..], &b"\xce\xfa\xed"[..], &b"\x7fELF"[..]] {
            assert!(!has_macho_magic(other));
        }
    }

    #[test]
    fn elf_machine_shape_matrix_is_explicit() {
        let accepted = [
            (2, 1, MachEndian::Big),
            (3, 1, MachEndian::Little),
            (8, 1, MachEndian::Little),
            (8, 1, MachEndian::Big),
            (8, 2, MachEndian::Little),
            (8, 2, MachEndian::Big),
            (20, 1, MachEndian::Little),
            (40, 1, MachEndian::Little),
            (42, 1, MachEndian::Little),
            (21, 2, MachEndian::Little),
            (50, 2, MachEndian::Little),
            (183, 2, MachEndian::Little),
            (247, 2, MachEndian::Little),
            (22, 2, MachEndian::Big),
            (43, 2, MachEndian::Big),
            (62, 2, MachEndian::Little),
            (258, 2, MachEndian::Little),
            (243, 1, MachEndian::Little),
            (243, 2, MachEndian::Little),
        ];
        for (machine, class, endian) in accepted {
            assert!(
                elf_machine_shape_is_supported(machine, class, endian),
                "machine {machine}, class {class} must be accepted"
            );
        }

        let rejected = [
            (2, 1, MachEndian::Little),
            (2, 2, MachEndian::Big),
            (3, 1, MachEndian::Big),
            (3, 2, MachEndian::Little),
            (8, 3, MachEndian::Little),
            (20, 2, MachEndian::Little),
            (40, 2, MachEndian::Little),
            (42, 2, MachEndian::Little),
            (21, 1, MachEndian::Little),
            (50, 1, MachEndian::Little),
            (183, 1, MachEndian::Little),
            (247, 1, MachEndian::Little),
            (22, 2, MachEndian::Little),
            (22, 1, MachEndian::Big),
            (43, 2, MachEndian::Little),
            (43, 1, MachEndian::Big),
            (62, 2, MachEndian::Big),
            (62, 1, MachEndian::Little),
            (258, 2, MachEndian::Big),
            (243, 1, MachEndian::Big),
            (243, 3, MachEndian::Little),
            (0xffff, 2, MachEndian::Little),
        ];
        for (machine, class, endian) in rejected {
            assert!(
                !elf_machine_shape_is_supported(machine, class, endian),
                "machine {machine}, class {class} must be rejected"
            );
        }
    }

    #[test]
    fn elf_section_layout_checks_each_boundary_independently() {
        assert!(elf_section_layout_is_supported(64, 64, 3, 2));
        assert!(elf_section_layout_is_supported(64, 65, 3, 2));
        for (header_len, offset, count, names) in [
            (64, 64, 0, 1),
            (64, 64, 3, 0),
            (64, 64, 3, 3),
            (64, 63, 3, 2),
        ] {
            assert!(!elf_section_layout_is_supported(
                header_len, offset, count, names
            ));
        }
    }

    #[test]
    fn elf_header_and_section_bounds_fail_closed_one_field_at_a_time() {
        let valid64 = elf_object(b"payload");
        let mut bad_magic = valid64.clone();
        bad_magic[0] = 0;
        assert!(parse_known_elf_relocatable_object(&bad_magic).is_none());
        let mut bad_version = valid64.clone();
        bad_version[6] = 2;
        assert!(parse_known_elf_relocatable_object(&bad_version).is_none());

        let valid32 = elf32be_object(b"payload");
        for range in [40..42, 46..48] {
            let mut malformed = valid32.clone();
            malformed[range].fill(0);
            assert!(parse_known_elf_relocatable_object(&malformed).is_none());
        }
        for range in [52..54, 58..60] {
            let mut malformed = valid64.clone();
            malformed[range].fill(0);
            assert!(parse_known_elf_relocatable_object(&malformed).is_none());
        }

        let section_offset =
            usize::try_from(u64::from_le_bytes(valid64[40..48].try_into().unwrap())).unwrap();
        let payload_header = section_offset + 64;
        let mut out_of_bounds = valid64.clone();
        out_of_bounds[payload_header + 24..payload_header + 32]
            .copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(parse_known_elf_relocatable_object(&out_of_bounds).is_none());

        let mut nobits = out_of_bounds;
        nobits[payload_header + 4..payload_header + 8].copy_from_slice(&8_u32.to_le_bytes());
        assert!(
            parse_known_elf_relocatable_object(&nobits).is_some(),
            "SHT_NOBITS occupies no file bytes"
        );
    }

    #[test]
    fn identical_content_different_member_names_hash_differ() {
        // Member names remain observable after rustc bundles this archive into
        // an rlib, so even same-length cc path prefixes must re-key.
        let obj1 = b"\x7fELF-object-one-contents";
        let obj2 = b"\x7fELF-object-two-contents!"; // even len
        let clone_a = archive(&[
            ("/", SYMTAB),
            ("//", b"cafca65b3467684e-a.o/\ncafca65b3467684e-b.o/\n"),
            ("/0", obj1),
            ("/22", obj2),
        ]);
        let clone_b = archive(&[
            ("/", SYMTAB),
            ("//", b"4af22b2a007cb61a-a.o/\n4af22b2a007cb61a-b.o/\n"),
            ("/0", obj1),
            ("/22", obj2),
        ]);
        let ha = portable_static_archive_hash(&clone_a).expect("clone-a parses");
        let hb = portable_static_archive_hash(&clone_b).expect("clone-b parses");
        assert_ne!(
            ha, hb,
            "effective member names are part of archive identity"
        );
    }

    #[test]
    fn changed_object_content_changes_hash() {
        // #421 must be preserved: a real object-byte change re-keys.
        let a = archive(&[("/", SYMTAB), ("//", b"x.o/\n"), ("/0", b"object-vONE")]);
        let b = archive(&[("/", SYMTAB), ("//", b"x.o/\n"), ("/0", b"object-vTWO")]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn member_timestamp_changes_hash() {
        let a = archive(&[("object.o/", b"same object")]);
        let mut b = a.clone();
        b[AR_MAGIC.len() + 16..AR_MAGIC.len() + 28].fill(b' ');
        b[AR_MAGIC.len() + 16] = b'1';
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn longname_reference_requires_a_valid_table_entry() {
        assert!(portable_static_archive_hash(&archive(&[("/0", b"obj")])).is_none());

        let mid_entry = archive(&[("//", b"first.o/\nsecond.o/\n"), ("/2", b"obj")]);
        assert!(portable_static_archive_hash(&mid_entry).is_none());

        let unterminated = archive(&[("//", b"first.o"), ("/0", b"obj")]);
        assert!(portable_static_archive_hash(&unterminated).is_none());
    }

    #[test]
    fn changed_symbol_table_changes_hash() {
        // A stale/crafted symbol table that disagrees with the members must NOT
        // collide with one that links differently — the symtab is hashed, not
        // dropped.
        let a = archive(&[("/", SYMTAB), ("foo.o/", b"obj-data")]);
        let b = archive(&[
            ("/", b"\x00\x00\x00\x01\x00\x00\x00\x99bar\x00"),
            ("foo.o/", b"obj-data"),
        ]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn member_order_changes_hash() {
        // Order is link-significant; reordering members must re-key.
        let a = archive(&[("a.o/", b"aaaa"), ("b.o/", b"bbbb")]);
        let b = archive(&[("a.o/", b"bbbb"), ("b.o/", b"aaaa")]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn longname_table_content_changes_hash() {
        // The complete effective name mapping is identity-bearing.
        let a = archive(&[("//", b"aaaaaaaa/\n"), ("/0", b"obj")]);
        let b = archive(&[("//", b"bbbbbbbb/\n"), ("/0", b"obj")]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn longname_table_length_change_changes_hash() {
        // codex review #471: the `//` table's LENGTH shifts the absolute member
        // offsets the symbol table stores. A different-LENGTH `//` (with the same
        // raw symtab + object bytes) must re-key, or a stale/crafted symtab could
        // point at a different member yet collide. Both content and length are hashed.
        let a = archive(&[("/", SYMTAB), ("//", b"aaaaaaaa/\n"), ("/0", b"obj")]);
        let b = archive(&[
            ("/", SYMTAB),
            ("//", b"aaaaaaaaaaaaaaaa/\n"),
            ("/0", b"obj"),
        ]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn output_is_domain_tagged() {
        let a = archive(&[("obj.o/", b"obj")]);
        assert!(
            portable_static_archive_hash(&a)
                .unwrap()
                .starts_with("gnu-ar-v2:"),
            "portable digest must be textually distinct from the whole-file fallback"
        );
    }

    #[test]
    fn symbol_table_must_be_first() {
        // A `/` symtab after a regular member is not a plain GNU archive.
        let a = archive(&[("/0", b"obj"), ("/", SYMTAB)]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn second_symbol_table_falls_back_coff_like() {
        // COFF `.lib` has two leading `/` linker members -> must fall back.
        let a = archive(&[("/", SYMTAB), ("/", SYMTAB), ("/0", b"obj")]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn misplaced_longname_table_falls_back() {
        // `//` after a regular member (not in the optional first/second slot).
        let a = archive(&[("/0", b"obj"), ("//", b"x.o/\n")]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn darwin64_symdef_with_gnu_member_falls_back() {
        // A Darwin64 ranlib member followed by a GNU `/0` name ref is a mixed
        // layout: the GNU arm rejects the `__.SYMDEF_64` marker and the BSD
        // arm rejects the GNU name shape -> whole-file fallback, never a guess.
        let a = archive(&[("__.SYMDEF_64", b"symdef64data"), ("/0", b"obj")]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn sym64_and_sym32_with_identical_bytes_hash_differently() {
        // `/` (32-bit armap) and `/SYM64/` (64-bit armap) interpret the SAME
        // bytes with different word widths, so they must never collide even when
        // their member data + objects are byte-identical (codex review #471).
        let map = b"\x00\x00\x00\x00\x00\x00\x00\x58foo\x00";
        let a32 = archive(&[("/", map), ("foo.o/", b"OBJ\n")]);
        let a64 = archive(&[("/SYM64/", map), ("foo.o/", b"OBJ\n")]);
        assert_ne!(
            portable_static_archive_hash(&a32).unwrap(),
            portable_static_archive_hash(&a64).unwrap(),
        );
    }

    #[test]
    fn bsd_symdef_with_gnu_member_falls_back() {
        // Same mixed-layout contract as the Darwin64 case above, 32-bit name.
        let a = archive(&[("__.SYMDEF", b"symdefdata"), ("/0", b"obj")]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn thin_archive_falls_back() {
        let mut a = b"!<thin>\n".to_vec();
        a.extend_from_slice(&member("/0", b"obj"));
        assert!(portable_static_archive_hash(&a).is_none());
    }

    fn names_of(bytes: &[u8]) -> anyhow::Result<Vec<String>> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lib.a");
        std::fs::write(&path, bytes).unwrap();
        member_names(&path)
    }

    #[test]
    fn member_names_resolve_gnu_short_and_long_names() {
        let long = gnu_crs_longname_archive("cafca65b3467684e-probe.o", &elf_object(b"x"));
        assert_eq!(
            names_of(&long).unwrap(),
            ["/", "//", "cafca65b3467684e-probe.o"]
        );

        // Odd-sized members are padded, and every reserved and short spelling
        // keeps its own name.
        let mixed = raw_archive(&[
            ("/SYM64/", b"odd"),
            ("//", b"first-long-name.o/\nsecond.obj\0tail-without-end"),
            ("a.o/", b"12345"),
            ("/0", b"x"),
            ("/19", b"y"),
            ("/30", b"z"),
            ("lib.rmeta", b"meta"),
        ]);
        assert_eq!(
            names_of(&mixed).unwrap(),
            [
                "/SYM64/",
                "//",
                "a.o",
                "first-long-name.o",
                "second.obj",
                "tail-without-end",
                "lib.rmeta",
            ]
        );
    }

    #[test]
    fn member_names_read_bsd_inline_names() {
        let bsd = bsd_archive(&[
            ("__.SYMDEF SORTED", 20, BSD_SYMDEF),
            ("foo.o", 8, b"obj"),
            ("exact.o", 7, b""),
        ]);
        assert_eq!(
            names_of(&bsd).unwrap(),
            ["__.SYMDEF SORTED", "foo.o", "exact.o"]
        );
    }

    #[test]
    fn member_names_refuse_what_they_cannot_read() {
        let mut thin = b"!<thin>\n".to_vec();
        thin.extend_from_slice(&member("/0", b"obj"));
        assert!(names_of(&thin).is_err(), "thin archives name outside files");
        assert!(names_of(b"not an archive").is_err());
        assert!(names_of(b"").is_err());

        let mut bad_terminator = raw_archive(&[("a.o/", b"obj")]);
        bad_terminator[AR_MAGIC.len() + 58] = b'X';
        assert!(names_of(&bad_terminator).is_err());

        let mut truncated = raw_archive(&[("a.o/", b"object")]);
        truncated.truncate(truncated.len() - 1);
        assert!(names_of(&truncated).is_err());

        let mut short_header = raw_archive(&[("a.o/", b"object")]);
        short_header.extend_from_slice(b"b.o/");
        assert!(names_of(&short_header).is_err());

        let mut long_inline = bsd_archive(&[("foo.o", 8, b"obj")]);
        long_inline[AR_MAGIC.len()..AR_MAGIC.len() + 5].copy_from_slice(b"#1/12");
        assert!(
            names_of(&long_inline).is_err(),
            "an inline name longer than its member"
        );

        let unresolved = raw_archive(&[("/0", b"obj")]);
        assert!(
            names_of(&unresolved).is_err(),
            "no `//` table to resolve /0"
        );
    }

    fn members_of(bytes: &[u8]) -> anyhow::Result<Vec<(String, bool)>> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lib.a");
        std::fs::write(&path, bytes).unwrap();
        Ok(members(&path)?
            .into_iter()
            .map(|member| (member.name, member.short_import))
            .collect())
    }

    /// Only a member whose data starts with the short import signature is an
    /// import stub; the tables never are, and a member too short to hold the
    /// signature is read no further, even at the end of the file.
    #[test]
    fn members_mark_coff_short_import_objects() {
        const SIG: &[u8] = &SHORT_IMPORT_SIGNATURE;
        let stub = [SIG, b"\x64\x86stub"].concat();
        let gnu = raw_archive(&[
            ("/", SIG),
            ("//", SIG),
            ("kernel32.dll/", &stub),
            ("exact.dll/", SIG),
            ("obj.o/", b"\x64\x86\0\0rest"),
            ("ab/", b"ab"),
        ]);
        let entry = |name: &str, short_import| (name.to_string(), short_import);
        assert_eq!(
            members_of(&gnu).unwrap(),
            [
                entry("/", false),
                entry("//", false),
                entry("kernel32.dll", true),
                entry("exact.dll", true),
                entry("obj.o", false),
                entry("ab", false),
            ]
        );

        // A BSD inline name comes first; the signature is sought after it.
        let bsd = bsd_archive(&[("k.dll", 8, SIG), ("x.o", 8, b"ab")]);
        assert_eq!(
            members_of(&bsd).unwrap(),
            [entry("k.dll", true), entry("x.o", false)]
        );
    }

    #[test]
    fn archive_magic_admits_regular_and_thin_archives_only() {
        let dir = tempfile::tempdir().unwrap();
        let magic = |bytes: &[u8]| {
            let path = dir.path().join("lib.a");
            std::fs::write(&path, bytes).unwrap();
            has_archive_magic(&path).unwrap()
        };
        assert!(magic(&raw_archive(&[("a.o/", b"obj")])));
        assert!(magic(b"!<thin>\n"));
        assert!(!magic(b"/* GNU ld script */\nGROUP ( libm.so.6 )\n"));
        assert!(!magic(b"!<ar"), "shorter than the magic");
        assert!(has_archive_magic(&dir.path().join("absent.a")).is_err());
        // Opening a dir succeeds on Unix; reading it does not.
        #[cfg(unix)]
        assert!(has_archive_magic(dir.path()).is_err());
    }

    #[test]
    fn non_archive_falls_back() {
        assert!(portable_static_archive_hash(b"not an archive at all").is_none());
        assert!(portable_static_archive_hash(b"").is_none());
        assert!(portable_static_archive_hash(b"!<arch>\n").is_none()); // magic only, no members
    }

    #[test]
    fn malformed_falls_back() {
        // Invalid UTF-8 in an identity-bearing name must not be lossily folded.
        let mut invalid_name = archive(&[("object.o/", b"obj")]);
        invalid_name[AR_MAGIC.len()] = 0xff;
        assert!(portable_static_archive_hash(&invalid_name).is_none());

        // Bad header terminator.
        let mut bad = AR_MAGIC.to_vec();
        let mut m = member("/0", b"obj");
        m[58] = b'X';
        bad.extend_from_slice(&m);
        assert!(portable_static_archive_hash(&bad).is_none());

        // Truncated mid-data (size says more than is present).
        let mut trunc = AR_MAGIC.to_vec();
        trunc.extend_from_slice(b"/0              0           0     0     100644  9999      `\n");
        trunc.extend_from_slice(b"short");
        assert!(portable_static_archive_hash(&trunc).is_none());

        // Non-decimal size field.
        let mut nondec = AR_MAGIC.to_vec();
        nondec.extend_from_slice(b"/0              0           0     0     100644  12x4      `\n");
        nondec.extend_from_slice(b"data");
        assert!(portable_static_archive_hash(&nondec).is_none());
    }

    // ── BSD / Darwin (#691) ────────────────────────────────────────────────

    /// Build a BSD member with a `#1/pad` extended name: `name` NUL-padded to
    /// `pad` bytes inline before `data`; the header size INCLUDES those bytes.
    fn bsd_member(name: &str, pad: usize, data: &[u8]) -> Vec<u8> {
        assert!(name.len() <= pad);
        let total = pad + data.len();
        let mut h = Vec::new();
        h.extend_from_slice(format!("{:<16}", format!("#1/{pad}")).as_bytes()); // name (16)
        h.extend_from_slice(b"0           "); // mtime (12)
        h.extend_from_slice(b"0     "); // uid (6)
        h.extend_from_slice(b"0     "); // gid (6)
        h.extend_from_slice(b"100644  "); // mode (8)
        h.extend_from_slice(format!("{total:<10}").as_bytes()); // size (10)
        h.extend_from_slice(b"`\n"); // terminator (2)
        assert_eq!(h.len(), AR_HEADER_LEN);
        h.extend_from_slice(name.as_bytes());
        h.resize(AR_HEADER_LEN + pad, 0); // NUL name padding
        h.extend_from_slice(data);
        if total % 2 == 1 {
            h.push(b'\n'); // even-boundary padding
        }
        h
    }

    pub(super) fn bsd_archive(members: &[(&str, usize, &[u8])]) -> Vec<u8> {
        let mut a = AR_MAGIC.to_vec();
        for (n, pad, d) in members {
            a.extend_from_slice(&bsd_member(n, *pad, d));
        }
        a
    }

    fn push_u16(out: &mut Vec<u8>, endian: MachEndian, value: u16) {
        out.extend_from_slice(&match endian {
            MachEndian::Little => value.to_le_bytes(),
            MachEndian::Big => value.to_be_bytes(),
        });
    }

    fn push_u32(out: &mut Vec<u8>, endian: MachEndian, value: u32) {
        out.extend_from_slice(&match endian {
            MachEndian::Little => value.to_le_bytes(),
            MachEndian::Big => value.to_be_bytes(),
        });
    }

    fn push_u64(out: &mut Vec<u8>, endian: MachEndian, value: u64) {
        out.extend_from_slice(&match endian {
            MachEndian::Little => value.to_le_bytes(),
            MachEndian::Big => value.to_be_bytes(),
        });
    }

    fn push_macho_name(out: &mut Vec<u8>, name: &str) {
        assert!(name.len() <= 16);
        out.extend_from_slice(name.as_bytes());
        out.resize(out.len() + 16 - name.len(), 0);
    }

    /// Structurally valid, minimal relocatable Mach-O used to exercise the
    /// fail-closed object gate without relying on host architecture fixtures.
    fn macho_object(
        endian: MachEndian,
        is_64: bool,
        segment_name: &str,
        section_name: &str,
        section_flags: u32,
        symbol_type: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let header_len = if is_64 { 32_usize } else { 28 };
        let segment_size = if is_64 { 72_usize } else { 56 };
        let section_size = if is_64 { 80_usize } else { 68 };
        let segment_command_size = segment_size + section_size;
        let sizeofcmds = segment_command_size + 24; // LC_SYMTAB
        let data_offset = header_len + sizeofcmds;
        let nlist_size = if is_64 { 16_usize } else { 12 };
        let symoff = data_offset + payload.len();
        let strings = b"\0_probe\0";
        let stroff = symoff + nlist_size;

        let mut out = Vec::new();
        out.extend_from_slice(match (endian, is_64) {
            (MachEndian::Little, false) => b"\xce\xfa\xed\xfe",
            (MachEndian::Big, false) => b"\xfe\xed\xfa\xce",
            (MachEndian::Little, true) => b"\xcf\xfa\xed\xfe",
            (MachEndian::Big, true) => b"\xfe\xed\xfa\xcf",
        });
        push_u32(
            &mut out,
            endian,
            match (endian, is_64) {
                (MachEndian::Little, false) => 7,          // x86
                (MachEndian::Little, true) => 0x0100_0007, // x86_64
                (MachEndian::Big, false) => 18,            // PowerPC
                (MachEndian::Big, true) => 0x0100_0012,    // PowerPC64
            },
        );
        push_u32(&mut out, endian, 3); // CPU subtype
        push_u32(&mut out, endian, MH_OBJECT);
        push_u32(&mut out, endian, 2); // ncmds
        push_u32(&mut out, endian, u32::try_from(sizeofcmds).unwrap());
        push_u32(&mut out, endian, 0); // flags
        if is_64 {
            push_u32(&mut out, endian, 0); // reserved
        }

        push_u32(
            &mut out,
            endian,
            if is_64 { LC_SEGMENT_64 } else { LC_SEGMENT },
        );
        push_u32(
            &mut out,
            endian,
            u32::try_from(segment_command_size).unwrap(),
        );
        push_macho_name(&mut out, segment_name);
        if is_64 {
            push_u64(&mut out, endian, 0); // vmaddr
            push_u64(&mut out, endian, u64::try_from(payload.len()).unwrap());
            push_u64(&mut out, endian, u64::try_from(data_offset).unwrap());
            push_u64(&mut out, endian, u64::try_from(payload.len()).unwrap());
        } else {
            push_u32(&mut out, endian, 0); // vmaddr
            push_u32(&mut out, endian, u32::try_from(payload.len()).unwrap());
            push_u32(&mut out, endian, u32::try_from(data_offset).unwrap());
            push_u32(&mut out, endian, u32::try_from(payload.len()).unwrap());
        }
        push_u32(&mut out, endian, 7); // maxprot
        push_u32(&mut out, endian, 7); // initprot
        push_u32(&mut out, endian, 1); // nsects
        push_u32(&mut out, endian, 0); // segment flags

        push_macho_name(&mut out, section_name);
        push_macho_name(&mut out, segment_name);
        if is_64 {
            push_u64(&mut out, endian, 0); // addr
            push_u64(&mut out, endian, u64::try_from(payload.len()).unwrap());
        } else {
            push_u32(&mut out, endian, 0); // addr
            push_u32(&mut out, endian, u32::try_from(payload.len()).unwrap());
        }
        push_u32(&mut out, endian, u32::try_from(data_offset).unwrap());
        push_u32(&mut out, endian, 0); // align
        push_u32(&mut out, endian, 0); // reloff
        push_u32(&mut out, endian, 0); // nreloc
        push_u32(&mut out, endian, section_flags);
        push_u32(&mut out, endian, 0); // reserved1
        push_u32(&mut out, endian, 0); // reserved2
        if is_64 {
            push_u32(&mut out, endian, 0); // reserved3
        }

        push_u32(&mut out, endian, LC_SYMTAB);
        push_u32(&mut out, endian, 24);
        push_u32(&mut out, endian, u32::try_from(symoff).unwrap());
        push_u32(&mut out, endian, 1); // nsyms
        push_u32(&mut out, endian, u32::try_from(stroff).unwrap());
        push_u32(&mut out, endian, u32::try_from(strings.len()).unwrap());
        assert_eq!(out.len(), data_offset);

        out.extend_from_slice(payload);
        push_u32(&mut out, endian, 1); // n_strx
        out.push(symbol_type);
        out.push(if symbol_type & N_TYPE == N_SECT { 1 } else { 0 });
        push_u16(&mut out, endian, 0); // n_desc
        if is_64 {
            push_u64(&mut out, endian, 0); // n_value
        } else {
            push_u32(&mut out, endian, 0); // n_value
        }
        out.extend_from_slice(strings);
        out
    }

    fn no_debug_macho(payload: &[u8]) -> Vec<u8> {
        macho_object(
            MachEndian::Little,
            true,
            "__TEXT",
            "__text",
            0,
            N_SECT,
            payload,
        )
    }

    /// DWARF as clang emits it for a `-g` translation unit.
    pub(super) fn dwarf_macho(payload: &[u8]) -> Vec<u8> {
        macho_object(
            MachEndian::Little,
            true,
            "__DWARF",
            "__debug_info",
            S_ATTR_DEBUG,
            N_SECT,
            payload,
        )
    }

    fn read_le_u32(bytes: &[u8], offset: usize) -> u32 {
        u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
    }

    fn write_le_u32(bytes: &mut [u8], offset: usize, value: u32) {
        bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
    }

    fn read_le_u64(bytes: &[u8], offset: usize) -> u64 {
        u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
    }

    fn write_le_u64(bytes: &mut [u8], offset: usize, value: u64) {
        bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
    }

    fn macho_command(command: u32, size: usize) -> Vec<u8> {
        assert!(size >= 8);
        let mut bytes = vec![0_u8; size];
        write_le_u32(&mut bytes, 0, command);
        write_le_u32(&mut bytes, 4, u32::try_from(size).unwrap());
        bytes
    }

    /// Insert a command at the end of the load-command area of the canonical
    /// little-endian 64-bit fixture, shifting every file offset in the two
    /// original commands by the same amount.
    fn macho_with_extra_command(mut object: Vec<u8>, command: &[u8]) -> Vec<u8> {
        assert_eq!(&object[..4], b"\xcf\xfa\xed\xfe");
        assert!(command.len().is_multiple_of(8));
        let old_commands_size = usize::try_from(read_le_u32(&object, 20)).unwrap();
        let insertion = 32 + old_commands_size;
        let delta = u32::try_from(command.len()).unwrap();
        drop(object.splice(insertion..insertion, command.iter().copied()));

        let ncmds = read_le_u32(&object, 16) + 1;
        let sizeofcmds = read_le_u32(&object, 20) + delta;
        let fileoff = read_le_u64(&object, 72) + u64::from(delta);
        write_le_u32(&mut object, 16, ncmds);
        write_le_u32(&mut object, 20, sizeofcmds);
        write_le_u64(&mut object, 72, fileoff);
        for offset in [152, 192, 200] {
            let shifted = read_le_u32(&object, offset) + delta;
            write_le_u32(&mut object, offset, shifted);
        }
        object
    }

    #[test]
    fn macho_command_shape_helpers_cover_boundaries_and_widths() {
        for (ncmds, bytes, expected) in [
            (0, 0, false),
            (0, 8, false),
            (1, 7, false),
            (1, 8, true),
            (2, 15, false),
            (2, 16, true),
            (3, 16, false),
        ] {
            assert_eq!(macho_command_table_is_plausible(ncmds, bytes), expected);
        }
        for (size, alignment, expected) in [
            (0, 8, false),
            (7, 8, false),
            (8, 8, true),
            (12, 4, true),
            (12, 8, false),
            (16, 8, true),
        ] {
            assert_eq!(macho_command_size_is_valid(size, alignment), expected);
        }
        assert_eq!(macho_segment_width(LC_SEGMENT, false), Some(false));
        assert_eq!(macho_segment_width(LC_SEGMENT_64, true), Some(true));
        assert_eq!(macho_segment_width(LC_SEGMENT, true), None);
        assert_eq!(macho_segment_width(LC_SEGMENT_64, false), None);
        assert!(macho_commands_are_complete(16, 16, true));
        assert!(!macho_commands_are_complete(15, 16, true));
        assert!(!macho_commands_are_complete(16, 16, false));
        assert!(!macho_commands_are_complete(15, 16, false));
    }

    #[test]
    fn macho_parser_accepts_every_supported_optional_command() {
        let base = no_debug_macho(b"command payload");
        let mut linker_option = macho_command(LC_LINKER_OPTION, 16);
        write_le_u32(&mut linker_option, 8, 0);

        let commands = [
            macho_command(LC_DYSYMTAB, 80),
            macho_command(LC_BUILD_VERSION, 24),
            macho_command(LC_VERSION_MIN_MACOSX, 16),
            macho_command(LC_VERSION_MIN_IPHONEOS, 16),
            macho_command(LC_VERSION_MIN_TVOS, 16),
            macho_command(LC_VERSION_MIN_WATCHOS, 16),
            macho_command(LC_DATA_IN_CODE, 16),
            macho_command(LC_LINKER_OPTIMIZATION_HINT, 16),
            linker_option,
            macho_command(LC_SOURCE_VERSION, 16),
            macho_command(LC_UUID, 24),
        ];
        for command in commands {
            let object = macho_with_extra_command(base.clone(), &command);
            assert!(
                parse_known_no_debug_macho_object(&object).is_some(),
                "supported load command {} must parse",
                read_le_u32(&command, 0)
            );
        }
    }

    #[test]
    fn macho_parser_rejects_duplicate_and_wrong_sized_commands() {
        let base = no_debug_macho(b"command payload");
        let mut wrong_file_type = base.clone();
        write_le_u32(&mut wrong_file_type, 12, 2);
        assert!(parse_known_no_debug_macho_object(&wrong_file_type).is_none());

        let symtab_offset = 32 + usize::try_from(read_le_u32(&base, 36)).unwrap();
        let mut duplicate_symtab_command = base[symtab_offset..symtab_offset + 24].to_vec();
        for offset in [8, 16] {
            let shifted = read_le_u32(&duplicate_symtab_command, offset) + 24;
            write_le_u32(&mut duplicate_symtab_command, offset, shifted);
        }
        let duplicate_symtab = macho_with_extra_command(base.clone(), &duplicate_symtab_command);
        assert!(parse_known_no_debug_macho_object(&duplicate_symtab).is_none());

        let with_dysymtab = macho_with_extra_command(base.clone(), &macho_command(LC_DYSYMTAB, 80));
        let duplicate_dysymtab =
            macho_with_extra_command(with_dysymtab, &macho_command(LC_DYSYMTAB, 80));
        assert!(parse_known_no_debug_macho_object(&duplicate_dysymtab).is_none());

        for command in [
            macho_command(LC_SYMTAB, 16),
            macho_command(LC_DYSYMTAB, 72),
            macho_command(LC_VERSION_MIN_MACOSX, 24),
            macho_command(LC_SOURCE_VERSION, 24),
            macho_command(LC_UUID, 16),
        ] {
            let object = macho_with_extra_command(base.clone(), &command);
            assert!(parse_known_no_debug_macho_object(&object).is_none());
        }
    }

    fn macho_with_linkedit_command(command_id: u32, data_size: u32) -> Vec<u8> {
        let base = no_debug_macho(b"0123456789abcdef");
        let final_commands_end = 32 + usize::try_from(read_le_u32(&base, 20)).unwrap() + 16;
        let mut command = macho_command(command_id, 16);
        write_le_u32(&mut command, 8, u32::try_from(final_commands_end).unwrap());
        write_le_u32(&mut command, 12, data_size);
        macho_with_extra_command(base, &command)
    }

    #[test]
    fn identity_reports_macho_dwarf_members() {
        let plain = macho_object(
            MachEndian::Little,
            true,
            "__TEXT",
            "__text",
            0,
            N_SECT,
            b"code",
        );
        let dwarf = dwarf_macho(b"debug");
        assert_eq!(parse_known_no_debug_macho_object(&plain), Some(false));
        assert_eq!(parse_known_no_debug_macho_object(&dwarf), Some(true));

        let dwarf_of = |bytes: &[u8]| {
            portable_static_archive_identity(bytes)
                .expect("archive parses")
                .macho_dwarf_members
        };
        // One DWARF member marks the whole archive, in either position.
        assert!(!dwarf_of(&bsd_archive(&[("plain.o", 8, &plain)])));
        assert!(dwarf_of(&bsd_archive(&[("dwarf.o", 8, &dwarf)])));
        assert!(dwarf_of(&bsd_archive(&[
            ("dwarf.o", 8, &dwarf),
            ("plain.o", 8, &plain)
        ])));
        assert!(!dwarf_of(&archive(&[("plain.o/", &plain)])));
        assert!(dwarf_of(&archive(&[("dwarf.o/", &dwarf)])));
        assert!(dwarf_of(&archive(&[
            ("plain.o/", &plain),
            ("dwarf.o/", &dwarf)
        ])));
        // ELF members never set it: no N_OSO debug map there.
        assert!(!dwarf_of(&archive(&[("elf.o/", &elf_object(b"code"))])));
    }

    #[test]
    fn macho_section_policy_checks_each_marker_independently() {
        assert!(macho_segment_is_portable(b"__TEXT"));
        assert!(macho_segment_is_portable(b"__DWARF"));
        for segment in [&b"__LLVM"[..], &b"__GNU_LTO"[..], &b"__GNU_OFFLD_LTO"[..]] {
            assert!(!macho_segment_is_portable(segment));
        }

        // Segment, S_ATTR_DEBUG, and a DWARF section name are each required
        // for a section to count as clang's DWARF.
        assert!(macho_section_is_dwarf(
            b"__DWARF",
            b"__debug_line",
            S_ATTR_DEBUG
        ));
        assert!(macho_section_is_dwarf(
            b"__DWARF",
            b"__apple_types",
            S_ATTR_DEBUG
        ));
        assert!(!macho_section_is_dwarf(b"__DWARF", b"__debug_line", 0));
        assert!(!macho_section_is_dwarf(
            b"__TEXT",
            b"__debug_line",
            S_ATTR_DEBUG
        ));
        assert!(!macho_section_is_dwarf(b"__DWARF", b"__text", S_ATTR_DEBUG));

        for (segment, section, flags, expected) in [
            (&b"__TEXT"[..], &b"__text"[..], 0, true),
            (&b"__LD"[..], &b"__compact_unwind"[..], S_ATTR_DEBUG, true),
            (
                &b"__TEXT"[..],
                &b"__compact_unwind"[..],
                S_ATTR_DEBUG,
                false,
            ),
            (&b"__LD"[..], &b"__text"[..], S_ATTR_DEBUG, false),
            (&b"__TEXT"[..], &b"__text"[..], S_ATTR_DEBUG, false),
            (&b"__DWARF"[..], &b"__debug_info"[..], S_ATTR_DEBUG, true),
            (&b"__DWARF"[..], &b"__debug_str"[..], S_ATTR_DEBUG, true),
            (&b"__DWARF"[..], &b"__apple_names"[..], S_ATTR_DEBUG, true),
            (&b"__DWARF"[..], &b"__debug_info"[..], 0, false),
            (&b"__DWARF"[..], &b"__text"[..], S_ATTR_DEBUG, false),
            (&b"__DWARF"[..], &b"__text"[..], 0, false),
            (&b"__DWARF"[..], &b"__zdebug_info"[..], S_ATTR_DEBUG, false),
            (&b"__TEXT"[..], &b"__debug_info"[..], S_ATTR_DEBUG, false),
            (&b"__TEXT"[..], &b"__debug_info"[..], 0, false),
            (&b"__TEXT"[..], &b"__zdebug_info"[..], 0, false),
            (&b"__LLVM"[..], &b"__text"[..], 0, false),
            (&b"__GNU_LTO"[..], &b"__text"[..], 0, false),
            (&b"__GNU_OFFLD_LTO"[..], &b"__text"[..], 0, false),
            (&b"__TEXT"[..], &b"__bitcode"[..], 0, false),
            (&b"__TEXT"[..], &b"__bundle"[..], 0, false),
        ] {
            assert_eq!(macho_section_is_portable(segment, section, flags), expected);
        }

        for section_type in [S_ZEROFILL, S_GB_ZEROFILL, S_THREAD_LOCAL_ZEROFILL] {
            assert!(is_macho_zerofill(section_type));
            assert!(is_macho_zerofill(section_type | S_ATTR_DEBUG));
        }
        for section_type in [0, 2, 3, SECTION_TYPE] {
            assert!(!is_macho_zerofill(section_type));
        }

        assert!(range_is_within((10, 20), (10, 20)));
        assert!(range_is_within((11, 19), (10, 20)));
        assert!(!range_is_within((9, 19), (10, 20)));
        assert!(!range_is_within((11, 21), (10, 20)));
    }

    #[test]
    fn macho_segment_ranges_relocations_and_zerofill_fail_closed() {
        const SEGMENT_FILEOFF: usize = 72;
        const SEGMENT_FILESIZE: usize = 80;
        const SECTION_SIZE: usize = 144;
        const SECTION_OFFSET: usize = 152;
        const SECTION_RELOFF: usize = 160;
        const SECTION_NRELOC: usize = 164;

        let base = no_debug_macho(b"code");
        let data_offset = read_le_u32(&base, SECTION_OFFSET);

        let mut starts_before_segment = base.clone();
        write_le_u64(
            &mut starts_before_segment,
            SEGMENT_FILEOFF,
            u64::from(data_offset + 1),
        );
        assert!(parse_known_no_debug_macho_object(&starts_before_segment).is_none());

        let mut ends_after_segment = base.clone();
        write_le_u64(
            &mut ends_after_segment,
            SEGMENT_FILEOFF,
            u64::from(data_offset - 1),
        );
        write_le_u64(&mut ends_after_segment, SEGMENT_FILESIZE, 4);
        assert!(parse_known_no_debug_macho_object(&ends_after_segment).is_none());

        let mut ordinary_out_of_bounds = base.clone();
        write_le_u32(&mut ordinary_out_of_bounds, SECTION_OFFSET, u32::MAX);
        assert!(parse_known_no_debug_macho_object(&ordinary_out_of_bounds).is_none());

        let mut zero_sized = ordinary_out_of_bounds.clone();
        write_le_u64(&mut zero_sized, SECTION_SIZE, 0);
        assert!(parse_known_no_debug_macho_object(&zero_sized).is_some());

        let mut zerofill = macho_object(
            MachEndian::Little,
            true,
            "__DATA",
            "__bss",
            S_ZEROFILL,
            N_SECT,
            b"code",
        );
        write_le_u32(&mut zerofill, SECTION_OFFSET, u32::MAX);
        assert!(parse_known_no_debug_macho_object(&zerofill).is_some());

        let mut bad_relocation = base;
        write_le_u32(&mut bad_relocation, SECTION_RELOFF, u32::MAX);
        write_le_u32(&mut bad_relocation, SECTION_NRELOC, 1);
        assert!(parse_known_no_debug_macho_object(&bad_relocation).is_none());
    }

    #[test]
    fn data_in_code_alignment_applies_only_to_that_command() {
        assert!(
            parse_known_no_debug_macho_object(&macho_with_linkedit_command(LC_DATA_IN_CODE, 0))
                .is_some()
        );
        assert!(
            parse_known_no_debug_macho_object(&macho_with_linkedit_command(LC_DATA_IN_CODE, 8))
                .is_some()
        );
        assert!(
            parse_known_no_debug_macho_object(&macho_with_linkedit_command(LC_DATA_IN_CODE, 7))
                .is_none()
        );
        assert!(
            parse_known_no_debug_macho_object(&macho_with_linkedit_command(
                LC_LINKER_OPTIMIZATION_HINT,
                7,
            ))
            .is_some()
        );
    }

    fn symtab_fixture(
        symbol_type: u8,
        section: u8,
        string_index: u32,
        strings: &[u8],
    ) -> (Vec<u8>, MachSymtab) {
        let mut bytes = vec![0_u8; 8];
        let symoff = u32::try_from(bytes.len()).unwrap();
        let mut symbol = [0_u8; 16];
        symbol[..4].copy_from_slice(&string_index.to_le_bytes());
        symbol[4] = symbol_type;
        symbol[5] = section;
        bytes.extend_from_slice(&symbol);
        let stroff = u32::try_from(bytes.len()).unwrap();
        bytes.extend_from_slice(strings);
        (
            bytes,
            MachSymtab {
                symoff,
                nsyms: 1,
                stroff,
                strsize: u32::try_from(strings.len()).unwrap(),
            },
        )
    }

    #[test]
    fn macho_symbol_section_and_name_rules_cover_each_boundary() {
        assert!(macho_symbol_section_is_valid(N_SECT, 1, 1));
        assert!(!macho_symbol_section_is_valid(N_SECT, 0, 1));
        assert!(!macho_symbol_section_is_valid(N_SECT, 2, 1));
        assert!(macho_symbol_section_is_valid(0, 0, 1));

        assert!(macho_symbol_name_is_valid(b"\0name\0", 0));
        assert!(macho_symbol_name_is_valid(b"\0name\0", 1));
        assert!(!macho_symbol_name_is_valid(b"\0name", 1));
        assert!(!macho_symbol_name_is_valid(b"\0name\0", 6));
        assert!(!macho_symbol_name_is_valid(b"\0name\0", usize::MAX));
    }

    #[test]
    fn macho_symtab_validator_rejects_each_malformed_field_independently() {
        let (valid_bytes, valid) = symtab_fixture(N_SECT, 1, 1, b"\0name\0");
        assert!(
            validate_macho_symtab(&valid_bytes, MachEndian::Little, true, 8, 1, valid).is_some()
        );

        for (symbol_type, section, string_index, strings) in [
            (N_SECT, 0, 1, &b"\0name\0"[..]),
            (N_SECT, 2, 1, &b"\0name\0"[..]),
            (0x64, 0, 1, &b"\0name\0"[..]),
            (N_SECT, 1, 0, &b"name\0"[..]),
            (N_SECT, 1, 1, &b"\0name"[..]),
            (N_SECT, 1, 6, &b"\0name\0"[..]),
        ] {
            let (bytes, symtab) = symtab_fixture(symbol_type, section, string_index, strings);
            assert!(
                validate_macho_symtab(&bytes, MachEndian::Little, true, 8, 1, symtab).is_none()
            );
        }

        let (bytes, mut empty) = symtab_fixture(0, 0, 0, b"");
        empty.strsize = 0;
        assert!(validate_macho_symtab(&bytes, MachEndian::Little, true, 8, 1, empty).is_none());
    }

    #[test]
    fn macho_leaf_validators_cover_success_failure_and_boundaries() {
        let bytes = vec![0_u8; 256];
        let fields = [0_u32; 18];
        assert!(validate_macho_dysymtab(&bytes, true, 16, 0, &fields).is_some());

        let mut invalid_symbols = fields;
        invalid_symbols[0] = 1;
        invalid_symbols[1] = 1;
        assert!(validate_macho_dysymtab(&bytes, true, 16, 1, &invalid_symbols).is_none());
        invalid_symbols[0] = u32::MAX;
        assert!(validate_macho_dysymtab(&bytes, true, 16, 1, &invalid_symbols).is_none());

        for (offset_index, count_index) in [(6, 7), (8, 9), (10, 11), (12, 13), (14, 15), (16, 17)]
        {
            let mut valid_region = fields;
            valid_region[offset_index] = 16;
            valid_region[count_index] = 1;
            assert!(validate_macho_dysymtab(&bytes, true, 16, 0, &valid_region).is_some());

            let mut overlap = valid_region;
            overlap[offset_index] = 15;
            assert!(validate_macho_dysymtab(&bytes, true, 16, 0, &overlap).is_none());
        }

        let build_zero = macho_command(LC_BUILD_VERSION, 24);
        assert!(validate_build_version(&build_zero, MachEndian::Little).is_some());
        let mut build_one = macho_command(LC_BUILD_VERSION, 32);
        write_le_u32(&mut build_one, 20, 1);
        assert!(validate_build_version(&build_one, MachEndian::Little).is_some());
        let mut missing_tool = macho_command(LC_BUILD_VERSION, 24);
        write_le_u32(&mut missing_tool, 20, 1);
        assert!(validate_build_version(&missing_tool, MachEndian::Little).is_none());
        let extra_tool = macho_command(LC_BUILD_VERSION, 32);
        assert!(validate_build_version(&extra_tool, MachEndian::Little).is_none());
        assert!(validate_build_version(&build_zero[..20], MachEndian::Little).is_none());

        let mut linkedit = macho_command(LC_DATA_IN_CODE, 16);
        write_le_u32(&mut linkedit, 8, 16);
        write_le_u32(&mut linkedit, 12, 8);
        assert!(validate_linkedit_data(&bytes, &linkedit, MachEndian::Little, 16).is_some());
        let wrong_linkedit_len = macho_command(LC_DATA_IN_CODE, 24);
        assert!(
            validate_linkedit_data(&bytes, &wrong_linkedit_len, MachEndian::Little, 16).is_none()
        );
        write_le_u32(&mut linkedit, 8, 15);
        assert!(validate_linkedit_data(&bytes, &linkedit, MachEndian::Little, 16).is_none());
        write_le_u32(&mut linkedit, 8, 256);
        write_le_u32(&mut linkedit, 12, 1);
        assert!(validate_linkedit_data(&bytes, &linkedit, MachEndian::Little, 16).is_none());

        assert!(validate_counted_region(&bytes, u32::MAX, 0, 8, 16).is_some());
        assert!(validate_counted_region(&bytes, 16, 2, 8, 16).is_some());
        assert!(validate_counted_region(&bytes, 15, 1, 8, 16).is_none());
        assert!(validate_counted_region(&bytes, 16, 2, u64::MAX, 16).is_none());

        assert_eq!(checked_file_region(32, 8, 8, 8), Some((8, 16)));
        assert_eq!(checked_file_region(32, 0, 0, 8), Some((0, 0)));
        assert_eq!(checked_file_region(32, 7, 1, 8), None);
        assert_eq!(checked_file_region(32, 24, 8, 8), Some((24, 32)));
        assert_eq!(checked_file_region(32, 25, 8, 8), None);
        assert_eq!(checked_file_region(32, u64::MAX, 1, 8), None);
    }

    #[test]
    fn linker_option_validator_consumes_exactly_the_declared_strings() {
        let count_zero = macho_command(LC_LINKER_OPTION, 12);
        assert!(validate_linker_option(&count_zero, MachEndian::Little).is_some());
        let padded_zero = macho_command(LC_LINKER_OPTION, 16);
        assert!(validate_linker_option(&padded_zero, MachEndian::Little).is_some());

        let mut one = macho_command(LC_LINKER_OPTION, 16);
        write_le_u32(&mut one, 8, 1);
        one[12..14].copy_from_slice(b"a\0");
        assert!(validate_linker_option(&one, MachEndian::Little).is_some());

        let mut two = macho_command(LC_LINKER_OPTION, 24);
        write_le_u32(&mut two, 8, 2);
        two[12..18].copy_from_slice(b"ab\0cd\0");
        assert!(validate_linker_option(&two, MachEndian::Little).is_some());

        let mut empty = macho_command(LC_LINKER_OPTION, 16);
        write_le_u32(&mut empty, 8, 1);
        assert!(validate_linker_option(&empty, MachEndian::Little).is_none());

        let mut unterminated = macho_command(LC_LINKER_OPTION, 16);
        write_le_u32(&mut unterminated, 8, 1);
        unterminated[12..].fill(b'x');
        assert!(validate_linker_option(&unterminated, MachEndian::Little).is_none());

        let mut missing_second = macho_command(LC_LINKER_OPTION, 16);
        write_le_u32(&mut missing_second, 8, 2);
        missing_second[12..14].copy_from_slice(b"a\0");
        assert!(validate_linker_option(&missing_second, MachEndian::Little).is_none());

        let mut trailing = one;
        trailing[14] = b'x';
        assert!(validate_linker_option(&trailing, MachEndian::Little).is_none());
        assert!(validate_linker_option(&count_zero[..11], MachEndian::Little).is_none());
    }

    // A realistic Darwin ranlib payload shape (its exact bytes don't matter to
    // the parser; only that it is stable across clones, which it is when the
    // inline-name lengths — and thus its stored offsets — are equal).
    pub(super) const BSD_SYMDEF: &[u8] =
        b"\x10\x00\x00\x00\x00\x00\x00\x00\x88\x00\x00\x00\x08\x00\x00\x00foo\0bar\0";

    #[test]
    fn bsd_identical_content_different_member_names_hash_differ() {
        // ld64 and downstream rlibs can observe the exact inline member name.
        let obj1 = no_debug_macho(b"object-one-contents");
        let obj2 = no_debug_macho(b"object-two-contents!");
        let clone_a = bsd_archive(&[
            ("__.SYMDEF SORTED", 20, BSD_SYMDEF),
            ("cafca65b3467684e-a.o", 20, &obj1),
            ("cafca65b3467684e-b.o", 20, &obj2),
        ]);
        let clone_b = bsd_archive(&[
            ("__.SYMDEF SORTED", 20, BSD_SYMDEF),
            ("4af22b2a007cb61a-a.o", 20, &obj1),
            ("4af22b2a007cb61a-b.o", 20, &obj2),
        ]);
        let ha = portable_static_archive_hash(&clone_a).expect("clone-a parses");
        let hb = portable_static_archive_hash(&clone_b).expect("clone-b parses");
        assert_ne!(ha, hb, "inline member names are part of archive identity");
    }

    #[test]
    fn bsd_changed_object_content_changes_hash() {
        // #421 must be preserved on the BSD arm too: an in-place object-byte
        // change (same path, same names) re-keys.
        let object_a = no_debug_macho(b"object-vONE");
        let object_b = no_debug_macho(b"object-vTWO");
        let a = bsd_archive(&[("x.o", 4, &object_a)]);
        let b = bsd_archive(&[("x.o", 4, &object_b)]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn bsd_member_order_changes_hash() {
        // Order is link-significant; reordering members must re-key.
        let object_a = no_debug_macho(b"aaaa");
        let object_b = no_debug_macho(b"bbbb");
        let a = bsd_archive(&[("a.o", 4, &object_a), ("b.o", 4, &object_b)]);
        let b = bsd_archive(&[("a.o", 4, &object_b), ("b.o", 4, &object_a)]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn bsd_ranlib_content_change_changes_hash() {
        // A stale/crafted ranlib that disagrees with the members must NOT
        // collide with one that links differently — the payload is hashed
        // raw (like the GNU symtab), not dropped and not reduced to a length.
        let mut crafted = BSD_SYMDEF.to_vec();
        let last = crafted.len() - 1;
        crafted[last] ^= 0xff; // same length, different bytes
        let object = no_debug_macho(b"obj-data");
        let a = bsd_archive(&[("__.SYMDEF", 12, BSD_SYMDEF), ("x.o", 4, &object)]);
        let b = bsd_archive(&[("__.SYMDEF", 12, &crafted), ("x.o", 4, &object)]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn bsd_ranlib_variant_changes_hash() {
        // Same payload bytes, same inline padding — only the variant name
        // differs. `_64` reads the bytes with a different word width and
        // ` SORTED` changes the lookup contract, so each must re-key.
        let object = no_debug_macho(b"obj-data");
        let base = bsd_archive(&[("__.SYMDEF", 20, BSD_SYMDEF), ("x.o", 4, &object)]);
        for other in ["__.SYMDEF_64", "__.SYMDEF SORTED", "__.SYMDEF_64 SORTED"] {
            let variant = bsd_archive(&[(other, 20, BSD_SYMDEF), ("x.o", 4, &object)]);
            assert_ne!(
                portable_static_archive_hash(&base).unwrap(),
                portable_static_archive_hash(&variant).unwrap(),
                "{other} must not collide with __.SYMDEF",
            );
        }
    }

    #[test]
    fn bsd_inline_name_length_change_changes_hash() {
        // Inline-name LENGTHS shift the absolute member offsets the ranlib
        // stores (the BSD analog of the GNU `//`-length rule): same content,
        // different padded name length must re-key. Exact stored bytes and
        // length are both identity-bearing.
        let object = no_debug_macho(b"obj-data");
        let a = bsd_archive(&[("x.o", 4, &object)]);
        let b = bsd_archive(&[("x.o", 8, &object)]);
        assert_ne!(
            portable_static_archive_hash(&a).unwrap(),
            portable_static_archive_hash(&b).unwrap(),
        );
    }

    #[test]
    fn bsd_short_header_names_parse() {
        // Names ≤ 15 chars may sit directly in the header field (older ar);
        // they occupy zero inline bytes. Mixed with `#1/N` members it is
        // still one BSD archive.
        let mut a = AR_MAGIC.to_vec();
        a.extend_from_slice(&bsd_member("__.SYMDEF", 12, BSD_SYMDEF));
        a.extend_from_slice(&member("cutils.o", &no_debug_macho(b"obj-data")));
        let h = portable_static_archive_hash(&a).expect("short-name BSD archive parses");
        assert!(h.starts_with("bsd-ar-v2:"));
    }

    #[test]
    fn bsd_output_is_domain_tagged() {
        // Textually distinct from BOTH the whole-file fallback and the GNU
        // scheme — a BSD-parsed archive never hashes equal to a GNU-parsed
        // one (rustc bundles the archive BYTES, so format is content).
        let object = no_debug_macho(b"obj-data");
        let a = bsd_archive(&[("x.o", 4, &object)]);
        assert!(
            portable_static_archive_hash(&a)
                .unwrap()
                .starts_with("bsd-ar-v2:")
        );
    }

    #[test]
    fn macho_gate_accepts_32_and_64_bit_both_endians() {
        for endian in [MachEndian::Little, MachEndian::Big] {
            for is_64 in [false, true] {
                let object = macho_object(endian, is_64, "__TEXT", "__text", 0, N_SECT, b"code");
                assert!(
                    is_known_no_debug_macho_object(&object),
                    "supported MH_OBJECT must pass its endian/width gate"
                );
            }
        }

        let compact_unwind = macho_object(
            MachEndian::Little,
            true,
            "__LD",
            "__compact_unwind",
            S_ATTR_DEBUG,
            N_SECT,
            b"unwind",
        );
        assert!(is_known_no_debug_macho_object(&compact_unwind));
    }

    #[test]
    fn arm64_32_object_uses_path_bound_fallback() {
        let mut object = macho_object(
            MachEndian::Little,
            true,
            "__TEXT",
            "__text",
            0,
            N_SECT,
            b"code",
        );
        object[4..8].copy_from_slice(&0x0200_000c_u32.to_le_bytes());
        assert!(!is_known_no_debug_macho_object(&object));

        let archive = bsd_archive(&[("PerfUtils.o", 16, &object)]);
        assert!(portable_static_archive_hash(&archive).is_none());
    }

    #[test]
    fn bsd_dwarf_hashes_structurally_and_stabs_fall_back() {
        // A `cc`-built dev-profile object carries DWARF. It gets the
        // structural hash — path-independent, bound to name, time, and the
        // DWARF bytes themselves — instead of the path-bound fallback that
        // re-keyed every such archive per checkout.
        let dwarf = dwarf_macho(b"debug");
        let bsd = bsd_archive(&[
            ("__.SYMDEF SORTED", 20, BSD_SYMDEF),
            ("cafca65b3467684e-a.o", 20, &dwarf),
        ]);
        let hash = portable_static_archive_hash(&bsd).expect("DWARF member parses");
        assert!(hash.starts_with("bsd-ar-v2:"));
        let edited = bsd_archive(&[
            ("__.SYMDEF SORTED", 20, BSD_SYMDEF),
            ("cafca65b3467684e-a.o", 20, &dwarf_macho(b"debuG")),
        ]);
        assert_ne!(
            portable_static_archive_hash(&edited).unwrap(),
            hash,
            "DWARF bytes are identity-bearing"
        );

        // A GNU-layout archive can carry Mach-O too; the shared gate admits
        // the same object there.
        let gnu = archive(&[("debug.o/", &dwarf)]);
        assert!(
            portable_static_archive_hash(&gnu)
                .unwrap()
                .starts_with("gnu-ar-v2:")
        );

        // STABS entries stay name/time-sensitive in ld64 and fall back, with
        // or without DWARF alongside, under both layouts.
        for (segment, section, flags) in [
            ("__TEXT", "__text", 0),
            ("__DWARF", "__debug_info", S_ATTR_DEBUG),
        ] {
            let stab = macho_object(
                MachEndian::Little,
                true,
                segment,
                section,
                flags,
                0x64, // N_SO: any N_STAB entry is name/time-sensitive in ld64
                b"code",
            );
            assert!(!is_known_no_debug_macho_object(&stab));
            assert!(
                portable_static_archive_hash(&bsd_archive(&[("derived-name.o", 16, &stab)]))
                    .is_none()
            );
            assert!(portable_static_archive_hash(&archive(&[("stab.o/", &stab)])).is_none());
        }
    }

    #[test]
    fn only_clang_shaped_dwarf_is_admitted() {
        // Segment, S_ATTR_DEBUG, and a DWARF section name are each required;
        // any other spelling of a debug section keeps the path-bound fallback.
        for (segment, section, flags) in [
            ("__DWARF", "__debug_info", 0),
            ("__DWARF", "__text", S_ATTR_DEBUG),
            ("__DWARF", "__text", 0),
            ("__DWARF", "__zdebug_info", S_ATTR_DEBUG),
            ("__TEXT", "__debug_info", S_ATTR_DEBUG),
            ("__TEXT", "__debug_info", 0),
        ] {
            let object = macho_object(
                MachEndian::Little,
                true,
                segment,
                section,
                flags,
                N_SECT,
                b"x",
            );
            assert!(
                !is_known_no_debug_macho_object(&object),
                "{segment},{section} flags={flags:#x} must fail closed"
            );
            assert!(portable_static_archive_hash(&bsd_archive(&[("x.o", 4, &object)])).is_none());
        }
        for section in ["__debug_line", "__apple_names"] {
            let object = macho_object(
                MachEndian::Little,
                true,
                "__DWARF",
                section,
                S_ATTR_DEBUG,
                N_SECT,
                b"x",
            );
            assert!(is_known_no_debug_macho_object(&object), "{section}");
        }
    }

    #[test]
    fn bsd_bitcode_unknown_and_malformed_objects_fall_back() {
        let bitcode = macho_object(
            MachEndian::Little,
            true,
            "__LLVM",
            "__bitcode",
            0,
            N_SECT,
            b"bitcode",
        );
        let gcc_lto = macho_object(
            MachEndian::Little,
            true,
            "__GNU_LTO",
            "__lto",
            0,
            N_SECT,
            b"gcc lto",
        );
        let gcc_offload_lto = macho_object(
            MachEndian::Little,
            true,
            "__GNU_OFFLD_LTO",
            "__offload",
            0,
            N_SECT,
            b"gcc offload lto",
        );
        let unknown = b"BC\xc0\xde-not-a-mach-o-object";
        let mut malformed = no_debug_macho(b"code");
        malformed[20..24].copy_from_slice(&u32::MAX.to_le_bytes());
        for object in [
            &bitcode[..],
            &gcc_lto[..],
            &gcc_offload_lto[..],
            &unknown[..],
            &malformed[..],
        ] {
            let archive = bsd_archive(&[("derived-name.o", 16, object)]);
            assert!(portable_static_archive_hash(&archive).is_none());
            let gnu_archive = raw_archive(&[("derived-name.o/", object)]);
            assert!(portable_static_archive_hash(&gnu_archive).is_none());
        }
    }

    /// The layout `cortex-m` 0.7 ships in `bin/<target>.a`: a BSD archive
    /// (`#1/28` inline name, no ranlib) around one ELF relocatable object. It
    /// used to take the path-bound fallback, so the rlib that bundles it, and
    /// every unit above that rlib, keyed on the build directory.
    #[test]
    fn bsd_archive_of_an_elf_object_hashes_structurally() {
        let object = elf_object(b"thumb asm shim");
        let archive = bsd_archive(&[("bin/thumbv7em-none-eabihf.o", 28, &object)]);
        let identity =
            portable_static_archive_identity(&archive).expect("the BSD arm takes an ELF member");
        assert!(
            identity.digest.starts_with("bsd-ar-v2:"),
            "{}",
            identity.digest
        );
        assert!(!identity.macho_dwarf_members);

        let other_content = bsd_archive(&[(
            "bin/thumbv7em-none-eabihf.o",
            28,
            &elf_object(b"another shim"),
        )]);
        assert_ne!(
            portable_static_archive_hash(&other_content).as_deref(),
            Some(identity.digest.as_str()),
            "member content is identity-bearing"
        );
        let other_name = bsd_archive(&[("bin/thumbv7m-none-eabi.o", 28, &object)]);
        assert_ne!(
            portable_static_archive_hash(&other_name).as_deref(),
            Some(identity.digest.as_str()),
            "member names are identity-bearing"
        );
        let gnu = raw_archive(&[("shim.o/", &object)]);
        assert_ne!(
            portable_static_archive_hash(&gnu).as_deref(),
            Some(identity.digest.as_str()),
            "BSD and GNU framings never collide"
        );
    }

    /// A BSD archive applies the GNU arm's ELF gate: bitcode carriers, LTO
    /// sections, non-relocatable ELF and unknown payloads still fall back.
    #[test]
    fn bsd_archive_keeps_the_elf_gate() {
        let mut executable = elf_object(b"ordinary object");
        executable[16..18].copy_from_slice(&2_u16.to_le_bytes()); // ET_EXEC
        for object in [
            elf_object_with_section(b".llvmbc", b"bitcode"),
            elf_object_with_section(b".gnu.lto_.opts", b"bitcode"),
            elf_object_with_section_type(b".data", SHT_LLVM_LTO, b"bitcode"),
            executable,
            b"not an object file".to_vec(),
        ] {
            let archive = bsd_archive(&[("derived-name.o", 16, &object)]);
            assert!(portable_static_archive_hash(&archive).is_none());
        }
    }

    #[test]
    fn gnu_bitcode_lto_and_unknown_objects_fall_back() {
        let raw_bitcode = b"BC\xc0\xde-raw-bitcode";
        let wrapped_bitcode = b"\xde\xc0\x17\x0b-wrapped-bitcode";
        let unknown = b"not-a-known-object-format";
        let elf_bitcode = elf_object_with_section(b".llvmbc", b"bitcode");
        let llvm_command = elf_object_with_section(b".llvmcmd", b"bitcode");
        let llvm_lto = elf_object_with_section(b".llvm.lto", b"bitcode");
        let gnu_lto = elf_object_with_section(b".gnu.lto_.opts", b"bitcode");
        let gnu_offload_lto = elf_object_with_section(b".gnu.offload_lto_.opts", b"bitcode");
        let llvm_offloading = elf_object_with_section(b".llvm.offloading", b"bitcode");
        let llvm_offloading_type =
            elf_object_with_section_type(b".data", SHT_LLVM_OFFLOADING, b"bitcode");
        let llvm_lto_type = elf_object_with_section_type(b".data", SHT_LLVM_LTO, b"bitcode");

        for object in [
            &raw_bitcode[..],
            &wrapped_bitcode[..],
            &unknown[..],
            &elf_bitcode[..],
            &llvm_command[..],
            &llvm_lto[..],
            &gnu_lto[..],
            &gnu_offload_lto[..],
            &llvm_offloading[..],
            &llvm_offloading_type[..],
            &llvm_lto_type[..],
        ] {
            let archive = raw_archive(&[("derived-name.o/", object)]);
            assert!(portable_static_archive_hash(&archive).is_none());
        }
    }

    #[test]
    fn gnu_elf_gate_checks_shape_and_bounds() {
        let elf32be = elf32be_object(b"ordinary object");
        assert!(portable_static_archive_hash(&raw_archive(&[("sparc.o/", &elf32be)])).is_some());

        let mut executable = elf_object(b"ordinary object");
        executable[16..18].copy_from_slice(&2_u16.to_le_bytes()); // ET_EXEC
        let mut mismatched_machine = elf_object(b"ordinary object");
        mismatched_machine[18..20].copy_from_slice(&3_u16.to_le_bytes()); // EM_386 + ELF64
        let mut malformed_boundary = elf_object(b"ordinary object");
        malformed_boundary.pop();
        for object in [executable, mismatched_machine, malformed_boundary] {
            assert!(portable_static_archive_hash(&raw_archive(&[("bad.o/", &object)])).is_none());
        }
    }

    #[test]
    fn bsd_symdef_with_slash_terminated_member_falls_back_as_mixed() {
        let object = no_debug_macho(b"obj-data");
        let mut archive = AR_MAGIC.to_vec();
        archive.extend_from_slice(&bsd_member("__.SYMDEF", 12, BSD_SYMDEF));
        archive.extend_from_slice(&member("object.o/", &object));
        assert!(portable_static_archive_hash(&archive).is_none());
    }

    #[test]
    fn bsd_ranlib_not_first_falls_back() {
        // Darwin ranlib always writes the symbol table first; anywhere else
        // is not a plain Darwin archive.
        let object = no_debug_macho(b"obj-data");
        let a = bsd_archive(&[("x.o", 4, &object), ("__.SYMDEF", 12, BSD_SYMDEF)]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn bsd_second_ranlib_falls_back() {
        let object = no_debug_macho(b"obj-data");
        let a = bsd_archive(&[
            ("__.SYMDEF", 12, BSD_SYMDEF),
            ("__.SYMDEF", 12, BSD_SYMDEF),
            ("x.o", 4, &object),
        ]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn bsd_ranlib_only_falls_back() {
        // No object members is degenerate; be conservative (mirror GNU).
        let a = bsd_archive(&[("__.SYMDEF", 12, BSD_SYMDEF)]);
        assert!(portable_static_archive_hash(&a).is_none());
    }

    #[test]
    fn bsd_malformed_falls_back() {
        // Inline-name length exceeding the member size (which includes it).
        let mut long_name = AR_MAGIC.to_vec();
        long_name
            .extend_from_slice(b"#1/40           0           0     0     100644  10        `\n");
        long_name.extend_from_slice(b"0123456789");
        assert!(portable_static_archive_hash(&long_name).is_none());

        // Non-decimal inline-name length.
        let mut nondec = AR_MAGIC.to_vec();
        nondec.extend_from_slice(b"#1/1x           0           0     0     100644  10        `\n");
        nondec.extend_from_slice(b"0123456789");
        assert!(portable_static_archive_hash(&nondec).is_none());

        // Truncated mid-data (size says more than is present).
        let mut trunc = AR_MAGIC.to_vec();
        trunc.extend_from_slice(b"#1/4            0           0     0     100644  9999      `\n");
        trunc.extend_from_slice(b"x.o\0short");
        assert!(portable_static_archive_hash(&trunc).is_none());

        // Trailing garbage after the last member.
        let mut trailing = bsd_archive(&[("x.o", 4, b"obj-data")]);
        trailing.push(b'X');
        assert!(portable_static_archive_hash(&trailing).is_none());
    }

    #[test]
    fn bsd_odd_sized_members_parse() {
        // Odd member sizes are '\n'-padded to the next even offset; two in a
        // row proves the padding arithmetic.
        let object_a = no_debug_macho(b"odd");
        let object_b = no_debug_macho(b"data!");
        // Five bytes of inline-name storage makes both member sizes odd.
        let a = bsd_archive(&[("a.o", 5, &object_a), ("b.o", 5, &object_b)]);
        assert!(portable_static_archive_hash(&a).is_some());
    }

    /// Drive the system compiler and BSD `ar` on macOS. Real no-debug Mach-O
    /// members make `ar crs` emit both the `#1/N` names and ranlib table that
    /// #691 needs; distinct derived names must remain distinct.
    #[test]
    #[cfg(target_os = "macos")]
    fn real_darwin_ar_identical_content_different_names_hash_differ() {
        use std::process::Command;
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("probe.c");
        let seed_object = dir.path().join("seed.o");
        std::fs::write(&source, b"int kache_archive_probe(void) { return 701; }\n").unwrap();
        let status = Command::new("cc")
            .arg("-c")
            .arg("-g0")
            .arg("-O0")
            .arg(&source)
            .arg("-o")
            .arg(&seed_object)
            .status()
            .expect("system C compiler runs");
        assert!(status.success(), "cc -c -g0 failed");
        assert!(is_known_no_debug_macho_object(
            &std::fs::read(&seed_object).unwrap()
        ));

        let mut digests = Vec::new();
        for prefix in ["cafca65b3467684e", "4af22b2a007cb61a"] {
            let sub = dir.path().join(prefix);
            std::fs::create_dir(&sub).unwrap();
            let lib = sub.join("libprobe.a");
            // >15 equal-width bytes force the `#1/N` inline-name encoding.
            let object = sub.join(format!("{prefix}-probe.o"));
            std::fs::copy(&seed_object, &object).unwrap();
            let status = Command::new("ar")
                .arg("crs")
                .arg(&lib)
                .arg(&object)
                .env("ZERO_AR_DATE", "1")
                .status()
                .expect("system ar runs");
            assert!(status.success(), "ar crs failed");
            let bytes = std::fs::read(&lib).unwrap();
            assert!(
                bytes
                    .windows(b"__.SYMDEF".len())
                    .any(|window| window == b"__.SYMDEF"),
                "ar crs must emit a ranlib member"
            );
            assert!(
                bytes.windows(3).any(|window| window == b"#1/"),
                "system BSD ar must use inline member names"
            );
            digests.push(bsd_archive_hash(&bytes).expect("BSD arm must claim the archive"));
        }
        assert_ne!(
            digests[0], digests[1],
            "path-derived member names remain linker-visible"
        );
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn real_darwin_debug_object_hashes_structurally() {
        use std::process::Command;
        // A real `cc -c -g` object carries DWARF (`__DWARF,__debug_*` flagged
        // S_ATTR_DEBUG). It must pass the gate, and an archive of it must get
        // the structural BSD hash — the same one from any directory.
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("probe.c");
        let object = dir.path().join("cafca65b3467684e-debug.o");
        std::fs::write(
            &source,
            b"int kache_archive_debug_probe(void) { return 701; }\n",
        )
        .unwrap();
        let status = Command::new("cc")
            .arg("-c")
            .arg("-g")
            .arg("-O0")
            .arg(&source)
            .arg("-o")
            .arg(&object)
            .status()
            .expect("system C compiler runs");
        assert!(status.success(), "cc -c -g failed");
        assert!(
            is_known_no_debug_macho_object(&std::fs::read(&object).unwrap()),
            "debug-bearing Mach-O passes the gate"
        );

        let mut digests = Vec::new();
        for name in ["PerfUtils", "OtherName"] {
            let archive_dir = dir.path().join(name);
            std::fs::create_dir_all(&archive_dir).unwrap();
            let archive = archive_dir.join("libprobe.a");
            let status = Command::new("ar")
                .arg("crs")
                .arg(&archive)
                .arg(&object)
                .env("ZERO_AR_DATE", "1")
                .status()
                .expect("system ar runs");
            assert!(status.success(), "ar crs failed");
            let bytes = std::fs::read(&archive).unwrap();
            let hash = bsd_archive_hash(&bytes).expect("BSD arm claims a DWARF-bearing archive");
            assert_portable_hash_shape(&hash);
            assert_eq!(
                portable_static_archive_hash(&bytes).as_deref(),
                Some(hash.as_str())
            );
            digests.push(hash);
        }
        assert_eq!(
            digests[0], digests[1],
            "a DWARF-bearing archive hashes the same from any directory"
        );
    }

    /// Drive the system compiler and GNU `ar` on Linux. A member name longer
    /// than 15 bytes makes `ar` write the `//` long-name table, whose header
    /// has blank date/uid/gid/mode fields.
    #[test]
    #[cfg(target_os = "linux")]
    fn real_gnu_ar_longname_archive_hashes_structurally() {
        use std::process::Command;
        for tool in ["cc", "ar"] {
            if Command::new(tool).arg("--version").output().is_err() {
                eprintln!("skipping: no `{tool}` on PATH");
                return;
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("probe.c");
        // >15 bytes forces the `//` long-name table.
        let object = dir.path().join("cafca65b3467684e-probe.o");
        std::fs::write(&source, b"int kache_archive_probe(void) { return 701; }\n").unwrap();
        let status = Command::new("cc")
            .arg("-c")
            .arg("-g0")
            .arg("-O0")
            .arg(&source)
            .arg("-o")
            .arg(&object)
            .status()
            .expect("system C compiler runs");
        assert!(status.success(), "cc -c -g0 failed");
        assert!(is_known_elf_relocatable_object(
            &std::fs::read(&object).unwrap()
        ));

        let lib = dir.path().join("libprobe.a");
        // `D` pins the symbol table date to 0 on hosts whose `ar` is not
        // deterministic by default; the `//` header is blank either way.
        let status = Command::new("ar")
            .arg("crsD")
            .arg(&lib)
            .arg(&object)
            .status()
            .expect("system ar runs");
        assert!(status.success(), "ar crsD failed");

        let bytes = std::fs::read(&lib).unwrap();
        // Walk to the `//` header instead of scanning for the first `2f 2f`,
        // which a larger armap could hold in an offset or a symbol name.
        let table = longname_header_start(&bytes);
        assert!(
            bytes[table + 16..table + 48].iter().all(|&b| b == b' '),
            "GNU ar writes the `//` header with blank numeric fields"
        );
        let hash = gnu_archive_hash(&bytes).expect("GNU arm claims a real `ar` archive");
        assert_portable_hash_shape(&hash);
        // Digest equality across build directories is pinned by
        // `cache_key::tests::hash_static_lib_gnu_longname_archive_is_checkout_independent`,
        // which varies the archive's own path; `crsD` output here is
        // byte-reproducible, so comparing two runs would prove nothing.
    }

    fn assert_portable_hash_shape(hash: &str) {
        let digest = hash
            .strip_prefix("gnu-ar-v2:")
            .or_else(|| hash.strip_prefix("bsd-ar-v2:"))
            .expect("portable archive hash has a known domain tag");
        assert_eq!(digest.len(), 64, "portable archive hash is BLAKE3-sized");
        assert!(
            digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "portable archive digest is lowercase hexadecimal"
        );
    }

    /// Every minimized fuzz failure is committed here and replayed by ordinary
    /// stable `cargo test`, so a regression does not depend on nightly or
    /// libFuzzer being available in pull-request CI.
    #[test]
    fn fuzz_regression_corpus_is_total_and_deterministic() {
        let corpus =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/native_archive_fuzz");
        let mut cases = std::fs::read_dir(&corpus)
            .unwrap_or_else(|error| panic!("read {}: {error}", corpus.display()))
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_file())
            .collect::<Vec<_>>();
        cases.sort();
        assert!(
            !cases.is_empty(),
            "native archive regression corpus is empty"
        );

        for case in cases {
            let bytes = std::fs::read(&case).unwrap();
            let first = portable_static_archive_hash(&bytes);
            let second = portable_static_archive_hash(&bytes);
            assert_eq!(
                first,
                second,
                "non-deterministic result for {}",
                case.display()
            );
            if let Some(hash) = first.as_deref() {
                assert_portable_hash_shape(hash);
            }
        }
    }

    /// Export structurally deep fixtures into a temporary libFuzzer seed
    /// corpus. The generated files are intentionally not committed: their
    /// source-of-truth builders already live beside the parser tests.
    #[test]
    #[ignore = "seed generator for cargo-fuzz"]
    fn emit_fuzz_seed_corpus() {
        let output = PathBuf::from(
            std::env::var_os("KACHE_FUZZ_SEED_DIR")
                .expect("KACHE_FUZZ_SEED_DIR must name the output directory"),
        );
        std::fs::create_dir_all(&output).unwrap();

        let elf32be = elf32be_object(b"big-endian seed payload");
        let mut seeds = vec![
            (
                "gnu-short.a".to_string(),
                archive(&[("/", SYMTAB), ("seed.o/", b"seed payload")]),
                true,
            ),
            (
                "gnu-long-name.a".to_string(),
                archive(&[
                    ("/", SYMTAB),
                    ("//", b"very-long-object-name.o/\n"),
                    ("/0", b"long-name seed payload"),
                ]),
                true,
            ),
            (
                "gnu-elf32be.a".to_string(),
                raw_archive(&[("sparc.o/", elf32be.as_slice())]),
                true,
            ),
        ];

        for (endian_name, endian) in [("little", MachEndian::Little), ("big", MachEndian::Big)] {
            for width in [32_u8, 64] {
                let object = macho_object(
                    endian,
                    width == 64,
                    "__TEXT",
                    "__text",
                    0,
                    N_SECT,
                    b"Mach-O seed payload",
                );
                seeds.push((
                    format!("bsd-{endian_name}-{width}.a"),
                    bsd_archive(&[("seed.o", 16, object.as_slice())]),
                    true,
                ));
            }
        }
        seeds.push((
            "truncated-member.a".to_string(),
            b"!<arch>\nX".to_vec(),
            false,
        ));

        for (name, bytes, should_parse) in seeds {
            let parsed = portable_static_archive_hash(&bytes);
            assert_eq!(
                parsed.is_some(),
                should_parse,
                "seed {name} did not exercise the expected parser path"
            );
            if let Some(hash) = parsed.as_deref() {
                assert_portable_hash_shape(hash);
            }
            std::fs::write(output.join(name), bytes).unwrap();
        }
    }
}
