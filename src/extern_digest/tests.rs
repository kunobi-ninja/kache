use super::macho::link_stamps;
use super::*;

/// Where [`macho_dylib`] puts its symbol table, strings, code and signature.
/// The `__TEXT` segment ends where the symbol table starts.
const SYMBOLS: usize = 0x200;
const STRINGS: usize = 0x300;
const CODE: usize = 0x100;
const SIGNATURE: usize = 0x400;
const OSO_NAME: usize = STRINGS + 16;

/// A proc-macro `.dylib` as one link writes it, with a debug map of one
/// object: `link` stands for that link's object-name suffix, object time,
/// UUID and signature, `code` for a byte of the code it linked. `wide` picks
/// a 64-bit image, `big` big-endian fields. Its load commands are
/// `LC_SYMTAB`, `LC_UUID`, `LC_CODE_SIGNATURE` and a `__TEXT` segment.
fn macho_dylib(link: u8, code: u8, wide: bool, big: bool) -> Vec<u8> {
    let word = |value: usize| {
        let value = u32::try_from(value).unwrap();
        if big {
            value.to_be_bytes()
        } else {
            value.to_le_bytes()
        }
    };
    let mut bytes = vec![0; SIGNATURE + 0x40];
    let mut put = |at: usize, value: usize| bytes[at..at + 4].copy_from_slice(&word(value));
    let header = if wide { 32 } else { 28 };
    put(0, if wide { 0xfeedfacf } else { 0xfeedface });
    put(12, 6);
    // The `__TEXT` segment's command size and where its file size sits:
    // its file offset (0) and size are 64-bit fields in a 64-bit image.
    let (segment, file_size) = if wide {
        (72, if big { 52 } else { 48 })
    } else {
        (56, 36)
    };
    put(16, 4);
    put(20, 64 + segment);
    for (at, fields) in [
        (header, [2, 24, SYMBOLS, 3, STRINGS, 0x80].as_slice()),
        (header + 24, &[0x1b, 24]),
        (header + 48, &[0x1d, 16, SIGNATURE, 0x40]),
        (header + 64, &[if wide { 0x19 } else { 0x1 }, segment]),
        (header + 64 + file_size, &[SYMBOLS]),
    ] {
        for (index, &value) in fields.iter().enumerate() {
            put(at + 4 * index, value);
        }
    }
    // N_SO naming the source, N_OSO naming the object, an external symbol.
    let entry = if wide { 16 } else { 12 };
    for (index, name) in [1, OSO_NAME - STRINGS, 0x50].into_iter().enumerate() {
        put(SYMBOLS + index * entry, name);
    }
    for (index, kind) in [0x64, 0x66, 0x0f].into_iter().enumerate() {
        bytes[SYMBOLS + index * entry + 4] = kind;
    }
    bytes[header + 72..header + 78].copy_from_slice(b"__TEXT");
    bytes[STRINGS + 1..STRINGS + 12].copy_from_slice(b"/src/lib.rs");
    let object = format!("/t/pm.cgu.{link:07}.rcgu.o");
    bytes[OSO_NAME..OSO_NAME + object.len()].copy_from_slice(object.as_bytes());
    bytes[STRINGS + 0x50..STRINGS + 0x57].copy_from_slice(b"_answer");
    // The object's time, the UUID and the signature.
    let oso = SYMBOLS + entry;
    bytes[oso + 8..oso + entry].fill(link);
    bytes[header + 32..header + 48].fill(link);
    bytes[SIGNATURE..].fill(link);
    bytes[CODE] = code;
    bytes
}

/// A 64-bit little-endian [`macho_dylib`]. Shared with the cache-key tests.
pub(crate) fn fixture_dylib(link: u8, code: u8) -> Vec<u8> {
    macho_dylib(link, code, true, false)
}

#[test]
fn macho_link_stamps_are_the_uuid_the_signature_and_the_object_names() {
    let name = OSO_NAME..OSO_NAME + "/t/pm.cgu.0000001.rcgu.o".len();
    for big in [false, true] {
        let bytes = macho_dylib(1, 0, true, big);
        let expected = vec![
            64..80,
            SIGNATURE..SIGNATURE + 0x40,
            0x218..0x220,
            name.clone(),
        ];
        assert_eq!(link_stamps(&bytes).unwrap(), expected, "big {big}");
        let bytes = macho_dylib(1, 0, false, big);
        let expected = vec![
            60..76,
            SIGNATURE..SIGNATURE + 0x40,
            0x214..0x218,
            name.clone(),
        ];
        assert_eq!(link_stamps(&bytes).unwrap(), expected, "32-bit, big {big}");
    }
    // Without a symbol table, only the UUID and the signature. Three empty
    // commands take the table's place.
    let mut bytes = fixture_dylib(1, 0);
    bytes[16] = 6;
    for at in [32, 40, 48] {
        bytes[at..at + 8].copy_from_slice(&[0x21, 0, 0, 0, 8, 0, 0, 0]);
    }
    assert_eq!(
        link_stamps(&bytes).unwrap(),
        vec![64..80, SIGNATURE..SIGNATURE + 0x40]
    );
}

/// Where the `__TEXT` segment of [`macho_dylib`] keeps its name, its file
/// offset and the low word of its file size.
fn text_segment(wide: bool, big: bool) -> (usize, usize, usize) {
    let command = if wide { 32 + 64 } else { 28 + 64 };
    match (wide, big) {
        (true, false) => (command + 8, command + 40, command + 48),
        (true, true) => (command + 8, command + 44, command + 52),
        (false, _) => (command + 8, command + 32, command + 36),
    }
}

#[test]
fn macho_link_stamps_look_past_linkedit_and_empty_segments() {
    let word = |big: bool, value: u32| {
        if big {
            value.to_be_bytes()
        } else {
            value.to_le_bytes()
        }
    };
    for (wide, big) in [(true, false), (true, true), (false, false), (false, true)] {
        let (name, offset, size) = text_segment(wide, big);
        let expected = link_stamps(&macho_dylib(1, 0, wide, big)).unwrap();
        // `__TEXT` grown over the symbol table is refused, in every layout.
        let mut bytes = macho_dylib(1, 0, wide, big);
        bytes[size..size + 4].copy_from_slice(&word(big, 0x300));
        assert!(link_stamps(&bytes).is_err(), "wide {wide}, big {big}");
        // `__LINKEDIT` holds the tables and the signature.
        let mut bytes = macho_dylib(1, 0, wide, big);
        bytes[name..name + 16].copy_from_slice(b"__LINKEDIT\0\0\0\0\0\0");
        bytes[offset..offset + 4].copy_from_slice(&word(big, SYMBOLS as u32));
        bytes[size..size + 4].copy_from_slice(&word(big, 0x240));
        assert_eq!(
            link_stamps(&bytes).unwrap(),
            expected,
            "wide {wide}, big {big}"
        );
        // A segment without file bytes maps none.
        let mut bytes = macho_dylib(1, 0, wide, big);
        bytes[offset..offset + 4].copy_from_slice(&word(big, 0x400));
        bytes[size..size + 4].copy_from_slice(&word(big, 0));
        assert_eq!(
            link_stamps(&bytes).unwrap(),
            expected,
            "wide {wide}, big {big}"
        );
    }
}

#[test]
fn macho_link_stamps_refuse_a_segment_command_shorter_than_its_fields() {
    // Each size ends before or inside the segment's file offset and size,
    // or before the end of its fixed fields. An unknown command fills the
    // rest, so the load commands still add up.
    for (wide, big) in [(true, false), (true, true), (false, false), (false, true)] {
        let (segment, shorts) = if wide {
            (72, [8, 40, 48, 56, 64])
        } else {
            (56, [8, 16, 32, 36, 48])
        };
        let command = if wide { 32 + 64 } else { 28 + 64 };
        for short in shorts {
            let mut bytes = macho_dylib(1, 0, wide, big);
            let word = |value: usize| {
                let value = u32::try_from(value).unwrap();
                if big {
                    value.to_be_bytes()
                } else {
                    value.to_le_bytes()
                }
            };
            bytes[16..20].copy_from_slice(&word(5));
            bytes[command + 4..command + 8].copy_from_slice(&word(short));
            let filler = command + short;
            bytes[filler..filler + 4].copy_from_slice(&word(0x21));
            bytes[filler + 4..filler + 8].copy_from_slice(&word(segment - short));
            let case = format!("wide {wide}, big {big}, cmdsize {short}");
            assert!(link_stamps(&bytes).is_err(), "{case}");
            assert_eq!(unstamped_digest(&mut bytes), None, "{case}");
        }
    }
}

#[test]
fn macho_link_stamps_refuse_images_that_do_not_hold_together() {
    type Case = (&'static str, fn(&mut Vec<u8>));
    let put = |bytes: &mut Vec<u8>, at: usize, value: u32| {
        bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
    };
    let cases: [Case; 25] = [
        ("object name used by a symbol", |bytes| bytes[0x220] = 16),
        ("object suffix used by a symbol", |bytes| bytes[0x220] = 18),
        ("symbol suffix used by an object", |bytes| bytes[0x210] = 4),
        ("indirect symbol", |bytes| bytes[0x224] = 0x0b),
        ("signature overlaps strings", |bytes| {
            bytes[88..96].copy_from_slice(&[0x7f, 3, 0, 0, 0xc1, 0, 0, 0]);
        }),
        ("strings overlap symbols", |bytes| bytes[49] = 2),
        ("signature overlaps commands", |bytes| {
            bytes[144..152].fill(0);
            bytes[88..96].copy_from_slice(&[0, 0, 0, 0, 0x40, 4, 0, 0]);
            bytes[32] = 0x21;
        }),
        ("a universal binary", |bytes| {
            bytes[..4].copy_from_slice(&[0xca, 0xfe, 0xba, 0xbe])
        }),
        ("an executable", |bytes| bytes[12] = 2),
        ("load commands beyond the image", |bytes| {
            bytes[20..24].copy_from_slice(&0x500_u32.to_le_bytes())
        }),
        ("a command shorter than its header", |bytes| bytes[36] = 4),
        ("a command past the load commands", |bytes| bytes[16] = 5),
        ("load commands left unparsed", |bytes| bytes[16] = 3),
        ("an LC_UUID of the wrong size", |bytes| bytes[80] = 0x1b),
        ("a code signature beyond the image", |bytes| {
            bytes[92] = 0x41
        }),
        ("a code signature that does not end the image", |bytes| {
            bytes[92] = 0x3f
        }),
        ("a code signature inside __TEXT", |bytes| {
            bytes[88..96].copy_from_slice(&[0, 1, 0, 0, 0x40, 3, 0, 0])
        }),
        ("an LC_SYMTAB of the wrong size", |bytes| bytes[80] = 2),
        ("a repeated LC_SYMTAB", |bytes| {
            bytes.copy_within(32..56, 56);
        }),
        ("symbols beyond the image", |bytes| bytes[44] = 0xff),
        ("symbols inside __TEXT", |bytes| bytes[41] = 0x01),
        ("strings beyond the image", |bytes| bytes[53] = 0x02),
        ("strings inside __TEXT", |bytes| bytes[49] = 0x01),
        ("__TEXT over the symbol table", |bytes| bytes[145] = 0x03),
        ("an N_OSO name without its NUL", |bytes| {
            bytes[0x300 + 0x70..0x300 + 0x80].fill(b'x');
            bytes[0x210..0x214].copy_from_slice(&0x70_u32.to_le_bytes());
        }),
    ];
    for (case, break_it) in cases {
        let mut bytes = fixture_dylib(1, 0);
        break_it(&mut bytes);
        assert!(link_stamps(&bytes).is_err(), "{case}");
        assert_eq!(unstamped_digest(&mut bytes), None, "{case}");
    }
    // An N_OSO name may start anywhere in the strings, but not past them.
    let mut bytes = fixture_dylib(1, 0);
    put(&mut bytes, 0x210, 0x80);
    assert!(link_stamps(&bytes).is_err());
}

#[test]
fn adjacent_macho_tables_and_an_empty_symbol_name_do_not_overlap() {
    let mut bytes = fixture_dylib(1, 0);
    let start = SYMBOLS + 3 * 16;
    bytes.copy_within(STRINGS..STRINGS + 0x80, start);
    bytes[48..52].copy_from_slice(&0x230_u32.to_le_bytes());
    bytes[52..56].copy_from_slice(&0x1d0_u32.to_le_bytes());
    // The NUL just before the object also names an empty symbol.
    bytes[0x220] = 15;
    assert!(link_stamps(&bytes).is_ok());
    // The terminating NUL is outside the bytes zeroed for the object.
    bytes[0x220] = 16 + u8::try_from(b"/t/pm.cgu.0000001.rcgu.o".len()).unwrap();
    assert!(link_stamps(&bytes).is_ok());
}

#[test]
fn a_relinked_dylib_keeps_its_digest_but_not_a_code_change() {
    let digest = |mut bytes: Vec<u8>| unstamped_digest(&mut bytes).unwrap();
    for (wide, big) in [(true, false), (true, true), (false, false)] {
        let first = digest(macho_dylib(1, 0, wide, big));
        assert_ne!(macho_dylib(1, 0, wide, big), macho_dylib(2, 0, wide, big));
        assert_eq!(first, digest(macho_dylib(2, 0, wide, big)), "relinked");
        assert_ne!(first, digest(macho_dylib(1, 1, wide, big)), "code changed");
    }
    // Every byte that is not a stamp is still keyed: the string after the
    // object name, the stab's type and description, the next symbol's name
    // and value, the strings around the name.
    let first = digest(fixture_dylib(1, 0));
    let name_end = OSO_NAME + "/t/pm.cgu.0000001.rcgu.o".len();
    for kept in [
        name_end + 1,
        OSO_NAME - 1,
        0x214,
        0x216,
        0x220,
        0x228,
        0x350,
        SIGNATURE - 1,
    ] {
        let mut bytes = fixture_dylib(1, 0);
        bytes[kept] ^= 1;
        assert_ne!(first, digest(bytes), "{kept:#x}");
    }
}

#[test]
fn only_pe_and_macho_images_are_unstamped() {
    let pe = crate::pe_pdb::fixture_dll(1, 0);
    assert!(unstamped_digest(&mut pe.clone()).is_some());
    let mut zeroed = fixture_dylib(0, 0);
    let digest = unstamped_digest(&mut zeroed.clone()).unwrap();
    assert_ne!(digest, blake3::hash(&zeroed).to_hex().to_string(), "tagged");
    for other in [
        b"\x7fELF\x02\x01\x01\0".to_vec(),
        Vec::new(),
        b"MZ".to_vec(),
    ] {
        assert_eq!(unstamped_digest(&mut other.clone()), None, "{other:?}");
    }
    zeroed[0] = 0;
    assert_eq!(unstamped_digest(&mut zeroed), None);
}

#[test]
fn only_dll_and_dylib_names_may_have_link_stamps() {
    for name in ["pm.dll", "PM.DLL", "libpm.dylib", "libpm.DyLib"] {
        assert!(may_have_link_stamps(Path::new(name)), "{name}");
    }
    for name in [
        "libpm.so",
        "libdep.rlib",
        "libdep.rmeta",
        "dll",
        "libpm.dylib.d",
    ] {
        assert!(!may_have_link_stamps(Path::new(name)), "{name}");
    }
}
