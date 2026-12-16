//! Crates rustc finds in a search dir, with no `--extern` giving their path.
//!
//! An `extern crate` that no `--extern` names, and an `--extern` without a
//! path, are looked up in the bare, `all=` and `crate=` search dirs. Dep-info
//! doesn't say which file was loaded, so the key holds every library there
//! that such a name can pick.
//!
//! Libraries of other names stay out: a build that writes every crate into
//! one dir would otherwise re-key each crate on its neighbours. `dependency=`
//! dirs stay out too. They serve only the crates another crate's metadata
//! names, and that metadata holds their hashes.
//!
//! Not keyed: a crate that no source names, because a macro from another crate
//! expands to its `extern crate` or a macro here puts one together. When a
//! source hides a name, every `.rlib` and `.rmeta` is keyed, but a dynamic
//! library only for the names that show: the dir can be `/usr/lib`, with
//! gigabytes of them.

use super::{FileHasher, KeyFold, fold_field, link_search_kind, native_dir_entries, unique_dirs};
use crate::args::RustcArgs;
use anyhow::{Context, Result};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// Fold the name and content of each library `args` can load by name alone.
/// `sources` are the files the unit reads, `None` when they are not known.
pub(super) fn fold<H: KeyFold>(
    hasher: &mut H,
    args: &RustcArgs,
    sources: Option<&[PathBuf]>,
    file_hasher: &FileHasher<'_>,
) -> Result<()> {
    let dirs = searched_dirs(args, file_hasher)?;
    if dirs.is_empty() {
        return Ok(());
    }
    // Older entries did not hold these crates, even one that is now gone.
    fold_field(hasher, b"searched_crates.v1:", b"");
    let libraries = libraries(&dirs)?;
    if libraries.is_empty() {
        return Ok(());
    }
    let names = searched_names(args, sources, file_hasher);
    let crate_name = args.crate_name.as_deref().unwrap_or("unknown");
    for path in libraries {
        let file = path.file_name().unwrap_or_default();
        if !names.pick(file.as_encoded_bytes()) {
            continue;
        }
        let digest = file_hasher
            .hash_extern(&path)
            .with_context(|| format!("hashing searched crate {}", path.display()))?;
        fold_field(hasher, b"searched_crate:", file.as_encoded_bytes());
        fold_field(hasher, b"searched_crate_hash:", digest.as_bytes());
        tracing::trace!(
            "[key:{crate_name}] searched_crate:{}={digest}",
            path.display()
        );
    }
    Ok(())
}

/// The dirs rustc searches for a crate that is named directly.
fn searched_dirs(args: &RustcArgs, file_hasher: &FileHasher<'_>) -> Result<Vec<PathBuf>> {
    let mut dirs = Vec::new();
    for spec in &args.link_search {
        if let (None | Some("all" | "crate"), dir) = link_search_kind(spec) {
            dirs.push(file_hasher.resolve_path(Path::new(dir))?);
        }
    }
    Ok(unique_dirs(&dirs))
}

/// The files in `dirs` rustc can read as a crate.
fn libraries(dirs: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut libraries = Vec::new();
    // rustc takes a path that is not a dir as an empty one.
    for dir in dirs.iter().filter(|dir| dir.is_dir()) {
        libraries.extend(native_dir_entries(dir)?.into_iter().filter(|path| {
            path.file_name()
                .is_some_and(|file| library_stem(file.as_encoded_bytes()).is_some())
        }));
    }
    Ok(libraries)
}

/// `dep-1f2e` of `libdep-1f2e.rlib`, or of the `.rmeta`, or of the dynamic
/// library a proc macro or `dylib` crate is.
fn library_stem(file: &[u8]) -> Option<&[u8]> {
    if let Some(stem) = file.strip_suffix(b".dll") {
        return Some(stem);
    }
    let file = file.strip_prefix(b"lib")?;
    [&b".rlib"[..], b".rmeta", b".so", b".dylib"]
        .iter()
        .find_map(|extension| file.strip_suffix(*extension))
}

/// The crate names rustc has to search for.
#[derive(Default)]
struct Names {
    shown: BTreeSet<Vec<u8>>,
    /// Whether a source names a crate in a way its text does not show, or
    /// could not be read.
    hidden: bool,
}

impl Names {
    /// Whether looking up one of these names can consider `file`. rustc
    /// compares only the start of the file name, then reads the crate's name
    /// from its metadata.
    fn pick(&self, file: &[u8]) -> bool {
        if self.hidden && (file.ends_with(b".rlib") || file.ends_with(b".rmeta")) {
            return true;
        }
        library_stem(file).is_some_and(|stem| self.shown.iter().any(|name| stem.starts_with(name)))
    }

    /// Add the name after each `extern crate` in `text`, comments and disabled
    /// code included.
    fn add_extern_crates(&mut self, text: &[u8]) {
        for at in memchr::memmem::find_iter(text, b"extern") {
            let name = match next_word(&text[at + b"extern".len()..]) {
                Word::Is(b"crate", rest) => next_word(rest),
                Word::Hidden => Word::Hidden,
                Word::Is(..) | Word::Other => Word::Other,
            };
            match name {
                Word::Is(name, _) => {
                    self.shown.insert(name.to_vec());
                }
                Word::Hidden => self.hidden = true,
                Word::Other => {}
            }
        }
    }
}

/// Each `--extern` without a path, and each `extern crate` in `sources` that
/// no `--extern` gives a path.
fn searched_names(
    args: &RustcArgs,
    sources: Option<&[PathBuf]>,
    file_hasher: &FileHasher<'_>,
) -> Names {
    let mut names = Names {
        hidden: sources.is_none(),
        ..Names::default()
    };
    for source in sources.unwrap_or_default() {
        let text = file_hasher.resolve_path(source).map(std::fs::read);
        match text {
            Ok(Ok(text)) => names.add_extern_crates(&text),
            _ => names.hidden = true,
        }
    }
    for dep in &args.externs {
        // `noprelude,nounused:core` carries options before the name.
        let name = dep.name.rsplit(':').next().unwrap_or_default().as_bytes();
        if dep.path.is_some() {
            names.shown.remove(name);
        } else {
            names.shown.insert(name.to_vec());
        }
    }
    names
}

enum Word<'a> {
    /// An ASCII identifier, and the text after it.
    Is(&'a [u8], &'a [u8]),
    /// Text that can hold or stand for an identifier: a comment, a macro
    /// variable, a vertical tab, or non-ASCII text, which can also be a space.
    Hidden,
    Other,
}

fn next_word(text: &[u8]) -> Word<'_> {
    let text = text.trim_ascii_start();
    let text = text.strip_prefix(b"r#").unwrap_or(text);
    let end = text
        .iter()
        .position(|byte| !(byte.is_ascii_alphanumeric() || *byte == b'_'))
        .unwrap_or(text.len());
    match text.split_at(end) {
        (_, [0x0b | 0x80..=0xff, ..]) | ([], [b'/' | b'$', ..]) => Word::Hidden,
        ([], _) => Word::Other,
        (word, rest) => Word::Is(word, rest),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The names `text` shows, and whether it hides one.
    fn names(text: &str) -> (Vec<String>, bool) {
        let mut names = Names::default();
        names.add_extern_crates(text.as_bytes());
        let shown = names.shown.into_iter();
        let shown = shown.map(|name| String::from_utf8(name).unwrap()).collect();
        (shown, names.hidden)
    }

    #[test]
    fn extern_crate_names_are_read_from_source_text() {
        for (text, expected) in [
            ("extern crate dep;", &["dep"][..]),
            ("pub extern\n  crate\tdep as other;", &["dep"]),
            ("extern crate r#dep_2;", &["dep_2"]),
            ("#[macro_use]extern crate b;extern crate a;", &["a", "b"]),
            ("extern \"C\" { fn f(); } pub extern fn g() {}", &[]),
            ("// the externs crate, an extern crate.", &[]),
            ("fn main() {} extern", &[]),
        ] {
            let (shown, hidden) = names(text);
            assert_eq!(shown, expected, "{text}");
            assert!(!hidden, "{text}");
        }
    }

    #[test]
    fn a_name_the_text_does_not_show_is_not_guessed() {
        for text in [
            "macro_rules! m { ($n:ident) => { extern crate $n; } }",
            "extern /* why */ crate dep;",
            "extern crate /* why */ dep;",
            "extern crate dépendance;",
            "extern crate été;",
            "extern\u{200e}crate dep;",
            "extern crate dep\u{200e};",
            "extern\u{b}crate dep;",
            "extern crate\u{b}dep;",
        ] {
            assert_eq!(names(text), (vec![], true), "{text}");
            // One hidden name does not cost the names that do show.
            let more = format!("{text}\nextern crate other;");
            assert_eq!(names(&more), (vec!["other".into()], true), "{more}");
        }
    }

    /// The bytes [`fold`] adds for a unit in `root` whose one source is
    /// `source`, or whose sources are unknown.
    fn folded(root: &Path, flags: &[&str], source: Option<&str>) -> blake3::Hash {
        let env = crate::invocation::InvocationEnv::from_parts(
            [] as [(&str, &str); 0],
            Some(root.to_path_buf()),
            None,
            root.join("tmp"),
        );
        let argv: Vec<String> = ["rustc", "--crate-name", "unit", "unit.rs"]
            .iter()
            .chain(flags)
            .map(|arg| arg.to_string())
            .collect();
        let args = RustcArgs::parse_for(&argv, &env).unwrap();
        let sources = source.map(|text| {
            std::fs::write(root.join("unit.rs"), text).unwrap();
            vec![PathBuf::from("unit.rs")]
        });
        let mut hasher = blake3::Hasher::new();
        let file_hasher = FileHasher::new_for(&env);
        fold(&mut hasher, &args, sources.as_deref(), &file_hasher).unwrap();
        hasher.finalize()
    }

    #[test]
    fn a_library_is_folded_only_where_rustc_can_load_it() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        std::fs::create_dir(root.join("libs")).unwrap();
        std::fs::write(root.join("libs/libdep-1.rlib"), "one").unwrap();
        std::fs::write(root.join("libs/libdep.a"), "native").unwrap();
        std::fs::write(root.join("not-a-dir"), "").unwrap();
        let named = Some("extern crate dep;");
        // An entry from before these crates were keyed matches no search.
        let legacy = blake3::Hasher::new().finalize();
        let nothing = folded(root, &["-L", "absent"], named);
        assert_ne!(nothing, legacy);

        for (flags, source, expected) in [
            (&["-L", "libs"][..], named, true),
            (&["-L", "all=libs"], named, true),
            (&["-L", "crate=libs"], named, true),
            (&["-L", "absent", "-L", "not-a-dir"], named, false),
            (&["-L", "libs"], Some("fn f() {}"), false),
            (&["-L", "libs"], Some("extern crate other;"), false),
            // `--extern` decides: with a path rustc doesn't search, without
            // one it does.
            (&["-L", "libs", "--extern", "dep=x.rlib"], named, false),
            (&["-L", "libs", "--extern", "dep"], Some(""), true),
            (&["-L", "libs", "--extern", "priv:dep"], Some(""), true),
            (
                &["-L", "libs", "--extern", "noprelude,nounused:dep"],
                Some(""),
                true,
            ),
            // A name that can't be read can be any library's.
            (&["-L", "libs"], Some("extern crate $name;"), true),
            (&["-L", "libs"], None, true),
        ] {
            let folded = folded(root, flags, source);
            assert_eq!(folded != nothing, expected, "{flags:?} {source:?}");
        }
        for kind in ["dependency", "native", "framework"] {
            let search = format!("{kind}=libs");
            assert_eq!(folded(root, &["-L", &search], named), legacy, "{kind}");
        }
    }

    #[test]
    fn a_folded_library_is_its_name_and_content() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let library = root.join("libs/libdep.rmeta");
        std::fs::create_dir(root.join("libs")).unwrap();
        std::fs::write(&library, "one").unwrap();
        let fold = |flags: &[&str]| folded(root, flags, Some("extern crate dep;"));
        let first = fold(&["-L", "libs"]);
        assert_eq!(fold(&["-L", "libs", "-L", "libs"]), first);

        std::fs::write(&library, "two").unwrap();
        let second = fold(&["-L", "libs"]);
        assert_ne!(second, first);

        std::fs::rename(&library, root.join("libs/libdep-2.rmeta")).unwrap();
        assert_ne!(fold(&["-L", "libs"]), second);
    }

    #[test]
    fn only_rust_libraries_a_name_starts_are_picked() {
        let names = |hidden| Names {
            shown: BTreeSet::from([b"dep".to_vec()]),
            hidden,
        };
        // Picked for the name `dep` alone, and beside a hidden one.
        for (file, alone, beside_hidden) in [
            ("libdep.rlib", true, true),
            ("libdep-1f2e.rmeta", true, true),
            // rustc reads this one's metadata to learn its name.
            ("libdep2.rlib", true, true),
            ("libother.rlib", false, true),
            ("libother-dep.rlib", false, true),
            ("dep.rlib", false, true),
            ("libdep.so", true, true),
            ("libdep-1f2e.dylib", true, true),
            ("dep-1f2e.dll", true, true),
            ("libother.so", false, false),
            ("other.dll", false, false),
            ("libdep.a", false, false),
            ("libdep.so.1", false, false),
        ] {
            assert_eq!(names(false).pick(file.as_bytes()), alone, "{file}");
            assert_eq!(names(true).pick(file.as_bytes()), beside_hidden, "{file}");
        }
    }
}
