//! Checkout paths left in a cache key.
//!
//! [`PathNormalizer::normalize`](crate::path_normalizer::PathNormalizer::normalize)
//! replaces the roots it knows with sentinels before a key input is hashed.
//! An input hashed without it keeps the literal path, and every other checkout
//! misses. [`TaintScan`] looks for this invocation's own roots in the bytes
//! each key field hashes, so the event can name the fields that hold one
//! (`path_tainted_fields`). It only reads those bytes: the key is the same
//! with or without it.

use memchr::memmem::Finder;
use std::collections::{BTreeMap, BTreeSet};

/// Finds this invocation's checkout roots in the bytes a key hashes.
pub(crate) struct TaintScan {
    /// Each spelling of a root and the root's name. Longest first, so a path
    /// is credited to the most specific root that holds it.
    spellings: Vec<(Finder<'static>, &'static str)>,
    found: BTreeMap<&'static str, BTreeSet<&'static str>>,
    paused: bool,
}

impl TaintScan {
    /// A scan for `roots`, each a spelling and the name of its root. Of two
    /// identical spellings the first names the root.
    pub(crate) fn new(mut roots: Vec<(String, &'static str)>) -> Self {
        roots.sort_by(|(a, _), (b, _)| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        roots.dedup_by(|later, first| later.0 == first.0);
        Self {
            spellings: roots
                .iter()
                .map(|(spelling, root)| (Finder::new(spelling).into_owned(), *root))
                .collect(),
            found: BTreeMap::new(),
            paused: false,
        }
    }

    /// While paused, updates are not scanned: the key holds their paths on
    /// purpose.
    pub(crate) fn pause(&mut self, paused: bool) {
        self.paused = paused;
    }

    /// Look for a root in `bytes`, which the key hashes into `field`.
    pub(crate) fn scan(&mut self, field: &'static str, bytes: &[u8]) {
        // Most updates are labels and lengths, too short for any root.
        let shortest = self.spellings.last();
        if self.paused || shortest.is_none_or(|(finder, _)| bytes.len() < finder.needle().len()) {
            return;
        }
        // Offsets where a longer root already matched.
        let mut credited: Vec<usize> = Vec::new();
        for (finder, root) in &self.spellings {
            let spelling = finder.needle();
            for start in finder.find_iter(bytes) {
                let next = bytes.get(start + spelling.len()).copied();
                if !credited.contains(&start)
                    && starts_path(&bytes[..start])
                    && ends_path(spelling, next)
                {
                    credited.push(start);
                    self.found.entry(field).or_default().insert(*root);
                }
            }
        }
    }

    /// Each field that held a root, with the names of its roots.
    pub(crate) fn into_fields(self) -> BTreeMap<String, Vec<String>> {
        self.found
            .into_iter()
            .map(|(field, roots)| {
                let roots = roots.into_iter().map(str::to_string).collect();
                (field.to_string(), roots)
            })
            .collect()
    }
}

/// A byte that continues a file or directory name.
fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(byte, b'.' | b'_' | b'-' | b'~' | b'+')
        || !byte.is_ascii()
}

/// Can a path start after `before`, the bytes of the update ahead of it?
/// Not inside a name or another path (`<WORKSPACE>/w/a`, `/x/w/a`), except
/// right after a joined search-path flag (`-L/w/a`) or a verbatim prefix
/// (`\\?\C:\w`).
fn starts_path(before: &[u8]) -> bool {
    before
        .last()
        .is_none_or(|&byte| !is_name_byte(byte) && !matches!(byte, b'/' | b'\\' | b'>'))
        || [&b"-I"[..], b"-L", b"-F", b"-B", br"\\?\", b"//?/"]
            .iter()
            .any(|prefix| before.ends_with(prefix))
}

/// Does `root` end before `next`, the byte after it? Only where its last
/// component ends. A root spelled with a trailing separator ends there
/// whatever follows.
fn ends_path(root: &[u8], next: Option<u8>) -> bool {
    root.ends_with(b"/") || root.ends_with(b"\\") || next.is_none_or(|next| !is_name_byte(next))
}

#[cfg(test)]
mod tests;
