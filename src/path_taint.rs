//! Checkout paths left in a cache key.
//!
//! [`PathNormalizer::normalize`](crate::path_normalizer::PathNormalizer::normalize)
//! replaces the roots it knows with sentinels before a key input is hashed,
//! so another checkout of the same commit computes the same key. An input
//! hashed without it keeps the literal path, and every other checkout misses.
//! [`TaintScan`] looks for this invocation's own roots
//! ([`PathNormalizer::checkout_roots`](crate::path_normalizer::PathNormalizer::checkout_roots))
//! in the bytes each key field hashes, and the event names the fields that
//! hold one (`path_tainted_fields`).
//!
//! A root is matched as a whole path within one hasher update: the bytes
//! before it must not continue a name or another path, and the byte after it
//! must end the root or start a component below it. The start of an update
//! counts as a boundary, as the key folds each value in an update of its own.

use memchr::memmem::Finder;
use std::collections::{BTreeMap, BTreeSet};

/// One spelling of a checkout root.
struct Spelling {
    finder: Finder<'static>,
    root: &'static str,
}

/// Finds this invocation's checkout roots in the bytes a key hashes.
pub(crate) struct TaintScan {
    /// Longest first, so a path is credited to the most specific root that
    /// holds it.
    spellings: Vec<Spelling>,
    /// No update shorter than the shortest spelling can hold a root.
    shortest: usize,
    found: BTreeMap<&'static str, BTreeSet<&'static str>>,
}

impl TaintScan {
    /// A scan for `roots`, each a spelling and the name of its root. Of two
    /// identical spellings the first names the root.
    pub(crate) fn new(mut roots: Vec<(String, &'static str)>) -> Self {
        roots.retain(|(spelling, _)| !spelling.is_empty());
        roots.sort_by_key(|(spelling, _)| std::cmp::Reverse(spelling.len()));
        let mut seen = std::collections::HashSet::new();
        roots.retain(|(spelling, _)| seen.insert(spelling.clone()));
        let shortest = roots
            .iter()
            .map(|(spelling, _)| spelling.len())
            .min()
            .unwrap_or(usize::MAX);
        Self {
            spellings: roots
                .into_iter()
                .map(|(spelling, root)| Spelling {
                    finder: Finder::new(spelling.as_bytes()).into_owned(),
                    root,
                })
                .collect(),
            shortest,
            found: BTreeMap::new(),
        }
    }

    /// Look for a root in `bytes`, which the key hashes into `field`.
    pub(crate) fn scan(&mut self, field: &'static str, bytes: &[u8]) {
        if bytes.len() >= self.shortest {
            // Start offsets already credited to a longer root. A root inside
            // another shares its start, so the outer one is not named too.
            let mut credited: Vec<usize> = Vec::new();
            for spelling in &self.spellings {
                let len = spelling.finder.needle().len();
                for start in spelling.finder.find_iter(bytes) {
                    if credited.contains(&start)
                        || !starts_path(&bytes[..start])
                        || !ends_path(spelling.finder.needle(), bytes.get(start + len).copied())
                    {
                        continue;
                    }
                    credited.push(start);
                    self.found.entry(field).or_default().insert(spelling.root);
                }
            }
        }
    }

    /// Each field that held a root, with the roots it held.
    pub(crate) fn into_fields(self) -> BTreeMap<String, Vec<String>> {
        self.found
            .into_iter()
            .map(|(field, roots)| {
                (
                    field.to_string(),
                    roots.into_iter().map(str::to_string).collect(),
                )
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
    let Some(&previous) = before.last() else {
        return true;
    };
    if !is_name_byte(previous) && !matches!(previous, b'/' | b'\\' | b'>') {
        return true;
    }
    [b"-I", b"-L", b"-F", b"-B"]
        .iter()
        .any(|flag| before.ends_with(*flag))
        || before.ends_with(br"\\?\")
        || before.ends_with(b"//?/")
}

/// Does `root` end before `next`, the byte after it? Only where its last
/// component ends. A root that ends in a separator, such as `/` or `D:\`,
/// ends there whatever follows.
fn ends_path(root: &[u8], next: Option<u8>) -> bool {
    root.ends_with(b"/") || root.ends_with(b"\\") || next.is_none_or(|next| !is_name_byte(next))
}

#[cfg(test)]
mod tests;
