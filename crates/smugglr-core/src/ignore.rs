//! Ignored tables (FR-SMUGGLR-066): smugglr never reads, writes, hashes or
//! sends them.
//!
//! Always ignored: SQLite's own `sqlite_*` tables, and migratr's ledger,
//! which says what ran on its own database and is written only by a
//! migration, so a copy from another database is wrong. The person lists more,
//! with simple wildcards: `*` stands for any run of characters, `?` for any
//! one. Names match as SQLite
//! matches them, without regard to ASCII case.

use std::collections::BTreeSet;

/// migratr's ledger: which migrations ran on its database.
pub const MIGRATR_LEDGER: &str = "_migratr_migrations";

/// The tables smugglr always ignores.
pub const ALWAYS: &[&str] = &["sqlite_*", MIGRATR_LEDGER];

/// Which tables a run ignores: those smugglr always ignores, and those the
/// person lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ignore {
    patterns: Vec<String>,
}

impl Default for Ignore {
    fn default() -> Self {
        Self::new(std::iter::empty::<String>())
    }
}

impl Ignore {
    /// The tables smugglr always ignores, and those `listed` names, each a
    /// table name or a pattern with `*` and `?`.
    #[must_use]
    pub fn new<I, S>(listed: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let patterns = ALWAYS
            .iter()
            .map(|&pattern| pattern.to_owned())
            .chain(listed.into_iter().map(Into::into))
            .collect();
        Self { patterns }
    }

    /// Whether the run ignores the table `name`.
    #[must_use]
    pub fn ignores(&self, name: &str) -> bool {
        self.patterns
            .iter()
            .any(|pattern| matches(pattern.as_bytes(), name.as_bytes()))
    }

    /// Splits `tables` into those the run keeps, in their order, and the
    /// names of the ignored ones, each once; `name` gives a table's name.
    #[must_use]
    pub fn split<T>(
        &self,
        tables: Vec<T>,
        name: impl Fn(&T) -> &str,
    ) -> (Vec<T>, BTreeSet<String>) {
        let mut ignored = BTreeSet::new();
        let kept = tables
            .into_iter()
            .filter(|table| {
                let name = name(table);
                if self.ignores(name) {
                    ignored.insert(name.to_owned());
                    false
                } else {
                    true
                }
            })
            .collect();
        (kept, ignored)
    }
}

/// Whether `name` matches `pattern`, `*` standing for any run of bytes and
/// `?` for any one, ASCII case aside.
fn matches(pattern: &[u8], name: &[u8]) -> bool {
    let (mut p, mut n) = (0, 0);
    // Where the last `*` was, and the name position it stood for up to then.
    let mut star: Option<(usize, usize)> = None;
    while n < name.len() {
        match pattern.get(p) {
            Some(b'*') => {
                star = Some((p, n));
                p += 1;
            }
            Some(&c) if c == b'?' || c.eq_ignore_ascii_case(&name[n]) => {
                p += 1;
                n += 1;
            }
            _ => match star {
                Some((at, from)) => {
                    p = at + 1;
                    n = from + 1;
                    star = Some((at, from + 1));
                }
                None => return false,
            },
        }
    }
    pattern[p..].iter().all(|&c| c == b'*')
}

#[cfg(test)]
mod tests {
    use super::Ignore;

    #[test]
    fn wildcards_match_runs_and_single_characters() {
        let ignore = Ignore::new(["cache_*", "tmp?", "*_log"]);
        assert!(ignore.ignores("cache_pages"));
        assert!(ignore.ignores("cache_"));
        assert!(ignore.ignores("Cache_Thumbs"));
        assert!(ignore.ignores("tmp1"));
        assert!(!ignore.ignores("tmp12"));
        assert!(ignore.ignores("audit_log"));
        assert!(ignore.ignores("a_b_log"));
        assert!(!ignore.ignores("caches"));
        assert!(!ignore.ignores("audit_logs"));
    }
}
