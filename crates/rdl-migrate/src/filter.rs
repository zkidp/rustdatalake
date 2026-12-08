//! `--include` / `--exclude` wildcards and `--namespace-map`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::{MigrateError, Result};

/// Table selection by `db.table` wildcards (`*` any run, `?` one character).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Filters {
    #[serde(default)]
    pub include: Vec<String>,
    #[serde(default)]
    pub exclude: Vec<String>,
}

impl Filters {
    /// Whether `db.table` is selected: it matches some include pattern (or there are
    /// none) and no exclude pattern.
    pub fn selects(&self, qualified_name: &str) -> bool {
        (self.include.is_empty()
            || self
                .include
                .iter()
                .any(|pattern| wildcard_match(pattern, qualified_name)))
            && !self
                .exclude
                .iter()
                .any(|pattern| wildcard_match(pattern, qualified_name))
    }
}

/// Case-sensitive wildcard match over the whole string.
pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let (mut p, mut t) = (0, 0);
    let mut backtrack: Option<(usize, usize)> = None;
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            backtrack = Some((p, t));
            p += 1;
        } else if let Some((star, matched)) = backtrack {
            p = star + 1;
            t = matched + 1;
            backtrack = Some((star, matched + 1));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&c| c == '*')
}

/// Parse repeated `db=ns` options. A database may be mapped only once.
pub fn parse_namespace_map(entries: &[String]) -> Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let invalid = || {
            MigrateError::InvalidArgument(format!("--namespace-map expects db=ns, got {entry:?}"))
        };
        let (database, namespace) = entry.split_once('=').ok_or_else(invalid)?;
        let (database, namespace) = (database.trim(), namespace.trim());
        if database.is_empty()
            || namespace.is_empty()
            || namespace.contains('.')
            || namespace.contains('\u{1f}')
        {
            return Err(invalid());
        }
        if map
            .insert(database.to_owned(), namespace.to_owned())
            .is_some()
        {
            return Err(MigrateError::InvalidArgument(format!(
                "--namespace-map maps {database} more than once"
            )));
        }
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcards() {
        assert!(wildcard_match("mig.*", "mig.events"));
        assert!(wildcard_match("*", ""));
        assert!(wildcard_match("m?g.e*s", "mig.events"));
        assert!(wildcard_match("*.tmp_*", "db.tmp_1"));
        assert!(!wildcard_match("mig.*", "migx.events"));
        assert!(!wildcard_match("mig.e", "mig.events"));
        assert!(wildcard_match("a*b*c", "aXbYbZc"));
        assert!(!wildcard_match("a*b*c", "aXbYbZ"));
    }

    #[test]
    fn include_and_exclude() {
        let filters = Filters {
            include: vec!["mig.*".into(), "sales.orders".into()],
            exclude: vec!["mig.tmp_*".into()],
        };
        assert!(filters.selects("mig.events"));
        assert!(filters.selects("sales.orders"));
        assert!(!filters.selects("mig.tmp_x"));
        assert!(!filters.selects("sales.items"));
        assert!(Filters::default().selects("any.table"));
        let exclude_only = Filters {
            include: vec![],
            exclude: vec!["*.legacy*".into()],
        };
        assert!(!exclude_only.selects("mig.legacy_hive"));
        assert!(exclude_only.selects("mig.events"));
    }

    #[test]
    fn namespace_map() {
        let map = parse_namespace_map(&["mig=migrated".into(), " a = b ".into()]).unwrap();
        assert_eq!(map["mig"], "migrated");
        assert_eq!(map["a"], "b");
        for bad in ["mig", "=x", "x=", "x=a.b"] {
            assert!(parse_namespace_map(&[bad.into()]).is_err(), "{bad}");
        }
        assert!(parse_namespace_map(&["a=b".into(), "a=c".into()]).is_err());
    }
}
