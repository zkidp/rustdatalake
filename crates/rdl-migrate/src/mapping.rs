//! `--map-prefix SRC=DST` path mappings (docs/MIGRATION.md D8, T31).
//!
//! Rules are matched longest source prefix first, by whole path segment, like
//! Iceberg Java's `RewriteTablePathUtil.relativize`: `s3://a/b` matches `s3://a/b`
//! and `s3://a/b/x` but not `s3://a/bc`. No rules means identity mapping.

use crate::{location::ObjectUri, plan::PrefixMapping};

/// Source schemes a rule may start from.
const SOURCE_SCHEMES: [&str; 4] = ["s3", "s3a", "s3n", "hdfs"];

/// Parse and validate one `SRC=DST` argument.
///
/// SRC must be `s3://`, `s3a://`, `s3n://` or `hdfs://` with an authority (bucket,
/// nameservice or `host:port`); DST must be an `s3://bucket[/prefix]` prefix.
/// Trailing slashes are dropped.
pub fn parse_map_prefix(argument: &str) -> Result<PrefixMapping, String> {
    let (source, target) = argument
        .split_once('=')
        .ok_or_else(|| format!("--map-prefix {argument}: expected SRC=DST"))?;
    let source = normalize(source.trim());
    let target = normalize(target.trim());
    let parsed = ObjectUri::parse(&source)
        .filter(|uri| !uri.authority.is_empty())
        .ok_or_else(|| format!("--map-prefix {argument}: SRC must be an absolute URI"))?;
    if !SOURCE_SCHEMES.contains(&parsed.scheme.as_str()) || !source.contains("://") {
        return Err(format!(
            "--map-prefix {argument}: SRC must start with s3://, s3a://, s3n:// or hdfs://"
        ));
    }
    let parsed_target = ObjectUri::parse(&target)
        .filter(|uri| !uri.authority.is_empty())
        .ok_or_else(|| format!("--map-prefix {argument}: DST must be s3://BUCKET[/PREFIX]"))?;
    if parsed_target.scheme != "s3" || !target.starts_with("s3://") {
        return Err(format!(
            "--map-prefix {argument}: DST must be an s3:// prefix"
        ));
    }
    if parsed_target.key.split('/').any(str::is_empty) && !parsed_target.key.is_empty() {
        return Err(format!(
            "--map-prefix {argument}: DST must not contain empty path segments"
        ));
    }
    Ok(PrefixMapping { source, target })
}

/// Parse every `--map-prefix` and reject duplicate sources.
pub fn parse_map_prefixes(arguments: &[String]) -> Result<Vec<PrefixMapping>, String> {
    let mut rules: Vec<PrefixMapping> = Vec::with_capacity(arguments.len());
    for argument in arguments {
        let rule = parse_map_prefix(argument)?;
        if rules.iter().any(|other| other.source == rule.source) {
            return Err(format!(
                "--map-prefix: SRC {} is given more than once",
                rule.source
            ));
        }
        rules.push(rule);
    }
    Ok(rules)
}

fn normalize(prefix: &str) -> String {
    let trimmed = prefix.trim_end_matches('/');
    // Keep `s3://bucket` intact; never strip the `//` of the scheme.
    if trimmed.ends_with(':') {
        prefix.to_owned()
    } else {
        trimmed.to_owned()
    }
}

/// Prefix mapping from the plan. No rules means identity.
#[derive(Clone, Debug, Default)]
pub struct PathMapping {
    /// Longest source prefix first.
    rules: Vec<(String, String)>,
}

impl PathMapping {
    pub fn new(rules: &[PrefixMapping]) -> Self {
        let mut rules: Vec<(String, String)> = rules
            .iter()
            .map(|rule| (normalize(&rule.source), normalize(&rule.target)))
            .collect();
        rules.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        Self { rules }
    }

    pub fn is_identity(&self) -> bool {
        self.rules.is_empty()
    }

    /// The target path of `path`: longest matching prefix, compared by path segment
    /// (`s3://a/b` matches `s3://a/b/x` but not `s3://a/bc`). `None` when no rule
    /// covers the path. Identity mapping maps every path to itself.
    pub fn map(&self, path: &str) -> Option<String> {
        if self.rules.is_empty() {
            return Some(path.to_owned());
        }
        self.rules.iter().find_map(|(source, target)| {
            let rest = path.strip_prefix(source.as_str())?;
            (rest.is_empty() || rest.starts_with('/')).then(|| format!("{target}{rest}"))
        })
    }

    /// Whether some rule covers `path` (always true under identity mapping).
    pub fn covers(&self, path: &str) -> bool {
        self.map(path).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(source: &str, target: &str) -> PrefixMapping {
        PrefixMapping {
            source: source.into(),
            target: target.into(),
        }
    }

    #[test]
    fn longest_prefix_wins_and_segments_must_match() {
        let mapping = PathMapping::new(&[
            rule("s3://a", "s3://x"),
            rule("s3://a/b", "s3://y/z"),
            rule("s3a://a/b", "s3://w"),
        ]);
        assert_eq!(
            mapping.map("s3://a/b/c.parquet").as_deref(),
            Some("s3://y/z/c.parquet")
        );
        assert_eq!(mapping.map("s3://a/b").as_deref(), Some("s3://y/z"));
        // `s3://a/b` does not cover `s3://a/bc`; the shorter rule does.
        assert_eq!(mapping.map("s3://a/bc/d").as_deref(), Some("s3://x/bc/d"));
        assert_eq!(mapping.map("s3a://a/b/k").as_deref(), Some("s3://w/k"));
        assert_eq!(mapping.map("s3://other/b"), None);
        assert_eq!(mapping.map("s3a://a/bc"), None);
        assert!(!mapping.covers("hdfs://ns1/a"));
        assert!(PathMapping::default().covers("anything"));
        assert_eq!(
            PathMapping::default().map("s3://q/r").as_deref(),
            Some("s3://q/r")
        );
    }

    #[test]
    fn parses_and_validates_arguments() {
        let parsed = parse_map_prefix("s3://lake/hms-warehouse/=s3://lake2/migrated/").unwrap();
        assert_eq!(
            parsed,
            rule("s3://lake/hms-warehouse", "s3://lake2/migrated")
        );
        let hdfs = parse_map_prefix("hdfs://ns1/warehouse=s3://lake/warehouse").unwrap();
        assert_eq!(hdfs.source, "hdfs://ns1/warehouse");
        let host_port = parse_map_prefix("hdfs://nn1:8020/wh=s3://lake").unwrap();
        assert_eq!(host_port.source, "hdfs://nn1:8020/wh");
        assert_eq!(host_port.target, "s3://lake");
        let mapping = PathMapping::new(&[hdfs, host_port]);
        assert_eq!(
            mapping
                .map("hdfs://ns1/warehouse/db/t/data/f.parquet")
                .as_deref(),
            Some("s3://lake/warehouse/db/t/data/f.parquet")
        );
        assert_eq!(
            mapping.map("hdfs://nn1:8020/wh/db/t").as_deref(),
            Some("s3://lake/db/t")
        );
        // The same cluster written differently is a different prefix.
        assert_eq!(mapping.map("hdfs://nn1/wh/db/t"), None);
        assert_eq!(mapping.map("hdfs://ns1/warehouse2/x"), None);

        for bad in [
            "s3://a",
            "s3://a=",
            "=s3://b",
            "file:///tmp=s3://b",
            "abfs://c@d/x=s3://b",
            "s3://a=s3a://b",
            "s3://a=hdfs://ns/x",
            "s3:///x=s3://b",
            "hdfs:///x=s3://b",
            "s3://a=s3://",
            "s3://a=s3://b//c",
        ] {
            assert!(parse_map_prefix(bad).is_err(), "{bad}");
        }
        assert!(parse_map_prefixes(&["s3://a=s3://b".into(), "s3://a/=s3://c".into()]).is_err());
    }
}
