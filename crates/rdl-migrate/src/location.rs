//! Parsing of Iceberg file URIs such as `s3://bucket/key`.

/// A parsed `scheme://authority/key` URI. For S3 the authority is the bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectUri {
    pub scheme: String,
    pub authority: String,
    pub key: String,
}

impl ObjectUri {
    /// Parse an absolute URI. The scheme is lower-cased; authority and key are kept as-is.
    pub fn parse(uri: &str) -> Option<Self> {
        let (scheme, rest) = uri.split_once("://")?;
        if scheme.is_empty()
            || !scheme
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return None;
        }
        let (authority, key) = rest.split_once('/').unwrap_or((rest, ""));
        Some(Self {
            scheme: scheme.to_ascii_lowercase(),
            authority: authority.to_owned(),
            key: key.to_owned(),
        })
    }
}

/// The lower-cased scheme of `uri`, or `None` when it is not an absolute URI.
pub fn scheme(uri: &str) -> Option<String> {
    ObjectUri::parse(uri).map(|parsed| parsed.scheme)
}

/// How the scheme of a referenced path affects an identity-mapped (same-name) copy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemeClass {
    /// `s3://`: copied as is.
    S3,
    /// `s3a://` / `s3n://`: blocked as `alt-scheme` (T28 adds the opt-in).
    Alternative,
    /// `hdfs://`: needs path rewriting (T31/T32), blocked as `rewrite-required`.
    Hdfs,
    /// Anything else, blocked as `unsupported-scheme:<scheme>`.
    Unsupported(String),
}

impl SchemeClass {
    pub fn of(uri: &str) -> Self {
        match scheme(uri).as_deref() {
            Some("s3") => Self::S3,
            Some("s3a" | "s3n") => Self::Alternative,
            Some("hdfs") => Self::Hdfs,
            Some(other) => Self::Unsupported(other.to_owned()),
            None => Self::Unsupported("none".to_owned()),
        }
    }

    /// The `blocked` reason code for a non-S3 scheme.
    pub fn blocked_reason(&self) -> Option<String> {
        match self {
            Self::S3 => None,
            Self::Alternative => Some("alt-scheme".to_owned()),
            Self::Hdfs => Some("rewrite-required".to_owned()),
            Self::Unsupported(scheme) => Some(format!("unsupported-scheme:{scheme}")),
        }
    }

    /// Like [`Self::blocked_reason`], but `s3a://` / `s3n://` are accepted when
    /// `allow_alternative` (`--allow-alternative-schemes`, T28).
    pub fn blocked_reason_allowing(&self, allow_alternative: bool) -> Option<String> {
        match self {
            Self::Alternative if allow_alternative => None,
            other => other.blocked_reason(),
        }
    }

    /// S3 or an S3 alternative scheme: readable by the S3 stores.
    pub fn is_s3_family(&self) -> bool {
        matches!(self, Self::S3 | Self::Alternative)
    }

    /// Readable by a configured source store (S3 family or HDFS).
    pub fn is_readable(&self) -> bool {
        matches!(self, Self::S3 | Self::Alternative | Self::Hdfs)
    }

    fn rank(&self) -> u8 {
        match self {
            Self::S3 => 0,
            Self::Alternative => 1,
            Self::Hdfs => 2,
            Self::Unsupported(_) => 3,
        }
    }

    /// The most severe class among `uris` (unsupported > hdfs > alternative > s3).
    pub fn worst<'a>(uris: impl IntoIterator<Item = &'a str>) -> Self {
        uris.into_iter()
            .map(Self::of)
            .max_by_key(Self::rank)
            .unwrap_or(Self::S3)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_object_uris() {
        let uri = ObjectUri::parse("s3://lake/hms-warehouse/mig.db/t/metadata/0.json").unwrap();
        assert_eq!(uri.scheme, "s3");
        assert_eq!(uri.authority, "lake");
        assert_eq!(uri.key, "hms-warehouse/mig.db/t/metadata/0.json");
        assert_eq!(ObjectUri::parse("S3A://b").unwrap().key, "");
        assert_eq!(ObjectUri::parse("S3A://b").unwrap().scheme, "s3a");
        assert!(ObjectUri::parse("/local/path").is_none());
        assert!(ObjectUri::parse("://x/y").is_none());
    }

    #[test]
    fn classifies_schemes() {
        assert_eq!(SchemeClass::of("s3://a/b"), SchemeClass::S3);
        assert_eq!(SchemeClass::of("s3n://a/b"), SchemeClass::Alternative);
        assert_eq!(SchemeClass::of("hdfs://ns1/a"), SchemeClass::Hdfs);
        assert_eq!(
            SchemeClass::of("file:///tmp/x").blocked_reason().as_deref(),
            Some("unsupported-scheme:file")
        );
        assert_eq!(
            SchemeClass::worst(["s3://a/b", "hdfs://n/x", "s3a://a/c"]),
            SchemeClass::Hdfs
        );
        assert_eq!(
            SchemeClass::of("s3a://a/b").blocked_reason_allowing(false),
            Some("alt-scheme".to_owned())
        );
        assert_eq!(
            SchemeClass::of("s3a://a/b").blocked_reason_allowing(true),
            None
        );
        assert_eq!(
            SchemeClass::of("hdfs://n/x").blocked_reason_allowing(true),
            Some("rewrite-required".to_owned())
        );
    }
}
