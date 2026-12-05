use std::{collections::BTreeMap, fs, path::Path};

use serde::Serialize;

use crate::{
    BenchError,
    plan::StackKind,
    profile::{parse_toml_string, strip_toml_comment},
};

/// Pinned container images parsed from `versions.lock`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct LockedImages {
    pub images: BTreeMap<String, String>,
}

impl LockedImages {
    /// Load and validate `[images]` from `versions.lock`.
    pub fn load(path: &Path) -> Result<Self, BenchError> {
        let content = fs::read_to_string(path).map_err(|source| BenchError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::parse(&content)
    }

    /// Parse `[images]` from `versions.lock` content and verify every entry carries a `@sha256:` digest.
    pub fn parse(content: &str) -> Result<Self, BenchError> {
        let mut images = BTreeMap::new();
        let mut in_images = false;

        for (idx, raw_line) in content.lines().enumerate() {
            let line_no = idx + 1;
            let line = strip_toml_comment(raw_line).trim();
            if line.is_empty() {
                continue;
            }
            if let Some(header) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
                in_images = header.trim() == "images";
                continue;
            }
            if !in_images {
                continue;
            }
            let (key, value) = line.split_once('=').ok_or_else(|| {
                BenchError::Config(format!(
                    "versions.lock line {line_no}: expected key = value"
                ))
            })?;
            let key = key.trim().to_owned();
            let image = parse_toml_string(value.trim(), line_no)?;
            if !image.contains("@sha256:") {
                return Err(BenchError::Config(format!(
                    "versions.lock image `{key}` must be pinned with @sha256 digest: {image}"
                )));
            }
            images.insert(key, image);
        }

        if images.is_empty() {
            return Err(BenchError::Config(
                "versions.lock has no [images] entries".into(),
            ));
        }

        Ok(Self { images })
    }

    pub fn require(&self, key: &str) -> Result<&str, BenchError> {
        self.images
            .get(key)
            .map(String::as_str)
            .ok_or_else(|| BenchError::Config(format!("versions.lock missing [images].{key}")))
    }

    /// Return the required `(ENV_VAR, image_ref)` pairs for a benchmark stack.
    pub fn env_pairs_for(
        &self,
        stack: StackKind,
    ) -> Result<Vec<(&'static str, String)>, BenchError> {
        let keys: &[(&str, &str)] = match stack {
            StackKind::R => &[
                ("RUSTFS_IMAGE", "rustfs"),
                ("POSTGRES_IMAGE", "postgres"),
                ("LAKEKEEPER_IMAGE", "lakekeeper"),
            ],
            StackKind::M => &[
                ("MINIO_IMAGE", "minio"),
                ("POSTGRES_IMAGE", "postgres"),
                ("LAKEKEEPER_IMAGE", "lakekeeper"),
            ],
            StackKind::J => &[
                ("MINIO_IMAGE", "minio"),
                ("POSTGRES_IMAGE", "postgres"),
                ("HIVE_METASTORE_IMAGE", "hive_metastore"),
                ("SPARK_IMAGE", "spark"),
                ("LAKEKEEPER_IMAGE", "lakekeeper"),
            ],
        };
        let mut pairs = Vec::with_capacity(keys.len());
        for &(env_key, lock_key) in keys {
            let image = self.require(lock_key)?;
            if lock_key == "minio" && !image.starts_with("ghcr.io/zkidp/minio") {
                return Err(BenchError::Config(format!(
                    "versions.lock [images].minio must reference ghcr.io/zkidp/minio mirror, got: {image}"
                )));
            }
            pairs.push((env_key, image.to_owned()));
        }
        Ok(pairs)
    }

    /// Runtime Docker image references used for image size reporting (excludes temporary seed Lakekeeper in Stack J).
    pub fn runtime_images_for(&self, stack: StackKind) -> Result<Vec<String>, BenchError> {
        match stack {
            StackKind::R => Ok(vec![
                self.require("rustfs")?.to_owned(),
                self.require("postgres")?.to_owned(),
                self.require("lakekeeper")?.to_owned(),
            ]),
            StackKind::M => Ok(vec![
                self.require("minio")?.to_owned(),
                self.require("postgres")?.to_owned(),
                self.require("lakekeeper")?.to_owned(),
            ]),
            StackKind::J => Ok(vec![
                self.require("minio")?.to_owned(),
                self.require("postgres")?.to_owned(),
                "rdl-bench-hms:3.1.3".to_owned(),
                "rdl-bench-spark:4.1.4-iceberg-1.12.0".to_owned(),
            ]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_versions_lock_pins_all_benchmark_images_and_minio_mirror() -> Result<(), BenchError> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let locked = LockedImages::load(&repo.join("versions.lock"))?;
        assert!(locked.require("minio")?.starts_with("ghcr.io/zkidp/minio:"));
        for stack in [StackKind::R, StackKind::M, StackKind::J] {
            let pairs = locked.env_pairs_for(stack)?;
            assert!(!pairs.is_empty());
            for (_, image) in pairs {
                assert!(image.contains("@sha256:"), "unpinned image {image}");
            }
        }
        Ok(())
    }
}
