use std::{collections::BTreeMap, path::Path};

use rdl_common::VersionsLock;

use crate::{BenchError, plan::StackKind};

const KNOWN_LOCK_IMAGE_KEYS: [&str; 9] = [
    "rustfs",
    "lakekeeper",
    "postgres",
    "risingwave",
    "arroyo",
    "minio",
    "hive_metastore",
    "spark",
    "rdl_runtime",
];

/// Wrapper over `rdl_common::VersionsLock` providing stack-specific image lists and validation.
pub struct LockedImages {
    lock: VersionsLock,
}

impl LockedImages {
    /// Load `versions.lock` from the repository root via `rdl_common::VersionsLock`.
    pub fn load_from_project(repo_root: &Path) -> Result<Self, BenchError> {
        let lock = VersionsLock::read(repo_root)
            .map_err(|err| BenchError::Config(format!("failed reading versions.lock: {err}")))?;
        Ok(Self { lock })
    }

    /// Parse `versions.lock` text via `rdl_common::VersionsLock`.
    pub fn parse(content: &str) -> Result<Self, BenchError> {
        let lock = VersionsLock::parse(content)
            .map_err(|err| BenchError::Config(format!("failed parsing versions.lock: {err}")))?;
        Ok(Self { lock })
    }

    /// Fetch a digest-pinned image reference by key from `versions.lock`.
    pub fn require(&self, key: &str) -> Result<&str, BenchError> {
        self.lock
            .image(key)
            .map_err(|err| BenchError::Config(format!("versions.lock: {err}")))
    }

    /// Pinned runtime container image used to execute R/M stack `rdl bench-worker` under cgroup limits.
    pub fn rdl_runtime_image(&self) -> Result<&str, BenchError> {
        self.require("rdl_runtime")
    }

    /// Collect all digest-pinned images from `versions.lock` for manifest recording.
    pub fn all_images(&self) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        for key in KNOWN_LOCK_IMAGE_KEYS {
            if let Ok(image) = self.lock.image(key) {
                map.insert(key.to_owned(), image.to_owned());
            }
        }
        map
    }

    /// Return the required `(ENV_VAR, image_ref)` pairs for a benchmark stack's `.env` file.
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

    /// Runtime Docker image references used for image size reporting.
    ///
    /// - Stack R/M include `rdl_runtime` (`debian:bookworm-slim@sha256:...`) alongside storage,
    ///   catalog, and Postgres images.
    /// - Stack J includes MinIO, Postgres, and the built HMS + Spark runtime images (excluding
    ///   the temporary `--profile seed` Lakekeeper).
    pub fn runtime_images_for(&self, stack: StackKind) -> Result<Vec<String>, BenchError> {
        match stack {
            StackKind::R => Ok(vec![
                self.require("rustfs")?.to_owned(),
                self.require("postgres")?.to_owned(),
                self.require("lakekeeper")?.to_owned(),
                self.rdl_runtime_image()?.to_owned(),
            ]),
            StackKind::M => Ok(vec![
                self.require("minio")?.to_owned(),
                self.require("postgres")?.to_owned(),
                self.require("lakekeeper")?.to_owned(),
                self.rdl_runtime_image()?.to_owned(),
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
    fn repo_versions_lock_pins_all_benchmark_images_minio_mirror_and_rdl_runtime()
    -> Result<(), BenchError> {
        let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let locked = LockedImages::load_from_project(&repo)?;
        assert!(locked.require("minio")?.starts_with("ghcr.io/zkidp/minio:"));
        assert!(
            locked
                .rdl_runtime_image()?
                .starts_with("debian:bookworm-slim@sha256:")
        );
        for stack in [StackKind::R, StackKind::M, StackKind::J] {
            let pairs = locked.env_pairs_for(stack)?;
            assert!(!pairs.is_empty());
            for (_, image) in pairs {
                assert!(image.contains("@sha256:"), "unpinned image {image}");
            }
            let runtime = locked.runtime_images_for(stack)?;
            assert_eq!(runtime.len(), 4);
        }
        Ok(())
    }
}
