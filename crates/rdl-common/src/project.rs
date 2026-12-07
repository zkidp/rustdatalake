use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

use rand::{
    Rng, SeedableRng,
    distr::{Alphanumeric, SampleString},
    rngs::StdRng,
};
use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProjectError {
    #[error("cannot access project file {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    // Do not display parser errors: they may contain secret source lines.
    #[error("invalid versions.lock TOML")]
    InvalidLock,
    #[error("missing or invalid digest-pinned image for {0}")]
    Image(String),
    #[error("cannot parse env file {0}; existing contents were preserved")]
    Env(PathBuf),
    #[error("operating system random source unavailable")]
    Random,
}

#[derive(Deserialize)]
pub struct VersionsLock {
    images: BTreeMap<String, String>,
}

impl VersionsLock {
    pub fn parse(text: &str) -> Result<Self, ProjectError> {
        toml::from_str(text).map_err(|_| ProjectError::InvalidLock)
    }

    pub fn read(root: &Path) -> Result<Self, ProjectError> {
        let path = root.join("versions.lock");
        Self::parse(&fs::read_to_string(&path).map_err(|source| ProjectError::Io { path, source })?)
    }

    pub fn image(&self, name: &str) -> Result<&str, ProjectError> {
        self.images
            .get(name)
            .filter(|image| {
                image
                    .split_once("@sha256:")
                    .is_some_and(|(reference, digest)| {
                        !reference.is_empty()
                            && !reference.chars().any(char::is_whitespace)
                            && digest.len() == 64
                            && digest.bytes().all(|b| b.is_ascii_hexdigit())
                    })
            })
            .map(String::as_str)
            .ok_or_else(|| ProjectError::Image(name.into()))
    }

    /// Look up an optional digest-pinned image reference.
    ///
    /// Returns `Ok(None)` when the key is absent, `Ok(Some(image))` when present and validly
    /// pinned to a 64-hex-character sha256 digest, or `Err(ProjectError::Image)` when present
    /// with an unpinned or malformed value.
    pub fn optional_image(&self, name: &str) -> Result<Option<&str>, ProjectError> {
        if !self.images.contains_key(name) {
            return Ok(None);
        }
        self.image(name).map(Some)
    }
}

/// A CSPRNG seeded directly from the operating system; returned values must not be logged.
pub fn generate_credentials() -> Result<BTreeMap<String, String>, ProjectError> {
    let mut rng = StdRng::try_from_os_rng().map_err(|_| ProjectError::Random)?;
    let password: String = (0..32)
        .map(|_| char::from(b"0123456789abcdef"[rng.random_range(0..16)]))
        .collect();
    Ok([
        ("POSTGRES_USER", "rdl".to_owned()),
        ("POSTGRES_PASSWORD", password),
        (
            "LAKEKEEPER__PG_ENCRYPTION_KEY",
            Alphanumeric.sample_string(&mut rng, 32),
        ),
        (
            "RUSTFS_ACCESS_KEY",
            Alphanumeric.sample_string(&mut rng, 32),
        ),
        (
            "RUSTFS_SECRET_KEY",
            Alphanumeric.sample_string(&mut rng, 32),
        ),
    ]
    .into_iter()
    .map(|(key, value)| (key.into(), value))
    .collect())
}

/// Append missing keys without rewriting any existing bytes or values.
/// Return key names only, so CLI callers can safely report additions.
pub fn ensure_env(path: &Path, versions: &VersionsLock) -> Result<Vec<String>, ProjectError> {
    let io = |source| ProjectError::Io {
        path: path.to_owned(),
        source,
    };
    let mut options = OpenOptions::new();
    options.read(true).append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).map_err(io)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(io)?;
    }
    let text = fs::read_to_string(path).map_err(io)?;
    let mut existing = BTreeMap::new();
    for entry in dotenvy::from_read_iter(text.as_bytes()) {
        let (key, value) = entry.map_err(|_| ProjectError::Env(path.into()))?;
        existing.insert(key, value);
    }
    let mut defaults = generate_credentials()?;
    for (key, component) in [
        ("RUSTFS_IMAGE", "rustfs"),
        ("POSTGRES_IMAGE", "postgres"),
        ("LAKEKEEPER_IMAGE", "lakekeeper"),
    ] {
        defaults.insert(key.into(), versions.image(component)?.into());
    }
    let missing: Vec<_> = defaults
        .into_iter()
        .filter(|(key, _)| !existing.contains_key(key))
        .collect();
    if !missing.is_empty() {
        let mut addition = String::new();
        if !text.is_empty() && !text.ends_with('\n') {
            addition.push('\n');
        }
        for (key, value) in &missing {
            addition.push_str(&format!("{key}={value}\n"));
        }
        file.write_all(addition.as_bytes()).map_err(io)?;
        file.sync_all().map_err(io)?;
    }
    Ok(missing.into_iter().map(|(key, _)| key).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_and_env_preserve_existing_values() {
        let credentials = generate_credentials().unwrap();
        assert_eq!(credentials["POSTGRES_PASSWORD"].len(), 32);
        assert!(
            credentials["POSTGRES_PASSWORD"]
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        );
        for key in [
            "RUSTFS_ACCESS_KEY",
            "RUSTFS_SECRET_KEY",
            "LAKEKEEPER__PG_ENCRYPTION_KEY",
        ] {
            assert_eq!(credentials[key].len(), 32);
            assert!(credentials[key].bytes().all(|b| b.is_ascii_alphanumeric()));
        }
        let path =
            std::env::temp_dir().join(format!("rdl-env-{}", credentials["RUSTFS_ACCESS_KEY"]));
        fs::write(&path, "# keep comment\nPOSTGRES_PASSWORD=keep-this").unwrap();
        let versions = VersionsLock::parse(include_str!("../../../versions.lock")).unwrap();
        let added = ensure_env(&path, &versions).unwrap();
        assert_eq!(added.len(), 7);
        assert!(!added.iter().any(|key| key == "POSTGRES_PASSWORD"));
        let first = fs::read(&path).unwrap();
        assert!(
            String::from_utf8_lossy(&first)
                .starts_with("# keep comment\nPOSTGRES_PASSWORD=keep-this\n")
        );
        assert!(ensure_env(&path, &versions).unwrap().is_empty());
        assert_eq!(first, fs::read(&path).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn lock_parses_toml_and_rejects_unpinned_images() {
        let lock = VersionsLock::parse("[images]\nrustfs = 'unpinned'\n").unwrap();
        assert!(lock.image("rustfs").is_err());
        assert!(lock.image("absent").is_err());
        assert!(lock.optional_image("rustfs").is_err());
        assert_eq!(lock.optional_image("absent").unwrap(), None);
        assert!(VersionsLock::parse("invalid = [").is_err());

        let pinned = format!(
            "ghcr.io/zkidp/rdl-compactor:1.0.0@sha256:{}",
            "a".repeat(64)
        );
        let lock = VersionsLock::parse(&format!("[images]\nrdl_compactor = '{pinned}'\n")).unwrap();
        assert_eq!(
            lock.optional_image("rdl_compactor").unwrap(),
            Some(pinned.as_str())
        );
    }

    #[test]
    fn fresh_env_matches_example_and_loads_from_project() {
        let credentials = generate_credentials().unwrap();
        let root =
            std::env::temp_dir().join(format!("rdl-project-{}", credentials["RUSTFS_ACCESS_KEY"]));
        fs::create_dir_all(root.join("deploy")).unwrap();
        let path = root.join("deploy/.env");
        let versions = VersionsLock::parse(include_str!("../../../versions.lock")).unwrap();
        let keys = ensure_env(&path, &versions).unwrap();
        let mut expected: Vec<_> = include_str!("../../../deploy/.env.example")
            .lines()
            .filter_map(|line| line.split_once('=').map(|(key, _)| key.to_owned()))
            .collect();
        expected.sort();
        assert_eq!(keys, expected);
        let config = crate::Config::from_project(&root).unwrap();
        assert!(!config.s3_credentials().0.is_empty());
        assert!(!config.s3_credentials().1.is_empty());
        fs::write(&path, "POSTGRES_PASSWORD='unterminated").unwrap();
        let original = fs::read(&path).unwrap();
        assert!(ensure_env(&path, &versions).is_err());
        assert_eq!(original, fs::read(&path).unwrap());
        fs::remove_dir_all(root).unwrap();
    }
}
