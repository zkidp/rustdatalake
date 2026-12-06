use anyhow::{Context, Result, bail};

/// Parse a human-readable byte size string such as `128MB`, `128MiB`, `1GB`, or `134217728`.
/// Uses binary powers of 1024 for KB/MB/GB/TB (consistent with rdl-loader and iceberg-compaction).
pub fn parse_byte_size(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("byte size must not be empty");
    }

    let split = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, unit) = trimmed.split_at(split);
    if digits.is_empty() {
        bail!("invalid byte size '{raw}': missing numeric value");
    }

    let value: u64 = digits
        .parse()
        .with_context(|| format!("invalid numeric value in byte size '{raw}'"))?;
    if value == 0 {
        bail!("byte size must be greater than zero");
    }

    let multiplier: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        "t" | "tb" | "tib" => 1024 * 1024 * 1024 * 1024,
        other => bail!("unsupported byte size unit '{other}' in '{raw}'"),
    };

    value
        .checked_mul(multiplier)
        .with_context(|| format!("byte size '{raw}' overflows u64"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_common_sizes() {
        assert_eq!(parse_byte_size("128MB").unwrap(), 128 * 1024 * 1024);
        assert_eq!(parse_byte_size("128MiB").unwrap(), 128 * 1024 * 1024);
        assert_eq!(parse_byte_size("128m").unwrap(), 128 * 1024 * 1024);
        assert_eq!(parse_byte_size("1GB").unwrap(), 1024 * 1024 * 1024);
        assert_eq!(parse_byte_size("512KB").unwrap(), 512 * 1024);
        assert_eq!(parse_byte_size("4096").unwrap(), 4096);
        assert_eq!(parse_byte_size("4096B").unwrap(), 4096);
        assert_eq!(parse_byte_size(" 64 MB ").unwrap(), 64 * 1024 * 1024);
    }

    #[test]
    fn rejects_invalid_sizes() {
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("0").is_err());
        assert!(parse_byte_size("0MB").is_err());
        assert!(parse_byte_size("-128MB").is_err());
        assert!(parse_byte_size("128PB").is_err());
        assert!(parse_byte_size("abc").is_err());
    }
}
