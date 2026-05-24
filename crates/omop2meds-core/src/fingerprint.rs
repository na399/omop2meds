use std::fs;
use std::path::Path;

use sha2::{Digest, Sha256};

/// Stable fingerprint for a DuckDB source file based on canonical path, size, and mtime.
pub fn duckdb_source_fingerprint(path: &Path) -> anyhow::Result<String> {
    let meta = fs::metadata(path)?;
    let canonical = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut hasher = Sha256::new();
    hasher.update(canonical.to_string_lossy().as_bytes());
    hasher.update(meta.len().to_le_bytes());
    if let Ok(modified) = meta.modified() {
        if let Ok(dur) = modified.duration_since(std::time::UNIX_EPOCH) {
            hasher.update(dur.as_nanos().to_le_bytes());
        }
    }
    Ok(hex::encode(hasher.finalize()))
}
