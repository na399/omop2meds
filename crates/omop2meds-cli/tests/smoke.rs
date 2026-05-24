use std::path::PathBuf;
use std::process::Command;

use duckdb::Connection;

#[test]
fn smoke_convert_minimal_fixture() {
    let dir = tempfile::tempdir().expect("tempdir");
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let sql_path = repo_root.join("scripts/minimal_omop_duckdb.sql");
    let duckdb_path = dir.path().join("minimal.duckdb");
    let cache_dir = dir.path().join("cache");
    let out_dir = dir.path().join("meds");

    let sql = std::fs::read_to_string(&sql_path).expect("read minimal fixture sql");
    let conn = Connection::open(&duckdb_path).expect("open duckdb");
    conn.execute_batch(&sql).expect("load minimal fixture");
    drop(conn);

    let bin = env!("CARGO_BIN_EXE_omop2meds");
    let status = Command::new(bin)
        .args([
            "convert-duckdb",
            "--duckdb",
            duckdb_path.to_str().unwrap(),
            "--event-schema",
            "cdm",
            "--vocab-schema",
            "vocab",
            "--dataset-name",
            "minimal",
            "--dataset-version",
            "smoke",
            "--out",
            out_dir.to_str().unwrap(),
            "--cache-dir",
            cache_dir.to_str().unwrap(),
            "--cache-partitions",
            "4",
            "--buckets",
            "4",
            "--threads",
            "2",
            "--split-strategy",
            "random",
            "--overwrite",
        ])
        .status()
        .expect("run convert-duckdb");
    assert!(status.success(), "convert-duckdb failed");

    let validate = Command::new(bin)
        .args(["validate", "--meds", out_dir.to_str().unwrap(), "--strict"])
        .status()
        .expect("run validate");
    assert!(validate.success(), "validate --strict failed");
}

#[test]
fn convert_duckdb_rejects_removed_cache_format_flag() {
    let dir = tempfile::tempdir().expect("tempdir");
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let sql_path = repo_root.join("scripts/minimal_omop_duckdb.sql");
    let duckdb_path = dir.path().join("minimal.duckdb");
    let cache_dir = dir.path().join("cache");
    let out_dir = dir.path().join("meds");

    let sql = std::fs::read_to_string(&sql_path).expect("read minimal fixture sql");
    let conn = Connection::open(&duckdb_path).expect("open duckdb");
    conn.execute_batch(&sql).expect("load minimal fixture");
    drop(conn);

    let bin = env!("CARGO_BIN_EXE_omop2meds");
    let status = Command::new(bin)
        .args([
            "convert-duckdb",
            "--duckdb",
            duckdb_path.to_str().unwrap(),
            "--event-schema",
            "cdm",
            "--vocab-schema",
            "vocab",
            "--dataset-name",
            "minimal",
            "--dataset-version",
            "smoke",
            "--out",
            out_dir.to_str().unwrap(),
            "--cache-dir",
            cache_dir.to_str().unwrap(),
            "--cache-format",
            "parquet",
        ])
        .status()
        .expect("run convert-duckdb with removed cache format flag");
    assert!(!status.success(), "removed --cache-format flag should fail");
}

#[test]
fn inspect_duckdb_help_includes_encryption_flags() {
    let bin = env!("CARGO_BIN_EXE_omop2meds");
    let output = Command::new(bin)
        .args(["inspect-duckdb", "--help"])
        .output()
        .expect("run inspect-duckdb --help");
    assert!(output.status.success(), "inspect-duckdb --help failed");
    let stdout = String::from_utf8(output.stdout).expect("help is utf8");
    assert!(stdout.contains("--duckdb-encryption-key"));
    assert!(stdout.contains("--duckdb-attach-alias"));
}

#[test]
fn convert_duckdb_help_includes_progress_flag() {
    let bin = env!("CARGO_BIN_EXE_omop2meds");
    let output = Command::new(bin)
        .args(["convert-duckdb", "--help"])
        .output()
        .expect("run convert-duckdb --help");
    assert!(output.status.success(), "convert-duckdb --help failed");
    let stdout = String::from_utf8(output.stdout).expect("help is utf8");
    assert!(stdout.contains("--progress-every-batches"));
}

#[test]
fn validate_fails_for_missing_dataset() {
    let dir = tempfile::tempdir().expect("tempdir");
    let bin = env!("CARGO_BIN_EXE_omop2meds");
    let status = Command::new(bin)
        .args([
            "validate",
            "--meds",
            dir.path().to_str().unwrap(),
            "--strict",
        ])
        .status()
        .expect("run validate");
    assert!(
        !status.success(),
        "validate should fail for empty directory"
    );
}
