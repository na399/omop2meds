use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;

use duckdb::Connection;

#[test]
fn preserves_unmapped_event_domains_when_enabled() {
    let dir = tempfile::tempdir().expect("tempdir");
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let source = dir.path().join("source.duckdb");
    let output = dir.path().join("meds");
    let config = dir.path().join("convert.toml");
    let conn = Connection::open(&source).expect("open fixture");
    conn.execute_batch(
        &std::fs::read_to_string(repo.join("scripts/minimal_omop_duckdb.sql")).unwrap(),
    )
    .unwrap();
    conn.execute_batch(
        "UPDATE cdm.measurement SET measurement_concept_id = 0;
         INSERT INTO cdm.measurement (person_id, measurement_id,
             measurement_concept_id, measurement_source_concept_id, measurement_datetime)
             VALUES (1001, 31, 0, 3004249, TIMESTAMP '2023-01-01 11:00:00');
         CREATE TABLE cdm.specimen (person_id BIGINT, specimen_id BIGINT,
             specimen_concept_id BIGINT, specimen_date DATE);
         INSERT INTO cdm.specimen VALUES (1001, 40, 0, DATE '2023-01-01'),
             (1001, 41, NULL, DATE '2023-01-02');",
    )
    .unwrap();
    drop(conn);
    std::fs::write(
        &config,
        "[project]\ndataset_name = 'fixture'\ndataset_version = '1'\n\
         [source]\nduckdb_path = 'override'\nevent_schema = 'cdm'\nvocab_schema = 'vocab'\n\
         [conversion]\nallow_missing_concepts = true\nnum_buckets = 4\nthreads = 2\n\
         [output]\npath = 'override'\n",
    )
    .unwrap();
    assert!(Command::new(env!("CARGO_BIN_EXE_omop2meds"))
        .arg("convert-duckdb")
        .arg("--config")
        .arg(config)
        .arg("--duckdb")
        .arg(source)
        .arg("--out")
        .arg(&output)
        .status()
        .unwrap()
        .success());

    let mut codes = BTreeMap::new();
    for split in std::fs::read_dir(output.join("data")).unwrap() {
        for shard in std::fs::read_dir(split.unwrap().path()).unwrap() {
            for event in omop2meds_meds::read_events_parquet(shard.unwrap().path()).unwrap() {
                if event.code == "OMOP//0"
                    || event.code.starts_with("OMOP//UNKNOWN//")
                    || event.code == "LOINC//3004249"
                {
                    *codes.entry(event.code).or_insert(0) += 1;
                }
            }
        }
    }
    assert_eq!(
        codes,
        BTreeMap::from([
            ("LOINC//3004249".to_string(), 1),
            ("OMOP//UNKNOWN//measurement".to_string(), 1),
            ("OMOP//UNKNOWN//specimen".to_string(), 2),
        ])
    );
}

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

#[test]
fn converts_prefixed_read_only_source_with_frozen_subject_splits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let sql_path = repo_root.join("scripts/minimal_omop_duckdb.sql");
    let duckdb_path = dir.path().join("prefixed.duckdb");
    let splits_path = dir.path().join("subject_splits.parquet");
    let out_dir = dir.path().join("meds");

    let sql = std::fs::read_to_string(&sql_path).expect("read minimal fixture sql");
    let conn = Connection::open(&duckdb_path).expect("open duckdb");
    conn.execute_batch(&sql).expect("load minimal fixture");
    conn.execute_batch(
        "ALTER TABLE cdm.person RENAME TO cdm_person;
         ALTER TABLE cdm.visit_occurrence RENAME TO cdm_visit_occurrence;
         ALTER TABLE cdm.condition_occurrence RENAME TO cdm_condition_occurrence;
         ALTER TABLE cdm.measurement RENAME TO cdm_measurement;
         ALTER TABLE vocab.concept RENAME TO cdm_concept;
         ALTER TABLE vocab.concept_relationship RENAME TO cdm_concept_relationship;
         ALTER TABLE vocab.vocabulary RENAME TO cdm_vocabulary;",
    )
    .expect("prefix fixture tables");
    let escaped_splits = splits_path.to_string_lossy().replace('\'', "''");
    conn.execute_batch(&format!(
        "COPY (SELECT 1001::BIGINT AS person_id, 'test'::VARCHAR AS split)
         TO '{escaped_splits}' (FORMAT PARQUET)"
    ))
    .expect("write frozen split manifest");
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
            "--table-prefix",
            "cdm_",
            "--subject-splits",
            splits_path.to_str().unwrap(),
            "--dataset-name",
            "prefixed",
            "--dataset-version",
            "smoke",
            "--out",
            out_dir.to_str().unwrap(),
            "--buckets",
            "4",
            "--threads",
            "2",
        ])
        .status()
        .expect("run prefixed frozen-split conversion");
    assert!(status.success(), "prefixed frozen-split conversion failed");

    let metadata = Connection::open_in_memory().expect("metadata connection");
    let escaped_output = out_dir
        .join("metadata/subject_splits.parquet")
        .to_string_lossy()
        .replace('\'', "''");
    let split: String = metadata
        .query_row(
            &format!("SELECT split FROM read_parquet('{escaped_output}') WHERE subject_id = 1001"),
            [],
            |row| row.get(0),
        )
        .expect("read emitted split");
    assert_eq!(split, "held_out");
}
