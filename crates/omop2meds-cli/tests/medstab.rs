//! MEDS-Tab 0.7.5 compatibility.
//!
//! `output_meets_meds_tab_input_contract` always runs and checks the parts of the MEDS 0.4 layout that
//! MEDS-Tab relies on. `meds_tab_end_to_end` additionally runs `meds-tab-describe`,
//! `meds-tab-tabularize` and `meds-tab-model model_launcher=medsboost` on the converted cohort; it is
//! skipped unless `meds-tab-describe` is on `PATH` (`pip install -r scripts/medstab-requirements.txt`);
//! set `OMOP2MEDS_REQUIRE_MEDS_TAB=1` to fail instead of skipping. Both validate every output file
//! against the `meds` 0.4 schemas with `scripts/check_meds_schema.py` when `meds` is importable.

use std::path::{Path, PathBuf};
use std::process::Command;

use duckdb::Connection;

/// Synthetic subjects added on top of `scripts/minimal_omop_duckdb.sql`; no real patient data.
const SYNTHETIC_SQL: &str = "
INSERT INTO cdm.person
  SELECT 2000 + i, 1940 + i % 50, 1 + i % 12, 1 + i % 28, 1, 2, 3 FROM range(200) t(i);
INSERT INTO cdm.visit_occurrence
  SELECT 2000 + i, 100000 + 10 * i + v, 9201, NULL,
         TIMESTAMP '2021-01-01 08:00:00' + to_days(CAST(i + 60 * v AS INTEGER)),
         TIMESTAMP '2021-01-02 12:00:00' + to_days(CAST(i + 60 * v AS INTEGER))
  FROM range(200) t(i), range(4) w(v);
INSERT INTO cdm.condition_occurrence
  SELECT 2000 + i, 200000 + 10 * i + v, 201826, NULL,
         TIMESTAMP '2021-01-01 09:00:00' + to_days(CAST(i + 60 * v AS INTEGER)), NULL, 100000 + 10 * i + v
  FROM range(200) t(i), range(4) w(v) WHERE i % 3 = 0;
-- One value_as_number beyond the float32 range of numeric_value, which must be written as missing.
INSERT INTO cdm.measurement
  SELECT 2000 + i, 300000 + 10 * i + v, 3004249, NULL,
         TIMESTAMP '2021-01-01 10:00:00' + to_days(CAST(i + 60 * v AS INTEGER)),
         CASE WHEN i = 7 AND v = 0 THEN 1e39 ELSE 90.0 + 15 * (i % 7) + v END,
         NULL, NULL, 8713, 100000 + 10 * i + v
  FROM range(200) t(i), range(4) w(v);
-- DECIMAL value_as_number, as OMOP DDLs declare it (NUMERIC).
INSERT INTO vocab.concept VALUES
  (3025315, 'Body weight', 'Measurement', 'LOINC', 'Clinical Observation', 'S', '29463-7', NULL);
INSERT INTO vocab.concept_relationship VALUES (3025315, 3025315, 'Maps to', NULL);
CREATE TABLE cdm.observation (
  person_id BIGINT,
  observation_id BIGINT,
  observation_concept_id BIGINT,
  observation_source_concept_id BIGINT,
  observation_datetime TIMESTAMP,
  value_as_number DECIMAL(18, 3),
  value_as_string VARCHAR,
  value_as_concept_id BIGINT,
  unit_concept_id BIGINT,
  visit_occurrence_id BIGINT
);
INSERT INTO cdm.observation
  SELECT 2000 + i, 400000 + i, 3025315, NULL,
         TIMESTAMP '2021-01-01 11:00:00' + to_days(CAST(i AS INTEGER)),
         CAST(70 + i / 1000 AS DECIMAL(18, 3)), NULL, NULL, NULL, 100000 + 10 * i
  FROM range(200) t(i);
";

/// Codes that may be static (null `time`): demographics only, so no post-index fact can reach
/// MEDS-Tab's `static/present` features. `MEDS_BIRTH` is static only when the birth date is unknown.
const STATIC_CODE_PREFIXES: [&str; 4] = ["GENDER//", "RACE//", "ETHNICITY//", "MEDS_BIRTH"];

fn convert_synthetic_cohort(dir: &Path) -> PathBuf {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let sql = std::fs::read_to_string(repo_root.join("scripts/minimal_omop_duckdb.sql"))
        .expect("read minimal fixture sql");
    let duckdb_path = dir.join("synthetic.duckdb");
    let conn = Connection::open(&duckdb_path).expect("open duckdb");
    conn.execute_batch(&sql).expect("load minimal fixture");
    conn.execute_batch(SYNTHETIC_SQL)
        .expect("load synthetic subjects");
    drop(conn);

    let out_dir = dir.join("meds");
    let status = Command::new(env!("CARGO_BIN_EXE_omop2meds"))
        .args([
            "convert-duckdb",
            "--duckdb",
            duckdb_path.to_str().unwrap(),
            "--event-schema",
            "cdm",
            "--vocab-schema",
            "vocab",
            "--dataset-name",
            "synthetic",
            "--dataset-version",
            "medstab",
            "--out",
            out_dir.to_str().unwrap(),
            "--buckets",
            "2",
            "--threads",
            "2",
            "--split-strategy",
            "random",
            "--overwrite",
        ])
        .status()
        .expect("run convert-duckdb");
    assert!(status.success(), "convert-duckdb failed");
    out_dir
}

fn sql_path(path: &Path) -> String {
    path.to_string_lossy().replace('\'', "''")
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get(0))
        .unwrap_or_else(|e| panic!("query failed: {e}\n{sql}"))
}

fn assert_meds_tab_contract(meds: &Path) {
    for file in [
        "metadata/dataset.json",
        "metadata/codes.parquet",
        "metadata/subject_splits.parquet",
    ] {
        assert!(meds.join(file).is_file(), "missing {file}");
    }
    for entry in std::fs::read_dir(meds.join("data")).expect("read data dir") {
        let name = entry.expect("data entry").file_name();
        assert!(
            ["train", "tuning", "held_out"].contains(&name.to_str().unwrap()),
            "unexpected split directory {name:?}"
        );
    }

    let conn = Connection::open_in_memory().expect("duckdb");
    let data = format!(
        "read_parquet('{}/data/*/*.parquet', filename = true, file_row_number = true)",
        sql_path(meds)
    );

    let mut stmt = conn
        .prepare(&format!(
            "SELECT column_name, column_type FROM (DESCRIBE SELECT subject_id, time, code, \
             numeric_value, text_value FROM {data})"
        ))
        .expect("describe data");
    let types: Vec<(String, String)> = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("describe rows")
        .map(Result::unwrap)
        .collect();
    let expected = [
        ("subject_id", "BIGINT"),
        ("time", "TIMESTAMP"),
        ("code", "VARCHAR"),
        ("numeric_value", "FLOAT"),
        ("text_value", "VARCHAR"),
    ];
    for ((name, ty), (want_name, want_ty)) in types.iter().zip(expected) {
        assert_eq!((name.as_str(), ty.as_str()), (want_name, want_ty));
    }

    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {data} WHERE subject_id IS NULL OR code IS NULL")
        ),
        0,
        "subject_id and code must not be null"
    );
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM {data} WHERE isinf(numeric_value) OR isnan(numeric_value)"
            )
        ),
        0,
        "MEDS-Tab rejects infinite numeric_value"
    );
    // MEDS-Tab requires each shard sorted by (subject_id, time), static (null-time) rows first.
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM (SELECT subject_id, time, \
                 lag(subject_id) OVER w AS prev_subject, lag(time) OVER w AS prev_time, \
                 file_row_number > 0 AS has_prev FROM {data} \
                 WINDOW w AS (PARTITION BY filename ORDER BY file_row_number)) \
                 WHERE has_prev AND (subject_id < prev_subject OR (subject_id = prev_subject AND \
                 ((time IS NULL AND prev_time IS NOT NULL) OR time < prev_time)))"
            )
        ),
        0,
        "data shards must be sorted by (subject_id, time)"
    );
    let static_filter = STATIC_CODE_PREFIXES
        .iter()
        .map(|p| format!("NOT starts_with(code, '{p}')"))
        .collect::<Vec<_>>()
        .join(" AND ");
    assert_eq!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {data} WHERE time IS NULL AND {static_filter}")
        ),
        0,
        "only demographic codes may have a null time"
    );
    assert!(
        count(
            &conn,
            &format!("SELECT count(*) FROM {data} WHERE time IS NULL")
        ) > 0,
        "demographics should be emitted as static rows"
    );
    // DECIMAL source values keep their numeric_value.
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM {data} WHERE code = 'LOINC//3025315' \
                 AND abs(numeric_value - (70 + (subject_id - 2000) / 1000)) < 1e-4"
            )
        ),
        200,
        "DECIMAL value_as_number must become numeric_value"
    );
    // Every subject's data directory matches metadata/subject_splits.parquet.
    assert_eq!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM (SELECT DISTINCT subject_id, \
                 string_split(filename, '/')[-2] AS dir FROM {data}) d \
                 FULL JOIN read_parquet('{}/metadata/subject_splits.parquet') s USING (subject_id) \
                 WHERE d.dir IS DISTINCT FROM s.split",
                sql_path(meds)
            )
        ),
        0,
        "data split directories must match metadata/subject_splits.parquet"
    );
}

/// Validates every output file (and `labels`, if given) against the schemas of the installed `meds`
/// package with `scripts/check_meds_schema.py`. Skipped when `meds` cannot be imported, unless
/// `OMOP2MEDS_REQUIRE_MEDS_TAB` is set. `PYTHON` selects the interpreter (default `python3`).
fn assert_meds_schemas(meds: &Path, labels: Option<&Path>) {
    let python = std::env::var("PYTHON").unwrap_or_else(|_| "python3".to_string());
    let has_meds = Command::new(&python)
        .args(["-c", "import meds"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);
    if !has_meds {
        assert!(
            std::env::var_os("OMOP2MEDS_REQUIRE_MEDS_TAB").is_none(),
            "OMOP2MEDS_REQUIRE_MEDS_TAB is set but {python} cannot import meds"
        );
        eprintln!("skipping meds schema validation: {python} cannot import meds");
        return;
    }
    let script =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/check_meds_schema.py");
    let mut cmd = Command::new(&python);
    cmd.arg(script).arg(meds);
    if let Some(labels) = labels {
        cmd.arg(labels);
    }
    let output = cmd.output().expect("run check_meds_schema.py");
    assert!(
        output.status.success(),
        "meds schema validation failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    eprint!("{}", String::from_utf8_lossy(&output.stdout));
}

#[test]
fn output_meets_meds_tab_input_contract() {
    let dir = tempfile::tempdir().expect("tempdir");
    let meds = convert_synthetic_cohort(dir.path());
    assert_meds_tab_contract(&meds);
    assert_meds_schemas(&meds, None);
}

/// Toy labels mirroring the data sharding, as `input_label_dir` requires:
/// `labels/<split>/<shard>.parquet` with `subject_id`, `prediction_time` and `boolean_value`.
fn write_toy_labels(meds: &Path, labels: &Path) {
    let conn = Connection::open_in_memory().expect("duckdb");
    for split in std::fs::read_dir(meds.join("data")).expect("read data dir") {
        let split = split.expect("split entry").path();
        let out_split = labels.join(split.file_name().unwrap());
        std::fs::create_dir_all(&out_split).expect("create label split dir");
        for shard in std::fs::read_dir(&split).expect("read split dir") {
            let shard = shard.expect("shard entry").path();
            conn.execute_batch(&format!(
                "COPY (SELECT subject_id, TIMESTAMP '2021-12-31 00:00:00' AS prediction_time, \
                 bool_or(code = 'SNOMED//201826') AS boolean_value FROM read_parquet('{}') \
                 GROUP BY subject_id ORDER BY subject_id) TO '{}' (FORMAT PARQUET)",
                sql_path(&shard),
                sql_path(&out_split.join(shard.file_name().unwrap()))
            ))
            .expect("write labels");
        }
    }
}

fn meds_tab_available() -> bool {
    Command::new("meds-tab-describe")
        .arg("--help")
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn run_meds_tab(bin: &str, args: &[String]) {
    let output = Command::new(bin)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("run {bin}: {e}"));
    assert!(
        output.status.success(),
        "{bin} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn meds_tab_end_to_end() {
    if !meds_tab_available() {
        assert!(
            std::env::var_os("OMOP2MEDS_REQUIRE_MEDS_TAB").is_none(),
            "OMOP2MEDS_REQUIRE_MEDS_TAB is set but meds-tab-describe is not on PATH"
        );
        eprintln!("skipping: meds-tab-describe not on PATH (pip install -r scripts/medstab-requirements.txt)");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let meds = convert_synthetic_cohort(dir.path());
    let labels = dir.path().join("labels");
    write_toy_labels(&meds, &labels);
    assert_meds_schemas(&meds, Some(&labels));
    let tab = dir.path().join("tab");
    let models = dir.path().join("models");

    let input_dir = format!("input_dir={}", meds.join("data").display());
    let output_dir = format!("output_dir={}", tab.display());
    let input_label_dir = format!("input_label_dir={}", labels.display());
    run_meds_tab(
        "meds-tab-describe",
        &[input_dir.clone(), output_dir.clone()],
    );
    run_meds_tab(
        "meds-tab-tabularize",
        &[
            input_dir.clone(),
            output_dir.clone(),
            input_label_dir.clone(),
        ],
    );
    run_meds_tab(
        "meds-tab-model",
        &[
            "model_launcher=medsboost".to_string(),
            input_dir,
            output_dir,
            input_label_dir,
            format!("output_model_dir={}", models.display()),
            "task_name=toy".to_string(),
        ],
    );

    let codes = tab.join("metadata/codes.parquet");
    let conn = Connection::open_in_memory().expect("duckdb");
    assert!(
        count(
            &conn,
            &format!(
                "SELECT count(*) FROM read_parquet('{}') WHERE code LIKE 'GENDER//%/static/present'",
                sql_path(&codes)
            )
        ) > 0,
        "demographics should be described as static features"
    );
    assert!(
        tab.join("tabularize/train").is_dir(),
        "tabularized train split missing"
    );
    assert!(
        walk_has_file(&models, "parquet"),
        "meds-tab-model wrote no predictions"
    );
}

fn walk_has_file(dir: &Path, extension: &str) -> bool {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| {
            let path = entry.path();
            if path.is_dir() {
                walk_has_file(&path, extension)
            } else {
                path.extension().and_then(|e| e.to_str()) == Some(extension)
            }
        })
}
