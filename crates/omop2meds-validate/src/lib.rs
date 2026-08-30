use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::path::{Path, PathBuf};

use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Deserialize;
use walkdir::WalkDir;

#[derive(Debug, Clone, Default)]
pub struct ValidationSummary {
    pub data_files: usize,
    pub data_rows: u64,
    pub subjects: usize,
    pub codes: usize,
    pub errors: Vec<String>,
}

impl ValidationSummary {
    pub fn passed(&self) -> bool {
        self.errors.is_empty()
    }
}

#[derive(Debug, Deserialize)]
struct ConversionReportLite {
    tables: BTreeMap<String, TableReportLite>,
}

#[derive(Debug, Deserialize)]
struct TableReportLite {
    emitted_events: u64,
}

pub fn validate_meds(root: impl AsRef<Path>, strict: bool) -> anyhow::Result<ValidationSummary> {
    let root = root.as_ref();
    let mut summary = ValidationSummary::default();
    let metadata = root.join("metadata");
    for required in ["dataset.json", "codes.parquet", "subject_splits.parquet"] {
        if !metadata.join(required).exists() {
            summary.errors.push(format!("missing metadata/{required}"));
        }
    }

    let code_set = read_codes(metadata.join("codes.parquet")).unwrap_or_default();
    summary.codes = code_set.len();
    let split_map =
        read_subject_splits(metadata.join("subject_splits.parquet")).unwrap_or_default();

    let mut seen_subject_file: BTreeMap<i64, PathBuf> = BTreeMap::new();
    let mut subjects_by_split: HashMap<i64, BTreeSet<String>> = HashMap::new();
    let mut all_codes: BTreeSet<String> = BTreeSet::new();
    let data_dir = root.join("data");
    if !data_dir.exists() {
        summary.errors.push("missing data directory".to_string());
        return Ok(summary);
    }

    for entry in WalkDir::new(&data_dir).into_iter().filter_map(Result::ok) {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("parquet") {
            continue;
        }
        summary.data_files += 1;
        let split_name = path
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string();
        validate_data_file(
            path,
            strict,
            &mut summary,
            &mut seen_subject_file,
            &mut all_codes,
            &split_name,
            &mut subjects_by_split,
        )?;
    }

    for code in &all_codes {
        if !code_set.contains(code) {
            summary
                .errors
                .push(format!("code missing from metadata/codes.parquet: {code}"));
            if strict {
                break;
            }
        }
    }

    if strict && !split_map.is_empty() {
        for (subject_id, expected_split) in &split_map {
            match subjects_by_split.get(subject_id) {
                None => summary.errors.push(format!(
                    "subject {subject_id} listed in subject_splits but absent from data"
                )),
                Some(actual) if actual.len() != 1 => {
                    summary.errors.push(format!(
                        "subject {subject_id} appears in multiple split directories"
                    ));
                }
                Some(actual) if !actual.contains(expected_split) => {
                    summary.errors.push(format!(
                        "subject {subject_id} split mismatch: metadata={expected_split} data={}",
                        actual.iter().next().unwrap()
                    ));
                }
                _ => {}
            }
        }
        if let Ok(report) = read_conversion_report(root.join("conversion_report.json")) {
            let reported: u64 = report.tables.values().map(|t| t.emitted_events).sum();
            if summary.data_rows > 0 && reported > 0 {
                let diff = summary.data_rows.abs_diff(reported);
                let tolerance = (reported / 100).max(1);
                if diff > tolerance {
                    summary.errors.push(format!(
                        "data row count ({}) differs from conversion_report emitted events ({})",
                        summary.data_rows, reported
                    ));
                }
            }
        }
    }

    summary.subjects = seen_subject_file.len();
    Ok(summary)
}

fn read_conversion_report(path: PathBuf) -> anyhow::Result<ConversionReportLite> {
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

fn read_subject_splits(path: PathBuf) -> anyhow::Result<HashMap<i64, String>> {
    if !path.exists() {
        return Ok(HashMap::new());
    }
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let mut reader = builder.build()?;
    let mut out = HashMap::new();
    while let Some(batch) = reader.next() {
        let batch = batch?;
        let subject_arr = batch
            .column_by_name("subject_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let split_arr = batch
            .column_by_name("split")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            out.insert(subject_arr.value(row), split_arr.value(row).to_string());
        }
    }
    Ok(out)
}

fn read_codes(path: PathBuf) -> anyhow::Result<BTreeSet<String>> {
    if !path.exists() {
        return Ok(BTreeSet::new());
    }
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let mut reader = builder.build()?;
    let mut out = BTreeSet::new();
    while let Some(batch) = reader.next() {
        let batch = batch?;
        let idx = batch.schema().index_of("code")?;
        let arr = batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("codes.parquet code column is not utf8"))?;
        for row in 0..arr.len() {
            if !arr.is_null(row) {
                out.insert(arr.value(row).to_string());
            }
        }
    }
    Ok(out)
}

fn validate_data_file(
    path: &Path,
    strict: bool,
    summary: &mut ValidationSummary,
    seen_subject_file: &mut BTreeMap<i64, PathBuf>,
    all_codes: &mut BTreeSet<String>,
    split_name: &str,
    subjects_by_split: &mut HashMap<i64, BTreeSet<String>>,
) -> anyhow::Result<()> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema().clone();
    for name in ["subject_id", "time", "code"] {
        if schema.field_with_name(name).is_err() {
            summary
                .errors
                .push(format!("{} missing required column {name}", path.display()));
        }
    }
    if schema
        .field_with_name("subject_id")
        .map(|f| f.data_type() != &DataType::Int64)
        .unwrap_or(false)
    {
        summary
            .errors
            .push(format!("{} subject_id must be int64", path.display()));
    }
    if schema
        .field_with_name("time")
        .map(|f| f.data_type() != &DataType::Timestamp(TimeUnit::Microsecond, None))
        .unwrap_or(false)
    {
        summary
            .errors
            .push(format!("{} time must be timestamp[us]", path.display()));
    }
    if schema
        .field_with_name("code")
        .map(|f| f.data_type() != &DataType::Utf8)
        .unwrap_or(false)
    {
        summary
            .errors
            .push(format!("{} code must be utf8", path.display()));
    }
    if strict && !summary.errors.is_empty() {
        return Ok(());
    }

    let mut reader = builder.build()?;
    let mut last_subject: Option<i64> = None;
    let mut closed_subjects: BTreeSet<i64> = BTreeSet::new();
    let mut last_time: Option<i64> = None;
    let mut seen_timed_for_subject = false;

    while let Some(batch) = reader.next() {
        let batch = batch?;
        summary.data_rows += batch.num_rows() as u64;
        let subject_idx = batch.schema().index_of("subject_id")?;
        let time_idx = batch.schema().index_of("time")?;
        let code_idx = batch.schema().index_of("code")?;
        let subject_arr = batch
            .column(subject_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("subject_id not int64"))?;
        let time_arr = batch
            .column(time_idx)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| anyhow::anyhow!("time not timestamp[us]"))?;
        let code_arr = batch
            .column(code_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("code not utf8"))?;

        for row in 0..batch.num_rows() {
            if subject_arr.is_null(row) {
                summary
                    .errors
                    .push(format!("{} null subject_id", path.display()));
                continue;
            }
            if code_arr.is_null(row) {
                summary.errors.push(format!("{} null code", path.display()));
                continue;
            }
            let sid = subject_arr.value(row);
            let code = code_arr.value(row).to_string();
            all_codes.insert(code);
            subjects_by_split
                .entry(sid)
                .or_default()
                .insert(split_name.to_string());

            if let Some(prev) = last_subject {
                if sid != prev {
                    closed_subjects.insert(prev);
                    seen_timed_for_subject = false;
                    last_time = None;
                }
            }
            if closed_subjects.contains(&sid) {
                summary.errors.push(format!(
                    "{} subject {sid} is not contiguous",
                    path.display()
                ));
            }
            if let Some(other_file) = seen_subject_file.get(&sid) {
                if other_file != path {
                    summary.errors.push(format!(
                        "subject {sid} appears in multiple files: {} and {}",
                        other_file.display(),
                        path.display()
                    ));
                }
            } else {
                seen_subject_file.insert(sid, path.to_path_buf());
            }

            if time_arr.is_null(row) {
                if seen_timed_for_subject {
                    summary.errors.push(format!(
                        "{} subject {sid} has null-time event after timed events",
                        path.display()
                    ));
                }
            } else {
                let t = time_arr.value(row);
                seen_timed_for_subject = true;
                if let Some(prev_t) = last_time {
                    if t < prev_t {
                        summary
                            .errors
                            .push(format!("{} subject {sid} time decreased", path.display()));
                    }
                }
                last_time = Some(t);
            }
            last_subject = Some(sid);
            if strict && !summary.errors.is_empty() {
                return Ok(());
            }
        }
    }
    Ok(())
}
