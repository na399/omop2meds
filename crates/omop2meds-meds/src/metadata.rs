use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::Utc;
use omop2meds_concepts::CodeMetadataRow;
use omop2meds_core::{ConversionReport, ConvertConfig, ParquetWriteSettings, SubjectSplits};
use parquet::arrow::arrow_writer::ArrowWriter;
use serde_json::json;

pub fn write_dataset_json(cfg: &ConvertConfig, output_dir: impl AsRef<Path>) -> anyhow::Result<()> {
    let metadata_dir = output_dir.as_ref().join("metadata");
    fs::create_dir_all(&metadata_dir)?;
    let obj = json!({
        "dataset_name": &cfg.project.dataset_name,
        "dataset_version": &cfg.project.dataset_version,
        "etl_name": "omop2meds",
        "etl_version": env!("CARGO_PKG_VERSION"),
        "meds_version": &cfg.project.meds_version,
        "created_at": Utc::now().to_rfc3339(),
        "raw_source_id_columns": ["source_id", "visit_occurrence_id"],
        "code_modifier_columns": ["unit_concept_id"],
        "other_extension_columns": ["table_name", "value_as_concept_id"]
    });
    fs::write(
        metadata_dir.join("dataset.json"),
        serde_json::to_vec_pretty(&obj)?,
    )?;
    Ok(())
}

pub fn write_conversion_report(
    report: &ConversionReport,
    output_dir: impl AsRef<Path>,
) -> anyhow::Result<()> {
    fs::write(
        output_dir.as_ref().join("conversion_report.json"),
        serde_json::to_vec_pretty(report)?,
    )?;
    Ok(())
}

pub fn write_subject_splits(
    splits: &SubjectSplits,
    output_dir: impl AsRef<Path>,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    let metadata_dir = output_dir.as_ref().join("metadata");
    fs::create_dir_all(&metadata_dir)?;
    let mut subject_id = Int64Builder::new();
    let mut split = StringBuilder::new();
    let mut rows: Vec<_> = splits.map.iter().collect();
    rows.sort_by_key(|(sid, _)| **sid);
    for (sid, sp) in rows {
        subject_id.append_value(*sid);
        split.append_value(sp.as_str());
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("subject_id", DataType::Int64, false),
        Field::new("split", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(subject_id.finish()), Arc::new(split.finish())],
    )?;
    write_one_batch(
        metadata_dir.join("subject_splits.parquet"),
        schema,
        batch,
        parquet,
    )?;
    Ok(())
}

pub fn write_code_metadata(
    rows: &[CodeMetadataRow],
    output_dir: impl AsRef<Path>,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    let metadata_dir = output_dir.as_ref().join("metadata");
    fs::create_dir_all(&metadata_dir)?;

    let mut code = StringBuilder::new();
    let mut description = StringBuilder::new();
    let mut parent_codes = ListBuilder::new(StringBuilder::new());
    let mut concept_id = Int64Builder::new();
    let mut vocabulary_id = StringBuilder::new();
    let mut concept_code = StringBuilder::new();
    let mut domain_id = StringBuilder::new();
    let mut concept_class_id = StringBuilder::new();
    let mut standard_concept = StringBuilder::new();
    let mut invalid_reason = StringBuilder::new();

    for row in rows {
        code.append_value(&row.code);
        append_opt_str(&mut description, row.description.as_deref());
        if row.parent_codes.is_empty() {
            parent_codes.append(false);
        } else {
            for p in &row.parent_codes {
                parent_codes.values().append_value(p);
            }
            parent_codes.append(true);
        }
        append_opt_i64(&mut concept_id, row.concept_id);
        append_opt_str(&mut vocabulary_id, row.vocabulary_id.as_deref());
        append_opt_str(&mut concept_code, row.concept_code.as_deref());
        append_opt_str(&mut domain_id, row.domain_id.as_deref());
        append_opt_str(&mut concept_class_id, row.concept_class_id.as_deref());
        append_opt_str(&mut standard_concept, row.standard_concept.as_deref());
        append_opt_str(&mut invalid_reason, row.invalid_reason.as_deref());
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("code", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, true),
        Field::new(
            "parent_codes",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        Field::new("concept_id", DataType::Int64, true),
        Field::new("vocabulary_id", DataType::Utf8, true),
        Field::new("concept_code", DataType::Utf8, true),
        Field::new("domain_id", DataType::Utf8, true),
        Field::new("concept_class_id", DataType::Utf8, true),
        Field::new("standard_concept", DataType::Utf8, true),
        Field::new("invalid_reason", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(code.finish()),
            Arc::new(description.finish()),
            Arc::new(parent_codes.finish()),
            Arc::new(concept_id.finish()),
            Arc::new(vocabulary_id.finish()),
            Arc::new(concept_code.finish()),
            Arc::new(domain_id.finish()),
            Arc::new(concept_class_id.finish()),
            Arc::new(standard_concept.finish()),
            Arc::new(invalid_reason.finish()),
        ],
    )?;
    write_one_batch(metadata_dir.join("codes.parquet"), schema, batch, parquet)?;
    Ok(())
}

fn write_one_batch(
    path: impl AsRef<Path>,
    schema: Arc<Schema>,
    batch: RecordBatch,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    let file = File::create(path.as_ref())?;
    let props = parquet.writer_properties();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

pub fn print_conversion_summary(report: &ConversionReport) {
    let emitted: u64 = report.tables.values().map(|t| t.emitted_events).sum();
    let skipped_concepts: u64 = report
        .tables
        .values()
        .map(|t| t.skipped_missing_concept)
        .sum();
    println!(
        "conversion_summary dataset={} version={} source={} events={} skipped_concepts={} missing_concepts={} subjects_tables={}",
        report.dataset_name,
        report.dataset_version,
        report.source_kind,
        emitted,
        skipped_concepts,
        report.concepts.missing,
        report.tables.len(),
    );
    for (table, stats) in &report.tables {
        println!(
            "  table={table} input_rows={} emitted_events={} skipped_concept={}",
            stats.input_rows, stats.emitted_events, stats.skipped_missing_concept
        );
    }
}

fn append_opt_i64(builder: &mut Int64Builder, value: Option<i64>) {
    if let Some(v) = value {
        builder.append_value(v);
    } else {
        builder.append_null();
    }
}
fn append_opt_str(builder: &mut StringBuilder, value: Option<&str>) {
    if let Some(v) = value {
        builder.append_value(v);
    } else {
        builder.append_null();
    }
}
