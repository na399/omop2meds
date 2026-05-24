use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use omop2meds_core::MedsEvent;
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

pub fn meds_data_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("subject_id", DataType::Int64, false),
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("code", DataType::Utf8, false),
        Field::new("numeric_value", DataType::Float32, true),
        Field::new("text_value", DataType::LargeUtf8, true),
        Field::new("table_name", DataType::Utf8, true),
        Field::new("source_id", DataType::Int64, true),
        Field::new("visit_occurrence_id", DataType::Int64, true),
        Field::new("unit_concept_id", DataType::Int64, true),
        Field::new("value_as_concept_id", DataType::Int64, true),
    ]))
}

pub fn events_to_record_batch(events: &[MedsEvent]) -> anyhow::Result<RecordBatch> {
    let mut subject_id = Int64Builder::new();
    let mut time = TimestampMicrosecondBuilder::new();
    let mut code = StringBuilder::new();
    let mut numeric_value = Float32Builder::new();
    let mut text_value = LargeStringBuilder::new();
    let mut table_name = StringBuilder::new();
    let mut source_id = Int64Builder::new();
    let mut visit_occurrence_id = Int64Builder::new();
    let mut unit_concept_id = Int64Builder::new();
    let mut value_as_concept_id = Int64Builder::new();

    for e in events {
        subject_id.append_value(e.subject_id);
        append_opt_i64_ts(&mut time, e.time_us);
        code.append_value(&e.code);
        append_opt_f32(&mut numeric_value, e.numeric_value);
        append_opt_large_str(&mut text_value, e.text_value.as_deref());
        append_opt_str(&mut table_name, e.table_name.as_deref());
        append_opt_i64(&mut source_id, e.source_id);
        append_opt_i64(&mut visit_occurrence_id, e.visit_occurrence_id);
        append_opt_i64(&mut unit_concept_id, e.unit_concept_id);
        append_opt_i64(&mut value_as_concept_id, e.value_as_concept_id);
    }

    Ok(RecordBatch::try_new(meds_data_schema(), vec![
        Arc::new(subject_id.finish()),
        Arc::new(time.finish()),
        Arc::new(code.finish()),
        Arc::new(numeric_value.finish()),
        Arc::new(text_value.finish()),
        Arc::new(table_name.finish()),
        Arc::new(source_id.finish()),
        Arc::new(visit_occurrence_id.finish()),
        Arc::new(unit_concept_id.finish()),
        Arc::new(value_as_concept_id.finish()),
    ])?)
}

pub fn write_events_parquet(events: &[MedsEvent], path: impl AsRef<Path>) -> anyhow::Result<()> {
    let file = File::create(path.as_ref())?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let schema = meds_data_schema();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    let batch_size = 131_072usize;
    for chunk in events.chunks(batch_size) {
        writer.write(&events_to_record_batch(chunk)?)?;
    }
    writer.close()?;
    Ok(())
}

fn append_opt_i64(builder: &mut Int64Builder, value: Option<i64>) {
    if let Some(v) = value { builder.append_value(v); } else { builder.append_null(); }
}
fn append_opt_i64_ts(builder: &mut TimestampMicrosecondBuilder, value: Option<i64>) {
    if let Some(v) = value { builder.append_value(v); } else { builder.append_null(); }
}
fn append_opt_f32(builder: &mut Float32Builder, value: Option<f32>) {
    if let Some(v) = value { builder.append_value(v); } else { builder.append_null(); }
}
fn append_opt_str(builder: &mut StringBuilder, value: Option<&str>) {
    if let Some(v) = value { builder.append_value(v); } else { builder.append_null(); }
}
fn append_opt_large_str(builder: &mut LargeStringBuilder, value: Option<&str>) {
    if let Some(v) = value { builder.append_value(v); } else { builder.append_null(); }
}
