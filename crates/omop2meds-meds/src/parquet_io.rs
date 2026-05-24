use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use omop2meds_core::{MedsEvent, ParquetWriteSettings};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;

pub fn meds_data_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("subject_id", DataType::Int64, false),
        Field::new(
            "time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("code", DataType::Utf8, false),
        Field::new("numeric_value", DataType::Float32, true),
        Field::new("text_value", DataType::LargeUtf8, true),
        Field::new("table_name", DataType::Utf8, true),
        Field::new("source_id", DataType::Int64, true),
        Field::new("visit_occurrence_id", DataType::Int64, true),
        Field::new("unit_concept_id", DataType::Int64, true),
        Field::new("value_as_concept_id", DataType::Int64, true),
        Field::new("event_rank", DataType::Int16, false),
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
    let mut event_rank = Int16Builder::new();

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
        event_rank.append_value(e.event_rank);
    }

    Ok(RecordBatch::try_new(
        meds_data_schema(),
        vec![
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
            Arc::new(event_rank.finish()),
        ],
    )?)
}

pub fn write_events_parquet(
    events: &[MedsEvent],
    path: impl AsRef<Path>,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    let file = File::create(path.as_ref())?;
    let props = parquet.writer_properties();
    let schema = meds_data_schema();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    for chunk in events.chunks(parquet.row_group_size.max(1)) {
        writer.write(&events_to_record_batch(chunk)?)?;
    }
    writer.close()?;
    Ok(())
}

pub fn read_events_parquet(path: impl AsRef<Path>) -> anyhow::Result<Vec<MedsEvent>> {
    let file = File::open(path.as_ref())?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let mut reader = builder.build()?;
    let mut events = Vec::new();
    while let Some(batch) = reader.next() {
        events.extend(record_batch_to_events(&batch?)?);
    }
    Ok(events)
}

fn record_batch_to_events(batch: &RecordBatch) -> anyhow::Result<Vec<MedsEvent>> {
    let subject_arr = batch
        .column_by_name("subject_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let time_arr = batch
        .column_by_name("time")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let code_arr = batch
        .column_by_name("code")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let numeric_arr = batch
        .column_by_name("numeric_value")
        .unwrap()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    let text_arr = batch
        .column_by_name("text_value")
        .unwrap()
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .unwrap();
    let table_arr = batch
        .column_by_name("table_name")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let source_arr = batch
        .column_by_name("source_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let visit_arr = batch
        .column_by_name("visit_occurrence_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let unit_arr = batch
        .column_by_name("unit_concept_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let value_arr = batch
        .column_by_name("value_as_concept_id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let rank_col = batch
        .column_by_name("event_rank")
        .and_then(|c| c.as_any().downcast_ref::<Int16Array>());

    let mut out = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let event_rank = rank_col
            .map(|arr| if arr.is_null(row) { 0 } else { arr.value(row) })
            .unwrap_or(0);
        out.push(MedsEvent {
            subject_id: subject_arr.value(row),
            time_us: if time_arr.is_null(row) {
                None
            } else {
                Some(time_arr.value(row))
            },
            code: code_arr.value(row).to_string(),
            numeric_value: if numeric_arr.is_null(row) {
                None
            } else {
                Some(numeric_arr.value(row))
            },
            text_value: if text_arr.is_null(row) {
                None
            } else {
                Some(text_arr.value(row).to_string())
            },
            table_name: if table_arr.is_null(row) {
                None
            } else {
                Some(table_arr.value(row).to_string())
            },
            source_id: if source_arr.is_null(row) {
                None
            } else {
                Some(source_arr.value(row))
            },
            visit_occurrence_id: if visit_arr.is_null(row) {
                None
            } else {
                Some(visit_arr.value(row))
            },
            unit_concept_id: if unit_arr.is_null(row) {
                None
            } else {
                Some(unit_arr.value(row))
            },
            value_as_concept_id: if value_arr.is_null(row) {
                None
            } else {
                Some(value_arr.value(row))
            },
            event_rank,
        });
    }
    Ok(out)
}

fn append_opt_i64(builder: &mut Int64Builder, value: Option<i64>) {
    if let Some(v) = value {
        builder.append_value(v);
    } else {
        builder.append_null();
    }
}
fn append_opt_i64_ts(builder: &mut TimestampMicrosecondBuilder, value: Option<i64>) {
    if let Some(v) = value {
        builder.append_value(v);
    } else {
        builder.append_null();
    }
}
fn append_opt_f32(builder: &mut Float32Builder, value: Option<f32>) {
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
fn append_opt_large_str(builder: &mut LargeStringBuilder, value: Option<&str>) {
    if let Some(v) = value {
        builder.append_value(v);
    } else {
        builder.append_null();
    }
}
