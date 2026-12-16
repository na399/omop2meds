use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, Decimal32Type, Decimal64Type, Float16Type,
    Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, TimeUnit, UInt16Type,
    UInt32Type, UInt64Type, UInt8Type,
};
use arrow::record_batch::RecordBatch;
use chrono::{NaiveDate, NaiveDateTime};

pub struct BatchView<'a> {
    batch: &'a RecordBatch,
}

impl<'a> BatchView<'a> {
    pub fn new(batch: &'a RecordBatch) -> Self {
        Self { batch }
    }
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    pub fn has_column(&self, name: &str) -> bool {
        self.batch.schema().field_with_name(name).is_ok()
    }

    fn column(&self, name: &str) -> Option<&Arc<dyn Array>> {
        let idx = self.batch.schema().index_of(name).ok()?;
        Some(self.batch.column(idx))
    }

    pub fn is_null(&self, name: &str, row: usize) -> bool {
        self.column(name).map(|a| a.is_null(row)).unwrap_or(true)
    }

    pub fn i64(&self, name: &str, row: usize) -> Option<i64> {
        let arr = self.column(name)?;
        if arr.is_null(row) {
            return None;
        }
        match arr.data_type() {
            DataType::Int64 => arr
                .as_any()
                .downcast_ref::<Int64Array>()
                .map(|a| a.value(row)),
            DataType::Int32 => arr
                .as_any()
                .downcast_ref::<Int32Array>()
                .map(|a| a.value(row) as i64),
            DataType::Int16 => arr
                .as_any()
                .downcast_ref::<Int16Array>()
                .map(|a| a.value(row) as i64),
            DataType::Int8 => arr
                .as_any()
                .downcast_ref::<Int8Array>()
                .map(|a| a.value(row) as i64),
            DataType::UInt64 => arr
                .as_any()
                .downcast_ref::<UInt64Array>()
                .map(|a| a.value(row) as i64),
            DataType::UInt32 => arr
                .as_any()
                .downcast_ref::<UInt32Array>()
                .map(|a| a.value(row) as i64),
            DataType::UInt16 => arr
                .as_any()
                .downcast_ref::<UInt16Array>()
                .map(|a| a.value(row) as i64),
            DataType::UInt8 => arr
                .as_any()
                .downcast_ref::<UInt8Array>()
                .map(|a| a.value(row) as i64),
            DataType::Utf8 => arr
                .as_any()
                .downcast_ref::<StringArray>()
                .and_then(|a| a.value(row).parse().ok()),
            DataType::LargeUtf8 => arr
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .and_then(|a| a.value(row).parse().ok()),
            _ => None,
        }
    }

    /// A numeric cell as `f64`: floats, integers and decimals (DuckDB returns `DECIMAL`/`NUMERIC`,
    /// the usual OMOP type of `value_as_number`, and `HUGEINT` as Arrow decimals).
    pub fn f64(&self, name: &str, row: usize) -> Option<f64> {
        let arr = self.column(name)?;
        if arr.is_null(row) {
            return None;
        }
        let value = match arr.data_type() {
            DataType::Float16 => arr.as_primitive::<Float16Type>().value(row).to_f64(),
            DataType::Float32 => arr.as_primitive::<Float32Type>().value(row) as f64,
            DataType::Float64 => arr.as_primitive::<Float64Type>().value(row),
            DataType::Int8 => arr.as_primitive::<Int8Type>().value(row) as f64,
            DataType::Int16 => arr.as_primitive::<Int16Type>().value(row) as f64,
            DataType::Int32 => arr.as_primitive::<Int32Type>().value(row) as f64,
            DataType::Int64 => arr.as_primitive::<Int64Type>().value(row) as f64,
            DataType::UInt8 => arr.as_primitive::<UInt8Type>().value(row) as f64,
            DataType::UInt16 => arr.as_primitive::<UInt16Type>().value(row) as f64,
            DataType::UInt32 => arr.as_primitive::<UInt32Type>().value(row) as f64,
            DataType::UInt64 => arr.as_primitive::<UInt64Type>().value(row) as f64,
            DataType::Decimal32(_, scale) => unscale(
                arr.as_primitive::<Decimal32Type>().value(row) as f64,
                *scale,
            ),
            DataType::Decimal64(_, scale) => unscale(
                arr.as_primitive::<Decimal64Type>().value(row) as f64,
                *scale,
            ),
            DataType::Decimal128(_, scale) => unscale(
                arr.as_primitive::<Decimal128Type>().value(row) as f64,
                *scale,
            ),
            DataType::Decimal256(_, _) => arr
                .as_primitive::<Decimal256Type>()
                .value_as_string(row)
                .parse()
                .ok()?,
            _ => return None,
        };
        Some(value)
    }

    pub fn f32(&self, name: &str, row: usize) -> Option<f32> {
        self.f64(name, row).map(|v| v as f32)
    }

    /// Like [`Self::f32`], but `None` unless the value is finite as `f32`: NaN, infinities and
    /// float64 values beyond the `f32` range become missing. MEDS `numeric_value` is float32, and
    /// MEDS-Tab rejects shards holding infinite values.
    pub fn finite_f32(&self, name: &str, row: usize) -> Option<f32> {
        self.f32(name, row).filter(|v| v.is_finite())
    }

    pub fn string(&self, name: &str, row: usize) -> Option<String> {
        let arr = self.column(name)?;
        if arr.is_null(row) {
            return None;
        }
        match arr.data_type() {
            DataType::Utf8 => arr
                .as_any()
                .downcast_ref::<StringArray>()
                .map(|a| a.value(row).to_string()),
            DataType::LargeUtf8 => arr
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .map(|a| a.value(row).to_string()),
            DataType::Int64
            | DataType::Int32
            | DataType::Int16
            | DataType::Int8
            | DataType::UInt64
            | DataType::UInt32
            | DataType::UInt16
            | DataType::UInt8 => self.i64(name, row).map(|v| v.to_string()),
            DataType::Float32 | DataType::Float64 => self.f32(name, row).map(|v| v.to_string()),
            _ => None,
        }
    }

    pub fn time_us(&self, name: &str, row: usize) -> Option<i64> {
        let arr = self.column(name)?;
        if arr.is_null(row) {
            return None;
        }
        match arr.data_type() {
            DataType::Timestamp(TimeUnit::Microsecond, _) => arr
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .map(|a| a.value(row)),
            DataType::Timestamp(TimeUnit::Millisecond, _) => arr
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .map(|a| a.value(row) * 1_000),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => arr
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .map(|a| a.value(row) / 1_000),
            DataType::Timestamp(TimeUnit::Second, _) => arr
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .map(|a| a.value(row) * 1_000_000),
            DataType::Date32 => arr
                .as_any()
                .downcast_ref::<Date32Array>()
                .map(|a| (a.value(row) as i64) * 86_400_000_000),
            DataType::Date64 => arr
                .as_any()
                .downcast_ref::<Date64Array>()
                .map(|a| a.value(row) * 1_000),
            DataType::Utf8 | DataType::LargeUtf8 => {
                self.string(name, row).and_then(|s| parse_time_str(&s))
            }
            _ => None,
        }
    }
}

pub fn first_time_us(view: &BatchView<'_>, row: usize, cols: &[&str]) -> Option<i64> {
    for col in cols {
        if let Some(t) = view.time_us(col, row) {
            return Some(t);
        }
    }
    None
}

pub fn parse_time_str(s: &str) -> Option<i64> {
    if s.trim().is_empty() {
        return None;
    }
    let formats = [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
    ];
    for fmt in formats {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(dt.and_utc().timestamp_micros());
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Some(d.and_hms_opt(0, 0, 0)?.and_utc().timestamp_micros());
    }
    None
}

pub fn date_to_us(date: NaiveDate) -> i64 {
    date.and_hms_opt(0, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_micros()
}

/// The value of an unscaled decimal integer with `scale` fractional digits.
fn unscale(unscaled: f64, scale: i8) -> f64 {
    unscaled / 10f64.powi(i32::from(scale))
}
