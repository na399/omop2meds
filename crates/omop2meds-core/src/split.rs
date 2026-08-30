use std::collections::HashSet;
use std::fs::File;
use std::path::Path;

use ahash::AHashMap;
use arrow::array::{Array, Int64Array, LargeStringArray, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::arrow_ext::{date_to_us, first_time_us, BatchView};
use crate::{
    ColumnSpec, ConvertConfig, MissingLastVisitPolicy, OmopBatchSource, OmopTable, SplitName,
    SplitStrategy,
};

#[derive(Debug, Clone, Default)]
pub struct SubjectSplits {
    pub map: AHashMap<i64, SplitName>,
}

impl SubjectSplits {
    pub fn insert(&mut self, subject_id: i64, split: SplitName) {
        self.map.insert(subject_id, split);
    }

    pub fn get(&self, subject_id: i64) -> SplitName {
        self.map
            .get(&subject_id)
            .copied()
            .unwrap_or(SplitName::Train)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

pub fn stable_unit_interval(seed: u64, subject_id: i64) -> f64 {
    // splitmix64-ish stable hash. Avoid randomized hashers for split assignment.
    let mut x = (subject_id as u64)
        .wrapping_add(seed)
        .wrapping_add(0x9E3779B97F4A7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D049BB133111EB);
    x ^= x >> 31;
    (x as f64) / (u64::MAX as f64)
}

pub fn build_subject_splits(
    source: &dyn OmopBatchSource,
    cfg: &ConvertConfig,
) -> anyhow::Result<SubjectSplits> {
    if let Some(path) = cfg.split.subject_splits.as_deref() {
        return build_manifest_subject_splits(source, path);
    }
    match cfg.split.strategy {
        SplitStrategy::Random => build_random_subject_splits(source, cfg),
        SplitStrategy::TemporalLastVisit => build_temporal_last_visit_splits(source, cfg),
    }
}

fn split_name(value: &str) -> anyhow::Result<SplitName> {
    match value {
        "train" => Ok(SplitName::Train),
        "val" | "validation" | "tuning" => Ok(SplitName::Tuning),
        "test" | "held_out" => Ok(SplitName::HeldOut),
        other => anyhow::bail!("unsupported subject split value {other:?}"),
    }
}

fn build_manifest_subject_splits(
    source: &dyn OmopBatchSource,
    path: &Path,
) -> anyhow::Result<SubjectSplits> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema().clone();
    let id_index = schema
        .index_of("person_id")
        .or_else(|_| schema.index_of("subject_id"))
        .map_err(|_| anyhow::anyhow!("subject split manifest requires person_id or subject_id"))?;
    let split_index = schema
        .index_of("split")
        .map_err(|_| anyhow::anyhow!("subject split manifest requires split"))?;
    let mut splits = SubjectSplits::default();
    for batch in builder.build()? {
        let batch = batch?;
        let ids = batch
            .column(id_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("subject split identifier must be int64"))?;
        let utf8 = batch
            .column(split_index)
            .as_any()
            .downcast_ref::<StringArray>();
        let large_utf8 = batch
            .column(split_index)
            .as_any()
            .downcast_ref::<LargeStringArray>();
        if utf8.is_none() && large_utf8.is_none() {
            anyhow::bail!("subject split column must be utf8");
        }
        for row in 0..batch.num_rows() {
            if ids.is_null(row) || batch.column(split_index).is_null(row) {
                anyhow::bail!("subject split manifest contains null identifiers or splits");
            }
            let subject_id = ids.value(row);
            let raw = utf8
                .map(|values| values.value(row))
                .unwrap_or_else(|| large_utf8.expect("checked").value(row));
            let split = split_name(raw)?;
            if splits.map.insert(subject_id, split).is_some() {
                anyhow::bail!("subject split manifest contains duplicate subject_id {subject_id}");
            }
        }
    }

    let mut source_ids = HashSet::new();
    source.for_each_table_batch(
        OmopTable::Person,
        &[ColumnSpec::required("person_id")],
        None,
        &mut |batch| {
            let view = BatchView::new(&batch);
            for row in 0..view.num_rows() {
                if let Some(subject_id) = view.i64("person_id", row) {
                    if !source_ids.insert(subject_id) {
                        anyhow::bail!(
                            "OMOP person table contains duplicate person_id {subject_id}"
                        );
                    }
                }
            }
            Ok(())
        },
    )?;
    let manifest_ids: HashSet<i64> = splits.map.keys().copied().collect();
    if source_ids != manifest_ids {
        let missing = source_ids.difference(&manifest_ids).count();
        let extra = manifest_ids.difference(&source_ids).count();
        anyhow::bail!("subject split manifest does not exactly cover OMOP persons (missing={missing}, extra={extra})");
    }
    Ok(splits)
}

fn build_random_subject_splits(
    source: &dyn OmopBatchSource,
    cfg: &ConvertConfig,
) -> anyhow::Result<SubjectSplits> {
    let mut splits = SubjectSplits::default();
    let train = cfg.split.train_ratio;
    let tuning_cut = cfg.split.train_ratio + cfg.split.tuning_ratio;
    source.for_each_table_batch(
        OmopTable::Person,
        &[ColumnSpec::required("person_id")],
        None,
        &mut |batch| {
            let view = BatchView::new(&batch);
            for row in 0..view.num_rows() {
                if let Some(sid) = view.i64("person_id", row) {
                    let u = stable_unit_interval(cfg.split.seed, sid);
                    let split = if u < train {
                        SplitName::Train
                    } else if u < tuning_cut {
                        SplitName::Tuning
                    } else {
                        SplitName::HeldOut
                    };
                    splits.insert(sid, split);
                }
            }
            Ok(())
        },
    )?;
    Ok(splits)
}

fn build_temporal_last_visit_splits(
    source: &dyn OmopBatchSource,
    cfg: &ConvertConfig,
) -> anyhow::Result<SubjectSplits> {
    let tuning_start = cfg.split.temporal_tuning_start.expect("validated");
    let held_out_start = cfg.split.temporal_held_out_start.expect("validated");
    let tuning_us = date_to_us(tuning_start);
    let held_us = date_to_us(held_out_start);

    let mut last_visit: AHashMap<i64, i64> = AHashMap::default();
    if source.table_exists(OmopTable::VisitOccurrence)? {
        source.for_each_table_batch(
            OmopTable::VisitOccurrence,
            &[
                ColumnSpec::required("person_id"),
                ColumnSpec::optional("visit_start_datetime"),
                ColumnSpec::optional("visit_start_date"),
            ],
            None,
            &mut |batch| {
                let view = BatchView::new(&batch);
                for row in 0..view.num_rows() {
                    let Some(sid) = view.i64("person_id", row) else {
                        continue;
                    };
                    if let Some(t) =
                        first_time_us(&view, row, &["visit_start_datetime", "visit_start_date"])
                    {
                        last_visit
                            .entry(sid)
                            .and_modify(|old| {
                                if t > *old {
                                    *old = t;
                                }
                            })
                            .or_insert(t);
                    }
                }
                Ok(())
            },
        )?;
    }

    let mut splits = SubjectSplits::default();
    source.for_each_table_batch(
        OmopTable::Person,
        &[ColumnSpec::required("person_id")],
        None,
        &mut |batch| {
            let view = BatchView::new(&batch);
            for row in 0..view.num_rows() {
                let Some(sid) = view.i64("person_id", row) else {
                    continue;
                };
                let split = match last_visit.get(&sid).copied() {
                    Some(t) if t < tuning_us => SplitName::Train,
                    Some(t) if t < held_us => SplitName::Tuning,
                    Some(_) => SplitName::HeldOut,
                    None => match cfg.split.missing_last_visit_policy {
                        MissingLastVisitPolicy::Train => SplitName::Train,
                        MissingLastVisitPolicy::Exclude => continue,
                        MissingLastVisitPolicy::Error => {
                            anyhow::bail!("subject {sid} has no last visit date")
                        }
                        MissingLastVisitPolicy::UseLastEventTime => SplitName::Train,
                    },
                };
                splits.insert(sid, split);
            }
            Ok(())
        },
    )?;
    Ok(splits)
}
