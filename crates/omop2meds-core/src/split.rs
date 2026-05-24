use ahash::AHashMap;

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
    match cfg.split.strategy {
        SplitStrategy::Random => build_random_subject_splits(source, cfg),
        SplitStrategy::TemporalLastVisit => build_temporal_last_visit_splits(source, cfg),
    }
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
