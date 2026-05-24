use std::fs;
use std::path::{Path, PathBuf};

use omop2meds_core::{EventSink, MedsEvent, ParquetWriteSettings, SplitName, SubjectSplits};
use rayon::prelude::*;
use tracing::{debug, info};

use crate::{read_events_parquet, write_events_parquet};

const SPILL_CHUNK: usize = 65_536;

pub struct BucketWriter {
    bucket_dir: PathBuf,
    buffers: Vec<Vec<MedsEvent>>,
    part_counts: Vec<usize>,
    counts: Vec<u64>,
    parquet: ParquetWriteSettings,
}

impl BucketWriter {
    pub fn new(
        work_dir: impl AsRef<Path>,
        num_buckets: usize,
        parquet: ParquetWriteSettings,
    ) -> anyhow::Result<Self> {
        let bucket_dir = work_dir.as_ref().join("buckets");
        fs::create_dir_all(&bucket_dir)?;
        Ok(Self {
            bucket_dir,
            buffers: vec![Vec::new(); num_buckets],
            part_counts: vec![0; num_buckets],
            counts: vec![0; num_buckets],
            parquet,
        })
    }

    pub fn num_buckets(&self) -> usize {
        self.buffers.len()
    }

    pub fn bucket_dir(&self) -> &Path {
        &self.bucket_dir
    }

    pub fn flush(&mut self) -> anyhow::Result<()> {
        for idx in 0..self.buffers.len() {
            self.flush_bucket(idx)?;
        }
        Ok(())
    }

    pub fn finalize_to_meds(
        mut self,
        output_dir: impl AsRef<Path>,
        splits: &SubjectSplits,
    ) -> anyhow::Result<Vec<PathBuf>> {
        self.flush()?;
        finalize_bucket_dir(
            &self.bucket_dir,
            self.num_buckets(),
            output_dir,
            splits,
            &self.parquet,
        )
    }

    fn flush_bucket(&mut self, idx: usize) -> anyhow::Result<()> {
        if self.buffers[idx].is_empty() {
            return Ok(());
        }
        let path = spill_part_path(&self.bucket_dir, idx, self.part_counts[idx]);
        write_events_parquet(&self.buffers[idx], &path, &self.parquet)?;
        self.part_counts[idx] += 1;
        self.buffers[idx].clear();
        Ok(())
    }
}

/// Merge multiple independent bucket-spill directories into one MEDS cohort.
pub fn finalize_bucket_dirs_to_meds(
    bucket_dirs: &[PathBuf],
    num_buckets: usize,
    output_dir: impl AsRef<Path>,
    splits: &SubjectSplits,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<Vec<PathBuf>> {
    let output_dir = output_dir.as_ref();
    for split in [SplitName::Train, SplitName::Tuning, SplitName::HeldOut] {
        fs::create_dir_all(output_dir.join("data").join(split.data_dir()))?;
    }

    let written = (0..num_buckets)
        .into_par_iter()
        .map(|bucket_idx| {
            let mut events: Vec<MedsEvent> = Vec::new();
            for dir in bucket_dirs {
                events.extend(read_bucket_spill(dir, bucket_idx)?);
            }
            write_sorted_bucket_events(events, bucket_idx, output_dir, splits, parquet, true)
        })
        .collect::<anyhow::Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    info!(
        files = written.len(),
        bucket_dirs = bucket_dirs.len(),
        "finished writing merged MEDS data shards"
    );
    Ok(written)
}

fn finalize_bucket_dir(
    bucket_dir: &Path,
    num_buckets: usize,
    output_dir: impl AsRef<Path>,
    splits: &SubjectSplits,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<Vec<PathBuf>> {
    let output_dir = output_dir.as_ref();
    for split in [SplitName::Train, SplitName::Tuning, SplitName::HeldOut] {
        fs::create_dir_all(output_dir.join("data").join(split.data_dir()))?;
    }

    let written = (0..num_buckets)
        .into_par_iter()
        .map(|bucket_idx| {
            let events = read_bucket_spill(bucket_dir, bucket_idx)?;
            write_sorted_bucket_events(events, bucket_idx, output_dir, splits, parquet, false)
        })
        .collect::<anyhow::Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    info!(files = written.len(), "finished writing MEDS data shards");
    Ok(written)
}

fn write_sorted_bucket_events(
    mut events: Vec<MedsEvent>,
    bucket_idx: usize,
    output_dir: &Path,
    splits: &SubjectSplits,
    parquet: &ParquetWriteSettings,
    merged: bool,
) -> anyhow::Result<Vec<PathBuf>> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    events.sort_by(MedsEvent::meds_cmp);
    let event_count = events.len();
    let mut train = Vec::new();
    let mut tuning = Vec::new();
    let mut held_out = Vec::new();
    let mut current_subject = None;
    let mut current_split = SplitName::Train;
    for event in events {
        if current_subject != Some(event.subject_id) {
            current_subject = Some(event.subject_id);
            current_split = splits.get(event.subject_id);
        }
        match current_split {
            SplitName::Train => train.push(event),
            SplitName::Tuning => tuning.push(event),
            SplitName::HeldOut => held_out.push(event),
        }
    }

    let mut written = Vec::new();
    for (split, subset) in [
        (SplitName::Train, train),
        (SplitName::Tuning, tuning),
        (SplitName::HeldOut, held_out),
    ] {
        if subset.is_empty() {
            continue;
        }
        let out_path = output_dir
            .join("data")
            .join(split.data_dir())
            .join(format!("part-{bucket_idx:05}.parquet"));
        write_events_parquet(&subset, &out_path, parquet)?;
        written.push(out_path);
    }
    if merged {
        debug!(bucket_idx, events = event_count, "merged and wrote bucket");
    } else {
        debug!(bucket_idx, events = event_count, "wrote bucket");
    }
    Ok(written)
}

impl EventSink for BucketWriter {
    fn push(&mut self, event: MedsEvent) -> anyhow::Result<()> {
        let idx = bucket_for_subject(event.subject_id, self.buffers.len());
        self.buffers[idx].push(event);
        self.counts[idx] += 1;
        if self.buffers[idx].len() >= SPILL_CHUNK {
            self.flush_bucket(idx)?;
        }
        Ok(())
    }
}

fn bucket_for_subject(subject_id: i64, buckets: usize) -> usize {
    let mut x = subject_id as u64;
    x = x.wrapping_add(0x9E3779B97F4A7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D049BB133111EB);
    x ^= x >> 31;
    (x as usize) % buckets
}

fn spill_part_path(bucket_dir: &Path, bucket_idx: usize, part_idx: usize) -> PathBuf {
    bucket_dir.join(format!("bucket-{bucket_idx:05}-part-{part_idx:05}.parquet"))
}

fn read_bucket_spill(bucket_dir: &Path, bucket_idx: usize) -> anyhow::Result<Vec<MedsEvent>> {
    let mut events = Vec::new();
    let mut part_idx = 0usize;
    loop {
        let path = spill_part_path(bucket_dir, bucket_idx, part_idx);
        if !path.exists() {
            break;
        }
        events.extend(read_events_parquet(&path)?);
        part_idx += 1;
    }
    Ok(events)
}
