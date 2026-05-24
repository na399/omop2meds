use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use omop2meds_core::{EventSink, MedsEvent, SplitName, SubjectSplits};
use tracing::{debug, info};

use crate::write_events_parquet;

pub struct BucketWriter {
    bucket_dir: PathBuf,
    writers: Vec<BufWriter<File>>,
    counts: Vec<u64>,
}

impl BucketWriter {
    pub fn new(work_dir: impl AsRef<Path>, num_buckets: usize) -> anyhow::Result<Self> {
        let bucket_dir = work_dir.as_ref().join("buckets");
        fs::create_dir_all(&bucket_dir)?;
        let mut writers = Vec::with_capacity(num_buckets);
        for i in 0..num_buckets {
            let p = bucket_dir.join(format!("bucket-{i:05}.jsonl"));
            writers.push(BufWriter::new(File::create(p)?));
        }
        Ok(Self { bucket_dir, writers, counts: vec![0; num_buckets] })
    }

    pub fn num_buckets(&self) -> usize { self.writers.len() }

    pub fn bucket_dir(&self) -> &Path { &self.bucket_dir }

    pub fn flush(&mut self) -> anyhow::Result<()> {
        for w in &mut self.writers { w.flush()?; }
        Ok(())
    }

    pub fn finalize_to_meds(mut self, output_dir: impl AsRef<Path>, splits: &SubjectSplits) -> anyhow::Result<Vec<PathBuf>> {
        self.flush()?;
        drop(self.writers);

        let output_dir = output_dir.as_ref();
        for split in [SplitName::Train, SplitName::Tuning, SplitName::HeldOut] {
            fs::create_dir_all(output_dir.join("data").join(split.data_dir()))?;
        }

        let mut written = Vec::new();
        for bucket_idx in 0..self.counts.len() {
            if self.counts[bucket_idx] == 0 { continue; }
            let path = self.bucket_dir.join(format!("bucket-{bucket_idx:05}.jsonl"));
            let mut events = read_bucket(&path)?;
            events.sort_by(MedsEvent::meds_cmp);

            for split in [SplitName::Train, SplitName::Tuning, SplitName::HeldOut] {
                let subset: Vec<MedsEvent> = events.iter().filter(|e| splits.get(e.subject_id) == split).cloned().collect();
                if subset.is_empty() { continue; }
                let out_path = output_dir.join("data").join(split.data_dir()).join(format!("part-{bucket_idx:05}.parquet"));
                write_events_parquet(&subset, &out_path)?;
                written.push(out_path);
            }
            debug!(bucket_idx, events = events.len(), "wrote bucket");
        }
        info!(files = written.len(), "finished writing MEDS data shards");
        Ok(written)
    }
}


/// Merge multiple independent bucket-spill directories into one MEDS cohort.
///
/// This is used by the cached v1 conversion path: each OMOP event table is
/// eventized independently into its own bucket directory. The corresponding
/// bucket files are then merged before sorting/writing so one subject is never
/// split across output shards.
pub fn finalize_bucket_dirs_to_meds(bucket_dirs: &[PathBuf], num_buckets: usize, output_dir: impl AsRef<Path>, splits: &SubjectSplits) -> anyhow::Result<Vec<PathBuf>> {
    let output_dir = output_dir.as_ref();
    for split in [SplitName::Train, SplitName::Tuning, SplitName::HeldOut] {
        fs::create_dir_all(output_dir.join("data").join(split.data_dir()))?;
    }

    let mut written = Vec::new();
    for bucket_idx in 0..num_buckets {
        let mut events: Vec<MedsEvent> = Vec::new();
        for dir in bucket_dirs {
            let path = dir.join(format!("bucket-{bucket_idx:05}.jsonl"));
            if path.exists() {
                events.extend(read_bucket(&path)?);
            }
        }
        if events.is_empty() { continue; }
        events.sort_by(MedsEvent::meds_cmp);
        for split in [SplitName::Train, SplitName::Tuning, SplitName::HeldOut] {
            let subset: Vec<MedsEvent> = events.iter().filter(|e| splits.get(e.subject_id) == split).cloned().collect();
            if subset.is_empty() { continue; }
            let out_path = output_dir.join("data").join(split.data_dir()).join(format!("part-{bucket_idx:05}.parquet"));
            write_events_parquet(&subset, &out_path)?;
            written.push(out_path);
        }
        debug!(bucket_idx, events = events.len(), "merged and wrote bucket");
    }
    info!(files = written.len(), bucket_dirs = bucket_dirs.len(), "finished writing merged MEDS data shards");
    Ok(written)
}

impl EventSink for BucketWriter {
    fn push(&mut self, event: MedsEvent) -> anyhow::Result<()> {
        let idx = bucket_for_subject(event.subject_id, self.writers.len());
        serde_json::to_writer(&mut self.writers[idx], &event)?;
        self.writers[idx].write_all(b"\n")?;
        self.counts[idx] += 1;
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

fn read_bucket(path: &Path) -> anyhow::Result<Vec<MedsEvent>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut events = Vec::new();
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() { continue; }
        events.push(serde_json::from_str::<MedsEvent>(&line)?);
    }
    Ok(events)
}
