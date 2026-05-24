use std::cmp::Ordering;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ConceptMode {
    Mapped,
    Source,
    MappedWithSourceFallback,
}

impl Default for ConceptMode {
    fn default() -> Self {
        Self::MappedWithSourceFallback
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash)]
#[serde(rename_all = "snake_case")]
pub enum SplitName {
    Train,
    Tuning,
    HeldOut,
}

impl SplitName {
    pub fn as_str(self) -> &'static str {
        match self {
            SplitName::Train => "train",
            SplitName::Tuning => "tuning",
            SplitName::HeldOut => "held_out",
        }
    }

    pub fn data_dir(self) -> &'static str {
        self.as_str()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SplitStrategy {
    Random,
    TemporalLastVisit,
}

impl Default for SplitStrategy {
    fn default() -> Self {
        Self::Random
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MissingLastVisitPolicy {
    Train,
    Exclude,
    Error,
    UseLastEventTime,
}

impl Default for MissingLastVisitPolicy {
    fn default() -> Self {
        Self::Train
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MedsEvent {
    pub subject_id: i64,
    /// Timestamp in microseconds since Unix epoch. `None` represents static MEDS events.
    pub time_us: Option<i64>,
    pub code: String,
    pub numeric_value: Option<f32>,
    pub text_value: Option<String>,
    pub table_name: Option<String>,
    pub source_id: Option<i64>,
    pub visit_occurrence_id: Option<i64>,
    pub unit_concept_id: Option<i64>,
    pub value_as_concept_id: Option<i64>,
    pub event_rank: i16,
}

impl MedsEvent {
    pub fn new(subject_id: i64, time_us: Option<i64>, code: impl Into<String>, event_rank: i16) -> Self {
        Self {
            subject_id,
            time_us,
            code: code.into(),
            numeric_value: None,
            text_value: None,
            table_name: None,
            source_id: None,
            visit_occurrence_id: None,
            unit_concept_id: None,
            value_as_concept_id: None,
            event_rank,
        }
    }

    pub fn with_table(mut self, table: &'static str) -> Self {
        self.table_name = Some(table.to_string());
        self
    }

    pub fn meds_cmp(a: &Self, b: &Self) -> Ordering {
        a.subject_id
            .cmp(&b.subject_id)
            // false (null/static) sorts before true (timed)
            .then_with(|| a.time_us.is_some().cmp(&b.time_us.is_some()))
            .then_with(|| a.time_us.cmp(&b.time_us))
            .then_with(|| a.event_rank.cmp(&b.event_rank))
            .then_with(|| a.code.cmp(&b.code))
            .then_with(|| a.source_id.cmp(&b.source_id))
    }
}

pub trait EventSink {
    fn push(&mut self, event: MedsEvent) -> anyhow::Result<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Paths {
    pub output: PathBuf,
    pub work_dir: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CacheFormat {
    Parquet,
    Vortex,
}

impl Default for CacheFormat {
    fn default() -> Self { Self::Vortex }
}

impl CacheFormat {
    pub fn extension(self) -> &'static str {
        match self {
            CacheFormat::Parquet => "parquet",
            CacheFormat::Vortex => "vortex",
        }
    }
}
