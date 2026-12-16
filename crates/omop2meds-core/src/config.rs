use std::fs;
use std::path::{Path, PathBuf};

use chrono::NaiveDate;
use serde::{Deserialize, Serialize};

use crate::{
    parse_compression, ConceptMode, MissingLastVisitPolicy, Omop2MedsError, SplitStrategy,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectConfig {
    pub dataset_name: String,
    pub dataset_version: String,
    #[serde(default = "default_omop_version")]
    pub omop_version: String,
    #[serde(default = "default_meds_version")]
    pub meds_version: String,
}

fn default_omop_version() -> String {
    "5.4".to_string()
}
fn default_meds_version() -> String {
    "0.4.1".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    pub duckdb_path: PathBuf,
    #[serde(default = "default_schema")]
    pub event_schema: String,
    #[serde(default = "default_schema")]
    pub vocab_schema: String,
    #[serde(default)]
    pub table_prefix: String,
    #[serde(default)]
    pub duckdb_encryption_key: Option<String>,
    #[serde(default = "default_attach_alias")]
    pub duckdb_attach_alias: String,
}

fn default_schema() -> String {
    "main".to_string()
}

fn default_attach_alias() -> String {
    "encrypted".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversionConfig {
    #[serde(default)]
    pub concept_mode: ConceptMode,
    #[serde(default)]
    pub include_notes: bool,
    #[serde(default)]
    pub include_era_tables: bool,
    #[serde(default = "default_emit_end_events")]
    pub emit_end_events: bool,
    #[serde(default = "default_num_buckets")]
    pub num_buckets: usize,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_threads")]
    pub threads: usize,
    #[serde(default = "default_true")]
    pub strict: bool,
    #[serde(default = "default_true")]
    pub allow_missing_optional_tables: bool,
    #[serde(default)]
    pub allow_source_value_fallback: bool,
    #[serde(default)]
    pub allow_missing_concepts: bool,
    #[serde(default = "default_progress_every_batches")]
    pub progress_every_batches: u64,
}

fn default_emit_end_events() -> bool {
    true
}
fn default_num_buckets() -> usize {
    512
}
fn default_batch_size() -> usize {
    65_536
}
fn default_threads() -> usize {
    num_cpus::get().max(1)
}
fn default_true() -> bool {
    true
}
fn default_progress_every_batches() -> u64 {
    10
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SplitConfig {
    #[serde(default)]
    pub strategy: SplitStrategy,
    #[serde(default = "default_train_ratio")]
    pub train_ratio: f64,
    #[serde(default = "default_tuning_ratio")]
    pub tuning_ratio: f64,
    #[serde(default = "default_heldout_ratio")]
    pub held_out_ratio: f64,
    #[serde(default = "default_seed")]
    pub seed: u64,
    pub temporal_tuning_start: Option<NaiveDate>,
    pub temporal_held_out_start: Option<NaiveDate>,
    #[serde(default)]
    pub missing_last_visit_policy: MissingLastVisitPolicy,
    #[serde(default)]
    pub subject_splits: Option<PathBuf>,
}

fn default_train_ratio() -> f64 {
    0.70
}
fn default_tuning_ratio() -> f64 {
    0.10
}
fn default_heldout_ratio() -> f64 {
    0.20
}
fn default_seed() -> u64 {
    20260523
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputConfig {
    pub path: PathBuf,
    #[serde(default)]
    pub overwrite: bool,
    #[serde(default = "default_compression")]
    pub compression: String,
    #[serde(default = "default_row_group_size")]
    pub row_group_size: usize,
}

fn default_compression() -> String {
    "zstd".to_string()
}
fn default_row_group_size() -> usize {
    131_072
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheConfig {
    /// Cache directory. When set, `convert-duckdb` materializes/uses the cache by default.
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Rebuild the cache before conversion.
    #[serde(default)]
    pub rebuild: bool,
    /// Number of hash partitions for event tables that contain `person_id`.
    #[serde(default = "default_cache_partitions")]
    pub partitions: usize,
    /// Persist/reuse the derived Rust concept resolver under cache/indexes.
    #[serde(default)]
    pub reuse_concept_index: bool,
}

fn default_cache_partitions() -> usize {
    128
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            dir: None,
            rebuild: false,
            partitions: default_cache_partitions(),
            reuse_concept_index: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConvertConfig {
    pub project: ProjectConfig,
    pub source: SourceConfig,
    #[serde(default)]
    pub conversion: ConversionConfig,
    #[serde(default)]
    pub split: SplitConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    pub output: OutputConfig,
}

impl Default for ConversionConfig {
    fn default() -> Self {
        Self {
            concept_mode: ConceptMode::default(),
            include_notes: false,
            include_era_tables: false,
            emit_end_events: true,
            num_buckets: default_num_buckets(),
            batch_size: default_batch_size(),
            threads: default_threads(),
            strict: true,
            allow_missing_optional_tables: true,
            allow_source_value_fallback: false,
            allow_missing_concepts: false,
            progress_every_batches: default_progress_every_batches(),
        }
    }
}

impl Default for SplitConfig {
    fn default() -> Self {
        Self {
            strategy: SplitStrategy::Random,
            train_ratio: default_train_ratio(),
            tuning_ratio: default_tuning_ratio(),
            held_out_ratio: default_heldout_ratio(),
            seed: default_seed(),
            temporal_tuning_start: None,
            temporal_held_out_start: None,
            missing_last_visit_policy: MissingLastVisitPolicy::Train,
            subject_splits: None,
        }
    }
}

impl ConvertConfig {
    pub fn from_toml(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let text = fs::read_to_string(path.as_ref())?;
        let cfg: Self = toml::from_str(&text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.conversion.num_buckets == 0 {
            return Err(anyhow::anyhow!("conversion.num_buckets must be > 0"));
        }
        if self.conversion.threads == 0 {
            return Err(anyhow::anyhow!("conversion.threads must be > 0"));
        }
        if self.conversion.batch_size == 0 {
            return Err(anyhow::anyhow!("conversion.batch_size must be > 0"));
        }
        if self.output.row_group_size == 0 {
            return Err(anyhow::anyhow!("output.row_group_size must be > 0"));
        }
        if self
            .source
            .duckdb_encryption_key
            .as_deref()
            .is_some_and(str::is_empty)
        {
            return Err(anyhow::anyhow!(
                "source.duckdb_encryption_key must not be empty"
            ));
        }
        if self.source.duckdb_attach_alias.trim().is_empty() {
            return Err(anyhow::anyhow!(
                "source.duckdb_attach_alias must not be empty"
            ));
        }
        parse_compression(&self.output.compression)?;

        let sum = self.split.train_ratio + self.split.tuning_ratio + self.split.held_out_ratio;
        if self.split.train_ratio < 0.0
            || self.split.tuning_ratio < 0.0
            || self.split.held_out_ratio < 0.0
        {
            return Err(Omop2MedsError::InvalidSplitRatios.into());
        }
        if self.split.subject_splits.is_some() {
            if !matches!(self.split.strategy, SplitStrategy::Random) {
                return Err(anyhow::anyhow!(
                    "split.subject_splits cannot be combined with a temporal split strategy"
                ));
            }
        } else if matches!(self.split.strategy, SplitStrategy::Random) {
            if sum <= 0.0 || (sum - 1.0).abs() > 0.0000001 {
                return Err(Omop2MedsError::InvalidSplitRatios.into());
            }
        } else if sum <= 0.0 || sum > 1.0000001 {
            return Err(Omop2MedsError::InvalidSplitRatios.into());
        }
        if self.cache.dir.is_some() && self.cache.partitions == 0 {
            return Err(anyhow::anyhow!("cache.partitions must be > 0"));
        }
        if self.cache.dir.is_some() && !self.source.table_prefix.is_empty() {
            return Err(anyhow::anyhow!(
                "prefixed source tables are not yet supported by the cache path"
            ));
        }
        if matches!(self.split.strategy, SplitStrategy::TemporalLastVisit) {
            let tuning = self.split.temporal_tuning_start.ok_or_else(|| {
                anyhow::anyhow!("temporal_tuning_start is required for temporal split")
            })?;
            let held = self.split.temporal_held_out_start.ok_or_else(|| {
                anyhow::anyhow!("temporal_held_out_start is required for temporal split")
            })?;
            if tuning >= held {
                return Err(Omop2MedsError::InvalidTemporalSplitBoundaries.into());
            }
        }
        Ok(())
    }
}
