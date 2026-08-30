use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{ArrayRef, NullArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use omop2meds_core::{
    duckdb_source_fingerprint, ColumnSpec, Omop2MedsError, OmopBatchSource, OmopTable,
    ParquetWriteSettings, SchemaRole, V01_CACHE_TABLES,
};
use omop2meds_source_duckdb::{DuckDbOpenOptions, DuckDbSource};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

#[derive(Debug, Clone)]
pub struct CacheOptions {
    pub duckdb_path: PathBuf,
    pub event_schema: String,
    pub vocab_schema: String,
    pub duckdb_encryption_key: Option<String>,
    pub duckdb_attach_alias: String,
    pub cache_dir: PathBuf,
    pub refresh: bool,
    pub threads: usize,
    pub partitions: usize,
    pub parquet: ParquetWriteSettings,
    pub batch_size: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheManifest {
    pub event_schema: String,
    pub vocab_schema: String,
    pub partitions: usize,
    /// Canonical DuckDB path used when the cache was built.
    #[serde(default)]
    pub duckdb_path: Option<String>,
    /// Fingerprint of the DuckDB source at cache build time.
    #[serde(default)]
    pub duckdb_fingerprint: Option<String>,
    pub tables: Vec<CachedTableInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedTableInfo {
    pub table: String,
    pub role: SchemaRole,
    pub parquet_files: Vec<String>,
    pub rows: u64,
}

impl CacheManifest {
    pub fn path(cache_dir: &Path) -> PathBuf {
        cache_dir.join("manifest.json")
    }

    pub fn save(&self, cache_dir: &Path) -> anyhow::Result<()> {
        fs::create_dir_all(cache_dir)?;
        fs::write(Self::path(cache_dir), serde_json::to_vec_pretty(self)?)?;
        Ok(())
    }

    pub fn load(cache_dir: &Path) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(&fs::read(Self::path(cache_dir))?)?)
    }

    pub fn validate_for_source(
        &self,
        duckdb_path: &Path,
        event_schema: &str,
        vocab_schema: &str,
        partitions: usize,
    ) -> anyhow::Result<()> {
        if self.event_schema != event_schema {
            anyhow::bail!(
                "cache event_schema mismatch: manifest={} config={event_schema}",
                self.event_schema
            );
        }
        if self.vocab_schema != vocab_schema {
            anyhow::bail!(
                "cache vocab_schema mismatch: manifest={} config={vocab_schema}",
                self.vocab_schema
            );
        }
        if self.partitions != partitions {
            anyhow::bail!(
                "cache partitions mismatch: manifest={} config={partitions}",
                self.partitions
            );
        }
        let fingerprint = duckdb_source_fingerprint(duckdb_path)?;
        if let Some(expected) = &self.duckdb_fingerprint {
            if expected != &fingerprint {
                anyhow::bail!(
                    "cache DuckDB fingerprint mismatch; rebuild the cache with --rebuild-cache"
                );
            }
        }
        if let Some(cached_path) = &self.duckdb_path {
            let current = duckdb_path
                .canonicalize()
                .unwrap_or_else(|_| duckdb_path.to_path_buf());
            if cached_path != &current.to_string_lossy() {
                warn!(
                    cached_path,
                    current = %current.display(),
                    "cache DuckDB path differs from current config; fingerprint still matched"
                );
            }
        }
        Ok(())
    }
}

/// Compatibility wrapper used by the CLI.
pub fn cache_all_from_duckdb(
    duckdb_path: &Path,
    event_schema: &str,
    vocab_schema: &str,
    cache_dir: &Path,
    threads: usize,
    overwrite: bool,
) -> anyhow::Result<CacheManifest> {
    refresh_duckdb_cache(&CacheOptions {
        duckdb_path: duckdb_path.to_path_buf(),
        event_schema: event_schema.to_string(),
        vocab_schema: vocab_schema.to_string(),
        duckdb_encryption_key: None,
        duckdb_attach_alias: "encrypted".to_string(),
        cache_dir: cache_dir.to_path_buf(),
        refresh: overwrite,
        threads,
        partitions: threads.max(1).saturating_mul(4).max(64),
        parquet: ParquetWriteSettings {
            compression: parquet::basic::Compression::ZSTD(Default::default()),
            row_group_size: 131_072,
        },
        batch_size: 65_536,
    })
}

/// Refreshes a DuckDB-backed Parquet table cache.
pub fn refresh_duckdb_cache(opts: &CacheOptions) -> anyhow::Result<CacheManifest> {
    if opts.cache_dir.exists() && opts.refresh {
        fs::remove_dir_all(&opts.cache_dir)?;
    }
    fs::create_dir_all(&opts.cache_dir)?;

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(opts.threads.max(1))
        .build()?;
    let tables: Vec<OmopTable> = V01_CACHE_TABLES.to_vec();
    let infos = pool.install(|| {
        tables
            .par_iter()
            .filter_map(|table| match cache_one_table(opts, *table) {
                Ok(Some(info)) => Some(Ok(info)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            })
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    let fingerprint = duckdb_source_fingerprint(&opts.duckdb_path)?;
    let canonical_path = opts
        .duckdb_path
        .canonicalize()
        .unwrap_or_else(|_| opts.duckdb_path.clone());

    let manifest = CacheManifest {
        event_schema: opts.event_schema.clone(),
        vocab_schema: opts.vocab_schema.clone(),
        partitions: opts.partitions,
        duckdb_path: Some(canonical_path.to_string_lossy().into_owned()),
        duckdb_fingerprint: Some(fingerprint),
        tables: infos,
    };
    manifest.save(&opts.cache_dir)?;
    Ok(manifest)
}

fn duckdb_open_options(opts: &CacheOptions) -> DuckDbOpenOptions {
    DuckDbOpenOptions {
        encryption_key: opts.duckdb_encryption_key.clone(),
        attach_alias: opts.duckdb_attach_alias.clone(),
        table_prefix: String::new(),
    }
}

fn cache_one_table(
    opts: &CacheOptions,
    table: OmopTable,
) -> anyhow::Result<Option<CachedTableInfo>> {
    let source = DuckDbSource::open_with_options(
        &opts.duckdb_path,
        &opts.event_schema,
        &opts.vocab_schema,
        duckdb_open_options(opts),
    )?;
    if !source.table_exists(table)? {
        if table.required_v01() {
            source.require_table(table)?;
        }
        warn!(
            table = table.name(),
            "optional source table missing; not cached"
        );
        return Ok(None);
    }

    let columns = cache_columns_for_table(table);
    let table_dir = opts.cache_dir.join(table.name());
    fs::create_dir_all(&table_dir)?;

    let has_person = source.table_columns(table)?.contains("person_id");
    let shard_count = if has_person {
        opts.partitions.max(1)
    } else {
        1
    };

    let shard_results = (0..shard_count)
        .into_par_iter()
        .map(|shard| -> anyhow::Result<(String, u64)> {
            if shard_count > 1 && (shard == 0 || shard + 1 == shard_count || (shard + 1) % 64 == 0)
            {
                info!(
                    table = table.name(),
                    shard = shard + 1,
                    total = shard_count,
                    "caching shard"
                );
            }
            let source = DuckDbSource::open_with_options(
                &opts.duckdb_path,
                &opts.event_schema,
                &opts.vocab_schema,
                duckdb_open_options(opts),
            )?;
            let parquet_path = table_dir.join(format!("part-{shard:05}.parquet"));
            let filter = if has_person {
                Some(format!("hash(\"person_id\") % {} = {}", shard_count, shard))
            } else {
                None
            };
            let rows = write_duckdb_table_to_parquet(
                &source,
                table,
                &columns,
                filter.as_deref(),
                &parquet_path,
                &opts.parquet,
            )?;
            Ok((relative(&opts.cache_dir, &parquet_path), rows))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    let rows = shard_results.iter().map(|(_, n)| *n).sum();
    let parquet_files = shard_results
        .iter()
        .map(|(p, _)| p.clone())
        .collect::<Vec<_>>();
    info!(
        table = table.name(),
        rows,
        parquet_files = parquet_files.len(),
        "cached table"
    );
    Ok(Some(CachedTableInfo {
        table: table.name().to_string(),
        role: table.role(),
        parquet_files,
        rows,
    }))
}

fn write_duckdb_table_to_parquet(
    source: &DuckDbSource,
    table: OmopTable,
    columns: &[ColumnSpec],
    filter: Option<&str>,
    path: &Path,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<u64> {
    let mut writer: Option<ArrowWriter<File>> = None;
    let mut rows = 0u64;
    let sql = source.projection_sql_with_filter(table, columns, filter)?;
    source.for_each_batch(&sql, |batch: RecordBatch| {
        rows += batch.num_rows() as u64;
        if writer.is_none() {
            let file = File::create(path)?;
            let props = parquet.writer_properties();
            writer = Some(ArrowWriter::try_new(file, batch.schema(), Some(props))?);
        }
        writer.as_mut().unwrap().write(&batch)?;
        Ok(())
    })?;
    if let Some(w) = writer {
        w.close()?;
    } else {
        write_empty_parquet(columns, path, parquet)?;
    }
    Ok(rows)
}

fn write_empty_parquet(
    columns: &[ColumnSpec],
    path: &Path,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    let fields: Vec<Field> = columns
        .iter()
        .map(|c| Field::new(c.name, DataType::Null, true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let arrays: Vec<ArrayRef> = columns
        .iter()
        .map(|_| Arc::new(NullArray::new(0)) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays)?;
    let file = File::create(path)?;
    let props = parquet.writer_properties();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

pub struct CachedTableSource {
    cache_dir: PathBuf,
    manifest: CacheManifest,
    batch_size: usize,
}

pub type CachedOmopSource = CachedTableSource;

impl CachedTableSource {
    pub fn open(cache_dir: impl AsRef<Path>) -> anyhow::Result<Self> {
        Self::open_with_batch_size(cache_dir, 65_536)
    }

    pub fn open_with_batch_size(
        cache_dir: impl AsRef<Path>,
        batch_size: usize,
    ) -> anyhow::Result<Self> {
        let cache_dir = cache_dir.as_ref().to_path_buf();
        let manifest = CacheManifest::load(&cache_dir)?;
        Ok(Self {
            cache_dir,
            manifest,
            batch_size: batch_size.max(1),
        })
    }

    pub fn open_with_batch_size_and_read_mode(
        cache_dir: impl AsRef<Path>,
        batch_size: usize,
    ) -> anyhow::Result<Self> {
        let cache_dir = cache_dir.as_ref().to_path_buf();
        let manifest = CacheManifest::load(&cache_dir)?;
        Ok(Self {
            cache_dir,
            manifest,
            batch_size: batch_size.max(1),
        })
    }

    fn table_info(&self, table: OmopTable) -> Option<&CachedTableInfo> {
        self.manifest
            .tables
            .iter()
            .find(|t| t.table == table.name())
    }
}

impl OmopBatchSource for CachedTableSource {
    fn table_exists(&self, table: OmopTable) -> anyhow::Result<bool> {
        Ok(self.table_info(table).is_some())
    }

    fn row_count(&self, table: OmopTable) -> anyhow::Result<u64> {
        Ok(self.table_info(table).map(|t| t.rows).unwrap_or(0))
    }

    fn require_table(&self, table: OmopTable) -> anyhow::Result<()> {
        if !self.table_exists(table)? {
            return Err(Omop2MedsError::MissingRequiredTable {
                schema: "cache".into(),
                table: table.name().into(),
            }
            .into());
        }
        Ok(())
    }

    fn inspect_v1(&self) -> anyhow::Result<Vec<String>> {
        Ok(self
            .manifest
            .tables
            .iter()
            .map(|t| {
                format!(
                    "cache.{:<24} rows={} parquet_files={}",
                    t.table,
                    t.rows,
                    t.parquet_files.len()
                )
            })
            .collect())
    }

    fn for_each_table_batch(
        &self,
        table: OmopTable,
        _columns: &[ColumnSpec],
        _filter: Option<&str>,
        f: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<u64> {
        let info = self
            .table_info(table)
            .ok_or_else(|| Omop2MedsError::MissingRequiredTable {
                schema: "cache".into(),
                table: table.name().into(),
            })?;
        let mut rows = 0u64;
        for rel in &info.parquet_files {
            let path = self.cache_dir.join(rel);
            let file = File::open(&path)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            let reader = builder.with_batch_size(self.batch_size).build()?;
            for batch in reader {
                let batch = batch?;
                rows += batch.num_rows() as u64;
                f(batch)?;
            }
        }
        Ok(rows)
    }
}

pub fn scan_cache_counts(cache_dir: &Path) -> anyhow::Result<BTreeMap<String, u64>> {
    let src = CachedTableSource::open(cache_dir)?;
    let mut out = BTreeMap::new();
    for t in &src.manifest.tables {
        let table = table_from_name(&t.table)
            .ok_or_else(|| anyhow::anyhow!("unknown table in cache manifest: {}", t.table))?;
        out.insert(t.table.clone(), src.row_count(table)?);
    }
    Ok(out)
}

fn table_from_name(name: &str) -> Option<OmopTable> {
    V01_CACHE_TABLES.iter().copied().find(|t| t.name() == name)
}

fn relative(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

pub fn cache_columns_for_table(table: OmopTable) -> Vec<ColumnSpec> {
    match table {
        OmopTable::Concept => vec![
            ColumnSpec::required("concept_id"),
            ColumnSpec::optional("concept_name"),
            ColumnSpec::optional("domain_id"),
            ColumnSpec::optional("vocabulary_id"),
            ColumnSpec::optional("concept_class_id"),
            ColumnSpec::optional("standard_concept"),
            ColumnSpec::optional("concept_code"),
            ColumnSpec::optional("invalid_reason"),
        ],
        OmopTable::ConceptRelationship => vec![
            ColumnSpec::required("concept_id_1"),
            ColumnSpec::required("concept_id_2"),
            ColumnSpec::required("relationship_id"),
            ColumnSpec::optional("invalid_reason"),
        ],
        OmopTable::Vocabulary => vec![
            ColumnSpec::optional("vocabulary_id"),
            ColumnSpec::optional("vocabulary_name"),
            ColumnSpec::optional("vocabulary_reference"),
            ColumnSpec::optional("vocabulary_version"),
            ColumnSpec::optional("vocabulary_concept_id"),
        ],
        OmopTable::Person => vec![
            ColumnSpec::required("person_id"),
            ColumnSpec::optional("birth_datetime"),
            ColumnSpec::optional("year_of_birth"),
            ColumnSpec::optional("month_of_birth"),
            ColumnSpec::optional("day_of_birth"),
            ColumnSpec::optional("gender_concept_id"),
            ColumnSpec::optional("race_concept_id"),
            ColumnSpec::optional("ethnicity_concept_id"),
        ],
        OmopTable::VisitOccurrence => vec![
            ColumnSpec::required("person_id"),
            ColumnSpec::optional("visit_occurrence_id"),
            ColumnSpec::optional("visit_concept_id"),
            ColumnSpec::optional("visit_source_concept_id"),
            ColumnSpec::optional("visit_start_datetime"),
            ColumnSpec::optional("visit_start_date"),
            ColumnSpec::optional("visit_end_datetime"),
            ColumnSpec::optional("visit_end_date"),
        ],
        OmopTable::Death => vec![
            ColumnSpec::required("person_id"),
            ColumnSpec::optional("death_datetime"),
            ColumnSpec::optional("death_date"),
        ],
        OmopTable::ObservationPeriod => vec![
            ColumnSpec::required("person_id"),
            ColumnSpec::optional("observation_period_start_date"),
            ColumnSpec::optional("observation_period_end_date"),
        ],
        OmopTable::ConditionOccurrence => start_end_cols(
            "condition_occurrence_id",
            "condition_concept_id",
            "condition_source_concept_id",
            "condition_start_datetime",
            "condition_start_date",
            "condition_end_datetime",
            "condition_end_date",
        ),
        OmopTable::DrugExposure => start_end_cols(
            "drug_exposure_id",
            "drug_concept_id",
            "drug_source_concept_id",
            "drug_exposure_start_datetime",
            "drug_exposure_start_date",
            "drug_exposure_end_datetime",
            "drug_exposure_end_date",
        ),
        OmopTable::DeviceExposure => start_end_cols(
            "device_exposure_id",
            "device_concept_id",
            "device_source_concept_id",
            "device_exposure_start_datetime",
            "device_exposure_start_date",
            "device_exposure_end_datetime",
            "device_exposure_end_date",
        ),
        OmopTable::ProcedureOccurrence => instant_cols(
            "procedure_occurrence_id",
            "procedure_concept_id",
            "procedure_source_concept_id",
            "procedure_datetime",
            "procedure_date",
            Some("quantity"),
        ),
        OmopTable::Specimen => instant_cols(
            "specimen_id",
            "specimen_concept_id",
            "specimen_source_concept_id",
            "specimen_datetime",
            "specimen_date",
            Some("quantity"),
        ),
        OmopTable::Measurement => value_cols(
            "measurement_id",
            "measurement_concept_id",
            "measurement_source_concept_id",
            "measurement_datetime",
            "measurement_date",
        ),
        OmopTable::Observation => value_cols(
            "observation_id",
            "observation_concept_id",
            "observation_source_concept_id",
            "observation_datetime",
            "observation_date",
        ),
        _ => vec![],
    }
}

fn start_end_cols(
    id: &'static str,
    mapped: &'static str,
    source: &'static str,
    st_dt: &'static str,
    st_d: &'static str,
    en_dt: &'static str,
    en_d: &'static str,
) -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::required("person_id"),
        ColumnSpec::optional(id),
        ColumnSpec::optional(mapped),
        ColumnSpec::optional(source),
        ColumnSpec::optional("visit_occurrence_id"),
        ColumnSpec::optional(st_dt),
        ColumnSpec::optional(st_d),
        ColumnSpec::optional(en_dt),
        ColumnSpec::optional(en_d),
    ]
}
fn instant_cols(
    id: &'static str,
    mapped: &'static str,
    source: &'static str,
    dt: &'static str,
    d: &'static str,
    numeric: Option<&'static str>,
) -> Vec<ColumnSpec> {
    let mut v = vec![
        ColumnSpec::required("person_id"),
        ColumnSpec::optional(id),
        ColumnSpec::optional(mapped),
        ColumnSpec::optional(source),
        ColumnSpec::optional("visit_occurrence_id"),
        ColumnSpec::optional(dt),
        ColumnSpec::optional(d),
    ];
    if let Some(c) = numeric {
        v.push(ColumnSpec::optional(c));
    }
    v
}
fn value_cols(
    id: &'static str,
    mapped: &'static str,
    source: &'static str,
    dt: &'static str,
    d: &'static str,
) -> Vec<ColumnSpec> {
    vec![
        ColumnSpec::required("person_id"),
        ColumnSpec::optional(id),
        ColumnSpec::optional(mapped),
        ColumnSpec::optional(source),
        ColumnSpec::optional("value_as_number"),
        ColumnSpec::optional("value_as_string"),
        ColumnSpec::optional("value_as_concept_id"),
        ColumnSpec::optional("unit_concept_id"),
        ColumnSpec::optional("visit_occurrence_id"),
        ColumnSpec::optional(dt),
        ColumnSpec::optional(d),
    ]
}
