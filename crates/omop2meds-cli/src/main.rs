use arrow::array::Array;
use clap::{Args, Parser, Subcommand, ValueEnum};
use omop2meds_cache::{refresh_duckdb_cache, CacheManifest, CacheOptions, CachedOmopSource};
use omop2meds_concepts::{CodeMetadataBuilder, ConceptResolver};
use omop2meds_core::{
    build_subject_splits, CacheConfig, ConceptMode, ConversionConfig, ConversionReport,
    ConvertConfig, MissingLastVisitPolicy, Omop2MedsError, OmopBatchSource, OutputConfig,
    ParquetWriteSettings, ProjectConfig, SourceConfig, SplitConfig, SplitStrategy,
};
use omop2meds_eventize::{event_tables_v1, process_all, process_table, EventizeContext};
use omop2meds_meds::{
    finalize_bucket_dirs_to_meds, print_conversion_summary, write_code_metadata,
    write_conversion_report, write_dataset_json, write_subject_splits, BucketWriter,
};
use omop2meds_source_duckdb::{DuckDbOpenOptions, DuckDbSource};
use rayon::prelude::*;
use std::fs;
use std::path::{Path, PathBuf};
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(
    name = "omop2meds",
    version,
    about = "Rust-native OMOP CDM to MEDS converter"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    ConvertDuckdb(ConvertDuckdbArgs),
    CacheDuckdb(CacheDuckdbArgs),
    InspectDuckdb(InspectDuckdbArgs),
    InspectCache(InspectCacheArgs),
    Validate(ValidateArgs),
}

#[derive(Debug, Args)]
struct ConvertDuckdbArgs {
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    duckdb: Option<PathBuf>,
    #[arg(long)]
    duckdb_env: Option<String>,
    #[arg(long)]
    duckdb_encryption_key: Option<String>,
    #[arg(long)]
    duckdb_encryption_key_env: Option<String>,
    #[arg(long, default_value = "encrypted")]
    duckdb_attach_alias: String,
    #[arg(long, default_value = "main")]
    event_schema: String,
    #[arg(long)]
    vocab_schema: Option<String>,
    #[arg(long, default_value = "")]
    table_prefix: String,
    #[arg(long)]
    dataset_name: Option<String>,
    #[arg(long)]
    dataset_version: Option<String>,
    #[arg(long, default_value = "5.4")]
    omop_version: String,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "mapped-with-source-fallback")]
    concept_mode: ConceptModeArg,
    #[arg(long, value_enum, default_value = "random")]
    split_strategy: SplitStrategyArg,
    #[arg(long)]
    subject_splits: Option<PathBuf>,
    #[arg(long)]
    temporal_tuning_start: Option<chrono::NaiveDate>,
    #[arg(long)]
    temporal_held_out_start: Option<chrono::NaiveDate>,
    #[arg(long, default_value_t = 0.70)]
    train_ratio: f64,
    #[arg(long, default_value_t = 0.10)]
    tuning_ratio: f64,
    #[arg(long, default_value_t = 0.20)]
    held_out_ratio: f64,
    #[arg(long, default_value_t = 20260523)]
    seed: u64,
    #[arg(long, default_value_t = 512)]
    buckets: usize,
    #[arg(long, default_value_t = num_cpus::get())]
    threads: usize,
    #[arg(long)]
    overwrite: bool,
    #[arg(long)]
    cache_dir: Option<PathBuf>,
    #[arg(long)]
    rebuild_cache: bool,
    #[arg(long, default_value_t = 128)]
    cache_partitions: usize,
    #[arg(long)]
    reuse_concept_index: bool,
    #[arg(long, default_value_t = true)]
    emit_end_events: bool,
    #[arg(long, default_value_t = true)]
    allow_missing_optional_tables: bool,
    #[arg(long, value_enum, default_value = "train")]
    missing_last_visit_policy: MissingLastVisitPolicyArg,
    #[arg(long, default_value_t = 10)]
    progress_every_batches: u64,
}

#[derive(Debug, Args)]
struct CacheDuckdbArgs {
    #[arg(long)]
    duckdb: Option<PathBuf>,
    #[arg(long)]
    duckdb_env: Option<String>,
    #[arg(long)]
    duckdb_encryption_key: Option<String>,
    #[arg(long)]
    duckdb_encryption_key_env: Option<String>,
    #[arg(long, default_value = "encrypted")]
    duckdb_attach_alias: String,
    #[arg(long, default_value = "main")]
    event_schema: String,
    #[arg(long)]
    vocab_schema: Option<String>,
    #[arg(long)]
    cache_dir: PathBuf,
    #[arg(long, default_value_t = num_cpus::get())]
    threads: usize,
    #[arg(long, default_value_t = 128)]
    partitions: usize,
    #[arg(long)]
    overwrite: bool,
    #[arg(long, default_value = "zstd")]
    compression: String,
    #[arg(long, default_value_t = 131_072)]
    row_group_size: usize,
    #[arg(long, default_value_t = 65_536)]
    batch_size: usize,
}

#[derive(Debug, Args)]
struct InspectDuckdbArgs {
    #[arg(long)]
    duckdb: Option<PathBuf>,
    #[arg(long)]
    duckdb_env: Option<String>,
    #[arg(long)]
    duckdb_encryption_key: Option<String>,
    #[arg(long)]
    duckdb_encryption_key_env: Option<String>,
    #[arg(long, default_value = "encrypted")]
    duckdb_attach_alias: String,
    #[arg(long, default_value = "main")]
    event_schema: String,
    #[arg(long)]
    vocab_schema: Option<String>,
}

#[derive(Debug, Args)]
struct InspectCacheArgs {
    #[arg(long)]
    cache_dir: PathBuf,
}

#[derive(Debug, Args)]
struct ValidateArgs {
    #[arg(long)]
    meds: PathBuf,
    #[arg(long)]
    strict: bool,
}

#[derive(Clone, Debug, ValueEnum)]
enum ConceptModeArg {
    Mapped,
    Source,
    MappedWithSourceFallback,
}
impl From<ConceptModeArg> for ConceptMode {
    fn from(v: ConceptModeArg) -> Self {
        match v {
            ConceptModeArg::Mapped => ConceptMode::Mapped,
            ConceptModeArg::Source => ConceptMode::Source,
            ConceptModeArg::MappedWithSourceFallback => ConceptMode::MappedWithSourceFallback,
        }
    }
}

#[derive(Clone, Debug, ValueEnum)]
enum SplitStrategyArg {
    Random,
    TemporalLastVisit,
}
impl From<SplitStrategyArg> for SplitStrategy {
    fn from(v: SplitStrategyArg) -> Self {
        match v {
            SplitStrategyArg::Random => SplitStrategy::Random,
            SplitStrategyArg::TemporalLastVisit => SplitStrategy::TemporalLastVisit,
        }
    }
}

#[derive(Clone, Debug, ValueEnum)]
enum MissingLastVisitPolicyArg {
    Train,
    Exclude,
    Error,
    UseLastEventTime,
}
impl From<MissingLastVisitPolicyArg> for MissingLastVisitPolicy {
    fn from(v: MissingLastVisitPolicyArg) -> Self {
        match v {
            MissingLastVisitPolicyArg::Train => MissingLastVisitPolicy::Train,
            MissingLastVisitPolicyArg::Exclude => MissingLastVisitPolicy::Exclude,
            MissingLastVisitPolicyArg::Error => MissingLastVisitPolicy::Error,
            MissingLastVisitPolicyArg::UseLastEventTime => MissingLastVisitPolicy::UseLastEventTime,
        }
    }
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    match cli.command {
        Command::ConvertDuckdb(args) => convert_duckdb(args),
        Command::CacheDuckdb(args) => cache_duckdb(args),
        Command::InspectDuckdb(args) => inspect_duckdb(args),
        Command::InspectCache(args) => inspect_cache(args),
        Command::Validate(args) => validate(args),
    }
}

fn resolve_duckdb_path(path: Option<&PathBuf>, env_name: Option<&str>) -> anyhow::Result<PathBuf> {
    match (path, env_name) {
        (Some(_), Some(_)) => anyhow::bail!("provide only one of --duckdb or --duckdb-env"),
        (Some(path), None) => Ok(path.clone()),
        (None, Some(name)) => std::env::var_os(name)
            .map(PathBuf::from)
            .ok_or_else(|| anyhow::anyhow!("environment variable {name} is not set")),
        (None, None) => {
            anyhow::bail!("--duckdb or --duckdb-env is required unless --config is used")
        }
    }
}

fn resolve_duckdb_encryption_key(
    key: Option<&str>,
    env_name: Option<&str>,
) -> anyhow::Result<Option<String>> {
    match (key, env_name) {
        (Some(_), Some(_)) => anyhow::bail!(
            "provide only one of --duckdb-encryption-key or --duckdb-encryption-key-env"
        ),
        (Some(key), None) => Ok(Some(key.to_string())),
        (None, Some(name)) => std::env::var(name)
            .map(Some)
            .map_err(|_| anyhow::anyhow!("environment variable {name} is not set")),
        (None, None) => Ok(None),
    }
}

fn cfg_from_args(args: &ConvertDuckdbArgs) -> anyhow::Result<ConvertConfig> {
    let mut cfg = if let Some(path) = &args.config {
        ConvertConfig::from_toml(path)?
    } else {
        build_cfg_from_cli(args)?
    };
    apply_cli_overrides(&mut cfg, args)?;
    cfg.validate()?;
    Ok(cfg)
}

fn build_cfg_from_cli(args: &ConvertDuckdbArgs) -> anyhow::Result<ConvertConfig> {
    let duckdb = resolve_duckdb_path(args.duckdb.as_ref(), args.duckdb_env.as_deref())?;
    let out = args
        .out
        .clone()
        .ok_or_else(|| anyhow::anyhow!("--out is required unless --config is used"))?;
    let dataset_name = args
        .dataset_name
        .clone()
        .unwrap_or_else(|| "omop_dataset".to_string());
    let dataset_version = args
        .dataset_version
        .clone()
        .unwrap_or_else(|| "unknown".to_string());
    let vocab_schema = args
        .vocab_schema
        .clone()
        .unwrap_or_else(|| args.event_schema.clone());
    Ok(ConvertConfig {
        project: ProjectConfig {
            dataset_name,
            dataset_version,
            omop_version: args.omop_version.clone(),
            meds_version: "0.3.3".to_string(),
        },
        source: SourceConfig {
            duckdb_path: duckdb,
            event_schema: args.event_schema.clone(),
            vocab_schema,
            table_prefix: args.table_prefix.clone(),
            duckdb_encryption_key: resolve_duckdb_encryption_key(
                args.duckdb_encryption_key.as_deref(),
                args.duckdb_encryption_key_env.as_deref(),
            )?,
            duckdb_attach_alias: args.duckdb_attach_alias.clone(),
        },
        conversion: ConversionConfig {
            concept_mode: args.concept_mode.clone().into(),
            num_buckets: args.buckets,
            threads: args.threads,
            emit_end_events: args.emit_end_events,
            allow_missing_optional_tables: args.allow_missing_optional_tables,
            progress_every_batches: args.progress_every_batches,
            ..ConversionConfig::default()
        },
        split: SplitConfig {
            strategy: args.split_strategy.clone().into(),
            train_ratio: args.train_ratio,
            tuning_ratio: args.tuning_ratio,
            held_out_ratio: args.held_out_ratio,
            seed: args.seed,
            temporal_tuning_start: args.temporal_tuning_start,
            temporal_held_out_start: args.temporal_held_out_start,
            missing_last_visit_policy: args.missing_last_visit_policy.clone().into(),
            subject_splits: args.subject_splits.clone(),
        },
        cache: CacheConfig {
            dir: args.cache_dir.clone(),
            rebuild: args.rebuild_cache,
            partitions: args.cache_partitions,
            reuse_concept_index: args.reuse_concept_index,
        },
        output: OutputConfig {
            path: out,
            overwrite: args.overwrite,
            compression: "zstd".to_string(),
            row_group_size: 131_072,
        },
    })
}

fn apply_cli_overrides(cfg: &mut ConvertConfig, args: &ConvertDuckdbArgs) -> anyhow::Result<()> {
    if args.overwrite {
        cfg.output.overwrite = true;
    }
    if args.rebuild_cache {
        cfg.cache.rebuild = true;
    }
    if args.duckdb.is_some() || args.duckdb_env.is_some() {
        cfg.source.duckdb_path =
            resolve_duckdb_path(args.duckdb.as_ref(), args.duckdb_env.as_deref())?;
    }
    if args.duckdb_encryption_key.is_some() || args.duckdb_encryption_key_env.is_some() {
        cfg.source.duckdb_encryption_key = resolve_duckdb_encryption_key(
            args.duckdb_encryption_key.as_deref(),
            args.duckdb_encryption_key_env.as_deref(),
        )?;
        cfg.source.duckdb_attach_alias = args.duckdb_attach_alias.clone();
    }
    if let Some(out) = &args.out {
        cfg.output.path = out.clone();
    }
    if let Some(cache_dir) = &args.cache_dir {
        cfg.cache.dir = Some(cache_dir.clone());
    }
    if !args.table_prefix.is_empty() {
        cfg.source.table_prefix = args.table_prefix.clone();
    }
    if let Some(subject_splits) = &args.subject_splits {
        cfg.split.subject_splits = Some(subject_splits.clone());
    }
    if args.config.is_none() {
        return Ok(());
    }
    if let Some(vocab_schema) = &args.vocab_schema {
        cfg.source.vocab_schema = vocab_schema.clone();
    }
    if let Some(dataset_name) = &args.dataset_name {
        cfg.project.dataset_name = dataset_name.clone();
    }
    if let Some(dataset_version) = &args.dataset_version {
        cfg.project.dataset_version = dataset_version.clone();
    }
    Ok(())
}

fn cache_options_from_cfg(cfg: &ConvertConfig, refresh: bool) -> anyhow::Result<CacheOptions> {
    Ok(CacheOptions {
        duckdb_path: cfg.source.duckdb_path.clone(),
        event_schema: cfg.source.event_schema.clone(),
        vocab_schema: cfg.source.vocab_schema.clone(),
        duckdb_encryption_key: cfg.source.duckdb_encryption_key.clone(),
        duckdb_attach_alias: cfg.source.duckdb_attach_alias.clone(),
        cache_dir: cfg.cache.dir.clone().expect("cache dir required"),
        refresh,
        threads: cfg.conversion.threads,
        partitions: cfg.cache.partitions,
        parquet: ParquetWriteSettings::from_output(&cfg.output)?,
        batch_size: cfg.conversion.batch_size,
    })
}

fn duckdb_open_options_from_source(source: &SourceConfig) -> DuckDbOpenOptions {
    let mut options = duckdb_open_options(
        source.duckdb_encryption_key.clone(),
        source.duckdb_attach_alias.clone(),
    );
    options.table_prefix = source.table_prefix.clone();
    options
}

fn duckdb_open_options(encryption_key: Option<String>, attach_alias: String) -> DuckDbOpenOptions {
    DuckDbOpenOptions {
        encryption_key,
        attach_alias,
        table_prefix: String::new(),
    }
}

fn convert_duckdb(args: ConvertDuckdbArgs) -> anyhow::Result<()> {
    let cfg = cfg_from_args(&args)?;
    let parquet = ParquetWriteSettings::from_output(&cfg.output)?;
    rayon::ThreadPoolBuilder::new()
        .num_threads(cfg.conversion.threads)
        .build_global()
        .ok();

    if cfg.output.path.exists() {
        if cfg.output.overwrite {
            fs::remove_dir_all(&cfg.output.path)?;
        } else {
            return Err(Omop2MedsError::OutputExists(cfg.output.path.display().to_string()).into());
        }
    }
    fs::create_dir_all(&cfg.output.path)?;
    let work_dir = cfg.output.path.join(".omop2meds_work");
    fs::create_dir_all(&work_dir)?;

    let duck = DuckDbSource::open_with_options(
        &cfg.source.duckdb_path,
        &cfg.source.event_schema,
        &cfg.source.vocab_schema,
        duckdb_open_options_from_source(&cfg.source),
    )?;
    for line in duck.inspect_v1()? {
        info!(%line);
    }
    warn_if_temporal_split_outside_visits(&duck, &cfg)?;

    let cache_dir = cfg.cache.dir.clone();
    if let Some(cache_dir) = &cache_dir {
        let manifest_path = CacheManifest::path(cache_dir);
        if !cfg.cache.rebuild && manifest_path.exists() {
            let manifest = CacheManifest::load(cache_dir)?;
            manifest.validate_for_source(
                &cfg.source.duckdb_path,
                &cfg.source.event_schema,
                &cfg.source.vocab_schema,
                cfg.cache.partitions,
            )?;
            info!(cache_dir = %cache_dir.display(), "reusing existing cache");
        } else {
            info!(cache_dir = %cache_dir.display(), "materializing DuckDB tables into Parquet cache");
            refresh_duckdb_cache(&cache_options_from_cfg(&cfg, true)?)?;
        }
    }

    if let Some(cache_dir) = cache_dir.as_ref() {
        return convert_from_cache_parallel(cache_dir, &cfg, &work_dir, &parquet);
    }

    convert_from_source(&duck, &cfg, &work_dir, &parquet)
}

fn convert_from_source(
    source: &dyn OmopBatchSource,
    cfg: &ConvertConfig,
    work_dir: &Path,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    info!(using_cache = false, "building subject splits");
    let splits = build_subject_splits(source, cfg)?;
    info!(subjects = splits.len(), "built subject splits");

    let resolver = ConceptResolver::from_source(source)?;
    let mut report = ConversionReport::new(
        cfg.project.dataset_name.clone(),
        cfg.project.dataset_version.clone(),
        cfg.project.omop_version.clone(),
        cfg.source.event_schema.clone(),
        cfg.source.vocab_schema.clone(),
    );
    let mut code_metadata = CodeMetadataBuilder::new();
    let mut bucket_writer =
        BucketWriter::new(work_dir, cfg.conversion.num_buckets, parquet.clone())?;
    {
        let mut ctx = EventizeContext {
            cfg,
            resolver: &resolver,
            code_metadata: &mut code_metadata,
            report: &mut report,
            progress: None,
        };
        process_all(source, &mut ctx, &mut bucket_writer)?;
    }

    bucket_writer.finalize_to_meds(&cfg.output.path, &splits)?;
    write_dataset_json(cfg, &cfg.output.path)?;
    write_subject_splits(&splits, &cfg.output.path, parquet)?;
    write_code_metadata(&code_metadata.rows(), &cfg.output.path, parquet)?;
    report.finish();
    write_conversion_report(&report, &cfg.output.path)?;
    print_conversion_summary(&report);
    if let Err(err) = fs::remove_dir_all(work_dir) {
        warn!(?err, "failed to remove work dir");
    }
    info!(output = %cfg.output.path.display(), "conversion complete");
    Ok(())
}

fn convert_from_cache_parallel(
    cache_dir: &Path,
    cfg: &ConvertConfig,
    work_dir: &Path,
    parquet: &ParquetWriteSettings,
) -> anyhow::Result<()> {
    let cached = CachedOmopSource::open_with_batch_size(cache_dir, cfg.conversion.batch_size)?;
    for line in cached.inspect_v1()? {
        info!(%line);
    }
    info!(using_cache = true, cache_dir = %cache_dir.display(), "building subject splits from cached source");
    let splits = build_subject_splits(&cached, cfg)?;
    info!(subjects = splits.len(), "built subject splits");

    let index_path = cache_dir.join("indexes").join("concept_resolver.bin");
    let concept_rows = cached
        .row_count(omop2meds_core::OmopTable::Concept)
        .unwrap_or(0);
    let relationship_rows = cached
        .row_count(omop2meds_core::OmopTable::ConceptRelationship)
        .unwrap_or(0);
    let resolver = if cfg.cache.reuse_concept_index && index_path.exists() {
        match ConceptResolver::load_index_with_metadata(
            &index_path,
            &cfg.source.vocab_schema,
            concept_rows,
            relationship_rows,
        ) {
            Ok((resolver, _)) => resolver,
            Err(e) => {
                warn!(?e, "concept index cache invalid; rebuilding");
                let r = ConceptResolver::from_source(&cached)?;
                r.save_index_with_metadata(
                    &index_path,
                    &cfg.source.vocab_schema,
                    concept_rows,
                    relationship_rows,
                )?;
                r
            }
        }
    } else {
        let r = ConceptResolver::from_source(&cached)?;
        if cfg.cache.reuse_concept_index {
            r.save_index_with_metadata(
                &index_path,
                &cfg.source.vocab_schema,
                concept_rows,
                relationship_rows,
            )?;
        }
        r
    };

    let results: Vec<anyhow::Result<(PathBuf, ConversionReport, CodeMetadataBuilder)>> =
        event_tables_v1()
            .par_iter()
            .map(|table| {
                let local_source =
                    CachedOmopSource::open_with_batch_size(cache_dir, cfg.conversion.batch_size)?;
                let table_work = work_dir.join(format!("table-{}", table.name()));
                fs::create_dir_all(&table_work)?;
                let mut writer =
                    BucketWriter::new(&table_work, cfg.conversion.num_buckets, parquet.clone())?;
                let mut local_report = ConversionReport::new(
                    cfg.project.dataset_name.clone(),
                    cfg.project.dataset_version.clone(),
                    cfg.project.omop_version.clone(),
                    cfg.source.event_schema.clone(),
                    cfg.source.vocab_schema.clone(),
                );
                local_report.source_kind = "cache".to_string();
                local_report
                    .messages
                    .push(format!("eventized table {} from cache", table.name()));
                let mut local_codes = CodeMetadataBuilder::new();
                {
                    let mut ctx = EventizeContext {
                        cfg,
                        resolver: &resolver,
                        code_metadata: &mut local_codes,
                        report: &mut local_report,
                        progress: None,
                    };
                    process_table(&local_source, *table, &mut ctx, &mut writer)?;
                }
                writer.flush()?;
                let bucket_dir = writer.bucket_dir().to_path_buf();
                drop(writer);
                Ok((bucket_dir, local_report, local_codes))
            })
            .collect();

    let mut report = ConversionReport::new(
        cfg.project.dataset_name.clone(),
        cfg.project.dataset_version.clone(),
        cfg.project.omop_version.clone(),
        cfg.source.event_schema.clone(),
        cfg.source.vocab_schema.clone(),
    );
    report.source_kind = "cache".to_string();
    report
        .messages
        .push("eventization used table-parallel cached OMOP tables".to_string());
    let mut code_metadata = CodeMetadataBuilder::new();
    let mut bucket_dirs = Vec::new();
    for result in results {
        let (bucket_dir, local_report, local_codes) = result?;
        bucket_dirs.push(bucket_dir);
        report.merge_from(local_report);
        code_metadata.merge(local_codes);
    }
    code_metadata.observe_synthetic("MEDS_BIRTH", "MEDS birth event", &mut report);
    code_metadata.observe_synthetic("MEDS_DEATH", "MEDS death event", &mut report);
    code_metadata.observe_synthetic(
        "OBSERVATION_PERIOD//start",
        "Observation period start",
        &mut report,
    );
    code_metadata.observe_synthetic(
        "OBSERVATION_PERIOD//end",
        "Observation period end",
        &mut report,
    );

    finalize_bucket_dirs_to_meds(
        &bucket_dirs,
        cfg.conversion.num_buckets,
        &cfg.output.path,
        &splits,
        parquet,
    )?;
    write_dataset_json(cfg, &cfg.output.path)?;
    write_subject_splits(&splits, &cfg.output.path, parquet)?;
    write_code_metadata(&code_metadata.rows(), &cfg.output.path, parquet)?;
    report.finish();
    write_conversion_report(&report, &cfg.output.path)?;
    print_conversion_summary(&report);
    if let Err(err) = fs::remove_dir_all(work_dir) {
        warn!(?err, "failed to remove work dir");
    }
    info!(output = %cfg.output.path.display(), "cached parallel conversion complete");
    Ok(())
}

fn cache_duckdb(args: CacheDuckdbArgs) -> anyhow::Result<()> {
    rayon::ThreadPoolBuilder::new()
        .num_threads(args.threads)
        .build_global()
        .ok();
    let vocab_schema = args
        .vocab_schema
        .unwrap_or_else(|| args.event_schema.clone());
    let parquet = ParquetWriteSettings {
        compression: omop2meds_core::parse_compression(&args.compression)?,
        row_group_size: args.row_group_size.max(1),
    };
    let manifest = refresh_duckdb_cache(&CacheOptions {
        duckdb_path: resolve_duckdb_path(args.duckdb.as_ref(), args.duckdb_env.as_deref())?,
        event_schema: args.event_schema,
        vocab_schema,
        duckdb_encryption_key: resolve_duckdb_encryption_key(
            args.duckdb_encryption_key.as_deref(),
            args.duckdb_encryption_key_env.as_deref(),
        )?,
        duckdb_attach_alias: args.duckdb_attach_alias.clone(),
        cache_dir: args.cache_dir.clone(),
        refresh: args.overwrite,
        threads: args.threads,
        partitions: args.partitions,
        parquet,
        batch_size: args.batch_size,
    })?;
    println!(
        "cached {} tables into {}",
        manifest.tables.len(),
        args.cache_dir.display()
    );
    for t in manifest.tables {
        println!(
            "{} rows={} parquet_files={}",
            t.table,
            t.rows,
            t.parquet_files.len()
        );
    }
    Ok(())
}

fn inspect_duckdb(args: InspectDuckdbArgs) -> anyhow::Result<()> {
    let vocab_schema = args
        .vocab_schema
        .unwrap_or_else(|| args.event_schema.clone());
    let source = DuckDbSource::open_with_options(
        resolve_duckdb_path(args.duckdb.as_ref(), args.duckdb_env.as_deref())?,
        &args.event_schema,
        vocab_schema,
        duckdb_open_options(
            resolve_duckdb_encryption_key(
                args.duckdb_encryption_key.as_deref(),
                args.duckdb_encryption_key_env.as_deref(),
            )?,
            args.duckdb_attach_alias,
        ),
    )?;
    for line in source.inspect_v1()? {
        println!("{line}");
    }
    Ok(())
}

fn inspect_cache(args: InspectCacheArgs) -> anyhow::Result<()> {
    let source = CachedOmopSource::open(args.cache_dir)?;
    for line in source.inspect_v1()? {
        println!("{line}");
    }
    Ok(())
}

fn validate(args: ValidateArgs) -> anyhow::Result<()> {
    let summary = omop2meds_validate::validate_meds(&args.meds, args.strict)?;
    println!(
        "data_files={} rows={} subjects={} codes={} passed={}",
        summary.data_files,
        summary.data_rows,
        summary.subjects,
        summary.codes,
        summary.passed()
    );
    for err in &summary.errors {
        eprintln!("ERROR: {err}");
    }
    if !summary.passed() {
        anyhow::bail!(
            "MEDS validation failed with {} error(s)",
            summary.errors.len()
        );
    }
    Ok(())
}

fn warn_if_temporal_split_outside_visits(
    duck: &DuckDbSource,
    cfg: &ConvertConfig,
) -> anyhow::Result<()> {
    if !matches!(cfg.split.strategy, SplitStrategy::TemporalLastVisit) {
        return Ok(());
    }
    let Some(tuning) = cfg.split.temporal_tuning_start else {
        return Ok(());
    };
    let Some(held) = cfg.split.temporal_held_out_start else {
        return Ok(());
    };
    if !duck.table_exists(omop2meds_core::OmopTable::VisitOccurrence)? {
        return Ok(());
    }
    let sql = format!(
        "SELECT MIN(visit_start_date), MAX(visit_start_date) FROM {}",
        duck.qualified_table(omop2meds_core::OmopTable::VisitOccurrence)
    );
    let batches = duck.query_batches(&sql)?;
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let min = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Date32Array>();
        let max = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Date32Array>();
        if let (Some(min), Some(max)) = (min, max) {
            if min.is_null(0) || max.is_null(0) {
                continue;
            }
            let min_date = chrono::NaiveDate::from_num_days_from_ce_opt(min.value(0) + 719163)
                .unwrap_or(tuning);
            let max_date =
                chrono::NaiveDate::from_num_days_from_ce_opt(max.value(0) + 719163).unwrap_or(held);
            if tuning < min_date || held > max_date {
                warn!(
                    ?min_date,
                    ?max_date,
                    ?tuning,
                    ?held,
                    "temporal split boundaries fall outside observed visit_start_date range"
                );
            }
        }
    }
    Ok(())
}
