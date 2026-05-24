use std::fs;
use std::path::{Path, PathBuf};

use clap::{Args, Parser, Subcommand, ValueEnum};
use omop2meds_cache::{refresh_duckdb_cache, CacheOptions, CachedOmopSource};
use omop2meds_concepts::{CodeMetadataBuilder, ConceptResolver};
use omop2meds_core::{build_subject_splits, CacheConfig, CacheFormat, ConceptMode, ConversionConfig, ConversionReport, ConvertConfig, MissingLastVisitPolicy, Omop2MedsError, OmopBatchSource, OutputConfig, ProjectConfig, SourceConfig, SplitConfig, SplitStrategy};
use omop2meds_eventize::{event_tables_v1, process_all, process_table, EventizeContext};
use omop2meds_meds::{finalize_bucket_dirs_to_meds, write_code_metadata, write_conversion_report, write_dataset_json, write_subject_splits, BucketWriter};
use omop2meds_source_duckdb::DuckDbSource;
use rayon::prelude::*;
use tracing::{info, warn};

#[derive(Debug, Parser)]
#[command(name = "omop2meds", version, about = "Rust-native OMOP CDM to MEDS converter")]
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
    BenchmarkVortex(BenchmarkVortexArgs),
}

#[derive(Debug, Args)]
struct ConvertDuckdbArgs {
    #[arg(long)] config: Option<PathBuf>,
    #[arg(long)] duckdb: Option<PathBuf>,
    #[arg(long, default_value = "main")] event_schema: String,
    #[arg(long)] vocab_schema: Option<String>,
    #[arg(long)] dataset_name: Option<String>,
    #[arg(long)] dataset_version: Option<String>,
    #[arg(long, default_value = "5.4")] omop_version: String,
    #[arg(long)] out: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "mapped-with-source-fallback")] concept_mode: ConceptModeArg,
    #[arg(long, value_enum, default_value = "random")] split_strategy: SplitStrategyArg,
    #[arg(long)] temporal_tuning_start: Option<chrono::NaiveDate>,
    #[arg(long)] temporal_held_out_start: Option<chrono::NaiveDate>,
    #[arg(long, default_value_t = 0.70)] train_ratio: f64,
    #[arg(long, default_value_t = 0.10)] tuning_ratio: f64,
    #[arg(long, default_value_t = 0.20)] held_out_ratio: f64,
    #[arg(long, default_value_t = 20260523)] seed: u64,
    #[arg(long, default_value_t = 512)] buckets: usize,
    #[arg(long, default_value_t = num_cpus::get())] threads: usize,
    #[arg(long)] overwrite: bool,
    #[arg(long)] cache_dir: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "vortex")] cache_format: CacheFormatArg,
    #[arg(long)] rebuild_cache: bool,
    #[arg(long)] use_cache: bool,
    #[arg(long, default_value_t = 128)] cache_partitions: usize,
    #[arg(long)] require_vortex_sidecars: bool,
    #[arg(long)] reuse_concept_index: bool,
}

#[derive(Debug, Args)]
struct CacheDuckdbArgs {
    #[arg(long)] duckdb: PathBuf,
    #[arg(long, default_value = "main")] event_schema: String,
    #[arg(long)] vocab_schema: Option<String>,
    #[arg(long)] cache_dir: PathBuf,
    #[arg(long, value_enum, default_value = "vortex")] format: CacheFormatArg,
    #[arg(long, default_value_t = num_cpus::get())] threads: usize,
    #[arg(long, default_value_t = 128)] partitions: usize,
    #[arg(long)] require_vortex_sidecars: bool,
    #[arg(long)] overwrite: bool,
}

#[derive(Debug, Args)]
struct InspectDuckdbArgs {
    #[arg(long)] duckdb: PathBuf,
    #[arg(long, default_value = "main")] event_schema: String,
    #[arg(long)] vocab_schema: Option<String>,
}

#[derive(Debug, Args)]
struct InspectCacheArgs { #[arg(long)] cache_dir: PathBuf }

#[derive(Debug, Args)]
struct ValidateArgs { #[arg(long)] meds: PathBuf, #[arg(long)] strict: bool }

#[derive(Debug, Args)]
struct BenchmarkVortexArgs {
    #[arg(long)] duckdb: PathBuf,
    #[arg(long, default_value = "main")] event_schema: String,
    #[arg(long)] vocab_schema: Option<String>,
    #[arg(long)] out: Option<PathBuf>,
    #[arg(long, default_value_t = num_cpus::get())] threads: usize,
    #[arg(long, default_value_t = 128)] partitions: usize,
}

#[derive(Clone, Debug, ValueEnum)]
enum ConceptModeArg { Mapped, Source, MappedWithSourceFallback }
impl From<ConceptModeArg> for ConceptMode {
    fn from(v: ConceptModeArg) -> Self {
        match v { ConceptModeArg::Mapped => ConceptMode::Mapped, ConceptModeArg::Source => ConceptMode::Source, ConceptModeArg::MappedWithSourceFallback => ConceptMode::MappedWithSourceFallback }
    }
}

#[derive(Clone, Debug, ValueEnum)]
enum SplitStrategyArg { Random, TemporalLastVisit }
impl From<SplitStrategyArg> for SplitStrategy {
    fn from(v: SplitStrategyArg) -> Self {
        match v { SplitStrategyArg::Random => SplitStrategy::Random, SplitStrategyArg::TemporalLastVisit => SplitStrategy::TemporalLastVisit }
    }
}

#[derive(Clone, Debug, ValueEnum)]
enum CacheFormatArg { Parquet, Vortex }
impl From<CacheFormatArg> for CacheFormat {
    fn from(v: CacheFormatArg) -> Self { match v { CacheFormatArg::Parquet => CacheFormat::Parquet, CacheFormatArg::Vortex => CacheFormat::Vortex } }
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).init();
    let cli = Cli::parse();
    match cli.command {
        Command::ConvertDuckdb(args) => convert_duckdb(args),
        Command::CacheDuckdb(args) => cache_duckdb(args),
        Command::InspectDuckdb(args) => inspect_duckdb(args),
        Command::InspectCache(args) => inspect_cache(args),
        Command::Validate(args) => validate(args),
        Command::BenchmarkVortex(args) => benchmark_vortex(args),
    }
}

fn cfg_from_args(args: &ConvertDuckdbArgs) -> anyhow::Result<ConvertConfig> {
    if let Some(path) = &args.config {
        let mut cfg = ConvertConfig::from_toml(path)?;
        if args.overwrite { cfg.output.overwrite = true; }
        return Ok(cfg);
    }
    let duckdb = args.duckdb.clone().ok_or_else(|| anyhow::anyhow!("--duckdb is required unless --config is used"))?;
    let out = args.out.clone().ok_or_else(|| anyhow::anyhow!("--out is required unless --config is used"))?;
    let dataset_name = args.dataset_name.clone().unwrap_or_else(|| "omop_dataset".to_string());
    let dataset_version = args.dataset_version.clone().unwrap_or_else(|| "unknown".to_string());
    let vocab_schema = args.vocab_schema.clone().unwrap_or_else(|| args.event_schema.clone());
    let split_strategy: SplitStrategy = args.split_strategy.clone().into();
    let cfg = ConvertConfig {
        project: ProjectConfig { dataset_name, dataset_version, omop_version: args.omop_version.clone(), meds_version: "0.3.3".to_string() },
        source: SourceConfig { duckdb_path: duckdb, event_schema: args.event_schema.clone(), vocab_schema },
        conversion: ConversionConfig { concept_mode: args.concept_mode.clone().into(), num_buckets: args.buckets, threads: args.threads, ..ConversionConfig::default() },
        split: SplitConfig { strategy: split_strategy, train_ratio: args.train_ratio, tuning_ratio: args.tuning_ratio, held_out_ratio: args.held_out_ratio, seed: args.seed, temporal_tuning_start: args.temporal_tuning_start, temporal_held_out_start: args.temporal_held_out_start, missing_last_visit_policy: MissingLastVisitPolicy::Train },
        cache: CacheConfig { dir: args.cache_dir.clone(), format: args.cache_format.clone().into(), rebuild: args.rebuild_cache, partitions: args.cache_partitions, reuse_concept_index: args.reuse_concept_index, require_vortex_sidecars: args.require_vortex_sidecars },
        output: OutputConfig { path: out, overwrite: args.overwrite, compression: "zstd".to_string(), row_group_size: 131_072 },
    };
    cfg.validate()?;
    Ok(cfg)
}

fn convert_duckdb(args: ConvertDuckdbArgs) -> anyhow::Result<()> {
    if args.use_cache && args.cache_dir.is_none() {
        anyhow::bail!("--use-cache requires --cache-dir; otherwise omit --use-cache and run direct DuckDB conversion");
    }
    let cfg = cfg_from_args(&args)?;
    rayon::ThreadPoolBuilder::new().num_threads(cfg.conversion.threads).build_global().ok();

    if cfg.output.path.exists() {
        if cfg.output.overwrite { fs::remove_dir_all(&cfg.output.path)?; }
        else { return Err(Omop2MedsError::OutputExists(cfg.output.path.display().to_string()).into()); }
    }
    fs::create_dir_all(&cfg.output.path)?;
    let work_dir = cfg.output.path.join(".omop2meds_work");
    fs::create_dir_all(&work_dir)?;

    let duck = DuckDbSource::open(&cfg.source.duckdb_path, &cfg.source.event_schema, &cfg.source.vocab_schema)?;
    for line in duck.inspect_v1()? { info!(%line); }

    let cache_dir = cfg.cache.dir.clone();
    if let Some(cache_dir) = &cache_dir {
        if cfg.cache.rebuild || !omop2meds_cache::CacheManifest::path(cache_dir).exists() {
            info!(cache_dir = %cache_dir.display(), ?cfg.cache.format, "materializing DuckDB tables into cache");
            refresh_duckdb_cache(&CacheOptions {
                duckdb_path: cfg.source.duckdb_path.clone(),
                event_schema: cfg.source.event_schema.clone(),
                vocab_schema: cfg.source.vocab_schema.clone(),
                cache_dir: cache_dir.clone(),
                format: cfg.cache.format,
                refresh: true,
                threads: cfg.conversion.threads,
                partitions: cfg.cache.partitions,
                require_vortex_sidecars: cfg.cache.require_vortex_sidecars,
            })?;
        }
    }

    if let Some(cache_dir) = cache_dir.as_ref() {
        // Cache use is the default once --cache-dir is provided. Direct DuckDB streaming remains the fallback when no cache is supplied.
        return convert_from_cache_parallel(cache_dir, &cfg, &work_dir);
    }

    convert_from_source(&duck, &cfg, &work_dir)
}

fn convert_from_source(source: &dyn OmopBatchSource, cfg: &ConvertConfig, work_dir: &Path) -> anyhow::Result<()> {
    info!(using_cache = false, "building subject splits");
    let splits = build_subject_splits(source, cfg)?;
    info!(subjects = splits.len(), "built subject splits");

    let resolver = ConceptResolver::from_source(source)?;
    let mut report = ConversionReport::new(cfg.project.dataset_name.clone(), cfg.project.dataset_version.clone(), cfg.project.omop_version.clone(), cfg.source.event_schema.clone(), cfg.source.vocab_schema.clone());
    let mut code_metadata = CodeMetadataBuilder::new();
    let mut bucket_writer = BucketWriter::new(work_dir, cfg.conversion.num_buckets)?;
    {
        let mut ctx = EventizeContext { cfg, resolver: &resolver, code_metadata: &mut code_metadata, report: &mut report };
        process_all(source, &mut ctx, &mut bucket_writer)?;
    }

    bucket_writer.finalize_to_meds(&cfg.output.path, &splits)?;
    write_dataset_json(cfg, &cfg.output.path)?;
    write_subject_splits(&splits, &cfg.output.path)?;
    write_code_metadata(&code_metadata.rows(), &cfg.output.path)?;
    report.finish();
    write_conversion_report(&report, &cfg.output.path)?;
    if let Err(err) = fs::remove_dir_all(work_dir) { warn!(?err, "failed to remove work dir"); }
    info!(output = %cfg.output.path.display(), "conversion complete");
    Ok(())
}

fn convert_from_cache_parallel(cache_dir: &Path, cfg: &ConvertConfig, work_dir: &Path) -> anyhow::Result<()> {
    let cached = CachedOmopSource::open(cache_dir)?;
    for line in cached.inspect_v1()? { info!(%line); }
    info!(using_cache = true, cache_dir = %cache_dir.display(), "building subject splits from cached source");
    let splits = build_subject_splits(&cached, cfg)?;
    info!(subjects = splits.len(), "built subject splits");

    let index_path = cache_dir.join("indexes").join("concept_resolver.bin");
    let resolver = if cfg.cache.reuse_concept_index && index_path.exists() {
        ConceptResolver::load_index(&index_path)?
    } else {
        let r = ConceptResolver::from_source(&cached)?;
        if cfg.cache.reuse_concept_index { r.save_index(&index_path)?; }
        r
    };

    let results: Vec<anyhow::Result<(PathBuf, ConversionReport, CodeMetadataBuilder)>> = event_tables_v1().par_iter().map(|table| {
        let local_source = CachedOmopSource::open(cache_dir)?;
        let table_work = work_dir.join(format!("table-{}", table.name()));
        fs::create_dir_all(&table_work)?;
        let mut writer = BucketWriter::new(&table_work, cfg.conversion.num_buckets)?;
        let mut local_report = ConversionReport::new(cfg.project.dataset_name.clone(), cfg.project.dataset_version.clone(), cfg.project.omop_version.clone(), cfg.source.event_schema.clone(), cfg.source.vocab_schema.clone());
        local_report.source_kind = "cache".to_string();
        local_report.messages.push(format!("eventized table {} from cache", table.name()));
        let mut local_codes = CodeMetadataBuilder::new();
        {
            let mut ctx = EventizeContext { cfg, resolver: &resolver, code_metadata: &mut local_codes, report: &mut local_report };
            process_table(&local_source, *table, &mut ctx, &mut writer)?;
        }
        writer.flush()?;
        let bucket_dir = writer.bucket_dir().to_path_buf();
        drop(writer);
        Ok((bucket_dir, local_report, local_codes))
    }).collect();

    let mut report = ConversionReport::new(cfg.project.dataset_name.clone(), cfg.project.dataset_version.clone(), cfg.project.omop_version.clone(), cfg.source.event_schema.clone(), cfg.source.vocab_schema.clone());
    report.source_kind = "cache".to_string();
    report.messages.push("eventization used table-parallel cached OMOP tables".to_string());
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
    code_metadata.observe_synthetic("OBSERVATION_PERIOD//start", "Observation period start", &mut report);
    code_metadata.observe_synthetic("OBSERVATION_PERIOD//end", "Observation period end", &mut report);

    finalize_bucket_dirs_to_meds(&bucket_dirs, cfg.conversion.num_buckets, &cfg.output.path, &splits)?;
    write_dataset_json(cfg, &cfg.output.path)?;
    write_subject_splits(&splits, &cfg.output.path)?;
    write_code_metadata(&code_metadata.rows(), &cfg.output.path)?;
    report.finish();
    write_conversion_report(&report, &cfg.output.path)?;
    if let Err(err) = fs::remove_dir_all(work_dir) { warn!(?err, "failed to remove work dir"); }
    info!(output = %cfg.output.path.display(), "cached parallel conversion complete");
    Ok(())
}

fn cache_duckdb(args: CacheDuckdbArgs) -> anyhow::Result<()> {
    rayon::ThreadPoolBuilder::new().num_threads(args.threads).build_global().ok();
    let vocab_schema = args.vocab_schema.unwrap_or_else(|| args.event_schema.clone());
    let manifest = refresh_duckdb_cache(&CacheOptions {
        duckdb_path: args.duckdb,
        event_schema: args.event_schema,
        vocab_schema,
        cache_dir: args.cache_dir.clone(),
        format: args.format.into(),
        refresh: args.overwrite,
        threads: args.threads,
        partitions: args.partitions,
        require_vortex_sidecars: args.require_vortex_sidecars,
    })?;
    println!("cached {} tables into {}", manifest.tables.len(), args.cache_dir.display());
    for t in manifest.tables { println!("{} rows={} parquet_files={} vortex_files={}", t.table, t.rows, t.parquet_files.len(), t.vortex_files.len()); }
    Ok(())
}

fn inspect_duckdb(args: InspectDuckdbArgs) -> anyhow::Result<()> {
    let vocab_schema = args.vocab_schema.unwrap_or_else(|| args.event_schema.clone());
    let source = DuckDbSource::open(&args.duckdb, &args.event_schema, vocab_schema)?;
    for line in source.inspect_v1()? { println!("{line}"); }
    Ok(())
}

fn inspect_cache(args: InspectCacheArgs) -> anyhow::Result<()> {
    let source = CachedOmopSource::open(args.cache_dir)?;
    for line in source.inspect_v1()? { println!("{line}"); }
    Ok(())
}

fn validate(args: ValidateArgs) -> anyhow::Result<()> {
    let summary = omop2meds_validate::validate_meds(&args.meds, args.strict)?;
    println!("data_files={} rows={} subjects={} codes={} passed={}", summary.data_files, summary.data_rows, summary.subjects, summary.codes, summary.passed());
    for err in summary.errors { eprintln!("ERROR: {err}"); }
    Ok(())
}

fn benchmark_vortex(args: BenchmarkVortexArgs) -> anyhow::Result<()> {
    let out = args.out.unwrap_or_else(|| PathBuf::from("omop2meds_vortex_bench_cache"));
    let vocab_schema = args.vocab_schema.unwrap_or_else(|| args.event_schema.clone());
    let manifest = refresh_duckdb_cache(&CacheOptions {
        duckdb_path: args.duckdb,
        event_schema: args.event_schema,
        vocab_schema,
        cache_dir: out.clone(),
        format: CacheFormat::Vortex,
        refresh: true,
        threads: args.threads,
        partitions: args.partitions,
        require_vortex_sidecars: false,
    })?;
    println!("wrote Vortex benchmark cache to {} ({} tables)", out.display(), manifest.tables.len());
    Ok(())
}
