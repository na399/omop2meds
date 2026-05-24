# Cache

The cache decouples DuckDB extraction from parallel Rust eventization. DuckDB connections are not shared across worker threads, so materializing tables into local files lets conversion fan out over cached shards instead of holding one long-running DuckDB cursor.

## Workflow

```text
DuckDB OMOP tables
  → cache-duckdb (--format parquet|vortex)
  → CachedOmopSource
  → convert-duckdb
  → MEDS Parquet
```

Event tables with `person_id` are partitioned by `hash(person_id)` into `--partitions` shards (default 128; 512 recommended for large cohorts).

## Build cache

```bash
omop2meds cache-duckdb \
  --duckdb /data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --cache-dir /data/omop_cache \
  --format vortex \
  --partitions 512 \
  --threads 32 \
  --overwrite
```

Verify with:

```bash
omop2meds inspect-cache --cache-dir /data/omop_cache
```

Each event table should report non-zero `parquet_files`. With `--format vortex`, `vortex_files` should match when `vx` is installed.

## Convert using cache

```bash
omop2meds convert-duckdb \
  --duckdb /data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --out /data/MEDS_cohort \
  --cache-dir /data/omop_cache \
  --cache-format vortex \
  --reuse-concept-index \
  --overwrite
```

Providing `--cache-dir` enables cached conversion. If the cache is missing or `--rebuild-cache` / `rebuild = true` is set, it is refreshed first.

On reruns, set `rebuild = false` in TOML or omit `--rebuild-cache` to reuse the existing cache. The manifest validates DuckDB fingerprint, schemas, and partition count before reuse.

## Parquet vs Vortex format

Both formats write **Parquet shadow shards** that the Rust converter reads. The difference is whether `.vortex` sidecars are also produced.

| Format | Parquet shadows | Vortex sidecars | When to use |
|---|---|---|---|
| `parquet` | Yes | No | No `vx` CLI; fastest cache build |
| `vortex` | Yes | Yes (via `vx convert`) | Benchmarking; future direct Vortex reads |

### Installing `vx`

```bash
cargo install vortex-tui --locked
vx convert --help
```

If `vx` is not on `PATH`, set `OMOP2MEDS_VX_BIN=/path/to/vx`. Use `--require-vortex-sidecars` to fail hard if sidecar creation fails; otherwise missing sidecars fall back to Parquet shadows with a warning.

Parquet-only fallback:

```bash
--cache-format parquet   # convert-duckdb
--format parquet         # cache-duckdb
```

## Concept index cache

With `--reuse-concept-index`, the derived `ConceptResolver` index is saved to `cache/indexes/concept_resolver.bin` and reused on subsequent conversions. The index includes a fingerprint (vocab schema, concept/relationship row counts) and is rebuilt automatically when mismatched.

## Disk budgeting

Vortex cache retains both Parquet shadows and `.vortex` sidecars (~1.5–2× the Parquet-only footprint). For reference, a ~16 GB SynPUF database produced ~4 GB cache and ~500 MB MEDS output.
