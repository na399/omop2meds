# Benchmark

Compare direct DuckDB streaming against cached Parquet conversion.

## Paths

The benchmark script writes under `output/benchmark` by default:

| Path | Purpose |
|---|---|
| `cache_parquet/` | Parquet cache shards |
| `MEDS_duckdb/` | MEDS output from direct DuckDB streaming |
| `MEDS_parquet_cache/` | MEDS output from Parquet cache |

## Run

```bash
scripts/benchmark.sh
```

Override source and parallelism with environment variables:

```bash
DUCKDB=data/omop.duckdb EVENT_SCHEMA=cdm VOCAB_SCHEMA=vocab THREADS=32 PARTITIONS=512 scripts/benchmark.sh
```

The script validates the converter path by running both conversion modes and printing wall-clock timings. Use `BUILD_CACHE=0` to reuse an existing cache.

## Manual Cached Conversion

```bash
omop2meds cache-duckdb \
  --duckdb data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --cache-dir temp/cache_parquet \
  --partitions 512 \
  --threads 32 \
  --overwrite

omop2meds convert-duckdb \
  --duckdb data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --out temp/MEDS_parquet_cache \
  --cache-dir temp/cache_parquet \
  --cache-partitions 512 \
  --threads 32 \
  --overwrite
```
