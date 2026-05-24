# Benchmarking

Compare DuckDB streaming, Parquet cache, and Vortex cache conversion paths.

## Quick run

```bash
cargo build -p omop2meds --release

# Default: SynPUF paths from examples/config.synpuf.toml
./scripts/benchmark.sh

# Custom database
DUCKDB=/data/omop.duckdb EVENT_SCHEMA=cdm VOCAB_SCHEMA=vocab ./scripts/benchmark.sh

# Reuse existing caches (conversion timing only)
BUILD_CACHE=0 CACHE_PARQUET=output/synpuf_omop_cache ./scripts/benchmark.sh
```

The script writes results under `output/benchmark/` by default:

| Path | Contents |
|---|---|
| `cache_parquet/` | Parquet-only OMOP cache |
| `cache_vortex/` | Parquet shadows + `.vortex` sidecars |
| `MEDS_duckdb/` | MEDS output from direct DuckDB streaming |
| `MEDS_parquet_cache/` | MEDS output from Parquet cache |
| `MEDS_vortex_cache/` | MEDS output from Vortex cache |

## What is measured

The script reports wall-clock time for three **conversion** runs:

1. **DuckDB streaming** — `convert-duckdb` with no `--cache-dir`; single-cursor DuckDB reads.
2. **Parquet cache** — `convert-duckdb` with a pre-built Parquet cache (`rebuild` skipped).
3. **Vortex cache** — `convert-duckdb` with a pre-built Vortex cache.

When `BUILD_CACHE=1` (default), cache build times are also printed before conversion runs.

### Important caveat

Parquet and Vortex **conversion** times should be nearly identical. The converter always reads **Parquet shadow shards**; Vortex sidecars are not used during conversion today. The Vortex format adds cost at **cache build** time (`vx convert` per shard), not at conversion time.

See [CACHE.md](CACHE.md) for format semantics.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `DUCKDB` | SynPUF path in config | OMOP DuckDB file |
| `EVENT_SCHEMA` | `main` | Event table schema |
| `VOCAB_SCHEMA` | same as event | Vocab table schema |
| `THREADS` | `32` | Worker threads |
| `PARTITIONS` | `512` | Cache hash partitions |
| `BUCKETS` | `512` | MEDS output buckets |
| `BUILD_CACHE` | `1` | Build caches before convert (`0` to skip) |
| `BENCH_ROOT` | `output/benchmark` | Output root |
| `OMOP2MEDS` | `omop2meds` or `target/release/omop2meds` | Binary path |

## Single-table cache read: `benchmark-vortex`

The CLI also exposes a lightweight cache read benchmark (one table, not full conversion):

```bash
omop2meds benchmark-vortex \
  --duckdb /data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --partitions 512 \
  --threads 32
```

This builds a Vortex cache (refreshing any existing cache at the default output path) and times a Parquet-shadow read of `condition_occurrence`. Use `--out /path/to/cache` to control the cache directory.

## Interpreting results

- **DuckDB streaming** is the baseline for one-shot conversion without cache materialization.
- **Cached paths** win on large databases where parallel table eventization amortizes cache build cost across repeated runs.
- Compare **cache build** times separately when evaluating `--format parquet` vs `--format vortex`.
- Use identical `--threads`, `--partitions`, and `--buckets` across runs for fair comparison.
- Run with `RUST_LOG=info` for per-table progress during conversion.

## Manual one-off commands

```bash
# 1. DuckDB streaming
/usr/bin/time -p omop2meds convert-duckdb \
  --duckdb /data/omop.duckdb --event-schema cdm --vocab-schema vocab \
  --dataset-name bench --dataset-version 1 --out /tmp/meds_duckdb \
  --split-strategy random --threads 32 --overwrite

# 2. Build Parquet cache once
omop2meds cache-duckdb --duckdb /data/omop.duckdb \
  --event-schema cdm --vocab-schema vocab \
  --cache-dir /tmp/cache_parquet --format parquet --partitions 512 --threads 32 --overwrite

# 3. Convert from Parquet cache (no rebuild)
/usr/bin/time -p omop2meds convert-duckdb \
  --duckdb /data/omop.duckdb --event-schema cdm --vocab-schema vocab \
  --dataset-name bench --dataset-version 1 --out /tmp/meds_parquet \
  --cache-dir /tmp/cache_parquet --cache-format parquet --cache-partitions 512 \
  --split-strategy random --threads 32 --overwrite
```
