# omop2meds

Rust-native OMOP CDM → MEDS converter.

This codebase includes the requested v1 cache architecture plus part of v0.2, excluding era tables.

## What changed in this update

- DuckDB remains the v0.1 local input source.
- Conversion can now use a local cache to avoid single-cursor DuckDB Arrow streaming during eventization.
- The cache builder partitions event tables by `hash(person_id)` so cached tables can be read in parallel.
- `--cache-format vortex` creates Vortex sidecars with `vx convert` when the `vx` CLI is available, while retaining Parquet shadows for stable Rust reads.
- Cached conversion now eventizes OMOP tables in parallel and merges per-table bucket spills before writing MEDS, preserving the MEDS invariant that each subject is not split across output files.
- Derived `ConceptResolver` index caching is supported with `--reuse-concept-index`.
- Temporal split by last visit date is supported for LeJEPAtient / BRANCHUS style splits.
- Era tables are still excluded.

## Main path

```bash
omop2meds convert-duckdb \
  --duckdb /data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --dataset-name siriraj_omop \
  --dataset-version 2026-05 \
  --out /data/MEDS_cohort \
  --cache-dir /data/omop_cache \
  --cache-format vortex \
  --rebuild-cache \
  --cache-partitions 512 \
  --reuse-concept-index \
  --split-strategy temporal-last-visit \
  --temporal-tuning-start 2024-01-01 \
  --temporal-held-out-start 2025-01-01 \
  --threads 32 \
  --overwrite
```

## Cache only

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

## Validate

```bash
omop2meds validate --meds /data/MEDS_cohort --strict
```

## SynPUF example

CMS SynPUF DuckDB databases often keep all OMOP tables in a single `main` schema rather than separate `cdm` / `vocab` schemas. A working config is in [`examples/config.synpuf.toml`](examples/config.synpuf.toml):

```bash
cargo build -p omop2meds --release

# Preflight: confirm required tables and row counts
omop2meds inspect-duckdb --duckdb /path/to/synpuf.duckdb --event-schema main

# Recommended two-step path for large databases
omop2meds cache-duckdb \
  --duckdb /path/to/synpuf.duckdb \
  --event-schema main \
  --cache-dir output/synpuf_omop_cache \
  --format vortex \
  --partitions 512 \
  --threads 32 \
  --overwrite

omop2meds inspect-cache --cache-dir output/synpuf_omop_cache

omop2meds convert-duckdb --config examples/config.synpuf.toml

omop2meds validate --meds output/MEDS_synpuf --strict
```

On a ~16 GB SynPUF database (100k subjects, ~39M clinical rows), cache build took ~1 minute and conversion ~3–4 minutes on a modern workstation. Generated artifacts land under `output/` and are gitignored.

## Tips and lessons learned

**Check schemas before converting.** Run `inspect-duckdb` first. If event and vocabulary tables live in the same schema, set both `event_schema` and `vocab_schema` to that schema (for SynPUF, usually `main`). The CLI default is `main`, but many ETL pipelines use `cdm` + `vocab`.

**Install `vx` for Vortex cache sidecars.** `--cache-format vortex` still writes Parquet shadow shards for conversion, then runs `vx convert` on each shard. Install the Vortex CLI before cache build:

```bash
cargo install vortex-tui --locked
vx convert --help
```

If `vx` is not on `PATH`, set `OMOP2MEDS_VX_BIN=/path/to/vx`. Use `--require-vortex-sidecars` only when you want the cache step to fail hard if sidecar creation fails; otherwise missing sidecars fall back to Parquet shadows with a warning.

**Separate cache build from conversion on large inputs.** Materialize the cache once with `cache-duckdb`, verify with `inspect-cache` (each event table should report matching `parquet_files` and `vortex_files` counts), then convert. On reruns, set `rebuild = false` in the TOML config or omit `--rebuild-cache` so conversion reuses the existing cache.

**Pick temporal split dates inside your cohort span.** Temporal last-visit splits only make sense when `temporal_tuning_start` and `temporal_held_out_start` fall within the data's visit dates. SynPUF spans roughly 2007–2010, so cutoffs like `2010-01-01` and `2010-07-01` work; the README's 2024/2025 example dates are for more recent cohorts.

**Expect more MEDS events than OMOP rows.** Tables such as `visit_occurrence`, `condition_occurrence`, and `drug_exposure` emit start/end event pairs, so emitted event counts can be roughly 1.5–2× input row counts. Review `conversion_report.json` for per-table skips; a small number of missing-concept skips is normal with `mapped-with-source-fallback`.

**Budget disk for cache + MEDS output.** Vortex cache retains both Parquet shadows and `.vortex` sidecars. For SynPUF, expect on the order of ~4 GB cache and ~500 MB MEDS output (before tuning compression/partition settings).

**Always validate with `--strict`.** The validator checks shard layout, metadata, and basic MEDS invariants. Treat `passed=true` as the conversion success criterion.

## Cache semantics

The v1 cache intentionally keeps Parquet shadow files even when `--cache-format vortex` is selected. The converter reads the Parquet shadows by default and creates `.vortex` sidecars for benchmarking/future direct Vortex reads. This gives the pipeline the main performance win immediately: decoupling DuckDB extraction from parallel Rust eventization. It also avoids making the production converter brittle against Vortex's evolving Rust API. Yes, a storage format with a backup storage format is ridiculous. It is also practical.

## Still deferred

- MSSQL source.
- ClickHouse source.
- Era tables.
- Notes / note_nlp.
- Required direct Vortex read path.
- Python bindings.
