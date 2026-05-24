# Development

## Prerequisites

- Rust 1.80+ (`rust-toolchain.toml`)
- DuckDB CLI (optional; integration tests use the bundled DuckDB crate)

## Local checks

```bash
cargo check --workspace
cargo test --workspace
cargo clippy --workspace -- -D warnings
```

## Smoke fixture

Load the minimal OMOP-like fixture:

```bash
duckdb /tmp/minimal_omop.duckdb < scripts/minimal_omop_duckdb.sql
```

Direct DuckDB conversion:

```bash
cargo run -p omop2meds -- convert-duckdb \
  --duckdb /tmp/minimal_omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --dataset-name minimal \
  --dataset-version demo \
  --out /tmp/minimal_meds \
  --split-strategy random \
  --overwrite

cargo run -p omop2meds -- validate --meds /tmp/minimal_meds --strict
```

Cached conversion:

```bash
cargo run -p omop2meds -- cache-duckdb \
  --duckdb /tmp/minimal_omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --cache-dir /tmp/minimal_omop_cache \
  --format parquet \
  --partitions 4 \
  --overwrite

cargo run -p omop2meds -- convert-duckdb \
  --duckdb /tmp/minimal_omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --dataset-name minimal \
  --dataset-version demo \
  --out /tmp/minimal_meds_cached \
  --cache-dir /tmp/minimal_omop_cache \
  --cache-format parquet \
  --split-strategy random \
  --overwrite
```

Integration tests in `crates/omop2meds-cli/tests/smoke.rs` automate this workflow.

## Conventions

- DuckDB access is projection-only in v1 (no SQL generation beyond column projection and hash partitioning).
- Update `scripts/minimal_omop_duckdb.sql` when changing required OMOP tables.
- See [CONTRIBUTING.md](../CONTRIBUTING.md) for config precedence rules.
