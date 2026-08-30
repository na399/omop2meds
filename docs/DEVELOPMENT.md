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
duckdb temp/minimal_omop.duckdb < scripts/minimal_omop_duckdb.sql
```

Direct DuckDB conversion:

```bash
cargo run -p omop2meds -- convert-duckdb \
  --duckdb temp/minimal_omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --dataset-name minimal \
  --dataset-version demo \
  --out temp/minimal_meds \
  --split-strategy random \
  --overwrite

cargo run -p omop2meds -- validate --meds temp/minimal_meds --strict
```

Cached conversion:

```bash
cargo run -p omop2meds -- cache-duckdb \
  --duckdb temp/minimal_omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --cache-dir temp/minimal_omop_cache \
  --partitions 4 \
  --overwrite

cargo run -p omop2meds -- convert-duckdb \
  --duckdb temp/minimal_omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --dataset-name minimal \
  --dataset-version demo \
  --out temp/minimal_meds_cached \
  --cache-dir temp/minimal_omop_cache \
  --split-strategy random \
  --overwrite
```

Integration tests in `crates/omop2meds-cli/tests/smoke.rs` automate this workflow.

## Conventions

- DuckDB access is projection-only in v1 (no SQL generation beyond column projection and hash partitioning).
- Update `scripts/minimal_omop_duckdb.sql` when changing required OMOP tables.
- See [CONTRIBUTING.md](../CONTRIBUTING.md) for config precedence rules.
