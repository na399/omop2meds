# Contributing

## Prerequisites

- Rust 1.80+ (`rust-toolchain.toml`)
- DuckDB CLI (optional; integration tests use the bundled DuckDB Rust crate)

## Local checks

Run the same checks as CI before opening a PR:

```bash
cargo check --workspace
cargo test --workspace
cargo clippy --workspace -- -D warnings
```

## Configuration precedence

When using `convert-duckdb --config path/to/config.toml`:

- The TOML file is the base configuration.
- These CLI flags override the config when provided: `--duckdb`, `--out`, `--cache-dir`, `--overwrite`, `--rebuild-cache`, `--dataset-name`, `--dataset-version`, `--vocab-schema`.

## Adding fixtures

The smoke integration test loads `scripts/minimal_omop_duckdb.sql`. Update that script if you change required OMOP tables for v1 conversion.
