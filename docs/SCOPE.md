# Scope

## Included (v1)

- DuckDB input with separate event/vocab schemas
- Direct DuckDB streaming (no cache) or partitioned local cache
- Parquet and Vortex cache formats (Vortex = Parquet shadows + optional sidecars)
- Derived concept index cache (`--reuse-concept-index`)
- Random and temporal last-visit subject splits
- Structured OMOP eventizers (person, visits, conditions, drugs, procedures, measurements, observations, devices, death, observation periods)
- MEDS Parquet output with metadata and validation
- TOML config files

## Excluded

- Era tables (`condition_era`, `drug_era`, `dose_era`, etc.)
- Notes / `note_nlp`
- MSSQL and ClickHouse sources
- Direct Vortex-Rust cached table reader (converter reads Parquet shadows)
- Python bindings

## Direct vs cached conversion

The original direct DuckDB path remains available when no `--cache-dir` is supplied. Cached conversion is recommended for large databases and repeated conversion/debug cycles.
