# Cache

The cache decouples DuckDB extraction from parallel Rust eventization. DuckDB connections are not shared across worker threads, so materializing tables into local Parquet files lets conversion fan out over cached shards instead of holding one long-running DuckDB cursor.

## Workflow

```text
DuckDB OMOP tables
  -> cache-duckdb
  -> CachedOmopSource
  -> convert-duckdb
  -> MEDS Parquet
```

Event tables with `person_id` are partitioned by `hash(person_id)` into `--partitions` shards (default 128; 512 recommended for large cohorts).

## Build Cache

```bash
omop2meds cache-duckdb \
  --duckdb data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --cache-dir output/omop_cache \
  --partitions 512 \
  --threads 32 \
  --overwrite
```

Verify with:

```bash
omop2meds inspect-cache --cache-dir output/omop_cache
```

Each event table should report non-zero `parquet_files`.

## Convert Using Cache

```bash
omop2meds convert-duckdb \
  --duckdb data/omop.duckdb \
  --event-schema cdm \
  --vocab-schema vocab \
  --out output/MEDS_cohort \
  --cache-dir output/omop_cache \
  --reuse-concept-index \
  --overwrite
```

Providing `--cache-dir` enables cached conversion. If the cache is missing or `--rebuild-cache` / `rebuild = true` is set, it is refreshed first.

On reruns, set `rebuild = false` in TOML or omit `--rebuild-cache` to reuse the existing cache. The manifest validates DuckDB fingerprint, schemas, and partition count before reuse.

## Encrypted DuckDB Sources

For encrypted DuckDB files, pass the encryption key to any command that reads the source database:

```bash
omop2meds inspect-duckdb \
  --duckdb data/encrypted.duckdb \
  --duckdb-encryption-key-env OMOP2MEDS_DUCKDB_ENCRYPTION_KEY \
  --duckdb-attach-alias encrypted \
  --event-schema cdm \
  --vocab-schema vocab
```

The converter opens an in-memory DuckDB connection and attaches the file using:

```sql
ATTACH 'data/encrypted.duckdb' AS encrypted (ENCRYPTION_KEY '<key-from-env>', READ_ONLY);
```

In TOML config, use `source.duckdb_encryption_key` and optionally `source.duckdb_attach_alias`, or prefer `--duckdb-encryption-key-env` so the key is not stored in config. The key is not written to cache manifests.

## Concept Index Cache

With `--reuse-concept-index`, the derived `ConceptResolver` index is saved to `cache/indexes/concept_resolver.bin` and reused on subsequent conversions. The index includes a fingerprint (vocab schema, concept/relationship row counts) and is rebuilt automatically when mismatched.

## Disk Budgeting

The cache is Parquet-only. For reference, a ~16 GB SynPUF database produced ~4 GB cache and ~500 MB MEDS output.
