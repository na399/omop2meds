# Architecture

## Source abstraction

`OmopBatchSource` is the central source trait. Eventizers and concept loading depend on it, not on DuckDB directly.

| Implementation | Role |
|---|---|
| `DuckDbSource` | Local DuckDB; scans projected columns as Arrow batches |
| `CachedOmopSource` | Reads partitioned Parquet cache shards; tracks optional Vortex sidecars |

When no `--cache-dir` is provided, conversion streams directly from DuckDB (single-cursor path). When `--cache-dir` is set, cached conversion is the default.

## Conversion pipeline

```text
DuckDB OMOP
  → [optional] cache materialization
  → subject splits (random or temporal last-visit)
  → ConceptResolver (build or load cached index)
  → parallel eventization per OMOP table
  → per-table bucket spill (Parquet)
  → merge buckets across tables
  → sort by MEDS order
  → write MEDS Parquet shards + metadata
```

### Cached path detail

1. Build or reuse the local cache (see [CACHE.md](CACHE.md)).
2. Build subject splits from `person` and `visit_occurrence`.
3. Build or load `ConceptResolver` index under `cache/indexes/`.
4. Eventize structured OMOP tables in parallel — one bucket spill directory per table.
5. Merge matching subject buckets across all tables.
6. Sort each bucket and write final MEDS Parquet shards.

Step 5 exists because MEDS requires each subject to appear in exactly one output shard. If every event table wrote independent shards, the same subject would be split across files.

## Splits

- **Random:** deterministic hash-based assignment using `--seed`.
- **Temporal last-visit:** assign by each subject's latest `visit_start_date` relative to `--temporal-tuning-start` and `--temporal-held-out-start`.

## Output

Final MEDS storage is always Parquet (`data/**/*.parquet`). Vortex is an upstream OMOP cache format only.

See [SCOPE.md](SCOPE.md) for deferred features.
