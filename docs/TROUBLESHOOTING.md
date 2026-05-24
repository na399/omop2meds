# Troubleshooting

## Common errors

| Symptom | Likely cause | Fix |
|---|---|---|
| `MissingRequiredTable` / inspect shows `missing REQUIRED` | Wrong `--event-schema` / `--vocab-schema` | Run `inspect-duckdb`; SynPUF often uses `main` for both |
| Cache reused but output looks wrong | Stale cache manifest | Set `rebuild = true` or delete the cache dir; manifest checks DuckDB fingerprint |
| `vortex_files=0` in inspect-cache | `vx` not installed | `cargo install vortex-tui --locked` or use `--format parquet` |
| Temporal split warnings in logs | Cutoffs outside visit date span | Adjust `--temporal-tuning-start` / `--temporal-held-out-start` |
| `validate` exits 1 with split mismatch | Metadata/data drift | Re-run conversion; strict mode cross-checks `subject_splits.parquet` |
| Concept index rebuild warning | Vocab row count changed | Expected after re-ETL; index auto-rebuilds on fingerprint mismatch |

## Schema layout

Run `inspect-duckdb` before converting. Common layouts:

| Database | `event_schema` | `vocab_schema` |
|---|---|---|
| Standard ETL | `cdm` | `vocab` |
| CMS SynPUF | `main` | `main` |

The CLI default for `--event-schema` is `main`. Set `--vocab-schema` explicitly when it differs.

## Event counts

Tables such as `visit_occurrence`, `condition_occurrence`, and `drug_exposure` emit start/end event pairs, so MEDS event counts are often ~1.5–2× OMOP row counts. Check `conversion_report.json` for per-table skips.

## Temporal splits

Cutoffs must fall within the cohort's visit date range. Example mappings:

| Cohort | Visit span | Example cutoffs |
|---|---|---|
| SynPUF | 2007–2010 | `2010-01-01`, `2010-07-01` |
| Recent clinical | 2020–2025 | `2024-01-01`, `2025-01-01` |

## SynPUF quick reference

```bash
omop2meds inspect-duckdb --duckdb /path/to/synpuf.duckdb --event-schema main
omop2meds cache-duckdb --duckdb /path/to/synpuf.duckdb --event-schema main \
  --cache-dir output/synpuf_omop_cache --format vortex --partitions 512 --overwrite
omop2meds convert-duckdb --config examples/config.synpuf.toml
omop2meds validate --meds output/MEDS_synpuf --strict
```

See [examples/config.synpuf.toml](../examples/config.synpuf.toml).
