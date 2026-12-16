# Compatibility

| Component | Version | Notes |
|---|---|---|
| Rust | 1.91.1 | `rust-toolchain.toml` |
| DuckDB (Rust crate, bundled) | 1.20001.0 (DuckDB engine v2.0.1; crate MSRV 1.88) | `Cargo.toml` |
| arrow / parquet | 60 (must match the `arrow` version of the `duckdb` crate) | `Cargo.toml` |
| MEDS schema | 0.4.1 (default `meds_version` in `metadata/dataset.json`) | `scripts/check_meds_schema.py` validates every output file against the `meds` package |
| MEDS-Tab | 0.7.5 (with `meds` 0.4.1, Python 3.11-3.13) | `scripts/medstab-requirements.txt`; see README "Using with MEDS-Tab" |

The `meds-tab` CI job installs `scripts/medstab-requirements.txt` and runs
`cargo test -p omop2meds --test medstab` with `OMOP2MEDS_REQUIRE_MEDS_TAB=1`, which converts a synthetic
OMOP cohort and runs `meds-tab-describe`, `meds-tab-tabularize` and
`meds-tab-model model_launcher=medsboost` on it. Both tests also validate the dataset, its metadata
and the toy labels against the `meds` 0.4.1 schemas (`scripts/check_meds_schema.py`).

## MEDS 0.3.3 → 0.4.1

Differences in the `meds` package schemas, none of which needs a change to the files omop2meds writes:

- `DataSchema` declares `text_value` (`large_string`, optional); omop2meds already wrote it with that type.
- `LabelSchema.float_value` is `float32` (was `float64`).
- `DatasetMetadataSchema` adds the optional `license`, `location_uri`, `description_uri`,
  `raw_source_id_columns`, `code_modifier_columns`, `additional_value_modality_columns`,
  `site_id_columns` and `other_extension_columns` keys (omop2meds writes three of these), and
  `created_at` is a `date-time`.
- Schemas are `flexible_schema` classes (`meds.DataSchema.validate(table)`) instead of module-level
  pyarrow schemas (`meds.data_schema`). Code metadata and data accept extra columns; subject splits and
  labels do not.
