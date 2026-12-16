# Compatibility

| Component | Version | Notes |
|---|---|---|
| Rust | 1.91.1 | `rust-toolchain.toml` |
| DuckDB (Rust crate, bundled) | 1.10503.1 | `Cargo.toml` |
| arrow / parquet | 58 | `Cargo.toml` |
| MEDS schema | 0.3.3 stamp; layout and dtypes match `meds` 0.4.1 | `metadata/dataset.json` `meds_version` |
| MEDS-Tab | 0.7.5 (with `meds` 0.4.1, Python 3.11-3.13) | `scripts/medstab-requirements.txt`; see README "Using with MEDS-Tab" |

The `meds-tab` CI job installs `scripts/medstab-requirements.txt` and runs
`cargo test -p omop2meds --test medstab` with `OMOP2MEDS_REQUIRE_MEDS_TAB=1`, which converts a synthetic
OMOP cohort and runs `meds-tab-describe`, `meds-tab-tabularize` and
`meds-tab-model model_launcher=medsboost` on it.
