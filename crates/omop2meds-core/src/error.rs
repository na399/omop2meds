use thiserror::Error;

#[derive(Debug, Error)]
pub enum Omop2MedsError {
    #[error("missing required table {schema}.{table}")]
    MissingRequiredTable { schema: String, table: String },

    #[error("missing required column {schema}.{table}.{column}")]
    MissingRequiredColumn {
        schema: String,
        table: String,
        column: String,
    },

    #[error("invalid split ratios: train + tuning + held_out must be <= 1.0 and positive")]
    InvalidSplitRatios,

    #[error("invalid temporal split boundaries: tuning_start must be before held_out_start")]
    InvalidTemporalSplitBoundaries,

    #[error("output path already exists: {0}")]
    OutputExists(String),

    #[error("unsupported table for this v0.1 converter: {0}")]
    UnsupportedTable(String),

    #[error("invalid MEDS data: {0}")]
    InvalidMeds(String),
}
