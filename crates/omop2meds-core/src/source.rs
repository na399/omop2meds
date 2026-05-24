use arrow::record_batch::RecordBatch;

use crate::{ColumnSpec, OmopTable};

/// A table-oriented source of OMOP Arrow batches.
///
/// Implementations may be backed by direct DuckDB streaming, partitioned cache
/// files, or future remote DB streams. Eventization depends on this trait rather
/// than any concrete source.
pub trait OmopBatchSource {
    fn table_exists(&self, table: OmopTable) -> anyhow::Result<bool>;
    fn require_table(&self, table: OmopTable) -> anyhow::Result<()>;
    fn row_count(&self, table: OmopTable) -> anyhow::Result<u64>;

    fn inspect_v1(&self) -> anyhow::Result<Vec<String>> {
        let tables = [
            OmopTable::Person,
            OmopTable::VisitOccurrence,
            OmopTable::Concept,
            OmopTable::ConceptRelationship,
            OmopTable::Vocabulary,
            OmopTable::ConditionOccurrence,
            OmopTable::DrugExposure,
            OmopTable::ProcedureOccurrence,
            OmopTable::Measurement,
            OmopTable::Observation,
            OmopTable::DeviceExposure,
            OmopTable::Specimen,
            OmopTable::Death,
            OmopTable::ObservationPeriod,
        ];
        let mut lines = Vec::new();
        for table in tables {
            if self.table_exists(table)? {
                lines.push(format!(
                    "{:<24} rows={}",
                    table.name(),
                    self.row_count(table).unwrap_or(0)
                ));
            } else {
                lines.push(format!(
                    "{:<24} missing{}",
                    table.name(),
                    if table.required_v01() {
                        " REQUIRED"
                    } else {
                        ""
                    }
                ));
            }
        }
        Ok(lines)
    }

    fn for_each_table_batch(
        &self,
        table: OmopTable,
        columns: &[ColumnSpec],
        filter: Option<&str>,
        f: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<u64>;
}
