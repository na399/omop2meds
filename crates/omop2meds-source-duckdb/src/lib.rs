use std::collections::HashSet;
use std::path::Path;

use arrow::record_batch::RecordBatch;
use duckdb::{AccessMode, Config, Connection, OptionalExt};
use omop2meds_core::{ColumnSpec, Omop2MedsError, OmopTable, SchemaRole, OmopBatchSource};
use tracing::debug;

pub struct DuckDbSource {
    conn: Connection,
    pub event_schema: String,
    pub vocab_schema: String,
    pub table_prefix: String,
}

impl DuckDbSource {
    pub fn open(path: impl AsRef<Path>, event_schema: impl Into<String>, vocab_schema: impl Into<String>) -> anyhow::Result<Self> {
        Self::open_with_prefix(path, event_schema, vocab_schema, "")
    }

    pub fn open_with_prefix(
        path: impl AsRef<Path>,
        event_schema: impl Into<String>,
        vocab_schema: impl Into<String>,
        table_prefix: impl Into<String>,
    ) -> anyhow::Result<Self> {
        let config = Config::default().access_mode(AccessMode::ReadOnly)?;
        let conn = Connection::open_with_flags(path, config)?;
        Ok(Self {
            conn,
            event_schema: event_schema.into(),
            vocab_schema: vocab_schema.into(),
            table_prefix: table_prefix.into(),
        })
    }

    pub fn schema_for_role(&self, role: SchemaRole) -> &str {
        match role {
            SchemaRole::Event => &self.event_schema,
            SchemaRole::Vocab => &self.vocab_schema,
        }
    }

    pub fn schema_for_table(&self, table: OmopTable) -> &str {
        self.schema_for_role(table.role())
    }

    pub fn qualified_table(&self, table: OmopTable) -> String {
        format!(
            "{}.{}",
            quote_ident(self.schema_for_table(table)),
            quote_ident(&format!("{}{}", self.table_prefix, table.name())),
        )
    }

    pub fn table_exists(&self, table: OmopTable) -> anyhow::Result<bool> {
        let schema = self.schema_for_table(table);
        let sql = "SELECT 1 FROM information_schema.tables WHERE table_schema = ?1 AND table_name = ?2 LIMIT 1";
        let table_name = format!("{}{}", self.table_prefix, table.name());
        let exists: Option<i32> = self.conn.query_row(sql, [schema, &table_name], |row| row.get(0)).optional()?;
        Ok(exists.is_some())
    }

    pub fn row_count(&self, table: OmopTable) -> anyhow::Result<u64> {
        let sql = format!("SELECT COUNT(*) FROM {}", self.qualified_table(table));
        let v: i64 = self.conn.query_row(&sql, [], |row| row.get(0))?;
        Ok(v as u64)
    }

    pub fn table_columns(&self, table: OmopTable) -> anyhow::Result<HashSet<String>> {
        let schema = self.schema_for_table(table);
        let table_name = format!("{}{}", self.table_prefix, table.name());
        let mut stmt = self.conn.prepare("SELECT column_name FROM information_schema.columns WHERE table_schema = ?1 AND table_name = ?2")?;
        let rows = stmt.query_map([schema, &table_name], |row| row.get::<_, String>(0))?;
        let mut cols = HashSet::new();
        for row in rows {
            cols.insert(row?);
        }
        Ok(cols)
    }

    pub fn require_table(&self, table: OmopTable) -> anyhow::Result<()> {
        if !self.table_exists(table)? {
            return Err(Omop2MedsError::MissingRequiredTable { schema: self.schema_for_table(table).to_string(), table: table.name().to_string() }.into());
        }
        Ok(())
    }

    pub fn inspect_v01(&self) -> anyhow::Result<Vec<String>> {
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
            let exists = self.table_exists(table)?;
            if exists {
                let count = self.row_count(table).unwrap_or(0);
                lines.push(format!("{}.{:<24} rows={}", self.schema_for_table(table), table.name(), count));
            } else {
                lines.push(format!("{}.{:<24} missing{}", self.schema_for_table(table), table.name(), if table.required_v01() { " REQUIRED" } else { "" }));
            }
        }
        Ok(lines)
    }

    pub fn projection_sql(&self, table: OmopTable, columns: &[ColumnSpec]) -> anyhow::Result<String> {
        self.projection_sql_with_filter(table, columns, None)
    }

    pub fn projection_sql_with_filter(&self, table: OmopTable, columns: &[ColumnSpec], filter: Option<&str>) -> anyhow::Result<String> {
        self.require_table(table)?;
        let existing = self.table_columns(table)?;
        let mut exprs = Vec::new();
        for c in columns {
            if existing.contains(c.name) {
                exprs.push(format!("{} AS {}", quote_ident(c.name), quote_ident(c.name)));
            } else if c.required {
                return Err(Omop2MedsError::MissingRequiredColumn {
                    schema: self.schema_for_table(table).to_string(),
                    table: table.name().to_string(),
                    column: c.name.to_string(),
                }.into());
            } else {
                exprs.push(format!("NULL AS {}", quote_ident(c.name)));
            }
        }
        let mut sql = format!("SELECT {} FROM {}", exprs.join(", "), self.qualified_table(table));
        if let Some(filter) = filter {
            sql.push_str(" WHERE ");
            sql.push_str(filter);
        }
        Ok(sql)
    }

    pub fn for_each_batch<F>(&self, sql: &str, mut f: F) -> anyhow::Result<u64>
    where
        F: FnMut(RecordBatch) -> anyhow::Result<()>,
    {
        debug!(%sql, "running DuckDB Arrow query");
        let mut stmt = self.conn.prepare(sql)?;
        let arrow = stmt.query_arrow([])?;
        let mut rows = 0u64;
        for batch in arrow {
            rows += batch.num_rows() as u64;
            f(batch)?;
        }
        Ok(rows)
    }

    pub fn query_batches(&self, sql: &str) -> anyhow::Result<Vec<RecordBatch>> {
        let mut out = Vec::new();
        self.for_each_batch(sql, |b| { out.push(b); Ok(()) })?;
        Ok(out)
    }

}

pub fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

impl OmopBatchSource for DuckDbSource {
    fn table_exists(&self, table: OmopTable) -> anyhow::Result<bool> { DuckDbSource::table_exists(self, table) }
    fn require_table(&self, table: OmopTable) -> anyhow::Result<()> { DuckDbSource::require_table(self, table) }
    fn row_count(&self, table: OmopTable) -> anyhow::Result<u64> { DuckDbSource::row_count(self, table) }
    fn inspect_v1(&self) -> anyhow::Result<Vec<String>> { DuckDbSource::inspect_v01(self) }

    fn for_each_table_batch(
        &self,
        table: OmopTable,
        columns: &[ColumnSpec],
        filter: Option<&str>,
        f: &mut dyn FnMut(RecordBatch) -> anyhow::Result<()>,
    ) -> anyhow::Result<u64> {
        let sql = self.projection_sql_with_filter(table, columns, filter)?;
        self.for_each_batch(&sql, |batch| f(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::DuckDbSource;
    use duckdb::Connection;

    #[test]
    fn source_connection_is_read_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("source.duckdb");
        let connection = Connection::open(&path).expect("create source");
        connection
            .execute_batch("CREATE TABLE person(person_id BIGINT)")
            .expect("create fixture");
        drop(connection);

        let source = DuckDbSource::open(&path, "main", "main").expect("open source");
        assert!(source.conn.execute_batch("CREATE TABLE forbidden(value BIGINT)").is_err());
    }
}
