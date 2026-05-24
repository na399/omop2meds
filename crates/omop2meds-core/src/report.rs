use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableReport {
    pub input_rows: u64,
    pub emitted_events: u64,
    pub skipped_missing_person: u64,
    pub skipped_missing_concept: u64,
    pub skipped_missing_time: u64,
    pub skipped_other: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConceptReport {
    pub resolved_mapped: u64,
    pub resolved_source_fallback: u64,
    pub resolved_source: u64,
    pub missing: u64,
    pub synthetic: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversionReport {
    pub dataset_name: String,
    pub dataset_version: String,
    pub omop_version: String,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub source_kind: String,
    pub event_schema: String,
    pub vocab_schema: String,
    pub tables: BTreeMap<String, TableReport>,
    pub concepts: ConceptReport,
    pub messages: Vec<String>,
}

impl ConversionReport {
    pub fn new(
        dataset_name: String,
        dataset_version: String,
        omop_version: String,
        event_schema: String,
        vocab_schema: String,
    ) -> Self {
        Self {
            dataset_name,
            dataset_version,
            omop_version,
            started_at: Utc::now(),
            finished_at: None,
            source_kind: "duckdb".to_string(),
            event_schema,
            vocab_schema,
            tables: BTreeMap::new(),
            concepts: ConceptReport::default(),
            messages: Vec::new(),
        }
    }

    pub fn table_mut(&mut self, table: &'static str) -> &mut TableReport {
        self.tables.entry(table.to_string()).or_default()
    }

    pub fn merge_from(&mut self, other: ConversionReport) {
        for (table, r) in other.tables {
            let dst = self.tables.entry(table).or_default();
            dst.input_rows += r.input_rows;
            dst.emitted_events += r.emitted_events;
            dst.skipped_missing_person += r.skipped_missing_person;
            dst.skipped_missing_concept += r.skipped_missing_concept;
            dst.skipped_missing_time += r.skipped_missing_time;
            dst.skipped_other += r.skipped_other;
        }
        self.concepts.resolved_mapped += other.concepts.resolved_mapped;
        self.concepts.resolved_source_fallback += other.concepts.resolved_source_fallback;
        self.concepts.resolved_source += other.concepts.resolved_source;
        self.concepts.missing += other.concepts.missing;
        self.concepts.synthetic += other.concepts.synthetic;
        self.messages.extend(other.messages);
    }

    pub fn finish(&mut self) {
        self.finished_at = Some(Utc::now());
    }
}
