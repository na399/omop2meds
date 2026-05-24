use std::fs;
use std::path::Path;

use ahash::AHashMap;
use omop2meds_core::arrow_ext::BatchView;
use omop2meds_core::{ColumnSpec, ConceptMode, ConversionReport, OmopBatchSource, OmopTable};
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConceptInfo {
    pub concept_id: i64,
    pub vocabulary_id: String,
    pub concept_code: String,
    pub concept_name: String,
    pub domain_id: String,
    pub concept_class_id: String,
    pub standard_concept: Option<String>,
    pub invalid_reason: Option<String>,
}

impl ConceptInfo {
    pub fn base_code(&self) -> String {
        format!("{}//{}", self.vocabulary_id, self.concept_id)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedConcept {
    pub concept_id: i64,
    pub code: String,
    pub info: ConceptInfo,
    pub used_source_fallback: bool,
    pub used_source_mode: bool,
}

impl ResolvedConcept {
    pub fn with_suffix(&self, suffix: &str) -> String {
        format!("{}//{}", self.code, suffix)
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct ConceptResolver {
    pub concept_by_id: AHashMap<i64, ConceptInfo>,
    pub maps_to: AHashMap<i64, i64>,
    pub parent_codes_by_id: AHashMap<i64, Vec<i64>>,
}

const CONCEPT_INDEX_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConceptIndexEnvelope {
    version: u32,
    vocab_schema: String,
    concept_rows: u64,
    relationship_rows: u64,
    resolver: ConceptResolver,
}

impl ConceptResolver {
    pub fn from_source(source: &dyn OmopBatchSource) -> anyhow::Result<Self> {
        let mut resolver = ConceptResolver::default();
        resolver.load_concepts(source)?;
        resolver.load_relationships(source)?;
        debug!(
            concepts = resolver.concept_by_id.len(),
            maps_to = resolver.maps_to.len(),
            "built concept resolver"
        );
        Ok(resolver)
    }

    pub fn save_index(&self, path: impl AsRef<Path>) -> anyhow::Result<()> {
        self.save_index_with_metadata(
            path,
            "main",
            self.concept_by_id.len() as u64,
            self.maps_to.len() as u64,
        )
    }

    pub fn save_index_with_metadata(
        &self,
        path: impl AsRef<Path>,
        vocab_schema: &str,
        concept_rows: u64,
        relationship_rows: u64,
    ) -> anyhow::Result<()> {
        if let Some(parent) = path.as_ref().parent() {
            fs::create_dir_all(parent)?;
        }
        let envelope = ConceptIndexEnvelope {
            version: CONCEPT_INDEX_VERSION,
            vocab_schema: vocab_schema.to_string(),
            concept_rows,
            relationship_rows: relationship_rows,
            resolver: self.clone(),
        };
        fs::write(path, bincode::serialize(&envelope)?)?;
        Ok(())
    }

    pub fn load_index(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        Self::load_index_with_metadata(path, "main", 0, 0).map(|(resolver, _)| resolver)
    }

    pub fn load_index_with_metadata(
        path: impl AsRef<Path>,
        vocab_schema: &str,
        concept_rows: u64,
        relationship_rows: u64,
    ) -> anyhow::Result<(Self, bool)> {
        let bytes = fs::read(path.as_ref())?;
        if let Ok(envelope) = bincode::deserialize::<ConceptIndexEnvelope>(&bytes) {
            if envelope.version != CONCEPT_INDEX_VERSION {
                anyhow::bail!("concept index version mismatch");
            }
            if envelope.vocab_schema != vocab_schema {
                anyhow::bail!("concept index vocab_schema mismatch");
            }
            if concept_rows > 0 && envelope.concept_rows != concept_rows {
                anyhow::bail!("concept index concept row count mismatch");
            }
            if relationship_rows > 0 && envelope.relationship_rows != relationship_rows {
                anyhow::bail!("concept index relationship row count mismatch");
            }
            return Ok((envelope.resolver, true));
        }
        // Legacy bincode index without envelope.
        Ok((bincode::deserialize(&bytes)?, false))
    }

    fn load_concepts(&mut self, source: &dyn OmopBatchSource) -> anyhow::Result<()> {
        source.for_each_table_batch(
            OmopTable::Concept,
            &[
                ColumnSpec::required("concept_id"),
                ColumnSpec::optional("concept_name"),
                ColumnSpec::optional("domain_id"),
                ColumnSpec::optional("vocabulary_id"),
                ColumnSpec::optional("concept_class_id"),
                ColumnSpec::optional("standard_concept"),
                ColumnSpec::optional("concept_code"),
                ColumnSpec::optional("invalid_reason"),
            ],
            None,
            &mut |batch| {
                let view = BatchView::new(&batch);
                for row in 0..view.num_rows() {
                    let Some(concept_id) = view.i64("concept_id", row) else {
                        continue;
                    };
                    if concept_id == 0 {
                        continue;
                    }
                    let info = ConceptInfo {
                        concept_id,
                        vocabulary_id: view
                            .string("vocabulary_id", row)
                            .unwrap_or_else(|| "OMOP".to_string()),
                        concept_code: view
                            .string("concept_code", row)
                            .unwrap_or_else(|| concept_id.to_string()),
                        concept_name: view
                            .string("concept_name", row)
                            .unwrap_or_else(|| concept_id.to_string()),
                        domain_id: view.string("domain_id", row).unwrap_or_default(),
                        concept_class_id: view.string("concept_class_id", row).unwrap_or_default(),
                        standard_concept: view.string("standard_concept", row),
                        invalid_reason: view.string("invalid_reason", row),
                    };
                    self.concept_by_id.insert(concept_id, info);
                }
                Ok(())
            },
        )?;
        Ok(())
    }

    fn load_relationships(&mut self, source: &dyn OmopBatchSource) -> anyhow::Result<()> {
        source.for_each_table_batch(
            OmopTable::ConceptRelationship,
            &[
                ColumnSpec::required("concept_id_1"),
                ColumnSpec::required("concept_id_2"),
                ColumnSpec::required("relationship_id"),
                ColumnSpec::optional("invalid_reason"),
            ],
            None,
            &mut |batch| {
                let view = BatchView::new(&batch);
                for row in 0..view.num_rows() {
                    let rel = view.string("relationship_id", row).unwrap_or_default();
                    if rel != "Maps to" {
                        continue;
                    }
                    if view.string("invalid_reason", row).is_some() {
                        continue;
                    }
                    let Some(c1) = view.i64("concept_id_1", row) else {
                        continue;
                    };
                    let Some(c2) = view.i64("concept_id_2", row) else {
                        continue;
                    };
                    if c1 == 0 || c2 == 0 {
                        continue;
                    }
                    self.maps_to.entry(c1).or_insert(c2);
                    self.parent_codes_by_id.entry(c1).or_default().push(c2);
                }
                Ok(())
            },
        )?;
        Ok(())
    }

    pub fn resolve(
        &self,
        mode: ConceptMode,
        mapped_concept_id: Option<i64>,
        source_concept_id: Option<i64>,
        report: &mut ConversionReport,
    ) -> Option<ResolvedConcept> {
        let mapped = clean_id(mapped_concept_id);
        let source = clean_id(source_concept_id);
        let selected = match mode {
            ConceptMode::Mapped => mapped,
            ConceptMode::Source => source.or(mapped),
            ConceptMode::MappedWithSourceFallback => {
                if let Some(m) = mapped {
                    Some(m)
                } else if let Some(src) = source {
                    self.maps_to.get(&src).copied().or(Some(src))
                } else {
                    None
                }
            }
        }?;
        let info = self
            .concept_by_id
            .get(&selected)
            .cloned()
            .or_else(|| source.and_then(|src| self.concept_by_id.get(&src).cloned()))?;
        let used_source_fallback = mapped.is_none()
            && source.is_some()
            && matches!(mode, ConceptMode::MappedWithSourceFallback);
        let used_source_mode = matches!(mode, ConceptMode::Source);
        if used_source_fallback {
            report.concepts.resolved_source_fallback += 1;
        } else if used_source_mode {
            report.concepts.resolved_source += 1;
        } else {
            report.concepts.resolved_mapped += 1;
        }
        Some(ResolvedConcept {
            concept_id: info.concept_id,
            code: info.base_code(),
            info,
            used_source_fallback,
            used_source_mode,
        })
    }

    pub fn concept_code(&self, concept_id: i64) -> Option<String> {
        self.concept_by_id.get(&concept_id).map(|c| c.base_code())
    }

    pub fn parent_codes(&self, concept_id: i64) -> Vec<String> {
        self.parent_codes_by_id
            .get(&concept_id)
            .into_iter()
            .flatten()
            .filter_map(|pid| self.concept_code(*pid))
            .collect()
    }

    pub fn warn_missing_concept(&self, id: Option<i64>) {
        if let Some(id) = id {
            warn!(
                concept_id = id,
                "concept id was not present in concept table"
            );
        }
    }
}

fn clean_id(x: Option<i64>) -> Option<i64> {
    match x {
        Some(v) if v > 0 => Some(v),
        _ => None,
    }
}
