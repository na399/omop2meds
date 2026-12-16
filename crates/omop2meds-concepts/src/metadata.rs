use ahash::AHashMap;
use omop2meds_core::ConversionReport;
use serde::{Deserialize, Serialize};

use crate::{ConceptResolver, ResolvedConcept};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodeMetadataRow {
    pub code: String,
    pub description: Option<String>,
    pub parent_codes: Vec<String>,
    pub concept_id: Option<i64>,
    pub vocabulary_id: Option<String>,
    pub concept_code: Option<String>,
    pub domain_id: Option<String>,
    pub concept_class_id: Option<String>,
    pub standard_concept: Option<String>,
    pub invalid_reason: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct CodeMetadataBuilder {
    rows: AHashMap<String, CodeMetadataRow>,
}

impl CodeMetadataBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn observe_synthetic(
        &mut self,
        code: impl Into<String>,
        description: impl Into<String>,
        report: &mut ConversionReport,
    ) {
        let code = code.into();
        if !self.rows.contains_key(&code) {
            self.rows.insert(
                code.clone(),
                CodeMetadataRow {
                    code,
                    description: Some(description.into()),
                    parent_codes: Vec::new(),
                    concept_id: None,
                    vocabulary_id: None,
                    concept_code: None,
                    domain_id: None,
                    concept_class_id: None,
                    standard_concept: None,
                    invalid_reason: None,
                },
            );
            report.concepts.synthetic += 1;
        }
    }

    pub fn observe_resolved(&mut self, resolved: &ResolvedConcept, resolver: &ConceptResolver) {
        self.observe_resolved_with_code(resolved, resolved.code.clone(), None, resolver);
    }

    pub fn observe_variant(
        &mut self,
        resolved: &ResolvedConcept,
        code: impl Into<String>,
        description_suffix: &str,
        resolver: &ConceptResolver,
    ) {
        self.observe_resolved_with_code(resolved, code.into(), Some(description_suffix), resolver);
    }

    fn observe_resolved_with_code(
        &mut self,
        resolved: &ResolvedConcept,
        code: String,
        suffix: Option<&str>,
        resolver: &ConceptResolver,
    ) {
        if self.rows.contains_key(&code) {
            return;
        }
        let mut description = resolved.info.concept_name.to_string();
        if let Some(suffix) = suffix {
            description.push_str(" [");
            description.push_str(suffix);
            description.push(']');
        }
        self.rows.insert(
            code.clone(),
            CodeMetadataRow {
                code,
                description: Some(description),
                parent_codes: resolver.parent_codes(resolved.concept_id),
                concept_id: Some(resolved.concept_id),
                vocabulary_id: Some(resolved.info.vocabulary_id.to_string()),
                concept_code: Some(resolved.info.concept_code.to_string()),
                domain_id: Some(resolved.info.domain_id.to_string()),
                concept_class_id: Some(resolved.info.concept_class_id.to_string()),
                standard_concept: resolved
                    .info
                    .standard_concept
                    .as_ref()
                    .map(|x| x.to_string()),
                invalid_reason: resolved.info.invalid_reason.as_ref().map(|x| x.to_string()),
            },
        );
    }

    pub fn merge(&mut self, other: CodeMetadataBuilder) {
        for (code, row) in other.rows {
            self.rows.entry(code).or_insert(row);
        }
    }

    pub fn rows(&self) -> Vec<CodeMetadataRow> {
        let mut rows = self.rows.values().cloned().collect::<Vec<_>>();
        rows.sort_by(|a, b| a.code.cmp(&b.code));
        rows
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}
