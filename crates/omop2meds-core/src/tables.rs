use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaRole {
    Event,
    Vocab,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OmopTable {
    Person,
    Death,
    ObservationPeriod,
    VisitOccurrence,
    ConditionOccurrence,
    DrugExposure,
    ProcedureOccurrence,
    Measurement,
    Observation,
    DeviceExposure,
    Specimen,
    Concept,
    ConceptRelationship,
    Vocabulary,
    Domain,
    ConceptClass,
    Relationship,
    ConceptAncestor,
    DrugStrength,
}

impl OmopTable {
    pub fn name(self) -> &'static str {
        match self {
            OmopTable::Person => "person",
            OmopTable::Death => "death",
            OmopTable::ObservationPeriod => "observation_period",
            OmopTable::VisitOccurrence => "visit_occurrence",
            OmopTable::ConditionOccurrence => "condition_occurrence",
            OmopTable::DrugExposure => "drug_exposure",
            OmopTable::ProcedureOccurrence => "procedure_occurrence",
            OmopTable::Measurement => "measurement",
            OmopTable::Observation => "observation",
            OmopTable::DeviceExposure => "device_exposure",
            OmopTable::Specimen => "specimen",
            OmopTable::Concept => "concept",
            OmopTable::ConceptRelationship => "concept_relationship",
            OmopTable::Vocabulary => "vocabulary",
            OmopTable::Domain => "domain",
            OmopTable::ConceptClass => "concept_class",
            OmopTable::Relationship => "relationship",
            OmopTable::ConceptAncestor => "concept_ancestor",
            OmopTable::DrugStrength => "drug_strength",
        }
    }

    pub fn role(self) -> SchemaRole {
        match self {
            OmopTable::Concept
            | OmopTable::ConceptRelationship
            | OmopTable::Vocabulary
            | OmopTable::Domain
            | OmopTable::ConceptClass
            | OmopTable::Relationship
            | OmopTable::ConceptAncestor
            | OmopTable::DrugStrength => SchemaRole::Vocab,
            _ => SchemaRole::Event,
        }
    }

    pub fn required_v01(self) -> bool {
        matches!(
            self,
            OmopTable::Person
                | OmopTable::VisitOccurrence
                | OmopTable::Concept
                | OmopTable::ConceptRelationship
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ColumnSpec {
    pub name: &'static str,
    pub required: bool,
}

impl ColumnSpec {
    pub const fn required(name: &'static str) -> Self {
        Self {
            name,
            required: true,
        }
    }
    pub const fn optional(name: &'static str) -> Self {
        Self {
            name,
            required: false,
        }
    }
}

pub const V01_CACHE_TABLES: &[OmopTable] = &[
    OmopTable::Person,
    OmopTable::Death,
    OmopTable::ObservationPeriod,
    OmopTable::VisitOccurrence,
    OmopTable::ConditionOccurrence,
    OmopTable::DrugExposure,
    OmopTable::ProcedureOccurrence,
    OmopTable::Measurement,
    OmopTable::Observation,
    OmopTable::DeviceExposure,
    OmopTable::Specimen,
    OmopTable::Concept,
    OmopTable::ConceptRelationship,
    OmopTable::Vocabulary,
];
