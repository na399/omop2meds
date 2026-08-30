-- Minimal OMOP-like DuckDB fixture for manual smoke testing.
-- Usage:
--   duckdb temp/minimal_omop.duckdb < scripts/minimal_omop_duckdb.sql

CREATE SCHEMA IF NOT EXISTS cdm;
CREATE SCHEMA IF NOT EXISTS vocab;

CREATE TABLE cdm.person (
  person_id BIGINT,
  year_of_birth INTEGER,
  month_of_birth INTEGER,
  day_of_birth INTEGER,
  gender_concept_id BIGINT,
  race_concept_id BIGINT,
  ethnicity_concept_id BIGINT
);

CREATE TABLE cdm.visit_occurrence (
  person_id BIGINT,
  visit_occurrence_id BIGINT,
  visit_concept_id BIGINT,
  visit_source_concept_id BIGINT,
  visit_start_datetime TIMESTAMP,
  visit_end_datetime TIMESTAMP
);

CREATE TABLE cdm.condition_occurrence (
  person_id BIGINT,
  condition_occurrence_id BIGINT,
  condition_concept_id BIGINT,
  condition_source_concept_id BIGINT,
  condition_start_datetime TIMESTAMP,
  condition_end_datetime TIMESTAMP,
  visit_occurrence_id BIGINT
);

CREATE TABLE cdm.measurement (
  person_id BIGINT,
  measurement_id BIGINT,
  measurement_concept_id BIGINT,
  measurement_source_concept_id BIGINT,
  measurement_datetime TIMESTAMP,
  value_as_number DOUBLE,
  value_as_string VARCHAR,
  value_as_concept_id BIGINT,
  unit_concept_id BIGINT,
  visit_occurrence_id BIGINT
);

CREATE TABLE vocab.concept (
  concept_id BIGINT,
  concept_name VARCHAR,
  domain_id VARCHAR,
  vocabulary_id VARCHAR,
  concept_class_id VARCHAR,
  standard_concept VARCHAR,
  concept_code VARCHAR,
  invalid_reason VARCHAR
);

CREATE TABLE vocab.concept_relationship (
  concept_id_1 BIGINT,
  concept_id_2 BIGINT,
  relationship_id VARCHAR,
  invalid_reason VARCHAR
);

CREATE TABLE vocab.vocabulary (
  vocabulary_id VARCHAR,
  vocabulary_name VARCHAR,
  vocabulary_version VARCHAR
);

INSERT INTO vocab.concept VALUES
  (1, 'Male', 'Gender', 'OMOP', 'Gender', 'S', 'M', NULL),
  (2, 'Black or African American', 'Race', 'OMOP', 'Race', 'S', 'Black', NULL),
  (3, 'Not Hispanic or Latino', 'Ethnicity', 'OMOP', 'Ethnicity', 'S', 'NHL', NULL),
  (9201, 'Inpatient Visit', 'Visit', 'OMOP', 'Visit', 'S', 'IP', NULL),
  (201826, 'Type 2 diabetes mellitus', 'Condition', 'SNOMED', 'Clinical Finding', 'S', '44054006', NULL),
  (3004249, 'Glucose [Mass/volume] in Blood', 'Measurement', 'LOINC', 'Lab Test', 'S', '2339-0', NULL),
  (8713, 'milligram per deciliter', 'Unit', 'UCUM', 'Unit', 'S', 'mg/dL', NULL);

INSERT INTO vocab.concept_relationship VALUES
  (201826, 201826, 'Maps to', NULL),
  (3004249, 3004249, 'Maps to', NULL);

INSERT INTO vocab.vocabulary VALUES ('SNOMED', 'SNOMED CT', 'demo'), ('LOINC', 'LOINC', 'demo'), ('OMOP', 'OMOP local', 'demo');

INSERT INTO cdm.person VALUES (1001, 1980, 1, 1, 1, 2, 3);
INSERT INTO cdm.visit_occurrence VALUES (1001, 10, 9201, NULL, '2023-01-01 08:00:00', '2023-01-03 12:00:00');
INSERT INTO cdm.condition_occurrence VALUES (1001, 20, 201826, NULL, '2023-01-01 09:00:00', NULL, 10);
INSERT INTO cdm.measurement VALUES (1001, 30, 3004249, NULL, '2023-01-01 10:00:00', 140.0, NULL, NULL, 8713, 10);
