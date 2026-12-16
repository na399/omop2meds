use omop2meds_concepts::{CodeMetadataBuilder, ConceptInfo, ConceptResolver, ResolvedConcept};
use omop2meds_core::arrow_ext::{first_time_us, BatchView};
use omop2meds_core::{
    ColumnSpec, ConversionReport, ConvertConfig, EventSink, MedsEvent, OmopBatchSource, OmopTable,
};
use std::time::{Duration, Instant};

use tracing::info;

pub struct EventizeContext<'a> {
    pub cfg: &'a ConvertConfig,
    pub resolver: &'a ConceptResolver,
    pub code_metadata: &'a mut CodeMetadataBuilder,
    pub report: &'a mut ConversionReport,
    pub progress: Option<BatchProgress>,
}

#[derive(Debug, Clone)]
pub struct BatchProgress {
    table: &'static str,
    batches: u64,
    rows: u64,
    total_rows: Option<u64>,
    every_batches: u64,
    started: Instant,
}

impl BatchProgress {
    pub fn new(table: OmopTable, total_rows: Option<u64>, every_batches: u64) -> Self {
        Self {
            table: table.name(),
            batches: 0,
            rows: 0,
            total_rows,
            every_batches: every_batches.max(1),
            started: Instant::now(),
        }
    }

    pub fn record_batch(&mut self, rows: usize) {
        self.batches += 1;
        self.rows += rows as u64;
        if self.batches == 1 || self.batches.is_multiple_of(self.every_batches) {
            self.log(false);
        }
    }

    pub fn finish(mut self) {
        self.log(true);
    }

    fn log(&mut self, done: bool) {
        let elapsed = self.started.elapsed();
        let rows_per_sec = rows_per_second(self.rows, elapsed);
        let eta_seconds = self
            .total_rows
            .and_then(|total| estimate_eta_seconds(total, self.rows, rows_per_sec));
        info!(
            table = self.table,
            batches = self.batches,
            rows = self.rows,
            total_rows = self.total_rows,
            rows_per_sec,
            eta_seconds,
            elapsed_seconds = elapsed.as_secs_f64(),
            done,
            "eventize progress"
        );
    }
}

fn rows_per_second(rows: u64, elapsed: Duration) -> f64 {
    let secs = elapsed.as_secs_f64();
    if secs > 0.0 {
        rows as f64 / secs
    } else {
        0.0
    }
}

fn estimate_eta_seconds(total_rows: u64, rows: u64, rows_per_sec: f64) -> Option<f64> {
    if rows_per_sec <= 0.0 || rows >= total_rows {
        return None;
    }
    Some((total_rows - rows) as f64 / rows_per_sec)
}

impl<'a> EventizeContext<'a> {
    pub fn observe_synthetic(&mut self, code: impl Into<String>, description: impl Into<String>) {
        self.code_metadata
            .observe_synthetic(code, description, self.report);
    }

    pub fn begin_table_progress(&mut self, source: &dyn OmopBatchSource, table: OmopTable) {
        let every = self.cfg.conversion.progress_every_batches;
        self.progress = if every == 0 {
            None
        } else {
            Some(BatchProgress::new(
                table,
                source.row_count(table).ok(),
                every,
            ))
        };
    }

    pub fn record_batch_progress(&mut self, rows: usize) {
        if let Some(progress) = self.progress.as_mut() {
            progress.record_batch(rows);
        }
    }

    pub fn finish_table_progress(&mut self) {
        if let Some(progress) = self.progress.take() {
            progress.finish();
        }
    }

    pub fn resolve(&mut self, mapped: Option<i64>, source: Option<i64>) -> Option<ResolvedConcept> {
        self.resolve_for_table(None, mapped, source)
    }

    fn resolve_for_table(
        &mut self,
        table: Option<OmopTable>,
        mapped: Option<i64>,
        source: Option<i64>,
    ) -> Option<ResolvedConcept> {
        if let Some(res) = self.resolver.resolve(
            self.cfg.conversion.concept_mode,
            mapped,
            source,
            self.report,
        ) {
            return Some(res);
        }
        if self.cfg.conversion.allow_missing_concepts {
            // OMOP concept ID zero denotes no mapping, so it cannot identify an event type.
            let concept_id = mapped
                .filter(|id| *id > 0)
                .or(source.filter(|id| *id > 0))
                .unwrap_or(0);
            let (code, concept_name) = match (concept_id, table) {
                (0, Some(table)) => (
                    format!("OMOP//UNKNOWN//{}", table.name()),
                    format!("Unknown concept in {}", table.name()),
                ),
                _ => (format!("OMOP//{concept_id}"), "Unknown concept".into()),
            };
            let info = ConceptInfo {
                concept_id,
                vocabulary_id: "OMOP".into(),
                concept_code: concept_id.to_string(),
                concept_name,
                domain_id: String::new(),
                concept_class_id: String::new(),
                standard_concept: None,
                invalid_reason: Some("missing".into()),
            };
            self.report.concepts.synthetic += 1;
            return Some(ResolvedConcept {
                concept_id,
                code,
                info,
                used_source_fallback: false,
                used_source_mode: false,
            });
        }
        self.report.concepts.missing += 1;
        None
    }
}

pub fn observe_global_synthetic(ctx: &mut EventizeContext<'_>) {
    ctx.observe_synthetic("MEDS_BIRTH", "MEDS birth event");
    ctx.observe_synthetic("MEDS_DEATH", "MEDS death event");
    ctx.observe_synthetic("OBSERVATION_PERIOD//start", "Observation period start");
    ctx.observe_synthetic("OBSERVATION_PERIOD//end", "Observation period end");
}

pub fn process_table(
    source: &dyn OmopBatchSource,
    table: OmopTable,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    match table {
        OmopTable::Person => process_person(source, ctx, sink),
        OmopTable::Death => process_death(source, ctx, sink),
        OmopTable::ObservationPeriod => process_observation_period(source, ctx, sink),
        OmopTable::VisitOccurrence => process_visit_occurrence(source, ctx, sink),
        OmopTable::ConditionOccurrence => process_condition_occurrence(source, ctx, sink),
        OmopTable::DrugExposure => process_drug_exposure(source, ctx, sink),
        OmopTable::ProcedureOccurrence => process_procedure_occurrence(source, ctx, sink),
        OmopTable::Measurement => process_measurement(source, ctx, sink),
        OmopTable::Observation => process_observation(source, ctx, sink),
        OmopTable::DeviceExposure => process_device_exposure(source, ctx, sink),
        OmopTable::Specimen => process_specimen(source, ctx, sink),
        _ => Ok(()),
    }
}

pub fn event_tables_v1() -> &'static [OmopTable] {
    &[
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
    ]
}

pub fn process_all(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    observe_global_synthetic(ctx);

    process_person(source, ctx, sink)?;
    process_death(source, ctx, sink)?;
    process_observation_period(source, ctx, sink)?;
    process_visit_occurrence(source, ctx, sink)?;
    process_condition_occurrence(source, ctx, sink)?;
    process_drug_exposure(source, ctx, sink)?;
    process_procedure_occurrence(source, ctx, sink)?;
    process_measurement(source, ctx, sink)?;
    process_observation(source, ctx, sink)?;
    process_device_exposure(source, ctx, sink)?;
    process_specimen(source, ctx, sink)?;
    Ok(())
}

fn table_available(
    source: &dyn OmopBatchSource,
    table: OmopTable,
    ctx: &mut EventizeContext<'_>,
) -> anyhow::Result<bool> {
    let exists = source.table_exists(table)?;
    if !exists {
        if table.required_v01() || !ctx.cfg.conversion.allow_missing_optional_tables {
            source.require_table(table)?;
        } else {
            ctx.report
                .messages
                .push(format!("optional table {} missing; skipped", table.name()));
        }
    }
    Ok(exists)
}

fn process_person(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    let table = OmopTable::Person;
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let columns = [
        ColumnSpec::required("person_id"),
        ColumnSpec::optional("birth_datetime"),
        ColumnSpec::optional("year_of_birth"),
        ColumnSpec::optional("month_of_birth"),
        ColumnSpec::optional("day_of_birth"),
        ColumnSpec::optional("gender_concept_id"),
        ColumnSpec::optional("race_concept_id"),
        ColumnSpec::optional("ethnicity_concept_id"),
    ];
    let mut emitted = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            let birth_time = first_time_us(&view, row, &["birth_datetime"])
                .or_else(|| birth_from_parts(&view, row));
            sink.push(MedsEvent::new(sid, birth_time, "MEDS_BIRTH", 1).with_table(table.name()))?;
            emitted += 1;

            for (name, col) in [
                ("GENDER", "gender_concept_id"),
                ("RACE", "race_concept_id"),
                ("ETHNICITY", "ethnicity_concept_id"),
            ] {
                if let Some(cid) = view.i64(col, row) {
                    if let Some(res) = ctx.resolve_for_table(Some(table), Some(cid), None) {
                        ctx.code_metadata.observe_resolved(&res, ctx.resolver);
                        let code = format!("{}//{}", name, res.concept_id);
                        let ev =
                            MedsEvent::new(sid, None, code.clone(), 0).with_table(table.name());
                        sink.push(ev)?;
                        ctx.observe_synthetic(code, format!("{}: {}", name, res.info.concept_name));
                        emitted += 1;
                    }
                }
            }
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    info!(table = table.name(), rows, emitted, "eventized table");
    Ok(())
}

fn birth_from_parts(view: &BatchView<'_>, row: usize) -> Option<i64> {
    let y = view.i64("year_of_birth", row)? as i32;
    let m = view.i64("month_of_birth", row).unwrap_or(1).clamp(1, 12) as u32;
    let d = view.i64("day_of_birth", row).unwrap_or(1).clamp(1, 28) as u32;
    chrono::NaiveDate::from_ymd_opt(y, m, d)?
        .and_hms_opt(0, 0, 0)
        .map(|dt| dt.and_utc().timestamp_micros())
}

fn process_death(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    let table = OmopTable::Death;
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let columns = [
        ColumnSpec::required("person_id"),
        ColumnSpec::optional("death_datetime"),
        ColumnSpec::optional("death_date"),
    ];
    let mut emitted = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            let Some(t) = first_time_us(&view, row, &["death_datetime", "death_date"]) else {
                continue;
            };
            sink.push(MedsEvent::new(sid, Some(t), "MEDS_DEATH", 100).with_table(table.name()))?;
            emitted += 1;
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    Ok(())
}

fn process_observation_period(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    let table = OmopTable::ObservationPeriod;
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let columns = [
        ColumnSpec::required("person_id"),
        ColumnSpec::optional("observation_period_start_date"),
        ColumnSpec::optional("observation_period_end_date"),
    ];
    let mut emitted = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            if let Some(t) = first_time_us(&view, row, &["observation_period_start_date"]) {
                sink.push(
                    MedsEvent::new(sid, Some(t), "OBSERVATION_PERIOD//start", 2)
                        .with_table(table.name()),
                )?;
                emitted += 1;
            }
            if let Some(t) = first_time_us(&view, row, &["observation_period_end_date"]) {
                sink.push(
                    MedsEvent::new(sid, Some(t), "OBSERVATION_PERIOD//end", 95)
                        .with_table(table.name()),
                )?;
                emitted += 1;
            }
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    Ok(())
}

fn process_visit_occurrence(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    let table = OmopTable::VisitOccurrence;
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let columns = [
        ColumnSpec::required("person_id"),
        ColumnSpec::optional("visit_occurrence_id"),
        ColumnSpec::optional("visit_concept_id"),
        ColumnSpec::optional("visit_source_concept_id"),
        ColumnSpec::optional("visit_start_datetime"),
        ColumnSpec::optional("visit_start_date"),
        ColumnSpec::optional("visit_end_datetime"),
        ColumnSpec::optional("visit_end_date"),
    ];
    let mut emitted = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            let vocc = view.i64("visit_occurrence_id", row);
            let res = ctx.resolve_for_table(
                Some(table),
                view.i64("visit_concept_id", row),
                view.i64("visit_source_concept_id", row),
            );
            let base = res
                .as_ref()
                .map(|r| {
                    ctx.code_metadata.observe_resolved(r, ctx.resolver);
                    r.code.clone()
                })
                .unwrap_or_else(|| "VISIT//UNKNOWN".to_string());
            if res.is_none() {
                ctx.observe_synthetic("VISIT//UNKNOWN", "Unknown visit concept");
            }
            if let Some(t) =
                first_time_us(&view, row, &["visit_start_datetime", "visit_start_date"])
            {
                let code = format!("{}//start", base);
                if let Some(r) = &res {
                    ctx.code_metadata
                        .observe_variant(r, code.clone(), "start", ctx.resolver);
                } else {
                    ctx.observe_synthetic(code.clone(), "Unknown visit start");
                }
                let mut ev = MedsEvent::new(sid, Some(t), code, 10).with_table(table.name());
                ev.visit_occurrence_id = vocc;
                ev.source_id = vocc;
                sink.push(ev)?;
                emitted += 1;
            }
            if let Some(t) = first_time_us(&view, row, &["visit_end_datetime", "visit_end_date"]) {
                let code = format!("{}//end", base);
                if let Some(r) = &res {
                    ctx.code_metadata
                        .observe_variant(r, code.clone(), "end", ctx.resolver);
                } else {
                    ctx.observe_synthetic(code.clone(), "Unknown visit end");
                }
                let mut ev = MedsEvent::new(sid, Some(t), code, 90).with_table(table.name());
                ev.visit_occurrence_id = vocc;
                ev.source_id = vocc;
                sink.push(ev)?;
                emitted += 1;
            }
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    Ok(())
}

fn process_condition_occurrence(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_start_end_domain(
        source,
        ctx,
        sink,
        OmopTable::ConditionOccurrence,
        "condition_occurrence_id",
        "condition_concept_id",
        "condition_source_concept_id",
        &["condition_start_datetime", "condition_start_date"],
        &["condition_end_datetime", "condition_end_date"],
        20,
    )
}

fn process_drug_exposure(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_start_end_domain(
        source,
        ctx,
        sink,
        OmopTable::DrugExposure,
        "drug_exposure_id",
        "drug_concept_id",
        "drug_source_concept_id",
        &["drug_exposure_start_datetime", "drug_exposure_start_date"],
        &["drug_exposure_end_datetime", "drug_exposure_end_date"],
        20,
    )
}

fn process_device_exposure(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_start_end_domain(
        source,
        ctx,
        sink,
        OmopTable::DeviceExposure,
        "device_exposure_id",
        "device_concept_id",
        "device_source_concept_id",
        &[
            "device_exposure_start_datetime",
            "device_exposure_start_date",
        ],
        &["device_exposure_end_datetime", "device_exposure_end_date"],
        20,
    )
}

#[allow(clippy::too_many_arguments)]
fn process_start_end_domain(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
    table: OmopTable,
    id_col: &'static str,
    mapped_col: &'static str,
    source_col: &'static str,
    start_cols: &[&'static str],
    end_cols: &[&'static str],
    rank: i16,
) -> anyhow::Result<()> {
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let mut columns = vec![
        ColumnSpec::required("person_id"),
        ColumnSpec::optional(id_col),
        ColumnSpec::optional(mapped_col),
        ColumnSpec::optional(source_col),
        ColumnSpec::optional("visit_occurrence_id"),
    ];
    for c in start_cols.iter().chain(end_cols.iter()) {
        columns.push(ColumnSpec::optional(c));
    }
    let mut emitted = 0u64;
    let mut skipped_concept = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            let Some(res) = ctx.resolve_for_table(
                Some(table),
                view.i64(mapped_col, row),
                view.i64(source_col, row),
            ) else {
                skipped_concept += 1;
                continue;
            };
            ctx.code_metadata.observe_resolved(&res, ctx.resolver);
            let source_id = view.i64(id_col, row);
            let visit_id = view.i64("visit_occurrence_id", row);
            if let Some(t) = first_time_us(&view, row, start_cols) {
                let code = if ctx.cfg.conversion.emit_end_events {
                    res.with_suffix("start")
                } else {
                    res.code.clone()
                };
                if ctx.cfg.conversion.emit_end_events {
                    ctx.code_metadata
                        .observe_variant(&res, code.clone(), "start", ctx.resolver);
                }
                let mut ev = MedsEvent::new(sid, Some(t), code, rank).with_table(table.name());
                ev.source_id = source_id;
                ev.visit_occurrence_id = visit_id;
                sink.push(ev)?;
                emitted += 1;
            }
            if ctx.cfg.conversion.emit_end_events {
                if let Some(t) = first_time_us(&view, row, end_cols) {
                    let code = res.with_suffix("end");
                    ctx.code_metadata
                        .observe_variant(&res, code.clone(), "end", ctx.resolver);
                    let mut ev = MedsEvent::new(sid, Some(t), code, 90).with_table(table.name());
                    ev.source_id = source_id;
                    ev.visit_occurrence_id = visit_id;
                    sink.push(ev)?;
                    emitted += 1;
                }
            }
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    r.skipped_missing_concept += skipped_concept;
    info!(
        table = table.name(),
        rows, emitted, skipped_concept, "eventized table"
    );
    Ok(())
}

fn process_procedure_occurrence(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_instant_domain(
        source,
        ctx,
        sink,
        OmopTable::ProcedureOccurrence,
        "procedure_occurrence_id",
        "procedure_concept_id",
        "procedure_source_concept_id",
        &["procedure_datetime", "procedure_date"],
        Some("quantity"),
        20,
    )
}

fn process_specimen(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_instant_domain(
        source,
        ctx,
        sink,
        OmopTable::Specimen,
        "specimen_id",
        "specimen_concept_id",
        "specimen_source_concept_id",
        &["specimen_datetime", "specimen_date"],
        Some("quantity"),
        20,
    )
}

#[allow(clippy::too_many_arguments)]
fn process_instant_domain(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
    table: OmopTable,
    id_col: &'static str,
    mapped_col: &'static str,
    source_col: &'static str,
    time_cols: &[&'static str],
    numeric_col: Option<&'static str>,
    rank: i16,
) -> anyhow::Result<()> {
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let mut columns = vec![
        ColumnSpec::required("person_id"),
        ColumnSpec::optional(id_col),
        ColumnSpec::optional(mapped_col),
        ColumnSpec::optional(source_col),
        ColumnSpec::optional("visit_occurrence_id"),
    ];
    for c in time_cols {
        columns.push(ColumnSpec::optional(c));
    }
    if let Some(c) = numeric_col {
        columns.push(ColumnSpec::optional(c));
    }
    let mut emitted = 0u64;
    let mut skipped_concept = 0u64;
    let mut skipped_time = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            let Some(t) = first_time_us(&view, row, time_cols) else {
                skipped_time += 1;
                continue;
            };
            let Some(res) = ctx.resolve_for_table(
                Some(table),
                view.i64(mapped_col, row),
                view.i64(source_col, row),
            ) else {
                skipped_concept += 1;
                continue;
            };
            ctx.code_metadata.observe_resolved(&res, ctx.resolver);
            let mut ev =
                MedsEvent::new(sid, Some(t), res.code.clone(), rank).with_table(table.name());
            ev.source_id = view.i64(id_col, row);
            ev.visit_occurrence_id = view.i64("visit_occurrence_id", row);
            if let Some(c) = numeric_col {
                ev.numeric_value = view.finite_f32(c, row);
            }
            sink.push(ev)?;
            emitted += 1;
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    r.skipped_missing_concept += skipped_concept;
    r.skipped_missing_time += skipped_time;
    Ok(())
}

fn process_measurement(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_value_domain(
        source,
        ctx,
        sink,
        OmopTable::Measurement,
        "measurement_id",
        "measurement_concept_id",
        "measurement_source_concept_id",
        &["measurement_datetime", "measurement_date"],
        "value_as_number",
        "value_as_string",
        20,
    )
}

fn process_observation(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
) -> anyhow::Result<()> {
    process_value_domain(
        source,
        ctx,
        sink,
        OmopTable::Observation,
        "observation_id",
        "observation_concept_id",
        "observation_source_concept_id",
        &["observation_datetime", "observation_date"],
        "value_as_number",
        "value_as_string",
        20,
    )
}

#[allow(clippy::too_many_arguments)]
fn process_value_domain(
    source: &dyn OmopBatchSource,
    ctx: &mut EventizeContext<'_>,
    sink: &mut dyn EventSink,
    table: OmopTable,
    id_col: &'static str,
    mapped_col: &'static str,
    source_col: &'static str,
    time_cols: &[&'static str],
    numeric_col: &'static str,
    text_col: &'static str,
    rank: i16,
) -> anyhow::Result<()> {
    if !table_available(source, table, ctx)? {
        return Ok(());
    }
    ctx.begin_table_progress(source, table);
    let mut columns = vec![
        ColumnSpec::required("person_id"),
        ColumnSpec::optional(id_col),
        ColumnSpec::optional(mapped_col),
        ColumnSpec::optional(source_col),
        ColumnSpec::optional(numeric_col),
        ColumnSpec::optional(text_col),
        ColumnSpec::optional("value_as_concept_id"),
        ColumnSpec::optional("unit_concept_id"),
        ColumnSpec::optional("visit_occurrence_id"),
    ];
    for c in time_cols {
        columns.push(ColumnSpec::optional(c));
    }
    let mut emitted = 0u64;
    let mut skipped_concept = 0u64;
    let mut skipped_time = 0u64;
    let mut cb = |batch| {
        let view = BatchView::new(&batch);
        ctx.record_batch_progress(view.num_rows());
        for row in 0..view.num_rows() {
            let Some(sid) = view.i64("person_id", row) else {
                continue;
            };
            let Some(t) = first_time_us(&view, row, time_cols) else {
                skipped_time += 1;
                continue;
            };
            let Some(res) = ctx.resolve_for_table(
                Some(table),
                view.i64(mapped_col, row),
                view.i64(source_col, row),
            ) else {
                skipped_concept += 1;
                continue;
            };
            ctx.code_metadata.observe_resolved(&res, ctx.resolver);
            let mut ev =
                MedsEvent::new(sid, Some(t), res.code.clone(), rank).with_table(table.name());
            ev.source_id = view.i64(id_col, row);
            ev.visit_occurrence_id = view.i64("visit_occurrence_id", row);
            ev.numeric_value = view.finite_f32(numeric_col, row);
            ev.text_value = view.string(text_col, row);
            ev.unit_concept_id = view.i64("unit_concept_id", row);
            ev.value_as_concept_id = view.i64("value_as_concept_id", row);
            sink.push(ev)?;
            emitted += 1;
        }
        Ok(())
    };
    let rows = source.for_each_table_batch(table, &columns, None, &mut cb)?;
    ctx.finish_table_progress();
    let r = ctx.report.table_mut(table.name());
    r.input_rows += rows;
    r.emitted_events += emitted;
    r.skipped_missing_concept += skipped_concept;
    r.skipped_missing_time += skipped_time;
    info!(
        table = table.name(),
        rows, emitted, skipped_concept, skipped_time, "eventized table"
    );
    Ok(())
}
