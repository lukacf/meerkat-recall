//! Collect-all adoption preflight and the shared revision accounting.
//!
//! Import and `data-migrate-validate` run the same group, revision-selection
//! and lineage checks. Every refusal is collected with its class, count and
//! affected identities; nothing stops on the first new data shape. No target
//! is opened and no model is called.

use super::{group_rows, snapshot_plan, PreparedGroup};
use elephant_storage::historical_adoption::{
    verify_historical_lineage, HistoricalAdoptionInput, HistoricalRevisionChoice,
    HistoricalRevisionDisposition, HistoricalSourceGroup,
};
use elephant_types::records::doc_revision::RevisionStatus;
use elephant_types::records::{Doc, DocRevision};
use elephant_types::{Link, RecordId};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// Per-document result of the shared revision rule.
#[derive(Debug, Clone)]
pub struct DocumentOutcome {
    id: String,
    disposition: HistoricalRevisionDisposition,
    reason: Option<&'static str>,
    stored_hash_differs: bool,
    empty_text: bool,
    retained: Vec<RevisionStatus>,
    derived_superseded: u64,
    unaddressable_nodes: u64,
}

impl DocumentOutcome {
    pub(super) fn new(
        document: &Doc,
        revisions: &[DocRevision],
        choice: &HistoricalRevisionChoice,
    ) -> Self {
        let (reason, stored_hash_differs, retained, derived_superseded) = match choice {
            HistoricalRevisionChoice::Original { selection, .. } => (
                None,
                selection.as_ref().is_some_and(|s| s.stored_hash_differs),
                selection
                    .as_ref()
                    .map(|s| s.retained_revisions.values().copied().collect())
                    .unwrap_or_default(),
                selection
                    .as_ref()
                    .map_or(0, |s| s.derived_superseded.len() as u64),
            ),
            HistoricalRevisionChoice::Derived { selection, .. } => (
                Some(if revisions.is_empty() {
                    "zero_revisions"
                } else {
                    "no_active_text_match"
                }),
                false,
                selection.retained_revisions.values().copied().collect(),
                selection.derived_superseded.len() as u64,
            ),
            HistoricalRevisionChoice::RetainOnly { reason } => {
                (Some(*reason), false, Vec::new(), 0)
            }
        };
        let unaddressable_nodes = match choice {
            HistoricalRevisionChoice::Original {
                selection: Some(selection),
                ..
            } => selection.unaddressable_nodes.len() as u64,
            _ => 0,
        };
        Self {
            id: document.base.id.to_string(),
            disposition: choice.disposition(),
            reason,
            stored_hash_differs,
            empty_text: document.text.is_empty(),
            retained,
            derived_superseded,
            unaddressable_nodes,
        }
    }
}

/// Retained-only documents: copied unchanged, not published.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct RetainedOnly {
    /// Live document rows retained natively without a publication.
    pub live: u64,
    /// Always zero: `ManagedArchiveV1` covers operational tables, not documents.
    pub archived: u64,
    pub reasons: BTreeMap<&'static str, u64>,
    /// Graph rows of retained groups that stay copied without a publication.
    pub relationship_effects: BTreeMap<&'static str, u64>,
}

/// Explicit counts carried by preflight, validate and the import report.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct RevisionAccounting {
    pub groups: u64,
    pub groups_published: u64,
    pub groups_retained_only: u64,
    pub documents: u64,
    /// One active original whose bytes equal the document text (includes the
    /// stored-hash-label subset below).
    pub active_original: u64,
    pub active_original_stored_hash_differs: u64,
    pub tie_resolved: u64,
    pub migration_derived: u64,
    pub migration_derived_by_reason: BTreeMap<&'static str, u64>,
    pub retained_only: RetainedOnly,
    pub empty_text_documents: u64,
    /// Non-selected originals of repaired documents, by unchanged stored status.
    pub retained_original_revisions: BTreeMap<String, u64>,
    /// Active originals read as superseded; stored statuses stay active.
    pub derived_superseded_interpretations: u64,
    /// Published documents with preserved nodes whose spans address no exact text.
    pub unaddressable_node_documents: u64,
    pub unaddressable_nodes: u64,
    /// Typed graph references to identities absent from the whole snapshot;
    /// the referencing rows are adopted unchanged.
    pub dangling_graph_references: BTreeMap<&'static str, u64>,
    /// Snapshot-group references recorded unresolved by the writer (absent
    /// from the target, or a tombstone outside the event-subject role).
    pub snapshot_unresolved_references: BTreeMap<String, u64>,
    pub snapshot_groups_with_unresolved_references: u64,
    /// Tombstoned entities referenced in a live role inside a document group;
    /// kept unchanged in the copy, not adopted as group dependencies.
    pub group_unresolved_tombstones: u64,
}

/// Affected identities for local reports only. Never published.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct AffectedIds {
    pub tie_resolved: Vec<String>,
    pub migration_derived: Vec<String>,
    pub stored_hash_differs: Vec<String>,
    pub retained_only: Vec<String>,
    pub unaddressable_nodes: Vec<String>,
    pub dangling_graph_references: Vec<String>,
    pub snapshot_unresolved_references: Vec<String>,
    pub group_unresolved_tombstones: Vec<String>,
}

impl RevisionAccounting {
    pub(super) fn add(&mut self, prepared: &PreparedGroup, ids: &mut AffectedIds) {
        self.groups += 1;
        let retained_group = prepared.rows.is_none();
        if retained_group {
            self.groups_retained_only += 1;
            for (table, count) in &prepared.graph {
                *self
                    .retained_only
                    .relationship_effects
                    .entry(table)
                    .or_default() += count;
            }
        } else {
            self.groups_published += 1;
            for (table, id) in &prepared.dangling {
                *self.dangling_graph_references.entry(table).or_default() += 1;
                ids.dangling_graph_references.push(format!("{table}:{id}"));
            }
            self.group_unresolved_tombstones += prepared.unresolved_tombstones.len() as u64;
            ids.group_unresolved_tombstones
                .extend(prepared.unresolved_tombstones.iter().cloned());
        }
        for outcome in &prepared.documents {
            self.documents += 1;
            if outcome.empty_text {
                self.empty_text_documents += 1;
            }
            if retained_group {
                self.retained_only.live += 1;
                *self
                    .retained_only
                    .reasons
                    .entry(
                        if outcome.disposition == HistoricalRevisionDisposition::RetainedOnly {
                            outcome.reason.unwrap_or("retained_only")
                        } else {
                            "usable_member_of_retained_group"
                        },
                    )
                    .or_default() += 1;
                ids.retained_only.push(outcome.id.clone());
                continue;
            }
            for status in &outcome.retained {
                *self
                    .retained_original_revisions
                    .entry(status.to_string())
                    .or_default() += 1;
            }
            self.derived_superseded_interpretations += outcome.derived_superseded;
            if outcome.unaddressable_nodes > 0 {
                self.unaddressable_node_documents += 1;
                self.unaddressable_nodes += outcome.unaddressable_nodes;
                ids.unaddressable_nodes.push(outcome.id.clone());
            }
            match outcome.disposition {
                HistoricalRevisionDisposition::ActiveOriginal => {
                    self.active_original += 1;
                    if outcome.stored_hash_differs {
                        self.active_original_stored_hash_differs += 1;
                        ids.stored_hash_differs.push(outcome.id.clone());
                    }
                }
                HistoricalRevisionDisposition::TieResolved => {
                    self.tie_resolved += 1;
                    ids.tie_resolved.push(outcome.id.clone());
                    if outcome.stored_hash_differs {
                        ids.stored_hash_differs.push(outcome.id.clone());
                    }
                }
                HistoricalRevisionDisposition::MigrationDerived => {
                    self.migration_derived += 1;
                    *self
                        .migration_derived_by_reason
                        .entry(outcome.reason.unwrap_or("derived"))
                        .or_default() += 1;
                    ids.migration_derived.push(outcome.id.clone());
                }
                // A retain-only document always makes its group retained.
                HistoricalRevisionDisposition::RetainedOnly => (),
            }
        }
    }
}

/// One refusal class with every affected group and document.
#[derive(Debug, Default, Clone, Serialize)]
pub struct Refusal {
    pub count: u64,
    pub groups: Vec<String>,
    pub documents: Vec<String>,
}

/// Accounting of the declared quote conversion and of graph rows classified
/// into snapshot groups, per table. The writer applies the same conversion
/// function to the same revisions, so these are the counts it commits.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct QuoteConversionAccounting {
    /// The declared version, absent when the plan declares none.
    pub version: Option<String>,
    /// Graph rows of published document groups whose spans were converted.
    pub rows_converted: BTreeMap<String, u64>,
    /// Spans converted, per table.
    pub spans_converted: BTreeMap<String, u64>,
    /// Spans kept unchanged in published document groups, per table and reason.
    pub group_spans_kept: BTreeMap<String, BTreeMap<String, u64>>,
    /// Graph rows of retained-only groups (no publication, no conversion).
    pub retained_group_rows: BTreeMap<String, u64>,
    /// Graph rows classified into snapshot groups, per table.
    pub snapshot_rows: BTreeMap<String, u64>,
    /// Spans of snapshot rows (never converted), per table and reason.
    pub snapshot_spans_kept: BTreeMap<String, BTreeMap<String, u64>>,
    /// Rows already converted by an earlier group (shared rows convert once).
    #[serde(skip)]
    pub(super) converted: BTreeSet<RecordId>,
}

impl QuoteConversionAccounting {
    fn kept(
        into: &mut BTreeMap<String, BTreeMap<String, u64>>,
        table: &str,
        kept: &BTreeMap<elephant_storage::historical_quote_conversion::QuoteKept, u64>,
    ) {
        for (reason, count) in kept {
            let reason = serde_json::to_value(reason)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_default();
            *into
                .entry(table.to_owned())
                .or_default()
                .entry(reason)
                .or_default() += count;
        }
    }

    /// Account one prepared document group with the writer's own conversion:
    /// the same function over the same copied original revisions (read from
    /// the immutable spool), each row converted once across groups.
    pub(super) fn add_group(
        &mut self,
        db: &Connection,
        prepared: &PreparedGroup,
    ) -> anyhow::Result<()> {
        let Some(rows) = &prepared.rows else {
            for (table, count) in &prepared.graph {
                *self
                    .retained_group_rows
                    .entry((*table).to_owned())
                    .or_default() += count;
            }
            return Ok(());
        };
        for record in rows.graph.iter().filter(|r| r.base().deleted_at.is_none()) {
            let mut loaded = Vec::new();
            for id in elephant_storage::historical_quote_conversion::span_revisions(record) {
                if !super::original_exists(db, "doc_revision", &id.to_string())? {
                    continue;
                }
                let revision: DocRevision =
                    serde_json::from_value(super::original(db, "doc_revision", &id.to_string())?)?;
                if revision.base.deleted_at.is_none() {
                    loaded.push(revision);
                }
            }
            let revisions: BTreeMap<RecordId, &DocRevision> = loaded
                .iter()
                .map(|revision| (revision.base.id.clone(), revision))
                .collect();
            let table = record.base().id.table().as_str().to_owned();
            let result =
                elephant_storage::historical_quote_conversion::convert_record(record, &revisions);
            if !result.conversions.is_empty() && self.converted.insert(record.base().id.clone()) {
                *self.rows_converted.entry(table.clone()).or_default() += 1;
                *self.spans_converted.entry(table.clone()).or_default() +=
                    result.conversions.len() as u64;
            }
            Self::kept(&mut self.group_spans_kept, &table, &result.kept);
        }
        Ok(())
    }

    /// Account one snapshot group: its rows and their (never converted) spans.
    pub(super) fn add_snapshot(
        &mut self,
        rows: &[elephant_storage::historical_adoption::HistoricalSnapshotGraphRow],
    ) {
        let none = BTreeMap::new();
        for row in rows {
            let table = row.record.base().id.table().as_str().to_owned();
            *self.snapshot_rows.entry(table.clone()).or_default() += 1;
            let result =
                elephant_storage::historical_quote_conversion::convert_record(&row.record, &none);
            Self::kept(&mut self.snapshot_spans_kept, &table, &result.kept);
        }
    }
}

/// Complete collect-all adoption preflight.
#[derive(Debug, Default, Clone, Serialize)]
pub struct AdoptionPreflight {
    pub format: &'static str,
    /// `clean`, `refused` (blocking refusals) or `incomplete` (not evaluated).
    pub status: &'static str,
    pub accounting: RevisionAccounting,
    pub quote_conversion: QuoteConversionAccounting,
    pub snapshot_groups: u64,
    pub lineage_checked_documents: u64,
    pub refusals: BTreeMap<String, Refusal>,
    pub not_evaluated: BTreeMap<String, u64>,
    pub affected_ids: AffectedIds,
}

impl AdoptionPreflight {
    pub(super) fn new() -> Self {
        Self {
            format: "recall-historical-adoption-preflight-v1",
            status: "incomplete",
            ..Self::default()
        }
    }

    pub(super) fn refuse(&mut self, class: String, group: Option<&str>, documents: &[String]) {
        let entry = self.refusals.entry(class).or_default();
        entry.count += 1;
        entry.groups.extend(group.map(str::to_owned));
        entry.documents.extend(documents.iter().cloned());
    }

    pub(super) fn not_evaluated(&mut self, reason: &str, count: u64) {
        if count > 0 {
            *self.not_evaluated.entry(reason.to_owned()).or_default() += count;
        }
    }

    pub(super) fn finish(&mut self) {
        self.status = if !self.not_evaluated.is_empty() {
            "incomplete"
        } else if !self.refusals.is_empty() {
            "refused"
        } else {
            "clean"
        };
    }

    pub(super) fn blocking(&self) -> bool {
        self.status != "clean"
    }

    /// Fixed class/count summary for errors; identities stay in local reports.
    pub(super) fn summary(&self) -> String {
        let mut parts: Vec<String> = self
            .refusals
            .iter()
            .map(|(class, refusal)| format!("{class}={}", refusal.count))
            .collect();
        parts.extend(
            self.not_evaluated
                .iter()
                .map(|(reason, count)| format!("not_evaluated:{reason}={count}")),
        );
        parts.join("; ")
    }
}

/// A value-free refusal class. Decode and lookup errors never carry row text.
pub(super) fn refusal_class(error: &anyhow::Error) -> String {
    if error.downcast_ref::<serde_json::Error>().is_some() {
        return "original_row_decode_failed".into();
    }
    if let Some(error) = error.downcast_ref::<rusqlite::Error>() {
        return if matches!(error, rusqlite::Error::QueryReturnedNoRows) {
            "original_row_missing".into()
        } else {
            "spool_lookup_failed".into()
        };
    }
    if let Some(error) = error.downcast_ref::<elephant_storage::StorageError>() {
        return format!("storage:{error}");
    }
    let text = error.to_string();
    if text.len() <= 160
        && text.bytes().all(|b| b.is_ascii_graphic() || b == b' ')
        && !text.contains('"')
    {
        text
    } else {
        "unclassified_refusal".into()
    }
}

#[derive(Deserialize)]
struct LineageRow {
    id: RecordId,
    space_id: String,
    #[serde(default)]
    deleted_at: Option<serde_json::Value>,
    #[serde(default)]
    doc: Option<Link<Doc>>,
    #[serde(default)]
    revision: Option<Link<DocRevision>>,
    #[serde(default)]
    status: Option<RevisionStatus>,
}

/// The target lineage population a fresh copy will have, derived from the same
/// immutable spool. The writer later proves the same rule on the target.
#[derive(Default)]
pub(super) struct OfflinePopulation {
    revisions: BTreeMap<RecordId, BTreeSet<RecordId>>,
    nodes: BTreeMap<RecordId, BTreeSet<RecordId>>,
}

impl OfflinePopulation {
    pub(super) fn scan(db: &Connection, source_space: &str) -> anyhow::Result<Self> {
        let mut population = Self::default();
        for table in ["doc_revision", "doc_node"] {
            let mut query = db.prepare("SELECT lexical FROM raw_rows WHERE t=? ORDER BY k")?;
            let mut rows = query.query([table])?;
            while let Some(row) = rows.next()? {
                let bytes: Vec<u8> = row.get(0)?;
                let row: LineageRow = serde_json::from_slice(&bytes)?;
                if row.space_id != source_space
                    || !row
                        .deleted_at
                        .as_ref()
                        .is_none_or(serde_json::Value::is_null)
                {
                    continue;
                }
                if table == "doc_revision" {
                    if row.status.unwrap_or_default() != RevisionStatus::Active {
                        continue;
                    }
                    let parent = row.doc.map(|link| link.id().clone());
                    let parent =
                        parent.ok_or_else(|| anyhow::anyhow!("revision parent missing"))?;
                    population
                        .revisions
                        .entry(parent)
                        .or_default()
                        .insert(row.id);
                } else {
                    let parent = row.revision.map(|link| link.id().clone());
                    let parent = parent.ok_or_else(|| anyhow::anyhow!("node parent missing"))?;
                    population.nodes.entry(parent).or_default().insert(row.id);
                }
            }
        }
        Ok(population)
    }
}

fn group_documents(group: &HistoricalSourceGroup) -> Vec<String> {
    group
        .documents
        .iter()
        .map(|doc| doc.legacy_doc_id.to_string())
        .collect()
}

/// Groups whose original rows are read concurrently per pass.
pub(super) const GROUP_READ_BATCH: usize = 256;

/// The rows of `groups`, read on worker threads that each open their own
/// read-only connections to the closed spool and membership index. Results
/// keep group order; a connection failure is that group's error.
pub(super) fn read_groups(
    paths: (&Path, &Path),
    groups: &[HistoricalSourceGroup],
    source_space: &str,
    target_space: &str,
) -> Vec<anyhow::Result<PreparedGroup>> {
    let (spool, index) = paths;
    super::super::source_spool::in_parallel(groups.iter().collect(), |group| {
        let read = || {
            let db = super::super::source_spool::readonly(spool)?;
            let index = super::super::source_spool::readonly(index)?;
            group_rows(&db, &index, group, source_space, target_space)
        };
        Ok(read())
    })
    .unwrap_or_else(|error| {
        let message = format!("{error:#}");
        groups
            .iter()
            .map(|_| Err(anyhow::anyhow!("{message}")))
            .collect()
    })
}

/// Evaluate every group and snapshot group; collect, never stop early.
pub(super) fn evaluate(
    db: &Connection,
    paths: (&Path, &Path),
    input: &HistoricalAdoptionInput,
    report: &mut AdoptionPreflight,
) {
    let population = match OfflinePopulation::scan(db, &input.source_space_id) {
        Ok(population) => Some(population),
        Err(error) => {
            report.refuse(
                format!("lineage_population_scan:{}", refusal_class(&error)),
                None,
                &[],
            );
            None
        }
    };
    let mut read = Vec::new().into_iter();
    for (position, group) in input.groups.iter().enumerate() {
        if position % GROUP_READ_BATCH == 0 {
            let end = (position + GROUP_READ_BATCH).min(input.groups.len());
            read = read_groups(
                paths,
                &input.groups[position..end],
                &input.source_space_id,
                &input.space_id,
            )
            .into_iter();
        }
        let Some(prepared) = read.next() else {
            report.refuse(
                "group_read_missing".into(),
                Some(&group.external_source_id),
                &[],
            );
            continue;
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                report.refuse(
                    refusal_class(&error),
                    Some(&group.external_source_id),
                    &group_documents(group),
                );
                continue;
            }
        };
        if let (Some(rows), Some(population)) = (&prepared.rows, &population) {
            for row in &rows.documents {
                let derived = row.selection.as_ref().is_some_and(|s| {
                    s.disposition == HistoricalRevisionDisposition::MigrationDerived
                });
                report.lineage_checked_documents += 1;
                match verify_historical_lineage(
                    population.revisions.get(&row.document.base.id),
                    |revision| population.nodes.get(revision),
                    &row.revision,
                    &row.nodes,
                    derived,
                    &row.retained,
                ) {
                    Ok(false) => (),
                    Ok(true) => report.refuse(
                        "derived_revision_already_present".into(),
                        Some(&group.external_source_id),
                        &[row.document.base.id.to_string()],
                    ),
                    Err(error) => report.refuse(
                        format!("storage:{error}"),
                        Some(&group.external_source_id),
                        &[row.document.base.id.to_string()],
                    ),
                }
            }
        } else if prepared.rows.is_some() {
            report.not_evaluated(
                "lineage_without_population",
                prepared.documents.len() as u64,
            );
        }
        report.accounting.add(&prepared, &mut report.affected_ids);
        if input.quote_conversion.is_some() {
            if let Err(error) = report.quote_conversion.add_group(db, &prepared) {
                report.refuse(
                    format!("quote_conversion:{}", refusal_class(&error)),
                    Some(&group.external_source_id),
                    &[],
                );
            }
        }
    }
    report
        .quote_conversion
        .version
        .clone_from(&input.quote_conversion);
    for group in &input.snapshot_groups {
        report.snapshot_groups += 1;
        match account_snapshot_group(
            db,
            group,
            input,
            &mut report.accounting,
            &mut report.affected_ids,
        ) {
            Ok(rows) => report.quote_conversion.add_snapshot(&rows),
            Err(error) => {
                report.refuse(refusal_class(&error), Some(&group.external_source_id), &[]);
            }
        }
    }
}

/// Shared by preflight and import: one snapshot group's rows and the
/// references the writer will record as unresolved.
pub(super) fn account_snapshot_group(
    db: &Connection,
    group: &elephant_storage::historical_adoption::HistoricalSnapshotGraphGroup,
    input: &HistoricalAdoptionInput,
    accounting: &mut RevisionAccounting,
    ids: &mut AffectedIds,
) -> anyhow::Result<Vec<elephant_storage::historical_adoption::HistoricalSnapshotGraphRow>> {
    let rows = snapshot_plan::rows(db, group, &input.source_space_id, &input.space_id)?;
    let unresolved = snapshot_reference_closure(db, &rows, input)?;
    if !unresolved.is_empty() {
        accounting.snapshot_groups_with_unresolved_references += 1;
    }
    for (id, kind) in unresolved {
        *accounting
            .snapshot_unresolved_references
            .entry(format!("{kind}:{}", id.table().as_str()))
            .or_default() += 1;
        ids.snapshot_unresolved_references.push(id.to_string());
    }
    Ok(rows)
}

/// Offline form of the writer's snapshot reference closure: the same typed
/// links and tombstone rule over the rows a fresh copy will hold in the target
/// space. Returns each reference the writer records as unresolved, with its
/// kind (`absent` or `tombstoned`).
fn snapshot_reference_closure(
    db: &Connection,
    rows: &[elephant_storage::historical_adoption::HistoricalSnapshotGraphRow],
    input: &HistoricalAdoptionInput,
) -> anyhow::Result<BTreeMap<RecordId, &'static str>> {
    use elephant_storage::canonical_commit::CanonicalRecord;
    use elephant_storage::historical_adoption::{
        historical_snapshot_links, retained_event_subject,
    };
    let load = |id: &RecordId| -> anyhow::Result<Option<CanonicalRecord>> {
        let table = id.table().as_str();
        let raw: Option<Vec<u8>> = db
            .query_row(
                "SELECT lexical FROM raw_rows WHERE t=? AND k=?",
                rusqlite::params![table, id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let Some(raw) = raw else { return Ok(None) };
        let mut value: serde_json::Value = serde_json::from_slice(&raw)?;
        if value["space_id"].as_str() != Some(input.source_space_id.as_str()) {
            return Ok(None);
        }
        value["space_id"] = input.space_id.clone().into();
        Ok(Some(serde_json::from_value(serde_json::json!({
            "table": table,
            "record": elephant_storage::transfer_batch::historical_record_projection(table, &value)?,
        }))?))
    };
    let mut dependencies: BTreeMap<RecordId, CanonicalRecord> = rows
        .iter()
        .map(|row| (row.record.base().id.clone(), row.record.clone()))
        .collect();
    let mut pending: std::collections::VecDeque<RecordId> = dependencies.keys().cloned().collect();
    let mut visited = BTreeSet::new();
    let mut unresolved = BTreeMap::new();
    while let Some(id) = pending.pop_front() {
        if !visited.insert(id.clone()) {
            continue;
        }
        anyhow::ensure!(
            visited.len() <= 8192,
            "snapshot graph reference closure bound"
        );
        let record = dependencies[&id].clone();
        if record.base().deleted_at.is_some() {
            continue;
        }
        for reference in historical_snapshot_links(&record)? {
            let target = match dependencies.get(&reference) {
                Some(target) => Some(target.clone()),
                None => load(&reference)?,
            };
            let Some(target) = target else {
                unresolved.insert(reference, "absent");
                continue;
            };
            if target.base().deleted_at.is_some()
                && (!matches!(target, CanonicalRecord::Entity(_))
                    || !retained_event_subject(&record, &reference))
            {
                unresolved.entry(reference).or_insert("tombstoned");
                continue;
            }
            anyhow::ensure!(
                dependencies.len() < 8192 || dependencies.contains_key(&reference),
                "snapshot graph reference closure bound"
            );
            dependencies.entry(reference.clone()).or_insert(target);
            pending.push_back(reference);
        }
    }
    Ok(unresolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(n: u8, disposition: HistoricalRevisionDisposition) -> DocumentOutcome {
        DocumentOutcome {
            id: format!("doc:{n}"),
            disposition,
            reason: (disposition == HistoricalRevisionDisposition::RetainedOnly)
                .then_some("document_body_exceeds_derived_revision_bound"),
            stored_hash_differs: false,
            empty_text: false,
            retained: vec![],
            derived_superseded: 0,
            unaddressable_nodes: 0,
        }
    }

    #[test]
    fn retained_only_group_counts_live_documents_and_relationship_effects() {
        let prepared = PreparedGroup {
            rows: None,
            documents: vec![
                outcome(1, HistoricalRevisionDisposition::RetainedOnly),
                outcome(2, HistoricalRevisionDisposition::ActiveOriginal),
            ],
            graph: BTreeMap::from([("assertion", 3), ("entity", 1)]),
            dangling: vec![],
            unresolved_tombstones: vec![],
        };
        let mut accounting = RevisionAccounting::default();
        let mut ids = AffectedIds::default();
        accounting.add(&prepared, &mut ids);
        assert_eq!(accounting.groups_retained_only, 1);
        assert_eq!(accounting.groups_published, 0);
        assert_eq!(accounting.retained_only.live, 2);
        assert_eq!(accounting.retained_only.archived, 0);
        assert_eq!(
            accounting.retained_only.reasons,
            BTreeMap::from([
                ("document_body_exceeds_derived_revision_bound", 1),
                ("usable_member_of_retained_group", 1),
            ])
        );
        assert_eq!(
            accounting.retained_only.relationship_effects,
            BTreeMap::from([("assertion", 3), ("entity", 1)])
        );
        assert_eq!(accounting.active_original, 0);
        assert_eq!(ids.retained_only, vec!["doc:1", "doc:2"]);
    }

    #[test]
    fn preflight_status_and_summary_carry_every_class_without_identities() {
        let mut report = AdoptionPreflight::new();
        report.refuse("class one".into(), Some("group-a"), &["doc:a".into()]);
        report.refuse("class one".into(), Some("group-b"), &["doc:b".into()]);
        report.refuse("class two".into(), None, &[]);
        report.finish();
        assert_eq!(report.status, "refused");
        assert!(report.blocking());
        assert_eq!(report.summary(), "class one=2; class two=1");
        report.not_evaluated("later_stage", 4);
        report.finish();
        assert_eq!(report.status, "incomplete");
        assert!(report.summary().ends_with("not_evaluated:later_stage=4"));
        let mut clean = AdoptionPreflight::new();
        clean.finish();
        assert!(!clean.blocking());
    }

    #[test]
    #[expect(
        clippy::unwrap_used,
        reason = "Malformed synthetic fixture data must fail this test."
    )]
    fn decode_failures_never_carry_row_text() {
        let error: anyhow::Error = serde_json::from_str::<u8>("\"private value\"")
            .unwrap_err()
            .into();
        assert_eq!(refusal_class(&error), "original_row_decode_failed");
        let error = anyhow::anyhow!("contains \"quoted private\" text");
        assert_eq!(refusal_class(&error), "unclassified_refusal");
    }
}
