//! One shared rule for the published revision of an original document.
//!
//! Offline preflight, data-migrate import, the storage writer and its proof,
//! and report accounting all call [`choose_historical_revision`]. Original
//! revisions, statuses and nodes are never rewritten or retargeted: a non-
//! selected original keeps its stored status, and any "superseded" reading of
//! it is recorded only in [`HistoricalRevisionSelection`].

use super::{integrity, sha256, BTreeMap, BTreeSet, Doc, DocNode, DocRevision};
use super::{RecordId, TableName};
use crate::StorageResult;
use elephant_types::records::base::{Provenance, ProvenanceStep};
use elephant_types::records::doc_revision::{RendererMetadata, RevisionStatus};
use elephant_types::Link;
use serde::{Deserialize, Serialize};

/// Renderer name carried by a migration-derived revision.
pub const MIGRATION_DERIVED_RENDERER: &str = "recall.historical-migration-derived";
/// Creator and provenance marker of a migration-derived revision.
pub const MIGRATION_DERIVED_CREATOR: &str = "historical-migration-derived-v1";
/// A derived revision row must fit the same bound as an original row, with
/// headroom for its non-text fields. Larger bodies are retained only.
pub const MAX_DERIVED_TEXT_BYTES: usize = crate::transfer_batch::MAX_ROW_BYTES - 1024 * 1024;

/// How the published revision of one original document was obtained.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalRevisionDisposition {
    /// One active original revision whose actual bytes equal the document text.
    ActiveOriginal,
    /// Several equal active originals; one was chosen by the fixed tie rule.
    TieResolved,
    /// No active original carries the document text; a revision was derived
    /// from the exact document bytes.
    MigrationDerived,
    /// No usable body; the document is retained unchanged and not published.
    RetainedOnly,
}

/// Recorded only when the choice differs from the single exact active original.
/// Absent for the ordinary case, so its proof bytes are unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRevisionSelection {
    /// Version of this serialized selection rule.
    pub version: u32,
    /// Disposition of the published revision.
    pub disposition: HistoricalRevisionDisposition,
    /// Equal matching active originals, in tie-rule order. Not a historical order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tied_candidates: Vec<RecordId>,
    /// The selected original's stored `text_hash` label differs from its
    /// actual bytes, which do equal the document text.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stored_hash_differs: bool,
    /// Every other live original revision with its unchanged stored status.
    pub retained_revisions: BTreeMap<RecordId, RevisionStatus>,
    /// Derived interpretation only: other active originals read as superseded.
    /// Their stored status stays active.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub derived_superseded: Vec<RecordId>,
    /// Live nodes of the selected original whose stored span does not address
    /// its text (empty, past the end, or not on a UTF-8 boundary). They are
    /// preserved unchanged with their vectors, never retargeted, and are not
    /// used for quotes or new coverage.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unaddressable_nodes: Vec<RecordId>,
}

impl HistoricalRevisionSelection {
    /// Structural proof check for a published selection.
    #[must_use]
    pub fn valid_for(&self, selected: &RecordId) -> bool {
        let retained: BTreeSet<_> = self.retained_revisions.keys().collect();
        self.version == 1
            && self.disposition != HistoricalRevisionDisposition::RetainedOnly
            && selected.table() == TableName::DocRevision
            && !retained.contains(selected)
            && retained
                .iter()
                .all(|id| id.table() == TableName::DocRevision)
            && self
                .derived_superseded
                .iter()
                .all(|id| self.retained_revisions.get(id) == Some(&RevisionStatus::Active))
            && (self.disposition == HistoricalRevisionDisposition::TieResolved)
                == (self.tied_candidates.len() > 1)
            && (self.tied_candidates.is_empty() || self.tied_candidates.first() == Some(selected))
            && !((self.stored_hash_differs || !self.unaddressable_nodes.is_empty())
                && self.disposition == HistoricalRevisionDisposition::MigrationDerived)
            && self
                .unaddressable_nodes
                .iter()
                .all(|id| id.table() == TableName::DocNode)
    }
}

/// Result of the shared selection rule for one original document.
#[derive(Debug, Clone, PartialEq)]
pub enum HistoricalRevisionChoice {
    /// Publish `revisions[index]` unchanged.
    Original {
        /// Index into the supplied original revisions.
        index: usize,
        /// `None` only for the single exact active original.
        selection: Option<HistoricalRevisionSelection>,
    },
    /// Publish a new deterministic revision made from the exact document bytes.
    Derived {
        /// The derived revision; it is never written over an original row.
        revision: Box<DocRevision>,
        /// Always recorded for a derived revision.
        selection: HistoricalRevisionSelection,
    },
    /// Do not publish; keep the copied document and its originals unchanged.
    RetainOnly {
        /// Fixed reason class.
        reason: &'static str,
    },
}

impl HistoricalRevisionChoice {
    /// Report disposition, independent of which revision was selected.
    #[must_use]
    pub fn disposition(&self) -> HistoricalRevisionDisposition {
        match self {
            Self::Original { selection, .. } => selection
                .as_ref()
                .map_or(HistoricalRevisionDisposition::ActiveOriginal, |s| {
                    s.disposition
                }),
            Self::Derived { .. } => HistoricalRevisionDisposition::MigrationDerived,
            Self::RetainOnly { .. } => HistoricalRevisionDisposition::RetainedOnly,
        }
    }
}

fn stored_hash(revision: &DocRevision) -> &str {
    revision
        .text_hash
        .strip_prefix("sha256:")
        .unwrap_or(&revision.text_hash)
}

/// The deterministic migration-derived revision for this document's exact text.
/// Its identity depends only on the document identity and text digest.
#[must_use]
pub fn migration_derived_revision(document: &Doc) -> DocRevision {
    let text_sha256 = sha256(document.text.as_bytes());
    let id = RecordId::new(
        TableName::DocRevision,
        uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!(
                "{MIGRATION_DERIVED_CREATOR}:{}:{text_sha256}",
                document.base.id
            )
            .as_bytes(),
        ),
    );
    // Original document creation time, not a claimed render time: it stays
    // fixed across later edits, so replay derives the same row.
    let mut base = document.base.clone();
    base.updated_at = document.base.created_at;
    base.created_by = MIGRATION_DERIVED_CREATOR.into();
    base.deleted_at = None;
    base.provenance = Provenance {
        sources: vec![document.base.id.clone()],
        config_id: Some(MIGRATION_DERIVED_CREATOR.into()),
        chain: vec![ProvenanceStep {
            step: "historical_migration_derived_revision".into(),
            input: document.base.id.to_string(),
            output: id.to_string(),
        }],
        ..Provenance::default()
    };
    base.id = id;
    DocRevision {
        base,
        doc: Link::new(document.base.id.clone()),
        text: document.text.clone(),
        text_hash: text_sha256,
        renderer: RendererMetadata {
            name: MIGRATION_DERIVED_RENDERER.into(),
            version: "1".into(),
            config_hash: None,
        },
        manifest: None,
        supersedes: None,
        status: RevisionStatus::Active,
        rendered_at: document.base.created_at,
    }
}

/// Whether a node's stored span addresses exact UTF-8 text of its revision.
#[must_use]
pub fn node_addresses_revision(node: &DocNode, revision: &DocRevision) -> bool {
    node.span.start < node.span.end
        && revision
            .text
            .get(node.span.start as usize..node.span.end as usize)
            .is_some()
}

/// Choose the published revision from every live original revision of one
/// document. `nodes[i]` is the complete live node population of `revisions[i]`.
///
/// A candidate is an active original whose actual bytes equal the document
/// text. Ties prefer a correct stored hash, then more nodes, then the lowest
/// identity. With no candidate, valid document text (including empty text)
/// yields a migration-derived revision.
///
/// # Errors
/// Refuses a revision of another document or space, or mismatched inputs.
#[expect(
    clippy::too_many_lines,
    reason = "Keep ordered revision-choice precedence and refusal cases together."
)]
pub fn choose_historical_revision(
    document: &Doc,
    revisions: &[DocRevision],
    nodes: &[&[DocNode]],
) -> StorageResult<HistoricalRevisionChoice> {
    if revisions.len() != nodes.len()
        || revisions.iter().any(|revision| {
            revision.doc.id() != &document.base.id
                || revision.base.space_id != document.base.space_id
                || revision.base.deleted_at.is_some()
                || revision.base.id.table() != TableName::DocRevision
        })
        || revisions
            .iter()
            .map(|revision| &revision.base.id)
            .collect::<BTreeSet<_>>()
            .len()
            != revisions.len()
    {
        return Err(integrity("historical revision population invalid"));
    }
    let active = |revision: &DocRevision| revision.status == RevisionStatus::Active;
    let stored_ok =
        |revision: &DocRevision| stored_hash(revision) == sha256(revision.text.as_bytes());
    let mut candidates: Vec<usize> = (0..revisions.len())
        .filter(|index| active(&revisions[*index]) && revisions[*index].text == document.text)
        .collect();
    let active_count = revisions.iter().filter(|revision| active(revision)).count();
    candidates.sort_by(|left, right| {
        let (l, r) = (&revisions[*left], &revisions[*right]);
        stored_ok(r)
            .cmp(&stored_ok(l))
            .then(nodes[*right].len().cmp(&nodes[*left].len()))
            .then(l.base.id.to_string().cmp(&r.base.id.to_string()))
    });
    let selected = candidates.first().map(|index| &revisions[*index].base.id);
    let retained_revisions = revisions
        .iter()
        .filter(|revision| Some(&revision.base.id) != selected)
        .map(|revision| (revision.base.id.clone(), revision.status))
        .collect();
    let mut derived_superseded: Vec<RecordId> = revisions
        .iter()
        .filter(|revision| active(revision) && Some(&revision.base.id) != selected)
        .map(|revision| revision.base.id.clone())
        .collect();
    derived_superseded.sort_by_key(ToString::to_string);
    if let Some(index) = candidates.first().copied() {
        let mut unaddressable_nodes: Vec<RecordId> = nodes[index]
            .iter()
            .filter(|node| !node_addresses_revision(node, &revisions[index]))
            .map(|node| node.base.id.clone())
            .collect();
        unaddressable_nodes.sort_by_key(ToString::to_string);
        if candidates.len() == 1
            && active_count == 1
            && stored_ok(&revisions[index])
            && unaddressable_nodes.is_empty()
        {
            return Ok(HistoricalRevisionChoice::Original {
                index,
                selection: None,
            });
        }
        let tied = candidates.len() > 1;
        return Ok(HistoricalRevisionChoice::Original {
            index,
            selection: Some(HistoricalRevisionSelection {
                version: 1,
                disposition: if tied {
                    HistoricalRevisionDisposition::TieResolved
                } else {
                    HistoricalRevisionDisposition::ActiveOriginal
                },
                tied_candidates: if tied {
                    candidates
                        .iter()
                        .map(|index| revisions[*index].base.id.clone())
                        .collect()
                } else {
                    Vec::new()
                },
                stored_hash_differs: !stored_ok(&revisions[index]),
                retained_revisions,
                derived_superseded,
                unaddressable_nodes,
            }),
        });
    }
    if document.text.len() > MAX_DERIVED_TEXT_BYTES {
        return Ok(HistoricalRevisionChoice::RetainOnly {
            reason: "document_body_exceeds_derived_revision_bound",
        });
    }
    let revision = migration_derived_revision(document);
    if revisions
        .iter()
        .any(|original| original.base.id == revision.base.id)
    {
        return Err(integrity("historical derived revision identity collides"));
    }
    Ok(HistoricalRevisionChoice::Derived {
        revision: Box::new(revision),
        selection: HistoricalRevisionSelection {
            version: 1,
            disposition: HistoricalRevisionDisposition::MigrationDerived,
            tied_candidates: Vec::new(),
            stored_hash_differs: false,
            retained_revisions,
            derived_superseded,
            unaddressable_nodes: Vec::new(),
        },
    })
}

/// Re-derive the choice from a selected revision and its retained originals.
///
/// The writer and proof use this to refuse any choice the shared rule would not make.
/// Returns whether the selected revision is migration-derived.
///
/// # Errors
/// Refuses any selection, revision or retained population the rule rejects.
pub fn verify_historical_selection(
    document: &Doc,
    selected: &DocRevision,
    selected_nodes: &[DocNode],
    selection: Option<&HistoricalRevisionSelection>,
    retained: &[(DocRevision, Vec<DocNode>)],
) -> StorageResult<bool> {
    let derived = selected.renderer.name == MIGRATION_DERIVED_RENDERER
        && selected.base.created_by == MIGRATION_DERIVED_CREATOR;
    let mut revisions: Vec<DocRevision> = retained.iter().map(|(r, _)| r.clone()).collect();
    let mut nodes: Vec<&[DocNode]> = retained.iter().map(|(_, n)| n.as_slice()).collect();
    if !derived {
        revisions.push(selected.clone());
        nodes.push(selected_nodes);
    }
    let accepted = match choose_historical_revision(document, &revisions, &nodes)? {
        HistoricalRevisionChoice::Original {
            index,
            selection: chosen,
        } => {
            !derived && revisions[index].base.id == selected.base.id && chosen.as_ref() == selection
        }
        HistoricalRevisionChoice::Derived {
            revision,
            selection: chosen,
        } => {
            derived
                && *revision == *selected
                && selected_nodes.is_empty()
                && Some(&chosen) == selection
        }
        HistoricalRevisionChoice::RetainOnly { .. } => false,
    };
    if !accepted || selected.text != document.text {
        return Err(integrity("historical revision selection differs"));
    }
    Ok(derived)
}

/// Verify lineage against an independently scanned revision population.
///
/// The live active revisions must exactly match the selected original (if any),
/// retained active originals and any already-present derived revision. Every
/// declared node population must be complete.
///
/// Returns whether a derived revision is already present (catch-up replay).
///
/// # Errors
/// Refuses any omitted, extra or changed active revision or node population.
pub fn verify_historical_lineage<'a>(
    active_revisions: Option<&BTreeSet<RecordId>>,
    nodes_of: impl Fn(&RecordId) -> Option<&'a BTreeSet<RecordId>>,
    selected: &DocRevision,
    selected_nodes: &[DocNode],
    derived: bool,
    retained: &[(DocRevision, Vec<DocNode>)],
) -> StorageResult<bool> {
    let empty = BTreeSet::new();
    let actual = active_revisions.unwrap_or(&empty);
    let mut expected: BTreeSet<RecordId> = retained
        .iter()
        .filter(|(revision, _)| revision.status == RevisionStatus::Active)
        .map(|(revision, _)| revision.base.id.clone())
        .collect();
    let derived_present = derived && actual.contains(&selected.base.id);
    if !derived || derived_present {
        expected.insert(selected.base.id.clone());
    }
    if *actual != expected {
        return Err(integrity("historical active revision population differs"));
    }
    for (revision, nodes) in std::iter::once((selected, selected_nodes))
        .chain(retained.iter().map(|(r, n)| (r, n.as_slice())))
    {
        let mut declared = BTreeSet::new();
        for node in nodes {
            if node.revision.id() != &revision.base.id || !declared.insert(node.base.id.clone()) {
                return Err(integrity("historical duplicate node population"));
            }
        }
        if nodes_of(&revision.base.id).map_or(!declared.is_empty(), |actual| *actual != declared) {
            return Err(integrity("historical complete node population differs"));
        }
    }
    Ok(derived_present)
}

#[cfg(test)]
#[path = "historical_revision_selection_tests.rs"]
mod tests;
