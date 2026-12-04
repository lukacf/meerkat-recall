//! Shared read-only eligibility and exact text construction for reindex/planning.
use crate::{PipelineError, PipelineResult};
use elephant_storage::entity_profile_embedding_repository::{entity_input_hash, entity_input_text};
use elephant_storage::{DocNodeRepository, DocRevisionRepository, Repository, StorageClient};
use elephant_types::records::{doc_node::NodeRole, DocNode, Entity};
use elephant_types::RecordId;

pub(crate) struct InputPage<T> {
    pub last: Option<String>,
    pub complete: bool,
    pub scanned: usize,
    /// Embeddable-role nodes skipped because their span is not exact text.
    pub skipped_inexact: usize,
    /// Nodes skipped because their role is never embedded.
    pub skipped_role: usize,
    /// Embeddable-role nodes skipped because their revision is absent or deleted.
    pub skipped_missing_revision: usize,
    /// Embeddable-role nodes read eligibility excluded.
    pub skipped_ineligible: usize,
    pub records: Vec<T>,
    pub texts: Vec<String>,
    pub reader: elephant_storage::read_eligibility::ReadEligibility,
}
pub(crate) async fn nodes(
    storage: &StorageClient,
    space_id: &str,
    cursor: Option<&RecordId>,
    batch_size: usize,
    authorize: &elephant_storage::read_eligibility::ReadAuthorization<'_>,
) -> PipelineResult<InputPage<DocNode>> {
    let nodes = DocNodeRepository::new(storage.clone())
        .list(space_id, batch_size.clamp(1, 256), cursor)
        .await?;
    let last = nodes.last().map(|node| node.base.id.to_string());
    let complete = nodes.is_empty();
    let scanned = nodes.len();
    let revisions = DocRevisionRepository::new(storage.clone());
    let reader = elephant_storage::read_eligibility::ReadEligibility::new(storage.clone());
    let mut eligible = Vec::new();
    let mut texts = Vec::new();
    let mut skipped_inexact = 0_usize;
    let mut skipped_role = 0_usize;
    let mut skipped_missing_revision = 0_usize;
    let mut skipped_ineligible = 0_usize;
    for node in nodes {
        if !authorize(&node.base) {
            return Err(PipelineError::InvalidInput(
                "reindex population is not fully authorized".into(),
            ));
        }
        if !matches!(
            node.role,
            NodeRole::Chunk | NodeRole::Paragraph | NodeRole::Summary
        ) {
            skipped_role += 1;
            continue;
        }
        // A span that is empty or not an exact UTF-8 range of its immutable
        // revision has no exact input. Read eligibility drops such a node, so
        // it was never embedded or counted as coverage; it is counted here.
        // (Historical coverage likewise skips unaddressable nodes.)
        if node.role != NodeRole::Summary {
            let Some(revision) = revisions.get(space_id, node.revision.id()).await? else {
                skipped_missing_revision += 1;
                continue;
            };
            if exact_span(&node, &revision.text).is_none() {
                skipped_inexact += 1;
                continue;
            }
        }
        let Some(node) = reader.project(node, authorize).await? else {
            skipped_ineligible += 1;
            continue;
        };
        let revision = revisions
            .get(space_id, node.revision.id())
            .await?
            .ok_or_else(|| {
                PipelineError::InvalidInput("reindex node has no live immutable revision".into())
            })?;
        if !authorize(&revision.base) {
            return Err(PipelineError::InvalidInput(
                "reindex revision is not authorized".into(),
            ));
        }
        let text = if node.role == NodeRole::Summary {
            node.text
                .clone()
                .filter(|text| !text.trim().is_empty())
                .ok_or_else(|| {
                    PipelineError::InvalidInput("reindex summary has no generated text".into())
                })?
        } else {
            exact_span(&node, &revision.text)
                .ok_or_else(|| {
                    PipelineError::InvalidInput("reindex span is not exact UTF-8 evidence".into())
                })?
                .to_string()
        };
        texts.push(text);
        eligible.push(node);
    }
    Ok(InputPage {
        last,
        complete,
        scanned,
        skipped_inexact,
        skipped_role,
        skipped_missing_revision,
        skipped_ineligible,
        records: eligible,
        texts,
        reader,
    })
}

/// The exact non-empty UTF-8 text a node's span addresses, if any.
fn exact_span<'a>(node: &DocNode, text: &'a str) -> Option<&'a str> {
    let start = usize::try_from(node.span.start).ok()?;
    let end = usize::try_from(node.span.end).ok()?;
    (start < end).then(|| text.get(start..end)).flatten()
}

pub(crate) async fn entities(
    storage: &StorageClient,
    space_id: &str,
    cursor: Option<&RecordId>,
    batch_size: usize,
    authorize: &elephant_storage::read_eligibility::ReadAuthorization<'_>,
) -> PipelineResult<InputPage<Entity>> {
    let entities = elephant_storage::EntityRepository::new(storage.clone())
        .list(space_id, batch_size.clamp(1, 256), cursor)
        .await?;
    let last = entities.last().map(|entity| entity.base.id.to_string());
    let complete = entities.is_empty();
    let scanned = entities.len();
    let reader = elephant_storage::read_eligibility::ReadEligibility::new(storage.clone());
    let mut eligible = Vec::new();
    for entity in entities {
        if !authorize(&entity.base) {
            return Err(PipelineError::InvalidInput(
                "reindex population is not fully authorized".into(),
            ));
        }
        if entity.status == elephant_types::records::entity::EntityStatus::Merged
            || elephant_storage::entity_repository::is_source_inventory_entity(&entity)
        {
            continue;
        }
        let Some(current) = reader.project(entity.clone(), authorize).await? else {
            continue;
        };
        if entity_input_hash(&current) != entity_input_hash(&entity) {
            return Err(PipelineError::InvalidInput(
                "reindex entity input contains obsolete support".into(),
            ));
        }
        eligible.push(entity);
    }
    let texts: Vec<_> = eligible.iter().map(entity_input_text).collect();
    if texts.iter().any(String::is_empty) {
        return Err(PipelineError::InvalidInput(
            "reindex entity has empty embedding input".into(),
        ));
    }
    Ok(InputPage {
        last,
        complete,
        scanned,
        skipped_inexact: 0,
        skipped_role: 0,
        skipped_missing_revision: 0,
        skipped_ineligible: 0,
        records: eligible,
        texts,
        reader,
    })
}
