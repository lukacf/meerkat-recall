//! Retention keeps a tombstoned document or source while a live row cites it
//! (R-B07). A purged source or document hides every row that still cites it.
//!
//! A source is cited by any publication support naming it, and by a live
//! row's provenance sources, event source references or document source. A
//! document is cited by a live revision of it, and by a live row whose
//! evidence (assertion span, relationship/attribute/truth-slot evidence) names
//! any revision of it. Citations are read only when there is a tombstone old
//! enough to purge.
use std::collections::{HashMap, HashSet};

use elephant_types::records::{Doc, Source};
use elephant_types::TableName;
use serde_json::Value;

use crate::{StorageClient, StorageResult};

/// One purge of soft-deleted documents and sources older than the cutoff.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CitedPurge {
    /// Documents deleted.
    pub docs_deleted: usize,
    /// Documents kept because a live row cites them.
    pub docs_kept: usize,
    /// Sources deleted.
    pub sources_deleted: usize,
    /// Sources kept because a support or a live row cites them.
    pub sources_kept: usize,
}

/// Tables whose live rows can cite a document or a source.
const CITING: [TableName; 8] = [
    TableName::Doc,
    TableName::DocRevision,
    TableName::Entity,
    TableName::Rel,
    TableName::Event,
    TableName::Assertion,
    TableName::Attribute,
    TableName::TruthSlot,
];

/// The UUID of a record id in any of its spellings ("t:u", "t:⟨u⟩", "u").
fn uuid_of(text: &str) -> Option<String> {
    let mut rest = text.trim();
    if let Some((table, id)) = rest.split_once(':') {
        if table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            rest = id;
        }
    }
    let rest = rest
        .strip_prefix("u'")
        .and_then(|r| r.strip_suffix('\''))
        .unwrap_or(rest);
    let rest = rest
        .strip_prefix('⟨')
        .and_then(|r| r.strip_suffix('⟩'))
        .unwrap_or(rest);
    uuid::Uuid::parse_str(rest)
        .ok()
        .map(|uuid| uuid.to_string())
}

fn collect(value: Option<&Value>, out: &mut HashSet<String>) {
    match value {
        Some(Value::String(text)) => out.extend(uuid_of(text)),
        Some(Value::Array(values)) => values.iter().for_each(|v| collect(Some(v), out)),
        Some(Value::Object(fields)) => fields.values().for_each(|v| collect(Some(v), out)),
        _ => {}
    }
}

#[derive(Default)]
struct Citations {
    sources: HashSet<String>,
    docs: HashSet<String>,
    revisions: HashSet<String>,
    revision_doc: HashMap<String, String>,
}

impl Citations {
    fn row(&mut self, table: TableName, row: &Value) {
        let revision_doc = (table == TableName::DocRevision)
            .then(|| {
                let mut ids = HashSet::new();
                collect(row.get("id"), &mut ids);
                let id = ids.into_iter().next()?;
                let mut docs = HashSet::new();
                collect(row.get("doc"), &mut docs);
                Some((id, docs.into_iter().next()?))
            })
            .flatten();
        if let Some((revision, doc)) = &revision_doc {
            self.revision_doc.insert(revision.clone(), doc.clone());
        }
        if !row.get("deleted_at").is_none_or(Value::is_null) {
            return;
        }
        if let Some((_, doc)) = revision_doc {
            self.docs.insert(doc);
        }
        collect(row.get("psources"), &mut self.sources);
        collect(
            row.get("provenance").and_then(|p| p.get("sources")),
            &mut self.sources,
        );
        collect(row.get("source_refs"), &mut self.sources);
        if table == TableName::Doc {
            collect(row.get("source"), &mut self.sources);
        }
        collect(row.get("evidence"), &mut self.revisions);
        collect(row.get("current_values"), &mut self.revisions);
    }

    fn cited_docs(&self) -> HashSet<String> {
        self.revisions
            .iter()
            .filter_map(|revision| self.revision_doc.get(revision).cloned())
            .chain(self.docs.iter().cloned())
            .collect()
    }
}

/// Purge soft-deleted documents and sources whose `deleted_at` is before
/// `cutoff`, keeping every one a support or a live row still cites.
///
/// # Errors
/// Returns storage errors; nothing is deleted when citations cannot be read.
pub async fn purge_uncited(
    client: &StorageClient,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> StorageResult<CitedPurge> {
    match client.embedded_store() {
        Some(store) => purge_embedded(&store, cutoff).await,
        None => purge_native(client, cutoff).await,
    }
}

/// [`purge_uncited`] on the embedded store, in one transaction.
async fn purge_embedded(
    store: &crate::EmbeddedStore,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> StorageResult<CitedPurge> {
    store
        .mutate(|tx| {
            let old = |deleted: Option<chrono::DateTime<chrono::Utc>>| {
                deleted.is_some_and(|at| at < cutoff)
            };
            let docs: Vec<Doc> = tx
                .scan::<Doc>()?
                .into_iter()
                .filter(|doc| old(doc.base.deleted_at))
                .collect();
            let sources: Vec<Source> = tx
                .scan::<Source>()?
                .into_iter()
                .filter(|source| old(source.base.deleted_at))
                .collect();
            if docs.is_empty() && sources.is_empty() {
                return Ok(CitedPurge::default());
            }
            let mut citations = Citations::default();
            for (_, row) in tx.scan_extension_rows("source_effect_support")? {
                collect(row.get("source_id"), &mut citations.sources);
            }
            for table in CITING {
                for (_, row) in tx.scan_raw_rows(table)? {
                    citations.row(table, &row);
                }
            }
            let cited_docs = citations.cited_docs();
            let mut outcome = CitedPurge::default();
            for doc in docs {
                if cited_docs.contains(&doc.base.id.id().to_string()) {
                    outcome.docs_kept += 1;
                } else {
                    tx.hard_delete::<Doc>(&doc.base.space_id, &doc.base.id)?;
                    outcome.docs_deleted += 1;
                }
            }
            for source in sources {
                if citations.sources.contains(&source.base.id.id().to_string()) {
                    outcome.sources_kept += 1;
                } else {
                    tx.hard_delete::<Source>(&source.base.space_id, &source.base.id)?;
                    outcome.sources_deleted += 1;
                }
            }
            Ok(outcome)
        })
        .await
}

/// [`purge_uncited`] on SurrealDB: citations are read, then each delete
/// re-checks the tombstone in its own statement.
async fn purge_native(
    client: &StorageClient,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> StorageResult<CitedPurge> {
    let cutoff = cutoff.to_rfc3339();
    let rows = |sql: String| {
        let cutoff = cutoff.clone();
        async move {
            let mut response = client
                .query_bind_checked(&sql, crate::bindings! {"cutoff" => cutoff})
                .await?;
            let value: surrealdb::Value = response.take(0).map_err(|error| {
                crate::StorageError::QueryError(format!("retention citations: {error}"))
            })?;
            Ok::<_, crate::StorageError>(match value.into_inner().into_json() {
                Value::Array(rows) => rows,
                Value::Null => vec![],
                other => vec![other],
            })
        }
    };
    let candidates = |table: &str| {
        format!(
            "SELECT VALUE <string> record::id(id) FROM {table} WHERE deleted_at IS NOT NONE AND deleted_at < <datetime> $cutoff"
        )
    };
    let old_docs = rows(candidates("doc")).await?;
    let old_sources = rows(candidates("source")).await?;
    if old_docs.is_empty() && old_sources.is_empty() {
        return Ok(CitedPurge::default());
    }
    let mut citations = Citations::default();
    for row in rows("SELECT VALUE source_id FROM source_effect_support".into()).await? {
        collect(Some(&row), &mut citations.sources);
    }
    for table in CITING {
        for row in rows(format!(
            "SELECT id, deleted_at, provenance.sources AS psources, source_refs, source, evidence, current_values, doc FROM {table}"
        ))
        .await?
        {
            citations.row(table, &row);
        }
    }
    let cited_docs = citations.cited_docs().into_iter().collect::<Vec<_>>();
    let cited_sources = citations.sources.into_iter().collect::<Vec<_>>();
    // The delete re-checks the tombstone, so a row restored meanwhile stays.
    let purge = |table: &str, cited: Vec<String>| {
        let sql = format!(
            "DELETE {table} WHERE deleted_at IS NOT NONE AND deleted_at < <datetime> $cutoff AND <string> record::id(id) NOTINSIDE $cited RETURN BEFORE"
        );
        let cutoff = cutoff.clone();
        async move {
            let mut response = client
                .query_bind_checked(
                    &sql,
                    crate::bindings! {"cutoff" => cutoff, "cited" => cited},
                )
                .await?;
            let deleted: Vec<serde::de::IgnoredAny> = response.take(0).map_err(|error| {
                crate::StorageError::QueryError(format!("retention purge: {error}"))
            })?;
            Ok::<_, crate::StorageError>(deleted.len())
        }
    };
    let docs_deleted = if old_docs.is_empty() {
        0
    } else {
        purge("doc", cited_docs).await?
    };
    let sources_deleted = if old_sources.is_empty() {
        0
    } else {
        purge("source", cited_sources).await?
    };
    Ok(CitedPurge {
        docs_deleted,
        docs_kept: old_docs.len().saturating_sub(docs_deleted),
        sources_deleted,
        sources_kept: old_sources.len().saturating_sub(sources_deleted),
    })
}
