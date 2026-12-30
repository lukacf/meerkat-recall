//! Merge custody for stores with an existing versioned source/native carrier.

use super::{decode_version, invalid, SourceState, SourceVersion, TABLE};
use crate::reference_fence::{reference_guard_revision, ReferenceGuardRevision};
use crate::{StorageClient, StorageError, StorageResult};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use surrealdb::sql::{Id, IdRange, Thing, Value};

pub enum MergeCustody {
    Empty,
    Observed(ReferenceGuardRevision),
}

impl MergeCustody {
    /// The transfer writer and every carrier head/version change use the
    /// space's reference guard. Compare and write it in the canonical commit
    /// to exclude races during the paged scan and through publication.
    pub(crate) fn append_guard(self, sql: &mut String, bindings: &mut BTreeMap<String, Value>) {
        match self {
            Self::Observed(revision) => {
                revision.append_guard_sql(sql, bindings, "publication:canonical_inputs_changed");
            }
            Self::Empty => {
                // Older ordinary stores lack the carrier altogether. SELECT
                // leaves that schema alone. Detect first installation with rows
                // even if it followed preparation or the empty-space read.
                sql.push_str("IF array::len(SELECT VALUE id FROM historical_source_pair_v1 WHERE space_id=$space LIMIT 1) != 0 { THROW 'publication:canonical_inputs_changed'; };\n");
            }
        }
    }
}

fn check_membership(version: &SourceVersion, writes: &BTreeSet<String>) -> StorageResult<()> {
    for bound in &version.native {
        if writes.contains(&bound.identity) {
            return Err(StorageError::Conflict(
                "historical_source_pair_bound_row".into(),
            ));
        }
    }
    Ok(())
}

pub async fn observe_merge_custody(
    client: &StorageClient,
    space: &str,
    writes: &BTreeSet<String>,
) -> StorageResult<MergeCustody> {
    let mut existence = client
        .query_bind_checked(
            "SELECT VALUE id FROM historical_source_pair_v1 WHERE space_id=$space LIMIT 1;",
            crate::bindings! { "space" => space },
        )
        .await?;
    let ids: Vec<Thing> = existence.take(0).map_err(|_| invalid())?;
    if ids.is_empty() {
        return Ok(MergeCustody::Empty);
    }
    let revision = reference_guard_revision(client, space).await?;
    let mut lower = Bound::Included(Id::String("h_".into()));
    // The carrier has no reverse membership index. Follow current heads in
    // bounded pages and validate the native projection against its immutable
    // encoded payload. A missing field or version cannot prove absence.
    loop {
        // Row heads are exactly h_<hex>. An id range walks the native index
        // once and never sorts the entire carrier again for the next page.
        let range = Thing::from((
            TABLE,
            Id::Range(Box::new(IdRange {
                beg: lower.clone(),
                end: Bound::Excluded(Id::String("h_~".into())),
            })),
        ));
        let mut response = client.query_bind_checked(
            "SELECT *, type::thing($table,current_version_key) AS current FROM $range WHERE space_id=$space LIMIT 16 FETCH current;",
            crate::bindings! { "space" => space, "table" => TABLE, "range" => range },
        ).await?;
        let page: surrealdb::Value = response.take(0).map_err(|_| invalid())?;
        let Value::Array(page) = page.into_inner() else {
            return Err(invalid());
        };
        let last = page.len() < 16;
        for head in page.0 {
            let Value::Object(mut head) = head else {
                return Err(invalid());
            };
            let current = head.remove("current").ok_or_else(invalid)?;
            let version = decode_version(&current)?;
            if version.lineage.target_space_id != space
                || version.native_head()? != Value::Object(head)
            {
                return Err(invalid());
            }
            let logical_id = crate::surreal::thing_from_record_id(&version.lineage.logical_id);
            if writes.contains(&logical_id.to_string()) {
                return Err(StorageError::Conflict(
                    "historical_source_pair_bound_row".into(),
                ));
            }
            check_membership(&version, writes)?;
            // A removal certifies the absence of the preceding version's
            // physical images. A merge create cannot occupy one of them.
            if version.state == SourceState::Removed {
                let key = version.predecessor.as_deref().ok_or_else(invalid)?;
                let (prior, _) = super::reader::version(client, &version.lineage, key).await?;
                if prior.state == SourceState::Removed {
                    return Err(invalid());
                }
                check_membership(&prior, writes)?;
            }
            lower = Bound::Excluded(version.lineage.head_id()?.id);
        }
        if last {
            return Ok(MergeCustody::Observed(revision));
        }
    }
}
