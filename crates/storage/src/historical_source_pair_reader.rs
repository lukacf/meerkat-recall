//! Single-row exact-source observation. No table scan or source-cut materialization.

use super::*;
use crate::StorageClient;

/// Exact historical bytes and their original last-change cut. This is not a
/// claim that every row is covered by a later global delta cut.
pub struct SourceRead {
    /// Stable initial import and logical row identity.
    pub lineage: Lineage,
    /// Snapshot hash at this version's last change, not a global coverage claim.
    pub changed_at_snapshot_sha256: String,
    /// Exact immutable carrier version key.
    pub version_key: String,
    /// Source lifecycle state represented by this version.
    pub state: SourceState,
    /// Exact original bytes, absent for a recorded removal.
    pub lexical: Option<String>,
    /// SHA-256 of the original bytes, absent for a recorded removal.
    pub lexical_sha256: Option<String>,
}

impl SourceRead {
    fn from_version(version: SourceVersion) -> StorageResult<Self> {
        let version_key = version.version_key()?;
        Ok(Self {
            lineage: version.lineage,
            changed_at_snapshot_sha256: version.changed_at_snapshot_sha256,
            version_key,
            state: version.state,
            lexical: version.lexical,
            lexical_sha256: version.lexical_sha256,
        })
    }
}

fn version_id(key: &str) -> StorageResult<Thing> {
    if !valid_key(key, "v_") {
        return Err(invalid());
    }
    Ok(Thing::from((TABLE, Id::String(key.into()))))
}

pub(super) async fn version(
    client: &StorageClient,
    lineage: &Lineage,
    key: &str,
) -> StorageResult<(SourceVersion, Value)> {
    let id = version_id(key)?;
    let native =
        crate::canonical_extension::load_extension_record(client, &lineage.target_space_id, &id)
            .await?
            .ok_or_else(invalid)?;
    let version = decode_version(&native)?;
    if version.lineage != *lineage || version.version_id()? != id {
        return Err(invalid());
    }
    Ok((version, native))
}

/// Read one retained immutable version.
///
/// Missing/redacted predecessor content is not reconstructed or represented as
/// an intact chain. Ordinary removal keeps this route; physical erasure uses
/// the existing query/journal custody fence.
pub async fn read_historical_source(
    client: &StorageClient,
    lineage: &Lineage,
    key: &str,
) -> StorageResult<SourceRead> {
    lineage.validate()?;
    let (version, _) = version(client, lineage, key).await?;
    SourceRead::from_version(version)
}

/// Read a current row using one atomic head, version, and native observation.
///
/// Every complete native image is checked in that transaction. Preparation reads
/// carry no current claim. A changed head, erased version, or mutated native
/// projection refuses.
pub async fn read_current_source(
    client: &StorageClient,
    lineage: &Lineage,
) -> StorageResult<SourceRead> {
    lineage.validate()?;
    if client.embedded_store().is_some() {
        return Err(invalid());
    }
    let head_id = lineage.head_id()?;
    let head = crate::canonical_extension::load_extension_record(
        client,
        &lineage.target_space_id,
        &head_id,
    )
    .await?
    .ok_or_else(invalid)?;
    let Value::Object(fields) = &head else {
        return Err(invalid());
    };
    let Some(Value::Strand(key)) = fields.get("current_version_key") else {
        return Err(invalid());
    };
    let (current, native) = version(client, lineage, key.as_str()).await?;
    if current.native_head()? != head {
        return Err(invalid());
    }
    let prior = if current.state == SourceState::Removed {
        let key = current.predecessor.as_deref().ok_or_else(invalid)?;
        let prior = version(client, lineage, key).await?;
        if prior.0.state == SourceState::Removed || prior.0.native.is_empty() {
            return Err(invalid());
        }
        Some(prior)
    } else {
        None
    };
    let (sql, bindings) = observation_statement(&current, &head, &native, prior.as_ref())?;
    let mut response = client.query_bind_checked(&sql, bindings).await?;
    let index = response
        .num_statements()
        .checked_sub(1)
        .ok_or_else(invalid)?;
    let raw: surrealdb::Value = response.take(index).map_err(|_| invalid())?;
    if raw.into_inner() != Value::Bool(true) {
        return Err(invalid());
    }
    SourceRead::from_version(current)
}

fn observation_statement(
    current: &SourceVersion,
    head: &Value,
    native: &Value,
    prior: Option<&(SourceVersion, Value)>,
) -> StorageResult<(String, BTreeMap<String, Value>)> {
    current.validate()?;
    if current.native_head()? != *head || current.native_version()? != *native {
        return Err(invalid());
    }
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    let mut bindings = BTreeMap::new();
    for (label, id, expected) in [
        ("head", current.lineage.head_id()?, head.clone()),
        ("version", current.version_id()?, native.clone()),
    ] {
        bindings.insert(format!("source_read_{label}_id"), Value::Thing(id));
        bindings.insert(format!("source_read_{label}_row"), expected);
        writeln!(sql, "IF (SELECT * FROM ONLY $source_read_{label}_id) != $source_read_{label}_row {{ THROW 'source_pair:observation_changed'; }};")
            .map_err(|_| invalid())?;
    }
    if current.state == SourceState::Removed {
        let (prior, prior_native) = prior.ok_or_else(invalid)?;
        if prior.lineage != current.lineage
            || current.predecessor.as_deref() != Some(prior.version_key()?.as_str())
            || prior.native_version()? != *prior_native
            || prior.native.is_empty()
        {
            return Err(invalid());
        }
        bindings.insert(
            "source_read_prior_id".into(),
            Value::Thing(prior.version_id()?),
        );
        bindings.insert("source_read_prior_row".into(), prior_native.clone());
        sql.push_str("IF (SELECT * FROM ONLY $source_read_prior_id) != $source_read_prior_row { THROW 'source_pair:predecessor_unavailable'; };\n");
        for (index, native) in prior.native.iter().enumerate() {
            bindings.insert(
                format!("source_read_absent_{index}"),
                Value::Thing(native.thing()?),
            );
            writeln!(sql, "IF (SELECT VALUE id FROM ONLY $source_read_absent_{index}) != NONE {{ THROW 'source_pair:removed_native_present'; }};")
                .map_err(|_| invalid())?;
        }
    } else {
        if prior.is_some() {
            return Err(invalid());
        }
        for (index, native) in current.native.iter().enumerate() {
            bindings.insert(
                format!("source_read_native_{index}"),
                Value::Thing(native.thing()?),
            );
            bindings.insert(
                format!("source_read_hash_{index}"),
                Value::from(native.fingerprint.clone()),
            );
            writeln!(sql, "IF (SELECT VALUE crypto::sha256(type::string($this)) FROM ONLY $source_read_native_{index}) != $source_read_hash_{index} {{ THROW 'source_pair:native_observation_changed'; }};")
                .map_err(|_| invalid())?;
        }
    }
    sql.push_str("RETURN true;\nCOMMIT TRANSACTION;");
    Ok((sql, bindings))
}

#[cfg(test)]
mod tests {
    use super::*;
    use elephant_types::TableName;
    use serde_json::json;

    fn fixture() -> SourceVersion {
        let id = RecordId::new_v4(TableName::Rel);
        let raw =
            json!({"id":id.to_string(), "space_id":"fixture", "private_unknown":null}).to_string();
        SourceVersion {
            format: FORMAT,
            lineage: Lineage {
                initial_snapshot_sha256: "a".repeat(64),
                initial_plan_sha256: "b".repeat(64),
                source_space_id: "fixture".into(),
                target_space_id: "fixture".into(),
                logical_id: id.clone(),
            },
            changed_at_snapshot_sha256: "a".repeat(64),
            projection_version: "typed-source-pair/v1".into(),
            state: SourceState::Present,
            lexical_sha256: Some(sha(raw.as_bytes())),
            lexical: Some(raw),
            runtime_fingerprint: Some("c".repeat(64)),
            native: vec![NativeBinding {
                identity: crate::surreal::thing_from_record_id(&id).to_string(),
                fingerprint: "d".repeat(64),
            }],
            predecessor: None,
        }
    }

    #[test]
    fn current_observation_checks_all_native_images_and_complete_head_in_one_transaction(
    ) -> StorageResult<()> {
        let current = fixture();
        let head = current.native_head()?;
        let native = current.native_version()?;
        let (sql, bindings) = observation_statement(&current, &head, &native, None)?;
        assert_eq!(sql.matches("BEGIN TRANSACTION").count(), 1);
        assert_eq!(sql.matches("COMMIT TRANSACTION").count(), 1);
        assert!(sql.contains("source_read_head_row"));
        assert!(sql.contains("source_read_version_row"));
        assert!(sql.contains("source_read_hash_0"));
        assert!(!sql.contains("private_unknown"));
        assert_eq!(bindings.get("source_read_head_row"), Some(&head));
        let mut foreign = fixture();
        foreign.lineage.initial_snapshot_sha256 = current.lineage.initial_snapshot_sha256.clone();
        assert!(observation_statement(&current, &foreign.native_head()?, &native, None).is_err());
        Ok(())
    }

    #[test]
    fn removed_current_view_requires_original_predecessor_and_actual_native_absence(
    ) -> StorageResult<()> {
        let prior = fixture();
        let mut removed = prior.clone();
        removed.state = SourceState::Removed;
        removed.changed_at_snapshot_sha256 = "e".repeat(64);
        removed.predecessor = Some(prior.version_key()?);
        removed.lexical = None;
        removed.lexical_sha256 = None;
        removed.runtime_fingerprint = None;
        removed.native.clear();
        let head = removed.native_head()?;
        let native = removed.native_version()?;
        assert!(observation_statement(&removed, &head, &native, None).is_err());
        let prior_native = prior.native_version()?;
        let (sql, bindings) = observation_statement(
            &removed,
            &head,
            &native,
            Some(&(prior.clone(), prior_native)),
        )?;
        assert!(sql.contains("source_pair:predecessor_unavailable"));
        assert!(sql.contains("source_pair:removed_native_present"));
        assert_eq!(
            bindings.get("source_read_absent_0"),
            Some(&Value::Thing(prior.native[0].thing()?))
        );
        Ok(())
    }
}
