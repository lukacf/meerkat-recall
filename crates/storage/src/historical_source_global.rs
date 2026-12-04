//! Fixed source-global purge receipt custody. Never writes target migration history.
use crate::historical_source_pair::{PairTransition, TABLE};
use crate::historical_source_pair_delta::SourceLineage;
use crate::{StorageClient, StorageError, StorageResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use surrealdb::sql::{Id, Object, Thing, Value};

fn invalid() -> StorageError {
    StorageError::DataIntegrityError("historical global source binding differs".into())
}
fn sha(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn valid_sha(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Stable custody identity for the fixed source-global purge receipt.
pub struct GlobalLineage {
    /// Original snapshot and import-plan identity.
    pub initial: SourceLineage,
    /// Source space from the original import.
    pub source_space_id: String,
    /// Destination space retaining the source-global evidence.
    pub target_space_id: String,
}
impl GlobalLineage {
    fn head(&self) -> StorageResult<Thing> {
        self.initial.validate()?;
        if self.source_space_id.is_empty() || self.target_space_id.is_empty() {
            return Err(invalid());
        }
        let encoded = serde_json::to_vec(self).map_err(|_| invalid())?;
        let mut input = b"recall-fixed-purge-source-head/v1\0".to_vec();
        input.extend(encoded);
        Ok(Thing::from((
            TABLE,
            Id::String(format!("g_h_{}", sha(&input))),
        )))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Exact before/after bytes for the fixed source-global receipt.
pub struct HistoricalSourceControlDelta {
    /// Exact prior receipt bytes, absent when creating its retained history.
    pub before: Option<String>,
    /// Exact successor receipt bytes, absent for a recorded removal.
    pub after: Option<String>,
}
impl std::fmt::Debug for HistoricalSourceControlDelta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistoricalSourceControlDelta")
            .finish_non_exhaustive()
    }
}
impl HistoricalSourceControlDelta {
    pub(crate) fn validate(&self) -> StorageResult<()> {
        if self.before == self.after {
            return Err(invalid());
        }
        for raw in self.before.iter().chain(&self.after) {
            validate_raw(raw)?;
        }
        Ok(())
    }
}
fn validate_raw(raw: &str) -> StorageResult<String> {
    if raw.len() > crate::transfer_batch::MAX_ROW_BYTES {
        return Err(invalid());
    }
    crate::historical_delta::retained_control_fingerprint(&crate::transfer_batch::strict_json(raw)?)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    format: u32,
    lineage: GlobalLineage,
    changed_at_snapshot_sha256: String,
    lexical: Option<String>,
    lexical_sha256: Option<String>,
    runtime_fingerprint: Option<String>,
    predecessor: Option<String>,
}
impl Version {
    fn validate(&self) -> StorageResult<()> {
        self.lineage.head()?;
        if self.format != 1
            || !valid_sha(&self.changed_at_snapshot_sha256)
            || self
                .predecessor
                .as_ref()
                .is_some_and(|key| !key.strip_prefix("g_v_").is_some_and(valid_sha))
        {
            return Err(invalid());
        }
        match (
            &self.lexical,
            &self.lexical_sha256,
            &self.runtime_fingerprint,
        ) {
            (Some(raw), Some(lexical), Some(runtime))
                if sha(raw.as_bytes()) == *lexical && validate_raw(raw)? == *runtime => {}
            (None, None, None) if self.predecessor.is_some() => (),
            _ => return Err(invalid()),
        }
        Ok(())
    }
    fn payload(&self) -> StorageResult<String> {
        self.validate()?;
        serde_json::to_string(self).map_err(|_| invalid())
    }
    fn key(&self) -> StorageResult<String> {
        Ok(format!("g_v_{}", sha(self.payload()?.as_bytes())))
    }
    fn id(&self) -> StorageResult<Thing> {
        Ok(Thing::from((TABLE, Id::String(self.key()?))))
    }
    fn head(&self) -> StorageResult<Value> {
        Ok(Value::Object(Object::from(
            BTreeMap::<String, Value>::from([
                ("id".into(), Value::Thing(self.lineage.head()?)),
                (
                    "space_id".into(),
                    Value::from(self.lineage.target_space_id.clone()),
                ),
                ("kind".into(), Value::from("global_head")),
                ("current_version_key".into(), Value::from(self.key()?)),
            ]),
        )))
    }
    fn native(&self) -> StorageResult<Value> {
        Ok(Value::Object(Object::from(
            BTreeMap::<String, Value>::from([
                ("id".into(), Value::Thing(self.id()?)),
                (
                    "space_id".into(),
                    Value::from(self.lineage.target_space_id.clone()),
                ),
                ("kind".into(), Value::from("global_version")),
                ("payload".into(), Value::from(self.payload()?)),
            ]),
        )))
    }
}
fn decode(native: &Value) -> StorageResult<Version> {
    let Value::Object(fields) = native else {
        return Err(invalid());
    };
    let Some(Value::Strand(payload)) = fields.get("payload") else {
        return Err(invalid());
    };
    let version: Version =
        serde_json::from_value(crate::transfer_batch::strict_json(payload.as_str())?)
            .map_err(|_| invalid())?;
    if version.native()? != *native {
        return Err(invalid());
    }
    Ok(version)
}
async fn previous(
    client: &StorageClient,
    lineage: &GlobalLineage,
) -> StorageResult<Option<Version>> {
    let Some(head) = crate::canonical_extension::load_extension_record(
        client,
        &lineage.target_space_id,
        &lineage.head()?,
    )
    .await?
    else {
        return Ok(None);
    };
    let Value::Object(fields) = &head else {
        return Err(invalid());
    };
    let Some(Value::Strand(key)) = fields.get("current_version_key") else {
        return Err(invalid());
    };
    if !key.as_str().strip_prefix("g_v_").is_some_and(valid_sha) {
        return Err(invalid());
    }
    let id = Thing::from((TABLE, Id::String(key.as_str().into())));
    let native =
        crate::canonical_extension::load_extension_record(client, &lineage.target_space_id, &id)
            .await?
            .ok_or_else(invalid)?;
    let version = decode(&native)?;
    if version.lineage != *lineage || version.head()? != head || version.id()? != id {
        return Err(invalid());
    }
    Ok(Some(version))
}
fn transition(
    before: Option<&Version>,
    lineage: GlobalLineage,
    cut: &str,
    after: Option<String>,
) -> StorageResult<PairTransition> {
    if let Some(before) = before {
        if before.lineage != lineage
            || before.lexical == after
            || before.changed_at_snapshot_sha256 == cut
        {
            return Err(invalid());
        }
    }
    let version = Version {
        format: 1,
        lineage,
        changed_at_snapshot_sha256: cut.into(),
        lexical_sha256: after.as_ref().map(|raw| sha(raw.as_bytes())),
        runtime_fingerprint: after.as_deref().map(validate_raw).transpose()?,
        lexical: after,
        predecessor: before.map(Version::key).transpose()?,
    };
    Ok(PairTransition {
        effects: vec![
            crate::canonical_extension::CanonicalExtensionEffect {
                id: version.id()?,
                before: None,
                after: Some(version.native()?),
            },
            crate::canonical_extension::CanonicalExtensionEffect {
                id: version.lineage.head()?,
                before: before.map(Version::head).transpose()?,
                after: Some(version.head()?),
            },
        ],
        predecessor: before
            .map(|v| -> StorageResult<(Thing, Value)> { Ok((v.id()?, v.native()?)) })
            .transpose()?,
        native_before: Vec::new(),
        native_after: Vec::new(),
    })
}

/// Retain the fixed original receipt in the admitted transfer transaction.
pub async fn import_original(
    client: &StorageClient,
    lineage: GlobalLineage,
    raw: &str,
) -> StorageResult<()> {
    client.require_transfer_custody()?;
    let marker = client
        .erasure_journal()?
        .transfer_marker()?
        .ok_or_else(invalid)?;
    if client.embedded_store().is_some()
        || marker.source_sha256 != lineage.initial.initial_snapshot_sha256
    {
        return Err(invalid());
    }
    let cut = lineage.initial.initial_snapshot_sha256.clone();
    let space = lineage.target_space_id.clone();
    let pair = transition(None, lineage, &cut, Some(raw.into()))?;
    let mut sql = String::from("BEGIN TRANSACTION;\n");
    let mut bindings = BTreeMap::new();
    crate::historical_source_pair::append_transitions_sql(
        &mut sql,
        &mut bindings,
        &space,
        &[pair],
    )?;
    sql.push_str("COMMIT TRANSACTION;");
    client.query_bind_checked(&sql, bindings).await?;
    Ok(())
}

pub(crate) async fn prepare_effect(
    client: &StorageClient,
    batch: &crate::historical_delta::PreparedDeltaBatch,
) -> StorageResult<Option<PairTransition>> {
    let Some(change) = &batch.input.source_control else {
        return Ok(None);
    };
    if client.embedded_store().is_some() {
        return Err(invalid());
    }
    let lineage = GlobalLineage {
        initial: batch.input.source_lineage.clone().ok_or_else(invalid)?,
        source_space_id: batch.input.source_space_id.clone(),
        target_space_id: batch.input.space_id.clone(),
    };
    let prior = previous(client, &lineage).await?;
    if prior.as_ref().and_then(|v| v.lexical.as_ref()) != change.before.as_ref() {
        return Err(invalid());
    }
    transition(
        prior.as_ref(),
        lineage,
        &batch.input.after_snapshot_sha256,
        change.after.clone(),
    )
    .map(Some)
}

/// Returns exact source-global bytes from one head/version observation. This is
/// retained provenance, never an assertion about the target migration control.
pub async fn read_current(
    client: &StorageClient,
    lineage: &GlobalLineage,
) -> StorageResult<GlobalSourceRead> {
    let version = previous(client, lineage).await?.ok_or_else(invalid)?;
    let bindings = BTreeMap::<String, Value>::from([
        ("head_id".into(), Value::Thing(lineage.head()?)),
        ("head".into(), version.head()?),
        ("version_id".into(), Value::Thing(version.id()?)),
        ("version".into(), version.native()?),
    ]);
    let mut response=client.query_bind_checked("BEGIN TRANSACTION; IF (SELECT * FROM ONLY $head_id)!=$head OR (SELECT * FROM ONLY $version_id)!=$version { THROW 'source_global:observation_changed'; }; RETURN true; COMMIT TRANSACTION;",bindings).await?;
    let valid: Option<bool> = response.take(response.num_statements() - 1)?;
    if valid != Some(true) {
        return Err(invalid());
    }
    GlobalSourceRead::from_version(version)
}

/// Versioned history is directly reachable after native export/reopen; a missing
/// or redacted version refuses instead of claiming a current original.
pub async fn read_version(
    client: &StorageClient,
    lineage: &GlobalLineage,
    key: &str,
) -> StorageResult<GlobalSourceRead> {
    if !key.strip_prefix("g_v_").is_some_and(valid_sha) {
        return Err(invalid());
    }
    let id = Thing::from((TABLE, Id::String(key.into())));
    let native =
        crate::canonical_extension::load_extension_record(client, &lineage.target_space_id, &id)
            .await?
            .ok_or_else(invalid)?;
    let version = decode(&native)?;
    if version.lineage != *lineage || version.id()? != id {
        return Err(invalid());
    }
    GlobalSourceRead::from_version(version)
}

pub(crate) async fn replay_identities(
    client: &StorageClient,
    batch: &crate::historical_delta::PreparedDeltaBatch,
    declared: &[Thing],
) -> StorageResult<Vec<Thing>> {
    let Some(change) = &batch.input.source_control else {
        return Ok(Vec::new());
    };
    let lineage = GlobalLineage {
        initial: batch.input.source_lineage.clone().ok_or_else(invalid)?,
        source_space_id: batch.input.source_space_id.clone(),
        target_space_id: batch.input.space_id.clone(),
    };
    let mut found = None;
    for id in declared {
        let Id::String(key) = &id.id else {
            continue;
        };
        if id.tb != TABLE || !key.starts_with("g_v_") {
            continue;
        }
        if found.is_some() {
            return Err(invalid());
        }
        let native =
            crate::canonical_extension::load_extension_record(client, &batch.input.space_id, id)
                .await?
                .ok_or_else(invalid)?;
        let version = decode(&native)?;
        if version.lineage != lineage
            || version.id()? != *id
            || version.changed_at_snapshot_sha256 != batch.input.after_snapshot_sha256
            || version.lexical != change.after
        {
            return Err(invalid());
        }
        let prior = if let Some(key) = &version.predecessor {
            let id = Thing::from((TABLE, Id::String(key.clone())));
            let native = crate::canonical_extension::load_extension_record(
                client,
                &batch.input.space_id,
                &id,
            )
            .await?
            .ok_or_else(invalid)?;
            let prior = decode(&native)?;
            if prior.id()? != id {
                return Err(invalid());
            }
            Some(prior)
        } else {
            None
        };
        if prior.as_ref().and_then(|prior| prior.lexical.as_ref()) != change.before.as_ref() {
            return Err(invalid());
        }
        let pair = transition(
            prior.as_ref(),
            lineage.clone(),
            &batch.input.after_snapshot_sha256,
            change.after.clone(),
        )?;
        if pair.effects.first().map(|effect| &effect.id) != Some(id) {
            return Err(invalid());
        }
        found = Some(pair.effects.into_iter().map(|effect| effect.id).collect());
    }
    found.ok_or_else(invalid)
}

/// Original change cut is explicit; no later whole-snapshot coverage is inferred.
pub struct GlobalSourceRead {
    /// Stable initial import and source/destination custody identity.
    pub lineage: GlobalLineage,
    /// Snapshot hash at this version's last change, not global coverage.
    pub changed_at_snapshot_sha256: String,
    /// Exact immutable global carrier version key.
    pub version_key: String,
    /// Exact original receipt bytes, absent for a recorded removal.
    pub lexical: Option<String>,
    /// SHA-256 of the retained original bytes, absent for removal.
    pub lexical_sha256: Option<String>,
}
impl GlobalSourceRead {
    fn from_version(version: Version) -> StorageResult<Self> {
        let version_key = version.key()?;
        Ok(Self {
            lineage: version.lineage,
            changed_at_snapshot_sha256: version.changed_at_snapshot_sha256,
            version_key,
            lexical: version.lexical,
            lexical_sha256: version.lexical_sha256,
        })
    }
}

#[cfg(test)]
pub(crate) fn fixture_native() -> StorageResult<Vec<Value>> {
    let raw=serde_json::json!({"id":"migration_history:fake_embedding_purge_v1","name":crate::fake_embedding_repair::RECEIPT_NAME,
        "checksum":crate::fake_embedding_repair::RECEIPT_CHECKSUM,"applied_at":"2026-01-02T03:04:05Z"}).to_string();
    let lineage = GlobalLineage {
        initial: SourceLineage {
            initial_snapshot_sha256: "a".repeat(64),
            initial_plan_sha256: "b".repeat(64),
        },
        source_space_id: "test".into(),
        target_space_id: "test".into(),
    };
    transition(None, lineage, &"a".repeat(64), Some(raw))?
        .effects
        .into_iter()
        .map(|effect| effect.after.ok_or_else(invalid))
        .collect()
}
