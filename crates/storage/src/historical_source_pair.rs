//! Exact source versions paired with independently verified native projections.
//!
//! Preparation is pure and grants no write authority. Callers must include every
//! returned effect in their existing guarded transaction, native census and
//! durable effect receipt. Ordinary typed writes never acquire this capability.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use surrealdb::sql::{Array, Id, Object, Thing, Value};

use crate::canonical_extension::CanonicalExtensionEffect;
use crate::transfer_batch::{strict_json, MAX_ROW_BYTES};
use crate::{StorageError, StorageResult};
use elephant_types::RecordId;

/// Fixed native carrier table for versioned source/native pair custody.
pub const TABLE: &str = "historical_source_pair_v1";

/// Install the fixed carrier only in an admitted fresh-target transfer. Its
/// writes participate in the same reference/erasure guard as native rows.
pub async fn initialize_transfer_schema(client: &crate::StorageClient) -> StorageResult<()> {
    client.require_transfer_custody()?;
    if client.embedded_store().is_some()
        || client
            .list_tables()
            .await?
            .iter()
            .any(|table| table == TABLE)
    {
        return Err(invalid());
    }
    let mut sql = format!("DEFINE TABLE {TABLE} SCHEMALESS; DEFINE INDEX source_pair_logical ON TABLE {TABLE} FIELDS space_id,logical_record,kind;\n");
    sql.push_str(&crate::reference_fence::native_reference_event(TABLE));
    client.query_checked(&sql).await?;
    Ok(())
}
const FORMAT: u32 = 1;

/// Projection of an original graph row whose verified legacy quote hashes were
/// converted by the declared `legacy-quote-sha256-v1` transformation. The
/// original lexical row stays the version's source bytes.
pub(crate) const LEGACY_QUOTE_PROJECTION: &str = "typed-source-pair/legacy-quote-sha256-v1";

fn invalid() -> StorageError {
    StorageError::DataIntegrityError("historical source pair contract failed".into())
}

fn sha(bytes: &[u8]) -> String {
    crate::digest::sha256_hex(bytes)
}

/// Tables defined `TYPE RELATION`; their records are written with `RELATE`.
const RELATION_TABLES: &[&str] = &["rel"];

/// SHA-256 of a native row exactly as `type::string($this)` renders it, which
/// is what the in-transaction pair checks hash. For a relation record `$this`
/// carries the engine's `__: true` edge marker, which `SELECT *` and the typed
/// projection omit, so the expected hash includes it for relation tables.
pub(crate) fn native_row_fingerprint(native: &Value) -> String {
    if let Value::Object(fields) = native {
        let relation = matches!(
            fields.get("id"),
            Some(Value::Thing(id)) if RELATION_TABLES.contains(&id.tb.as_str())
        );
        if relation && !fields.contains_key("__") {
            let mut marked = fields.clone();
            marked.insert("__".into(), Value::Bool(true));
            return sha(Value::Object(marked).to_string().as_bytes());
        }
    }
    sha(native.to_string().as_bytes())
}

fn valid_sha(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn domain_hash(domain: &[u8], fields: &[&str]) -> String {
    let mut hash = crate::digest::Sha256Stream::default();
    hash.update(domain);
    for field in fields {
        // Decimal length + delimiter is portable across pointer widths.
        hash.update(field.len().to_string().as_bytes());
        hash.update(b":");
        hash.update(field.as_bytes());
    }
    hash.hex()
}

/// Stable initial-import identity. A later delta's migration ID is never used
/// here: S1 advances the same head that S0 created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lineage {
    /// SHA-256 of the original snapshot that established this lineage.
    pub initial_snapshot_sha256: String,
    /// SHA-256 of the original import plan that established this lineage.
    pub initial_plan_sha256: String,
    /// Original source space identifier.
    pub source_space_id: String,
    /// Destination space containing the paired native rows.
    pub target_space_id: String,
    /// Original logical row identity, distinct from physical carrier identities.
    pub logical_id: RecordId,
}

impl Lineage {
    fn validate(&self) -> StorageResult<()> {
        if !valid_sha(&self.initial_snapshot_sha256)
            || !valid_sha(&self.initial_plan_sha256)
            || self.source_space_id.trim().is_empty()
            || self.target_space_id.trim().is_empty()
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn head_id(&self) -> StorageResult<Thing> {
        self.validate()?;
        let key = domain_hash(
            b"recall-source-head/v1\0",
            &[
                &self.initial_snapshot_sha256,
                &self.initial_plan_sha256,
                &self.source_space_id,
                &self.target_space_id,
                &self.logical_id.to_string(),
            ],
        );
        Ok(Thing::from((TABLE, Id::String(format!("h_{key}")))))
    }
}

/// Full physical rows, including native vector partitions and generated images.
/// The stored hash domain is the existing native-image domain, not lexical JSON.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeBinding {
    pub identity: String,
    pub fingerprint: String,
}

impl NativeBinding {
    fn thing(&self) -> StorageResult<Thing> {
        let thing = surrealdb::sql::thing(&self.identity).map_err(|_| invalid())?;
        if thing.to_string() != self.identity || thing.tb == TABLE || !valid_sha(&self.fingerprint)
        {
            return Err(invalid());
        }
        Ok(thing)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Lifecycle state of one retained source version.
pub enum SourceState {
    /// The source row is present and not soft-deleted.
    Present,
    /// The source row remains retained with its soft-delete marker.
    SoftDeleted,
    /// A source removal is history, not an erasure grant. Earlier versions stay
    /// reachable until the existing journal owner performs actual erasure.
    Removed,
}

/// Source-cut and row-change identities are separate. Unchanged rows keep their
/// last-change cut; the existing catch-up ledger proves the current global cut.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceVersion {
    pub format: u32,
    pub lineage: Lineage,
    pub changed_at_snapshot_sha256: String,
    pub projection_version: String,
    pub state: SourceState,
    pub lexical: Option<String>,
    pub lexical_sha256: Option<String>,
    pub runtime_fingerprint: Option<String>,
    pub native: Vec<NativeBinding>,
    pub predecessor: Option<String>,
}

impl SourceVersion {
    pub(crate) fn validate(&self) -> StorageResult<()> {
        self.lineage.validate()?;
        if self.format != FORMAT
            || !matches!(
                self.projection_version.as_str(),
                "typed-source-pair/v1"
                    | "typed-source-pair/native-adoption-v1"
                    | LEGACY_QUOTE_PROJECTION
            )
            || !valid_sha(&self.changed_at_snapshot_sha256)
        {
            return Err(invalid());
        }
        if let Some(predecessor) = &self.predecessor {
            if !valid_key(predecessor, "v_") {
                return Err(invalid());
            }
        }
        let mut identities = BTreeSet::new();
        for row in &self.native {
            if !identities.insert(row.thing()?.to_string()) {
                return Err(invalid());
            }
        }
        match (
            &self.lexical,
            &self.lexical_sha256,
            &self.runtime_fingerprint,
            self.state,
        ) {
            (
                Some(raw),
                Some(digest),
                Some(runtime),
                SourceState::Present | SourceState::SoftDeleted,
            ) if raw.len() <= MAX_ROW_BYTES
                && valid_sha(runtime)
                && sha(raw.as_bytes()) == *digest =>
            {
                let original = strict_json(raw)?;
                let id = original
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(invalid)
                    .and_then(|id| RecordId::from_str(id).map_err(|_| invalid()))?;
                if id != self.lineage.logical_id
                    || original.get("space_id").and_then(serde_json::Value::as_str)
                        != Some(self.lineage.source_space_id.as_str())
                    || self.native.is_empty()
                {
                    return Err(invalid());
                }
                let deleted = original
                    .get("deleted_at")
                    .is_some_and(|value| !value.is_null());
                if deleted != (self.state == SourceState::SoftDeleted) {
                    return Err(invalid());
                }
            }
            (None, None, None, SourceState::Removed)
                if self.native.is_empty() && self.predecessor.is_some() => {}
            _ => return Err(invalid()),
        }
        Ok(())
    }

    fn encoded(&self) -> StorageResult<String> {
        self.validate()?;
        serde_json::to_string(self).map_err(|_| invalid())
    }

    pub(crate) fn version_id(&self) -> StorageResult<Thing> {
        let encoded = self.encoded()?;
        Ok(Thing::from((
            TABLE,
            Id::String(format!(
                "v_{}",
                domain_hash(b"recall-source-version/v1\0", &[&encoded],)
            )),
        )))
    }

    pub(crate) fn version_key(&self) -> StorageResult<String> {
        native_key(&self.version_id()?)
    }

    pub(crate) fn native_version(&self) -> StorageResult<Value> {
        let payload = self.encoded()?;
        let native = self
            .native
            .iter()
            .map(NativeBinding::thing)
            .map(|row| row.map(Value::Thing))
            .collect::<StorageResult<Vec<_>>>()?;
        Ok(crate::surreal::stored_native_value(Value::Object(
            Object::from(BTreeMap::<String, Value>::from([
                ("id".into(), Value::Thing(self.version_id()?)),
                (
                    "space_id".into(),
                    self.lineage.target_space_id.clone().into(),
                ),
                ("kind".into(), "version".into()),
                ("format".into(), Value::from(FORMAT)),
                (
                    "head_key".into(),
                    Value::from(native_key(&self.lineage.head_id()?)?),
                ),
                (
                    "logical_record".into(),
                    Value::Thing(crate::surreal::thing_from_record_id(
                        &self.lineage.logical_id,
                    )),
                ),
                ("native_records".into(), Value::Array(Array::from(native))),
                (
                    "predecessor_key".into(),
                    self.predecessor
                        .as_ref()
                        .map_or(Value::None, |key| Value::from(key.clone())),
                ),
                // Native string, not an inferred object/record value. Erasure's
                // existing JSON-string traversal sees references inside this data.
                ("payload".into(), Value::from(payload)),
            ])),
        )))
    }

    pub(crate) fn native_head(&self) -> StorageResult<Value> {
        Ok(Value::Object(Object::from(
            BTreeMap::<String, Value>::from([
                ("id".into(), Value::Thing(self.lineage.head_id()?)),
                (
                    "space_id".into(),
                    self.lineage.target_space_id.clone().into(),
                ),
                ("kind".into(), "head".into()),
                ("format".into(), Value::from(FORMAT)),
                (
                    "logical_record".into(),
                    Value::Thing(crate::surreal::thing_from_record_id(
                        &self.lineage.logical_id,
                    )),
                ),
                (
                    "current_version_key".into(),
                    Value::from(self.version_key()?),
                ),
            ]),
        )))
    }
}

fn valid_key(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix).is_some_and(valid_sha)
}

fn native_key(id: &Thing) -> StorageResult<String> {
    let Id::String(key) = &id.id else {
        return Err(invalid());
    };
    if id.tb != TABLE {
        return Err(invalid());
    }
    Ok(key.clone())
}

/// Prepare only fixed head/version effects. Caller-supplied arbitrary extension
/// tables or native payloads are never accepted through this interface.
pub(crate) fn transition(
    before: Option<&SourceVersion>,
    after: &SourceVersion,
) -> StorageResult<PairTransition> {
    prepare_transition(before, after, false)
}

pub(crate) fn projection_transition(
    before: &SourceVersion,
    after: &SourceVersion,
) -> StorageResult<PairTransition> {
    if before.lexical != after.lexical
        || before.lexical_sha256 != after.lexical_sha256
        || before.state != after.state
        || before.changed_at_snapshot_sha256 != after.changed_at_snapshot_sha256
        || !matches!(
            after.projection_version.as_str(),
            "typed-source-pair/native-adoption-v1" | LEGACY_QUOTE_PROJECTION
        )
    {
        return Err(invalid());
    }
    prepare_transition(Some(before), after, true)
}

fn prepare_transition(
    before: Option<&SourceVersion>,
    after: &SourceVersion,
    projection_only: bool,
) -> StorageResult<PairTransition> {
    after.validate()?;
    let before_head = if let Some(before) = before {
        before.validate()?;
        if before.lineage != after.lineage
            || after.predecessor.as_deref() != Some(before.version_key()?.as_str())
            || (!projection_only
                && before.changed_at_snapshot_sha256 == after.changed_at_snapshot_sha256)
        {
            return Err(invalid());
        }
        // A new global cut alone is not a row change. Source-only changes do
        // count, even when their typed/native projections are exactly equal.
        if before.state == after.state
            && before.lexical_sha256 == after.lexical_sha256
            && before.runtime_fingerprint == after.runtime_fingerprint
            && before.native == after.native
            && before.projection_version == after.projection_version
        {
            return Err(invalid());
        }
        Some(before.native_head()?)
    } else {
        if after.predecessor.is_some() || after.state == SourceState::Removed {
            return Err(invalid());
        }
        None
    };
    let effects = vec![
        CanonicalExtensionEffect {
            id: after.version_id()?,
            before: None,
            after: Some(after.native_version()?),
        },
        CanonicalExtensionEffect {
            id: after.lineage.head_id()?,
            before: before_head,
            after: Some(after.native_head()?),
        },
    ];
    Ok(PairTransition {
        effects,
        predecessor: before
            .map(|row| -> StorageResult<(Thing, Value)> {
                Ok((row.version_id()?, row.native_version()?))
            })
            .transpose()?,
        native_after: after.native.clone(),
        native_before: before.map_or_else(Vec::new, |row| row.native.clone()),
    })
}

#[derive(Debug)]
pub(crate) struct PairTransition {
    pub effects: Vec<CanonicalExtensionEffect>,
    pub predecessor: Option<(Thing, Value)>,
    pub native_after: Vec<NativeBinding>,
    pub native_before: Vec<NativeBinding>,
}

/// Include generated immutable versions, old versions, heads, and duplicate
/// transaction bindings in the existing byte budget before SQL construction.
pub(crate) fn validate_transition_budget(changes: &[PairTransition]) -> StorageResult<()> {
    let mut bytes = 0_usize;
    for change in changes {
        for value in change
            .effects
            .iter()
            .flat_map(|effect| effect.before.iter().chain(&effect.after))
            .chain(change.predecessor.iter().map(|(_, value)| value))
        {
            bytes = bytes
                .checked_add(value.to_string().len().checked_mul(3).ok_or_else(invalid)?)
                .ok_or_else(invalid)?;
            if bytes > crate::transfer_batch::MAX_BATCH_BYTES {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

/// Exact native hashes are checked before any writes; native Value equality
/// alone merges signed zero and is insufficient for this source contract.
pub(crate) fn append_preimages_sql(
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
    changes: &[PairTransition],
) -> StorageResult<()> {
    for (index, change) in changes.iter().enumerate() {
        for (native_index, native) in change.native_before.iter().enumerate() {
            let key = format!("source_pair_before_{index}_{native_index}");
            bindings.insert(format!("{key}_id"), Value::Thing(native.thing()?));
            bindings.insert(
                format!("{key}_sha"),
                Value::from(native.fingerprint.clone()),
            );
            writeln!(sql, "IF (SELECT VALUE crypto::sha256(type::string($this)) FROM ONLY ${key}_id) != ${key}_sha {{ THROW 'source_pair:native_before_changed'; }};").map_err(|_| invalid())?;
        }
    }
    Ok(())
}

/// Append fixed pair checks/writes inside the caller's already-authorized native
/// transaction. This function never opens or commits a transaction by itself.
/// Full predecessor and postimages are checked, not merely hash or head equality.
pub(crate) fn append_transitions_sql(
    sql: &mut String,
    bindings: &mut BTreeMap<String, Value>,
    space: &str,
    changes: &[PairTransition],
) -> StorageResult<()> {
    validate_transition_budget(changes)?;
    let mut effects = Vec::new();
    let mut identities = BTreeSet::new();
    for (index, change) in changes.iter().enumerate() {
        for (native_index, native) in change.native_after.iter().enumerate() {
            let key = format!("source_pair_native_{index}_{native_index}");
            bindings.insert(format!("{key}_id"), Value::Thing(native.thing()?));
            bindings.insert(
                format!("{key}_sha"),
                Value::from(native.fingerprint.clone()),
            );
            writeln!(sql, "IF (SELECT VALUE crypto::sha256(type::string($this)) FROM ONLY ${key}_id) != ${key}_sha {{ THROW 'source_pair:native_projection_changed'; }};")
                .map_err(|_| invalid())?;
        }
        if let Some((id, expected)) = &change.predecessor {
            let key = format!("source_pair_prior_{index}");
            bindings.insert(format!("{key}_id"), Value::Thing(id.clone()));
            bindings.insert(format!("{key}_row"), expected.clone());
            writeln!(sql, "IF (SELECT * FROM ONLY ${key}_id) != ${key}_row {{ THROW 'source_pair:predecessor_changed'; }};")
                .map_err(|_| invalid())?;
        }
        for effect in &change.effects {
            if effect.id.tb != TABLE || !identities.insert(effect.id.to_string()) {
                return Err(invalid());
            }
            effects.push(effect.clone());
        }
    }
    crate::canonical_extension::append_extension_effects_sql(sql, bindings, space, &effects)?;
    for (index, effect) in effects.iter().enumerate() {
        let key = format!("source_pair_post_{index}");
        bindings.insert(format!("{key}_id"), Value::Thing(effect.id.clone()));
        bindings.insert(
            format!("{key}_row"),
            effect.after.clone().ok_or_else(invalid)?,
        );
        writeln!(sql, "IF (SELECT * FROM ONLY ${key}_id) != ${key}_row {{ THROW 'source_pair:postimage_changed'; }};")
            .map_err(|_| invalid())?;
    }
    Ok(())
}

/// Full native decoding uses the driver-preserved object first. JSON is parsed
/// only inside our explicitly string-encoded, fixed application payload.
pub(crate) fn decode_version(native: &Value) -> StorageResult<SourceVersion> {
    let Value::Object(fields) = native else {
        return Err(invalid());
    };
    let Some(Value::Strand(payload)) = fields.get("payload") else {
        return Err(invalid());
    };
    let parsed = strict_json(payload.as_str())?;
    let version: SourceVersion = serde_json::from_value(parsed).map_err(|_| invalid())?;
    version.validate()?;
    if version.native_version()? != *native {
        return Err(invalid());
    }
    Ok(version)
}

/// Verify observations obtained inside ONE read transaction or a verified stable
/// native epoch. Supplying independent reads is not a current-view proof.
#[cfg(test)]
pub(crate) fn current_lexical<'a>(
    version: &'a SourceVersion,
    observed_head: &Value,
    observed_native: &[NativeBinding],
    epoch_before: &str,
    epoch_after: &str,
) -> StorageResult<Option<&'a str>> {
    version.validate()?;
    if epoch_before.is_empty()
        || epoch_before != epoch_after
        || version.native_head()? != *observed_head
        || version.native != observed_native
    {
        return Err(invalid());
    }
    Ok(version.lexical.as_deref())
}

#[cfg(test)]
#[path = "historical_source_pair_tests.rs"]
mod tests;

#[path = "historical_source_pair_reader.rs"]
mod reader;
pub use reader::{read_current_source, read_historical_source, SourceRead};

#[path = "historical_source_pair_projection.rs"]
mod projection;
pub(crate) use projection::{prepare_projection_rebindings, replay_projection_identities};

#[path = "historical_source_pair_merge.rs"]
mod merge;
pub(crate) use merge::observe_merge_custody;
