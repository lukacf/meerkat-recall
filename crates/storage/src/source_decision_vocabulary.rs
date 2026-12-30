//! Predicate use is a logical string reference, invisible to the UUID closure.
//! Keep the definition while a different published source uses it. A use is
//! not a new certification of the definition or its security envelope.
use super::{
    derived_refresh_only, integrity, BTreeMap, BTreeSet, CanonicalRecord, Deserialize, RecordId,
    SourceEffectSupport, SourcePublicationRepository, StorageClient, StorageResult,
};
use elephant_types::publication::SourceVisibility;
use elephant_types::records::{predicate::AliasStatus, Assertion, PredicateAlias};
use surrealdb::sql::Thing;

/// Bind both images so a second read cannot pass with an unrelated edit.
/// Multiple source proofs can certify the same vocabulary definition.
#[derive(Debug, Clone)]
pub struct Restamp {
    written: String,
    observed: String,
}

impl Restamp {
    pub(super) fn verify(
        written: &CanonicalRecord,
        observed: &CanonicalRecord,
    ) -> StorageResult<Option<Self>> {
        if !matches!(
            written,
            CanonicalRecord::PredicateRegistry(_) | CanonicalRecord::PredicateAlias(_)
        ) || !derived_refresh_only(written, observed)?
        {
            return Ok(None);
        }
        let written = written.fingerprint()?;
        let observed = observed.fingerprint()?;
        Ok((written != observed).then_some(Self { written, observed }))
    }

    pub(crate) fn covers(&self, proof: &SourceEffectSupport, fingerprint: &str) -> bool {
        proof.historical_unknown.is_none()
            && proof.historical_origin.is_none()
            && proof.last_commit_id.is_some()
            && proof.record_fingerprint == self.written
            && fingerprint == self.observed
    }
}

#[derive(Deserialize)]
struct Usage {
    id: Thing,
    predicate_id: Option<String>,
    predicate_raw: Option<String>,
    sources: Option<Vec<Thing>>,
}

impl Usage {
    fn from_record(record: &CanonicalRecord) -> Option<Self> {
        let base = record.base();
        if base.deleted_at.is_some() {
            return None;
        }
        let (predicate_id, predicate_raw) = match record {
            CanonicalRecord::Assertion(row) => {
                (row.predicate_id.clone(), Some(row.predicate_raw.clone()))
            }
            CanonicalRecord::PredicateAlias(row) if row.status == AliasStatus::Active => {
                (Some(row.predicate_id.clone()), None)
            }
            _ => return None,
        };
        Some(Self {
            id: crate::surreal::thing_from_record_id(&base.id),
            predicate_id,
            predicate_raw,
            sources: Some(
                base.provenance
                    .sources
                    .iter()
                    .map(crate::surreal::thing_from_record_id)
                    .collect(),
            ),
        })
    }
}

#[derive(Default)]
struct Vocabulary {
    predicates: BTreeMap<String, RecordId>,
    aliases: BTreeMap<String, Vec<(String, RecordId)>>,
}

impl Vocabulary {
    fn references(&self, usage: &Usage) -> Vec<RecordId> {
        let raw = usage.predicate_raw.as_deref().unwrap_or_default().trim();
        let mut ids = Vec::new();
        if let Some(id) = self
            .predicates
            .get(usage.predicate_id.as_deref().unwrap_or(raw))
        {
            ids.push(id.clone());
        }
        if let Some(aliases) = self.aliases.get(&raw.to_lowercase()) {
            for (target, id) in aliases {
                if usage.predicate_id.as_ref().is_none_or(|key| key == target) {
                    ids.push(id.clone());
                    ids.extend(self.predicates.get(target).cloned());
                }
            }
        }
        ids
    }

    async fn usages(&self, client: &StorageClient, space: &str) -> StorageResult<Vec<Usage>> {
        if let Some(store) = client.embedded_store() {
            let mut rows = Vec::new();
            for row in store.scan::<Assertion>().await? {
                if row.base.space_id == space {
                    rows.extend(Usage::from_record(&CanonicalRecord::Assertion(Box::new(
                        row,
                    ))));
                }
            }
            for row in store.scan::<PredicateAlias>().await? {
                if row.base.space_id == space {
                    rows.extend(Usage::from_record(&CanonicalRecord::PredicateAlias(
                        Box::new(row),
                    )));
                }
            }
            return Ok(rows);
        }
        let keys: Vec<_> = self.predicates.keys().cloned().collect();
        let aliases: Vec<_> = self.aliases.keys().cloned().collect();
        let mut response = client.query_bind_checked(
            "SELECT id, predicate_id, predicate_raw, provenance.sources AS sources FROM assertion
               WHERE space_id = $space AND deleted_at IS NONE AND
                 (predicate_id IN $keys OR string::trim(predicate_raw) IN $keys
                  OR string::lowercase(string::trim(predicate_raw)) IN $aliases);
             SELECT id, predicate_id, provenance.sources AS sources FROM predicate_alias
               WHERE space_id = $space AND deleted_at IS NONE AND status = 'active'
                 AND predicate_id IN $keys",
            crate::bindings! {"space"=>space, "keys"=>keys, "aliases"=>aliases},
        ).await?;
        let mut rows: Vec<Usage> = response
            .take(0)
            .map_err(|err| integrity(&err.to_string()))?;
        let aliases: Vec<Usage> = response
            .take(1)
            .map_err(|err| integrity(&err.to_string()))?;
        rows.extend(aliases);
        Ok(rows)
    }
}

fn typed_id(id: &Thing) -> StorageResult<RecordId> {
    crate::surreal::record_id_from_thing(id).map_err(|err| integrity(&err.to_string()))
}

pub(super) async fn retained(
    client: &StorageClient,
    space: &str,
    source: &RecordId,
    original: &BTreeMap<RecordId, Option<CanonicalRecord>>,
    current: &BTreeMap<RecordId, Option<CanonicalRecord>>,
    supports: &BTreeMap<&RecordId, Vec<&SourceEffectSupport>>,
) -> StorageResult<BTreeSet<RecordId>> {
    let mut vocabulary = Vocabulary::default();
    for (id, row) in original {
        if !matches!(current.get(id), Some(None)) {
            continue;
        }
        match row {
            Some(CanonicalRecord::PredicateRegistry(row)) => {
                vocabulary
                    .predicates
                    .insert(row.predicate_id.clone(), id.clone());
            }
            Some(CanonicalRecord::PredicateAlias(row)) => {
                vocabulary
                    .aliases
                    .entry(row.alias.to_lowercase())
                    .or_default()
                    .push((row.predicate_id.clone(), id.clone()));
            }
            _ => {}
        }
    }
    let mut retained = BTreeSet::new();
    if vocabulary.predicates.is_empty() && vocabulary.aliases.is_empty() {
        return Ok(retained);
    }
    let mut usages = Vec::new();
    for usage in vocabulary.usages(client, space).await? {
        if !current.contains_key(&typed_id(&usage.id)?) {
            usages.push(usage);
        }
    }
    // The inverse may remove A's own consumers or restore older values.
    usages.extend(current.values().flatten().filter_map(Usage::from_record));
    let publication = SourcePublicationRepository::new(client.clone());
    let mut revisions = BTreeMap::new();
    for usage in usages {
        let ids = vocabulary.references(&usage);
        if ids.iter().all(|id| retained.contains(id)) {
            continue;
        }
        let id = typed_id(&usage.id)?;
        let proofs = supports.get(&id).map_or(&[][..], Vec::as_slice);
        let mut sources = usage
            .sources
            .iter()
            .flatten()
            .map(typed_id)
            .collect::<StorageResult<BTreeSet<_>>>()?;
        sources.extend(proofs.iter().map(|proof| proof.source_id.clone()));
        sources.remove(source);
        for other in sources {
            if !revisions.contains_key(&other) {
                let revision = publication
                    .head(space, &other)
                    .await?
                    .filter(|head| head.lifecycle == SourceVisibility::Active)
                    .and_then(|head| head.published_revision);
                revisions.insert(other.clone(), revision);
            }
            let Some(revision) = &revisions[&other] else {
                continue;
            };
            if proofs.is_empty()
                || proofs
                    .iter()
                    .any(|proof| proof.source_id == other && proof.source_revision == *revision)
            {
                retained.extend(ids);
                break;
            }
        }
    }
    drop(publication);
    Ok(retained)
}
