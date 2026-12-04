//! Exact imported snapshot evidence can make a source-less semantic assertion
//! visible without inventing a text span, worker history or original author.
use super::{
    BaseFields, CurrentRead, ReadAuthorization, ReadEligibility,
    SourcePublicationManifestRepository, StorageResult,
};
impl ReadEligibility {
    #[inline(never)]
    pub(super) fn snapshot_graph_evidence<'a>(
        &'a self,
        base: &'a BaseFields,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<bool>> + Send + 'a>> {
        Box::pin(async move {
            self.observe_snapshot_epoch(&base.space_id).await?;
            if !base.provenance.sources.is_empty() || !self.base_support(base, authorize).await? {
                return Ok(false);
            }
            for support in self.current_support(&base.space_id, &base.id).await? {
                if !self.historical_support_is_current(&support).await? {
                    continue;
                }
                let Some(head) = self.head(&base.space_id, &support.source_id).await? else {
                    continue;
                };
                let publication = elephant_types::publication::PublicationFence {
                    source_id: support.source_id.clone(),
                    generation: head.generation,
                    revision_id: support.source_revision.clone(),
                    operation_id: head.operation_id,
                };
                let Some(entry) = SourcePublicationManifestRepository::new(self.storage.clone())
                    .get_memo(&base.space_id, &publication, &self.pure_memo)
                    .await?
                else {
                    continue;
                };
                entry.validate()?;
                let Some(snapshot) = entry
                    .manifest()
                    .historical_adoption
                    .as_ref()
                    .and_then(|proof| proof.snapshot_graph.as_ref())
                else {
                    continue;
                };
                if snapshot.original_rows_sha256.contains_key(&base.id) {
                    // The manifest is keyed by this fence, so it names the proof.
                    let proof: std::sync::Arc<str> = format!(
                        "{}|{}|{}|{}",
                        publication.source_id,
                        publication.generation,
                        publication.revision_id,
                        publication.operation_id
                    )
                    .into();
                    return self
                        .snapshot_reference_closure(base, snapshot, Some(&proof), authorize)
                        .await;
                }
            }
            Ok(false)
        })
    }

    /// Bounded, cycle-safe typed closure. Reference authorization is conjunctive;
    /// a retained snapshot fingerprint never authorizes a denied dependency.
    ///
    /// `proof` identifies `snapshot`; with it and a reader caller scope, node
    /// currentness verdicts are reused within the request (see
    /// [`crate::read_closure_memo`]). Every per-root check still runs per root.
    #[inline(never)]
    #[expect(
        clippy::too_many_lines,
        reason = "Keep closure traversal and its authorization and cycle checks together."
    )]
    fn snapshot_reference_closure<'a>(
        &'a self,
        root: &'a BaseFields,
        snapshot: &'a crate::historical_adoption::HistoricalSnapshotGraphProof,
        proof: Option<&'a std::sync::Arc<str>>,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<bool>> + Send + 'a>> {
        Box::pin(async move {
            use crate::canonical_commit::CanonicalRecord;
            use crate::historical_adoption::{historical_snapshot_links, retained_event_subject};
            let mut pending = std::collections::VecDeque::from([(root.id.clone(), false)]);
            let mut visited = std::collections::BTreeSet::new();
            let mut bytes = 0usize;
            while let Some((id, participant)) = pending.pop_front() {
                if !visited.insert((id.clone(), participant)) {
                    continue;
                }
                if visited.len() > 8192 {
                    return Ok(false);
                }
                let Some(record) =
                    CanonicalRecord::load(&self.storage, &root.space_id, &id).await?
                else {
                    self.observe_closure_node(&root.space_id, &id, None);
                    // A participant the proof binds as a reference-only entity
                    // (the role a retained tombstone has) may since have been
                    // purged; retention did so before R-B07. The event still
                    // reads: the id stays in its subjects and event details
                    // report it as missing. Nothing else about it existed to
                    // authorize or return.
                    if participant
                        && id.table() == elephant_types::TableName::Entity
                        && !snapshot.original_rows_sha256.contains_key(&id)
                        && snapshot.reference_fingerprints.contains_key(&id)
                        && snapshot.typed_references.get(&id)
                            == Some(&std::collections::BTreeSet::new())
                    {
                        continue;
                    }
                    return Ok(false);
                };
                let base = record.base();
                if base.id != id || base.space_id != root.space_id || !authorize(base) {
                    return Ok(false);
                }
                bytes = bytes.saturating_add(
                    serde_json::to_vec(&record)
                        .map_err(|_| {
                            crate::StorageError::DataIntegrityError(
                                "snapshot reference encode".into(),
                            )
                        })?
                        .len(),
                );
                if bytes > 128 * 1024 * 1024 {
                    return Ok(false);
                }
                let fingerprint = record.fingerprint()?;
                self.observe_closure_node(&root.space_id, &id, Some(fingerprint.clone()));
                // A supported node a native write has since rewritten carries no
                // historical support any more: the proof no longer describes it,
                // and it is verified natively below (current support, base
                // support, evidence) while its current references are still
                // walked. A reference-only node stays bound to the proof. A
                // support-less node the proof does not know at all can only be
                // reached through such a rewritten node's current references
                // (a proven node's links must equal the proof's): it is a
                // native row, verified natively the same way.
                let supports = self.current_support(&root.space_id, &id).await?;
                let known = snapshot.reference_fingerprints.contains_key(&id)
                    || snapshot.original_rows_sha256.contains_key(&id);
                let proven = (supports.is_empty() && known)
                    || supports
                        .iter()
                        .any(|support| support.historical_unknown.is_some());
                if proven && snapshot.reference_fingerprints.get(&id) != Some(&fingerprint) {
                    return Ok(false);
                }
                if base.deleted_at.is_some() {
                    // Only an authorized, fingerprint-bound parent Event can
                    // enqueue this role. No tombstone is a root or live support,
                    // and no entity fields leave this internal closure check.
                    if !participant
                        || !matches!(&record, CanonicalRecord::Entity(_))
                        || snapshot.original_rows_sha256.contains_key(&id)
                        || snapshot.typed_references.get(&id)
                            != Some(&std::collections::BTreeSet::new())
                    {
                        return Ok(false);
                    }
                    continue;
                }
                let key = self
                    .closure_scope
                    .as_ref()
                    .zip(proof)
                    .map(|(scope, proof)| {
                        crate::read_closure_memo::Key::new(
                            scope.clone(),
                            self.storage.incarnation_id(),
                            proof.clone(),
                            &root.space_id,
                            &id,
                            participant,
                            &fingerprint,
                        )
                    });
                if !self
                    .closure_node_current(&record, &fingerprint, key, authorize)
                    .await?
                {
                    return Ok(false);
                }
                let links = historical_snapshot_links(&record)?;
                if proven && snapshot.typed_references.get(&id) != Some(&links) {
                    return Ok(false);
                }
                if id == root.id && !snapshot.original_rows_sha256.contains_key(&id) {
                    return Ok(false);
                }
                pending.extend(links.into_iter().map(|target| {
                    let participant = retained_event_subject(&record, &target);
                    (target, participant)
                }));
                if pending.len() > 32768 {
                    return Ok(false);
                }
            }
            Ok(true)
        })
    }

    /// Node currentness in a closure walk, reusing this request's verdict for
    /// `key` when the authorization makes the decisions it relied on again.
    fn closure_node_current<'a>(
        &'a self,
        record: &'a crate::canonical_commit::CanonicalRecord,
        fingerprint: &'a str,
        key: Option<crate::read_closure_memo::Key>,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<bool>> + Send + 'a>> {
        Box::pin(async move {
            let Some(key) = key else {
                return self
                    .closure_node_verify(record, fingerprint, authorize)
                    .await;
            };
            if let Some(verified) = self.closure_memo.lookup(&key, authorize) {
                return Ok(verified);
            }
            let decisions = crate::read_closure_memo::Decisions::default();
            let verified = {
                let recording = |base: &BaseFields| {
                    let allowed = authorize(base);
                    decisions.record(base, allowed);
                    allowed
                };
                self.closure_node_verify(record, fingerprint, &recording)
                    .await?
            };
            self.closure_memo.retain(key, verified, decisions);
            Ok(verified)
        })
    }

    /// Current support, derived-table base support and the record's own
    /// evidence chain of one live closure node.
    #[inline(never)]
    fn closure_node_verify<'a>(
        &'a self,
        record: &'a crate::canonical_commit::CanonicalRecord,
        fingerprint: &'a str,
        authorize: &'a ReadAuthorization<'a>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = StorageResult<bool>> + Send + 'a>> {
        Box::pin(async move {
            use crate::canonical_commit::CanonicalRecord;
            let base = record.base();
            let (id, space) = (&base.id, &base.space_id);
            let supports = self.current_support(space, id).await?;
            if supports.iter().any(|support| {
                support.record_id != *id
                    || support.space_id != *space
                    || support.record_fingerprint != *fingerprint
            }) || (crate::canonical_commit::is_derived_graph_table(id.table())
                && !self.base_support(base, authorize).await?)
            {
                return Ok(false);
            }
            match record {
                CanonicalRecord::Source(source) => {
                    if !self.source(source, authorize).await? {
                        return Ok(false);
                    }
                }
                CanonicalRecord::Doc(doc) => {
                    if !self.document(doc, authorize).await? {
                        return Ok(false);
                    }
                }
                CanonicalRecord::DocRevision(revision) => {
                    if self.revision(revision, authorize).await?.is_none() {
                        return Ok(false);
                    }
                }
                CanonicalRecord::DocNode(node) => {
                    let mut node = node.as_ref().clone();
                    if !node.retain_current(self, authorize).await? {
                        return Ok(false);
                    }
                }
                CanonicalRecord::Assertion(assertion) => {
                    let admitted = if assertion.evidence.start == 0 && assertion.evidence.end == 0 {
                        self.empty_span_evidence(assertion, authorize).await?
                    } else {
                        self.evidence_nested(space, &assertion.evidence, authorize)
                            .await?
                            .is_some()
                    };
                    if !admitted {
                        return Ok(false);
                    }
                }
                _ => (),
            }
            Ok(true)
        })
    }
}

#[cfg(test)]
#[path = "historical_tombstone_traversal_tests.rs"]
mod tombstone_traversal_tests;
